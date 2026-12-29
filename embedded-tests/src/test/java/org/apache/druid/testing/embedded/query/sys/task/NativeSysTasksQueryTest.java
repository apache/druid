/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.testing.embedded.query.sys.task;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.ws.rs.core.MediaType;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class NativeSysTasksQueryTest extends EmbeddedClusterTestBase
{
  private static final String TASK_PREFIX = "native_sys_tasks_";
  private static final Set<String> ALL_TASK_IDS = Set.of(
      "native_sys_tasks_a_0",
      "native_sys_tasks_a_1",
      "native_sys_tasks_b_0",
      "native_sys_tasks_b_1",
      "native_sys_tasks_b_2"
  );
  private static final String WEB_CONSOLE_TASKS_SQL = """
      WITH tasks AS (SELECT
        "task_id", "group_id", "type", "datasource", "created_time", "location", "duration", "error_msg",
        CASE WHEN "error_msg" IN ('Shutdown request from user', 'Canceled: Query canceled by user or by task shutdown.')
        THEN 'CANCELED' WHEN "status" = 'RUNNING' THEN "runner_status" ELSE "status" END AS "status"
        FROM sys.tasks
      )
      SELECT "task_id", "group_id", "type", "datasource", "created_time", "location", "duration", "error_msg", "status"
      FROM tasks
      ORDER BY
        (CASE "status" WHEN 'RUNNING' THEN 4 WHEN 'PENDING' THEN 3 WHEN 'WAITING' THEN 2 ELSE 1 END) DESC,
        "created_time" DESC
      """;

  /**
   * Two Overlords, so that only one of them is the leader that serves {@code sys.tasks}.
   */
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedOverlord secondOverlord = new EmbeddedOverlord().addProperty("druid.plaintextPort", "7090");
  private final EmbeddedBroker broker = new EmbeddedBroker();

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .useLatchableEmitter()
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .addServer(new EmbeddedCoordinator())
                               .addServer(new EmbeddedIndexer()
                                              .addProperty("druid.worker.capacity", "5"))
                               .addServer(overlord)
                               .addServer(secondOverlord)
                               .addServer(broker);
  }

  @BeforeAll
  public void createTasks() throws InterruptedException
  {
    waitForOverlordLeader();
    createTasks("a", "native_sys_a", 2);
    createTasks("b", "native_sys_b", 3);
  }

  /**
   * Filters on {@code task_id}, {@code datasource} and {@code status} are pushed into task storage together, and only
   * tasks matching all of them are returned.
   * The {@code task_id} filter excludes the other tasks of {@code native_sys_b}, and the {@code datasource} filter
   * excludes {@code native_sys_tasks_b_0}, which the {@code task_id} filter keeps.
   * Every task of the test succeeds, so the {@code status} filter excludes none of them; it limits the lookup to
   * completed tasks.
   */
  @Test
  public void testFiltersPushedIntoTaskStorage()
  {
    final String sql = """
        SELECT task_id
        FROM sys.tasks
        WHERE task_id IN ('native_sys_tasks_a_0', 'native_sys_tasks_a_1', 'native_sys_tasks_b_0')
          AND datasource = 'native_sys_a'
          AND status = 'SUCCESS'
        """;

    Assertions.assertEquals(
        Set.of("native_sys_tasks_a_0", "native_sys_tasks_a_1"),
        taskIds(cluster.runSql(sql, nativeQueryContext()))
    );
  }

  /**
   * A range on {@code created_time} returns only the tasks created in it.
   * The tasks were created one after another, those of {@code native_sys_b} last.
   */
  @Test
  public void testCreatedTimeRange()
  {
    final String created = cluster.runSql(
        "SELECT created_time FROM sys.tasks WHERE task_id = 'native_sys_tasks_b_0'",
        nativeQueryContext()
    );
    Assertions.assertEquals(
        Set.of("native_sys_tasks_b_0", "native_sys_tasks_b_1", "native_sys_tasks_b_2"),
        taskIds(
            cluster.runSql(
                StringUtils.format("SELECT task_id FROM sys.tasks WHERE created_time >= '%s'", created),
                nativeQueryContext()
            )
        )
    );
  }

  /**
   * Native execution returns the same rows as the Broker's SQL interpreter for the web console's tasks query.
   * The rows must also be exactly the test's tasks, so the comparison can't pass on two empty results.
   * The plan shows that the query runs natively rather than on the SQL interpreter.
   * The coupled planner explains the native query, which names the system table it reads.
   * The decoupled planner explains its logical plan instead, which scans {@code sys.tasks} with a
   * {@code DruidTableScan}.
   * The SQL interpreter's plan has neither.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testNativeResultsMatchSqlInterpreter(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final Map<String, Object> context = nativeQueryContext(plannerStrategy);
    final String plan = cluster.runSql("EXPLAIN PLAN FOR " + WEB_CONSOLE_TASKS_SQL, context);
    final String expectedPlan = plannerStrategy == QueryContexts.PlannerStrategy.COUPLED
                                ? "systemTable"
                                : "DruidTableScan(table=[[sys, tasks]]";
    Assertions.assertTrue(plan.contains(expectedPlan), plan);

    final String nativeResult = cluster.runSql(WEB_CONSOLE_TASKS_SQL, context);
    Assertions.assertEquals(ALL_TASK_IDS, taskIds(nativeResult));
    final List<String> nativeRows = Arrays.stream(nativeResult.split("\n")).sorted().toList();
    final List<String> sqlRows = Arrays.stream(
        cluster.runSql(
            WEB_CONSOLE_TASKS_SQL,
            QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, false)
        ).split("\n")
    ).sorted().toList();
    Assertions.assertEquals(sqlRows, nativeRows);
  }

  /**
   * A native query sent to an Overlord reads only that Overlord's rows, so the standby rejects it rather than return
   * a table it doesn't own, and the leader serves it.
   */
  @Test
  public void testNativeQueryIsServedByLeaderOverlordOnly() throws Exception
  {
    Assertions.assertEquals(HttpResponseStatus.SERVICE_UNAVAILABLE, postTasksScan(standby()).getStatus());

    final StatusResponseHolder leaderResponse = postTasksScan(leader());
    Assertions.assertEquals(HttpResponseStatus.OK, leaderResponse.getStatus(), leaderResponse.getContent());
    Assertions.assertTrue(leaderResponse.getContent().contains("native_sys_tasks_a_0"), leaderResponse.getContent());
  }

  private StatusResponseHolder postTasksScan(final EmbeddedOverlord target) throws Exception
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(new SystemTableDataSource(TaskTableDescriptor.TABLE_NAME))
                                  .eternityInterval()
                                  .columns("task_id")
                                  .build();
    final Request request = new Request(HttpMethod.POST, URIs.toURL(getServerUrl(target) + "/druid/v2/"))
        .setContent(MediaType.APPLICATION_JSON, target.bindings().jsonMapper().writeValueAsBytes(query));
    return target.bindings().globalHttpClient().go(request, StatusResponseHandler.getInstance()).get();
  }

  /**
   * Waits until one of the Overlords is the leader, since an election may still be running when the cluster starts.
   */
  private void waitForOverlordLeader() throws InterruptedException
  {
    final long deadline = System.currentTimeMillis() + 60_000;
    while (!isLeader(overlord) && !isLeader(secondOverlord)) {
      if (System.currentTimeMillis() > deadline) {
        throw new AssertionError("No Overlord became the leader");
      }
      Thread.sleep(100);
    }
  }

  private static boolean isLeader(final EmbeddedOverlord candidate)
  {
    return candidate.bindings().overlordLeaderSelector().isLeader();
  }

  private EmbeddedOverlord leader()
  {
    return isLeader(overlord) ? overlord : secondOverlord;
  }

  private EmbeddedOverlord standby()
  {
    return leader() == overlord ? secondOverlord : overlord;
  }

  private void createTasks(final String suffix, final String datasource, final int count)
  {
    for (int i = 0; i < count; i++) {
      final String taskId = TASK_PREFIX + suffix + "_" + i;
      cluster.callApi().runTask(new NoopTask(taskId, null, datasource, 1L, 0L, null), leader());
    }
  }

  private static Set<String> taskIds(final String csv)
  {
    return Arrays.stream(csv.split("\n"))
                 .map(row -> row.contains(",") ? row.substring(0, row.indexOf(',')) : row)
                 .collect(Collectors.toSet());
  }

  private static Map<String, Object> nativeQueryContext()
  {
    return QueryContext.ofMap(
        QueryContextParameters.ENGINE,
        NativeSqlEngine.NAME,
        QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
        true
    );
  }

  private static Map<String, Object> nativeQueryContext(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    return QueryContext.ofMap(
        QueryContextParameters.ENGINE,
        NativeSqlEngine.NAME,
        QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
        true,
        QueryContextParameters.PLANNER_STRATEGY,
        plannerStrategy
    );
  }
}
