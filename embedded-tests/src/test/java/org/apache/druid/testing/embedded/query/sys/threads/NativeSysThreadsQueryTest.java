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

package org.apache.druid.testing.embedded.query.sys.threads;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedDruidServer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nullable;
import javax.ws.rs.core.MediaType;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

public class NativeSysThreadsQueryTest extends EmbeddedClusterTestBase
{
  private static final String BROKER_SERVICE = "test/broker";
  private static final String OVERLORD_SERVICE = "test/overlord";
  private static final String COORDINATOR_SERVICE = "test/coordinator";

  private final EmbeddedBroker broker = new EmbeddedBroker()
      .addProperty("druid.service", BROKER_SERVICE)
      .addProperty("druid.sql.planner.enableSysQueriesTable", "true");

  private final EmbeddedOverlord overlord = new EmbeddedOverlord()
      .addProperty("druid.service", OVERLORD_SERVICE);

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator()
      .addProperty("druid.service", COORDINATOR_SERVICE);

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withZookeeper()
        .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
        .addServer(coordinator)
        .addServer(overlord)
        .addServer(broker);
  }

  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_threadsTable(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String brokerHost = host(broker);
    final String result = cluster.runSql(
        """
        SELECT server, service_name, node_roles, collected_at, thread_id,
          thread_state, daemon, priority, cpu_time_ns, user_cpu_time_ns, is_deadlocked, error_message
        FROM sys.threads
        WHERE server = '%s' AND service_name = '%s'
        """,
        nativeQueryContext(plannerStrategy),
        brokerHost,
        BROKER_SERVICE
    );

    Assertions.assertFalse(result.isEmpty(), "The threads table should return broker threads");
    for (final String row : result.split("\\n")) {
      final String[] columns = row.split(",", -1);
      Assertions.assertEquals(brokerHost, columns[0]);
      Assertions.assertEquals(BROKER_SERVICE, columns[1]);
      Assertions.assertEquals("[broker]", columns[2]);
      Assertions.assertFalse(columns[3].isEmpty());
      assertLong(columns[4]);
      Assertions.assertFalse(columns[5].isEmpty());
      Assertions.assertTrue(columns[6].equals("0") || columns[6].equals("1"), row);
      assertLong(columns[7]);
      if (!columns[8].isEmpty()) {
        assertLong(columns[8]);
      }
      if (!columns[9].isEmpty()) {
        assertLong(columns[9]);
      }
      Assertions.assertTrue(columns[10].equals("0") || columns[10].equals("1"), row);
      Assertions.assertTrue(columns[11].isEmpty());
    }
  }

  /**
   * The Broker rejects a SQL query without a {@code server} filter.
   * It checks the Scan it would send to every service after planning, so the check doesn't depend on the planner strategy.
   */
  @Test
  public void test_threadsTableRequiresServerFilter()
  {
    final RuntimeException exception = Assertions.assertThrows(
        RuntimeException.class,
        () -> cluster.runSql(
            """
            SELECT COUNT(*)
            FROM sys.threads
            """,
            nativeQueryContext(QueryContexts.PlannerStrategy.COUPLED)
        )
    );
    Assertions.assertTrue(exception.getMessage().contains("400 Bad Request"), exception.getMessage());
    Assertions.assertTrue(
        exception.getMessage().contains("using '=' or 'IN' that applies directly to its scan"),
        exception.getMessage()
    );
  }

  /**
   * Queries filtered on {@code server} return exactly the rows of the servers that match,
   * and a value that matches no server returns no rows.
   * This checks only the results; {@code SystemTableQueryClientTest} checks which services the Broker contacts.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_threadsTableServerFilterReturnsOnlyMatchingServers(
      final QueryContexts.PlannerStrategy plannerStrategy
  )
  {
    final String brokerHost = host(broker);
    final String coordinatorHost = host(coordinator);

    Assertions.assertEquals(
        brokerHost,
        cluster.runSql(
            "SELECT DISTINCT server FROM sys.threads WHERE server = '%s'",
            nativeQueryContext(plannerStrategy),
            brokerHost
        )
    );
    Assertions.assertEquals(
        String.join("\n", Stream.of(brokerHost, coordinatorHost).sorted().toList()),
        cluster.runSql(
            "SELECT DISTINCT server FROM sys.threads WHERE server IN ('%s', '%s') ORDER BY server",
            nativeQueryContext(plannerStrategy),
            brokerHost,
            coordinatorHost
        )
    );
    Assertions.assertEquals(
        "",
        cluster.runSql(
            "SELECT DISTINCT server FROM sys.threads WHERE server = 'unknown.host:1'",
            nativeQueryContext(plannerStrategy)
        )
    );
  }

  /**
   * A query on {@code sys.threads} can have a subquery on another native system table.
   * The planner's authorization sanity check must account for system tables scanned inside subqueries.
   * The {@code server} filter is in the subquery on {@code sys.threads}, so it applies directly to its scan.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_threadsTableWithSystemTableSubquery(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        """
        SELECT COUNT(*) > 0
        FROM (SELECT server FROM sys.threads WHERE server = '%s') t
        WHERE t.server IN (SELECT server FROM sys.server_properties WHERE property = 'druid.service')
        """,
        nativeQueryContext(plannerStrategy),
        host(broker)
    );

    Assertions.assertEquals("true", result.trim());
  }

  /**
   * Only the Broker's SQL interpreter can serve some system tables.
   * A query that combines {@code sys.threads} with one of them goes to the interpreter as a whole,
   * where reading {@code sys.threads} fails with a user error.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_threadsTableWithInterpreterOnlyTable(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    for (final String sql : List.of(
        """
        SELECT t.thread_name, q.state
        FROM sys.threads t
        JOIN sys.queries q ON t.thread_name = q.id
        WHERE t.server = '%s'
        """,
        """
        SELECT id
        FROM sys.queries
        WHERE id IN (SELECT thread_name FROM sys.threads WHERE server = '%s')
        """
    )) {
      assertDruidEngineRequired(
          Assertions.assertThrows(
              RuntimeException.class,
              () -> cluster.runSql(sql, nativeQueryContext(plannerStrategy), host(broker))
          )
      );
    }
  }

  /**
   * A native query sent to a service reads only that service's threads,
   * whether it has no {@code server} filter or a filter that accepts other servers.
   */
  @Test
  public void test_nativeQueryReadsOnlyContactedService()
  {
    final String brokerHost = host(broker);
    final String coordinatorHost = host(coordinator);
    for (final DimFilter filter : Arrays.asList(
        null,
        new InDimFilter("server", List.of(brokerHost, coordinatorHost), null)
    )) {
      final StatusResponseHolder response = postNativeQuery(coordinator, threadsQuery(filter));

      Assertions.assertEquals(HttpResponseStatus.OK, response.getStatus(), response.getContent());
      Assertions.assertTrue(response.getContent().contains(coordinatorHost), response.getContent());
      Assertions.assertFalse(response.getContent().contains(brokerHost), response.getContent());
    }
  }

  /**
   * A native query with an invalid {@code maxStackTraceFrameDepth} is rejected by a service other than the Broker,
   * whose query endpoint doesn't validate the context the way the Broker's does.
   */
  @Test
  public void test_nativeQueryRejectsInvalidDepth()
  {
    final StatusResponseHolder response = postNativeQuery(
        coordinator,
        threadsQuery(null).withOverriddenContext(invalidDepthContext())
    );

    Assertions.assertEquals(HttpResponseStatus.BAD_REQUEST, response.getStatus(), response.getContent());
    Assertions.assertTrue(response.getContent().contains("maxStackTraceFrameDepth"), response.getContent());
  }

  /**
   * A window-function query with a {@code server} filter returns the threads of that server with either planner.
   * The decoupled planner wraps the filtered table in a filtered datasource under the window query,
   * so the Broker must read the {@code server} filter from that datasource.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void test_windowFunctionWithServerFilter(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String brokerHost = host(broker);
    final String result = cluster.runSql(
        """
        SELECT server, ROW_NUMBER() OVER (ORDER BY thread_id)
        FROM sys.threads
        WHERE server = '%s'
        LIMIT 3
        """,
        nativeQueryContext(plannerStrategy),
        brokerHost
    );

    Assertions.assertEquals(
        StringUtils.format("%1$s,1\n%1$s,2\n%1$s,3", brokerHost),
        result
    );
  }

  /**
   * The typed builders reject an out-of-range value, so the invalid context is built with the parameter name.
   */
  private static Map<String, Object> invalidDepthContext()
  {
    return Map.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH.getName(), 5);
  }

  /**
   * Asserts that a SQL query failed with HTTP 400 and an {@code INVALID_INPUT} error,
   * which explains how to query {@code sys.threads}.
   */
  private static void assertDruidEngineRequired(final RuntimeException exception)
  {
    final String message = exception.getMessage();
    Assertions.assertTrue(message.contains("400 Bad Request"), message);
    Assertions.assertTrue(message.contains("INVALID_INPUT"), message);
    Assertions.assertTrue(
        message.contains(
            "sys.threads can only be queried with the Druid engine: set the query context parameter "
            + "useDruidEngineForSystemTables to true and use the native SQL engine. The Druid engine must also be "
            + "enabled with druid.query.enableDruidEngineForSystemTables on all services."
        ),
        message
    );
  }

  private static String host(final EmbeddedDruidServer<?> server)
  {
    return server.bindings().selfNode().getHostAndPortToUse();
  }

  private static ScanQuery threadsQuery(@Nullable final DimFilter filter)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource("threads"))
                 .eternityInterval()
                 .columns("server", "thread_name")
                 .filters(filter)
                 .build();
  }

  private StatusResponseHolder postNativeQuery(final EmbeddedDruidServer<?> server, final Query<?> query)
  {
    try {
      final Request request = new Request(HttpMethod.POST, URIs.toURL(getServerUrl(server) + "/druid/v2/"))
          .setContent(MediaType.APPLICATION_JSON, server.bindings().jsonMapper().writeValueAsBytes(query));
      return server.bindings()
                   .globalHttpClient()
                   .go(request, StatusResponseHandler.getInstance())
                   .get();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static void assertLong(final String value)
  {
    try {
      Long.parseLong(value);
    }
    catch (NumberFormatException e) {
      Assertions.fail("Expected a long value but got[" + value + "]", e);
    }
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
