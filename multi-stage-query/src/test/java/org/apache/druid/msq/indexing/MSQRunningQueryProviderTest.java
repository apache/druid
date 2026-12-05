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

package org.apache.druid.msq.indexing;

import com.google.common.base.Optional;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.indexer.RunnerTaskState;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueue;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.table.query.RunningQueryProvider;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.StreamSupport;

public class MSQRunningQueryProviderTest
{
  /**
   * The state is RUNNING only for a running task; every other runner state is reported as ACCEPTED.
   */
  @ParameterizedTest
  @EnumSource(value = RunnerTaskState.class, names = {"RUNNING", "PENDING"})
  public void testMapsActiveControllerTaskAsInitialQuery(final RunnerTaskState runnerTaskState)
  {
    final LegacyMSQSpec querySpec = EasyMock.createMock(LegacyMSQSpec.class);
    EasyMock.expect(querySpec.getContext()).andReturn(QueryContext.of(QueryContextParameters.SQL_QUERY_ID, "sql-1")).anyTimes();
    final MSQControllerTask controllerTask = EasyMock.createMock(MSQControllerTask.class);
    EasyMock.expect(controllerTask.getQuerySpec()).andReturn(querySpec).anyTimes();
    EasyMock.expect(controllerTask.getId()).andReturn("query-sql-1").anyTimes();
    EasyMock.expect(controllerTask.getType()).andReturn(MSQControllerTask.TYPE).anyTimes();
    EasyMock.expect(controllerTask.getDataSource()).andReturn("__query_select").anyTimes();
    final TaskQueue taskQueue = EasyMock.createMock(TaskQueue.class);
    EasyMock.expect(taskQueue.getActiveTasks()).andReturn(List.of(controllerTask)).anyTimes();
    final TaskRunner taskRunner = EasyMock.createMock(TaskRunner.class);
    EasyMock.expect(taskRunner.getRunnerTaskState("query-sql-1")).andReturn(runnerTaskState).anyTimes();
    final TaskMaster taskMaster = EasyMock.createMock(TaskMaster.class);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.replay(querySpec, controllerTask, taskQueue, taskRunner, taskMaster);
    final MSQRunningQueryProvider provider = new MSQRunningQueryProvider(
        taskMaster,
        new DruidNode("overlord", "localhost", false, 8090, null, true, false),
        Set.of(NodeRole.OVERLORD)
    );

    final List<RunningQueryProvider.Query> rows = StreamSupport.stream(
        provider.getQueries().spliterator(),
        false
    ).toList();

    Assertions.assertEquals("msq-task", provider.getEngine());
    Assertions.assertEquals(1, rows.size());
    final RunningQueryProvider.Query row = rows.get(0);
    Assertions.assertEquals("query-sql-1", row.id());
    Assertions.assertEquals("sql-1", row.initialQueryId());
    Assertions.assertTrue(row.initialQuery());
    Assertions.assertEquals(runnerTaskState == RunnerTaskState.RUNNING ? "RUNNING" : "ACCEPTED", row.state());
    Assertions.assertEquals("overlord", row.serverType());
    Assertions.assertEquals(
        Map.of("taskId", "query-sql-1", "queryType", MSQControllerTask.TYPE, "datasource", "__query_select"),
        row.info().get()
    );
  }

  /**
   * During a leadership change, either the task queue or the task runner can be absent while the other is present.
   */
  @ParameterizedTest
  @CsvSource({"true, false", "false, true"})
  public void testReturnsNoRowsWithoutTaskQueueAndRunner(final boolean hasTaskQueue, final boolean hasTaskRunner)
  {
    final TaskMaster taskMaster = EasyMock.createMock(TaskMaster.class);
    EasyMock.expect(taskMaster.getTaskQueue())
            .andReturn(hasTaskQueue ? Optional.of(EasyMock.createMock(TaskQueue.class)) : Optional.absent())
            .anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner())
            .andReturn(hasTaskRunner ? Optional.of(EasyMock.createMock(TaskRunner.class)) : Optional.absent())
            .anyTimes();
    EasyMock.replay(taskMaster);
    final MSQRunningQueryProvider provider = new MSQRunningQueryProvider(
        taskMaster,
        new DruidNode("overlord", "localhost", false, 8090, null, true, false),
        Set.of(NodeRole.OVERLORD)
    );

    Assertions.assertFalse(provider.getQueries().iterator().hasNext());
  }
}
