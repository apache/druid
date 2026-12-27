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

package org.apache.druid.server.metrics;

import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.server.coordinator.stats.CoordinatorRunStats;
import org.apache.druid.server.coordinator.stats.CoordinatorStat;
import org.apache.druid.server.coordinator.stats.Dimension;
import org.apache.druid.server.coordinator.stats.RowKey;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class TaskCountStatsMonitorTest
{
  private TaskCountStatsProvider statsProvider;
  private static final RowKey TASK_METRIC_KEY1 = RowKey.with(Dimension.DATASOURCE, "d1")
                                                       .with(Dimension.TASK_TYPE, "index")
                                                       .build();
  private static final RowKey TASK_METRIC_KEY2 = RowKey.with(Dimension.DATASOURCE, "d1")
                                                       .with(Dimension.TASK_TYPE, "kill")
                                                       .build();

  @BeforeEach
  public void setUp()
  {
    statsProvider = () -> {
      final CoordinatorRunStats stats = new CoordinatorRunStats();
      stats.add(Stat.SUCCESS, TASK_METRIC_KEY1, 1L);
      stats.add(Stat.FAILED, TASK_METRIC_KEY1, 1L);
      stats.add(Stat.FAILED, TASK_METRIC_KEY2, 1L);
      stats.add(Stat.RUNNING, TASK_METRIC_KEY1, 1L);
      stats.add(Stat.PENDING, TASK_METRIC_KEY1, 2L);
      stats.add(Stat.WAITING, TASK_METRIC_KEY1, 2L);
      stats.add(Stat.WAITING, TASK_METRIC_KEY2, 1L);
      stats.add(Stat.INFO_1, 10);
      stats.addToSegmentStat(Stat.DEBUG_1, "hot", "wiki", 20);
      return stats;
    };
  }

  @Test
  public void testMonitor()
  {
    final TaskCountStatsMonitor monitor = new TaskCountStatsMonitor(statsProvider);
    final StubServiceEmitter emitter = new StubServiceEmitter("service", "host");
    monitor.doMonitor(emitter);

    Assertions.assertEquals(9, emitter.getNumEmittedEvents());

    emitter.verifyValue("task/success/count", Map.of("dataSource", "d1", "taskType", "index"), 1L);
    emitter.verifyValue("task/failed/count", Map.of("dataSource", "d1", "taskType", "index"), 1L);
    emitter.verifyValue("task/failed/count", Map.of("dataSource", "d1", "taskType", "kill"), 1L);
    emitter.verifyValue("task/running/count", Map.of("dataSource", "d1", "taskType", "index"), 1L);
    emitter.verifyValue("task/pending/count", Map.of("dataSource", "d1", "taskType", "index"), 2L);
    emitter.verifyValue("task/waiting/count", Map.of("dataSource", "d1", "taskType", "index"), 2L);
    emitter.verifyValue("task/waiting/count", Map.of("dataSource", "d1", "taskType", "kill"), 1L);

    emitter.verifyValue(Stat.INFO_1.getMetricName(), 10L);
    emitter.verifyValue(Stat.DEBUG_1.getMetricName(), Map.of("tier", "hot", "dataSource", "wiki"), 20L);
  }

  @Test
  public void testDimensionsDoNotLeakAcrossRows()
  {
    final RowKey streamingKey = RowKey.with(Dimension.DATASOURCE, "d1")
                                      .with(Dimension.TASK_TYPE, "index_kafka")
                                      .with(Dimension.SUPERVISOR_ID, "s1")
                                      .build();
    final CoordinatorRunStats stats = new CoordinatorRunStats();
    stats.add(Stat.RUNNING, streamingKey, 3L);
    stats.add(Stat.RUNNING, TASK_METRIC_KEY2, 1L);
    stats.add(Stat.RUNNING, RowKey.empty(), 1L);

    final StubServiceEmitter emitter = new StubServiceEmitter("service", "host");
    new TaskCountStatsMonitor(() -> stats).doMonitor(emitter);

    Assertions.assertEquals(
        Set.of(
            Map.of("dataSource", "d1", "taskType", "index_kafka", "supervisorId", "s1"),
            Map.of("dataSource", "d1", "taskType", "kill"),
            Map.of()
        ),
        emitter.getMetricEvents("task/running/count")
               .stream()
               .map(ServiceMetricEvent::getUserDims)
               .collect(Collectors.toSet())
    );
  }

  private static class Stat
  {
    static final CoordinatorStat SUCCESS = CoordinatorStat.toDebugAndEmit("success", "task/success/count");
    static final CoordinatorStat FAILED = CoordinatorStat.toDebugAndEmit("failed", "task/failed/count");
    static final CoordinatorStat RUNNING = CoordinatorStat.toDebugAndEmit("running", "task/running/count");
    static final CoordinatorStat PENDING = CoordinatorStat.toDebugAndEmit("pending", "task/pending/count");
    static final CoordinatorStat WAITING = CoordinatorStat.toDebugAndEmit("waiting", "task/waiting/count");
    static final CoordinatorStat INFO_1 = CoordinatorStat.toLogAndEmit("i1", "info/1", CoordinatorStat.Level.INFO);
    static final CoordinatorStat DEBUG_1 = CoordinatorStat.toDebugAndEmit("d1", "debug/1");
  }
}
