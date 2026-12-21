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

package org.apache.druid.testing.embedded.indexing.autoscaler;

import com.fasterxml.jackson.core.type.TypeReference;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.kafka.simulate.KafkaResource;
import org.apache.druid.indexing.kafka.supervisor.KafkaSupervisorSpec;
import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.CostBasedAutoScaler;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.CostBasedAutoScalerConfig;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.StreamIngestResource;
import org.apache.druid.testing.embedded.indexing.StreamIndexTestBase;
import org.hamcrest.Matchers;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.apache.druid.indexing.seekablestream.supervisor.autoscaler.CostBasedAutoScaler.OPTIMAL_TASK_COUNT_METRIC;

/**
 * Integration test for {@link CostBasedAutoScaler}.
 * <p>
 * Tests the autoscaler's ability to compute optimal task counts based on partition count and cost metrics (lag and idle time).
 */
@SuppressWarnings("resource")
public class CostBasedAutoScalerIntegrationTest extends StreamIndexTestBase
{
  private static final int PARTITION_COUNT = 50;

  private String topic;
  private final KafkaResource kafkaServer = new KafkaResource();
  private ExecutorService backgroundPublishExecutor;

  @Override
  protected StreamIngestResource<?> getStreamIngestResource()
  {
    return kafkaServer;
  }

  @Override
  public EmbeddedDruidCluster createCluster()
  {
    // Allow up to ten concurrent ingestion tasks
    indexer.setServerMemory(1_000_000_000L) // 100 MB of configured heap per task slot
           .addProperty("druid.worker.capacity", "10");
    // Emit supervisor lag metrics frequently so that tests can wait on them
    overlord.addProperty("druid.monitoring.emissionPeriod", "PT1s");
    return super
        .createCluster()
        // Emit monitor metrics frequently so that the Kafka consumer reports the
        // poll-idle-ratio within the short lifetime of the tasks in these tests
        .addCommonProperty("druid.monitoring.emissionPeriod", "PT0.1s")
        .useDefaultTimeoutForLatchableEmitter(600);
  }

  @BeforeEach
  public void createTopic()
  {
    topic = dataSource;
    kafkaServer.createTopicWithPartitions(topic, PARTITION_COUNT);
  }

  @AfterEach
  public void shutdownBackgroundPublishExecutor()
  {
    if (backgroundPublishExecutor != null) {
      backgroundPublishExecutor.shutdownNow();
    }
  }

  @Test
  @Timeout(45)
  public void test_autoScaler_computesOptimalTaskCountAndProduceScaleDown()
  {
    final int initialTaskCount = 10;

    final CostBasedAutoScalerConfig autoScalerConfig = CostBasedAutoScalerConfig
        .builder()
        .enableTaskAutoScaler(true)
        .taskCountMin(1)
        .taskCountMax(100)
        .taskCountStart(initialTaskCount)
        .scaleActionPeriodMillis(1900)
        // Weight configuration: strongly favor lag reduction over idle time
        .lagWeight(0.9)
        .idleWeight(0.1)
        .scaleDownDuringTaskRolloverOnly(false)
        .minScaleDownDelay(Duration.ZERO)
        .build();

    final KafkaSupervisorSpec spec = createKafkaSupervisorWithAutoScaler(autoScalerConfig, initialTaskCount);

    // Submit the supervisor
    Assertions.assertEquals(spec.getId(), cluster.callApi().postSupervisor(spec));

    // Wait for the supervisor to be healthy and running
    overlord.latchableEmitter()
            .waitForEvent(event -> event.hasMetricName("task/run/time")
                                        .hasDimension(DruidMetrics.DATASOURCE, dataSource));

    // Wait for autoscaler to emit optimalTaskCount metric indicating scale-down
    // We expect the optimal task count less than 6
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(OPTIMAL_TASK_COUNT_METRIC)
                      .hasValueMatching(Matchers.lessThanOrEqualTo(6L))
    );

    // Suspend the supervisor
    cluster.callApi().postSupervisor(spec.createSuspendedSpec());
  }

  @Test
  public void test_autoScaler_computesOptimalTaskCountAndProducesScaleUp()
  {
    // Start with a low task count (1 task for 50 partitions) and produce a large amount of data
    // to create lag pressure and low idle ratio, which should trigger a scale-up decision.
    // With the ideal idle range [0.2, 0.6], a single overloaded task will have idle < 0.2,
    // triggering the cost function to recommend more tasks.
    final int lowInitialTaskCount = 1;

    // Produce additional records to create a backlog / lag
    // This ensures tasks are busy processing (low idle ratio)
    backgroundPublishExecutor = Executors.newSingleThreadExecutor();
    backgroundPublishExecutor.submit(() -> {
      for (int i = 0; i < 500; ++i) {
        publish1kRecords(topic, true);
      }
    });

    // These values were carefully handpicked to allow that test to pass stably.
    final CostBasedAutoScalerConfig autoScalerConfig = CostBasedAutoScalerConfig
        .builder()
        .enableTaskAutoScaler(true)
        .taskCountMin(1)
        .taskCountMax(50)
        .taskCountStart(lowInitialTaskCount)
        .scaleActionPeriodMillis(500)
        .lagWeight(0.8)
        .idleWeight(0.2)
        .build();

    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisorWithAutoScaler(
        autoScalerConfig,
        lowInitialTaskCount
    );

    // Submit the supervisor
    Assertions.assertEquals(kafkaSupervisorSpec.getId(), cluster.callApi().postSupervisor(kafkaSupervisorSpec));

    // Wait for the supervisor to be healthy and running
    overlord.latchableEmitter()
            .waitForEvent(event -> event.hasMetricName("task/run/time")
                                        .hasDimension(DruidMetrics.DATASOURCE, dataSource));

    // With 50 partitions and high lag creating a low idle ratio (< 0.2),
    // the cost function must recommend scaling up to at least 2 tasks.
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(OPTIMAL_TASK_COUNT_METRIC)
                      .hasValueMatching(Matchers.greaterThan(1L))
    );

    // Suspend the supervisor
    cluster.callApi().postSupervisor(kafkaSupervisorSpec.createSuspendedSpec());
  }

  @Test
  public void test_autoScaler_computesOptimalTaskCountAndProducesScaleUp_withUtilizationRatio()
  {

    final int lowInitialTaskCount = 1;
    // This ensures tasks are busy processing (low idle ratio)
    backgroundPublishExecutor = Executors.newSingleThreadExecutor();
    backgroundPublishExecutor.submit(() -> {
      for (int i = 0; i < 500; ++i) {
        publish1kRecords(topic, true);
      }
    });

    final CostBasedAutoScalerConfig autoScalerConfig = CostBasedAutoScalerConfig
        .builder()
        .enableTaskAutoScaler(true)
        .taskCountMin(1)
        .taskCountMax(50)
        .taskCountStart(lowInitialTaskCount)
        .scaleActionPeriodMillis(500)
        .lagWeight(0.8)
        .idleWeight(0.2)
        .usePollIdleRatio(false)
        .build();

    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisorWithAutoScaler(
        autoScalerConfig,
        lowInitialTaskCount
    );

    Assertions.assertEquals(kafkaSupervisorSpec.getId(), cluster.callApi().postSupervisor(kafkaSupervisorSpec));

    // Wait for the supervisor is running
    overlord.latchableEmitter()
            .waitForEvent(event -> event.hasMetricName("task/run/time")
                                        .hasDimension(DruidMetrics.DATASOURCE, dataSource));

    // With 50 partitions and high lag saturating the single task's processing rate,
    // the utilization ratio must drive the cost function to recommend scaling up.
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(OPTIMAL_TASK_COUNT_METRIC)
                      .hasValueMatching(Matchers.greaterThan(1L))
    );

    // Suspend the supervisor
    cluster.callApi().postSupervisor(kafkaSupervisorSpec.createSuspendedSpec());
  }

  @Test
  public void test_autoScaler_scalesUpAndDown_withSlowPublish()
  {
    final String topic = EmbeddedClusterApis.createTestDatasourceName();
    kafkaServer.createTopicWithPartitions(topic, 4);

    // A small value of maxRowsPerSegment ensures that there are a large number
    // of segments to publish, thus slowing down publish actions
    final int maxRowsPerSegment = 100;

    final CostBasedAutoScalerConfig autoScalerConfig = CostBasedAutoScalerConfig
        .builder()
        .enableTaskAutoScaler(true)
        .taskCountMin(1)
        .taskCountMax(4)
        .lagWeight(0.5)
        .idleWeight(0.5)
        .usePollIdleRatio(false)
        .scaleActionPeriodMillis(10L)
        .minScaleDownDelay(Duration.standardSeconds(1))
        .build();

    // Keep task duration short so all generated segments can be published promptly while the auto-scaler observes them.
    final SupervisorSpec supervisor = createKafkaSupervisor(kafkaServer)
        .withTuningConfig(
            // Refresh lag as often as allowed so that the auto-scaler does not act on stale lag for long
            t -> t.withMaxRowsPerSegment(maxRowsPerSegment)
                  .withOffsetFetchPeriod(Period.seconds(5))
        )
        .withIoConfig(
            ioConfig -> ioConfig
                .withTaskCount(1)
                .withTaskDuration(Period.seconds(1))
                .withSupervisorRunPeriod(Period.millis(10))
                .withAutoScalerConfig(autoScalerConfig)
        )
        .build(dataSource, topic);
    cluster.callApi().postSupervisor(supervisor);

    // Ingest a large number of records to trigger a scale-up
    // 10k records = 100 segments to publish * 100 rows per segment
    int totalRecords = 0;
    for (int i = 0; i < 10; ++i) {
      totalRecords += publish1kRecords(topic, false);
    }

    // Wait for tasks to scale up
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("task/autoScaler/updatedCount")
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisor.getId())
                      .hasValueMatching(Matchers.greaterThan(1L))
    );
    Assertions.assertTrue(getCurrentTaskCount(supervisor.getId()) > 1);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    // Do not publish any more records so that the idleness causes scale-down.
    // The auto-scaler may have already scaled down and back up while the records were being ingested,
    // so wait until it sees both zero lag and idle tasks, after which the only stable task count is 1.
    overlord.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("ingest/kafka/lag")
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisor.getId())
                      .hasValueMatching(Matchers.equalTo(0L))
    );
    overlord.latchableEmitter().waitForNextEvent(
        event -> event instanceof ServiceMetricEvent metricEvent
                 && CostBasedAutoScaler.AVG_PROCESSING_RATE_METRIC.equals(metricEvent.getMetric())
                 && supervisor.getId().equals(metricEvent.getUserDims().get(DruidMetrics.SUPERVISOR_ID))
                 && metricEvent.getValue().doubleValue() == 0,
        600_000L
    );

    // Wait for the final scale-down, if it has not happened yet. Flush the emitter first
    // so that scale-down events emitted while the records were being ingested are not matched.
    overlord.latchableEmitter().flush();
    if (getCurrentTaskCount(supervisor.getId()) != 1) {
      overlord.latchableEmitter().waitForEvent(
          event -> event.hasMetricName("task/autoScaler/updatedCount")
                        .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisor.getId())
                        .hasValueMatching(Matchers.equalTo(1L))
      );
    }
    Assertions.assertEquals(1, getCurrentTaskCount(supervisor.getId()));

    // Suspend using the API rather than by re-posting the original spec, so that the
    // supervisor is suspended with the task count that it is currently running with
    suspendSupervisor(supervisor.getId());
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    Assertions.assertEquals("10000", cluster.runSql("SELECT COUNT(*) FROM %s", dataSource));

    final List<TaskStatusPlus> tasks = cluster.callApi().getTasks(dataSource, "complete");
    Assertions.assertFalse(tasks.isEmpty());

    // Ensure that there are no task failures due to auto-scaling
    final String expectedErrorOnShutdown = "Killing task for graceful shutdown";
    final Map<String, String> taskIdToError = new HashMap<>();
    for (TaskStatusPlus task : tasks) {
      if (task.getStatusCode() == TaskState.FAILED && !expectedErrorOnShutdown.equals(task.getErrorMsg())) {
        taskIdToError.put(task.getId(), task.getErrorMsg());
      }
    }
    Assertions.assertTrue(
        taskIdToError.isEmpty(),
        StringUtils.format(
            "[%d / %d] tasks have failed with errors: %s",
            taskIdToError.size(), tasks.size(), taskIdToError
        )
    );
  }

  @Test
  void test_scaleDownDuringTaskRollover()
  {
    final int initialTaskCount = 10;

    final CostBasedAutoScalerConfig autoScalerConfig = CostBasedAutoScalerConfig
        .builder()
        .enableTaskAutoScaler(true)
        .taskCountMin(1)
        .taskCountMax(10)
        .scaleActionPeriodMillis(100)
        // High idle weight ensures scale-down when tasks are mostly idle (little data to process)
        .lagWeight(0.1)
        .idleWeight(0.9)
        .scaleDownDuringTaskRolloverOnly(true)
        // Do not slow scale-downs
        .minScaleDownDelay(Duration.ZERO)
        .build();

    final KafkaSupervisorSpec spec = createKafkaSupervisorWithAutoScaler(autoScalerConfig, initialTaskCount);

    // Submit the supervisor
    Assertions.assertEquals(spec.getId(), cluster.callApi().postSupervisor(spec));

    // Wait for at least one task running for the datasource managed by the supervisor.
    overlord.latchableEmitter().waitForEvent(e -> e.hasMetricName("task/run/time")
                                                   .hasDimension(DruidMetrics.DATASOURCE, dataSource));

    // Wait for autoscaler to emit metric indicating scale-down, it should be just less than the current task count.
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("task/autoScaler/updatedCount")
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, spec.getId())
                      .hasValueMatching(Matchers.lessThan((long) initialTaskCount))
    );

    // After rollover, verify that the running task count has decreased
    // The autoscaler should have recommended fewer tasks due to high idle time
    final int postRolloverRunningTasks = getCurrentTaskCount(spec.getId());

    Assertions.assertTrue(
        postRolloverRunningTasks < initialTaskCount,
        StringUtils.format(
            "Expected running task count to decrease after rollover. Initial: %d, After rollover: %d",
            initialTaskCount,
            postRolloverRunningTasks
        )
    );

    // Suspend the supervisor to clean up
    cluster.callApi().postSupervisor(spec.createSuspendedSpec());
  }

  private KafkaSupervisorSpec createKafkaSupervisorWithAutoScaler(
      CostBasedAutoScalerConfig autoScalerConfig,
      int taskCount
  )
  {
    return createKafkaSupervisor(kafkaServer)
        .withIoConfig(
            ioConfig -> ioConfig
                .withTaskCount(taskCount)
                .withTaskDuration(Period.seconds(1))
                .withAutoScalerConfig(autoScalerConfig)
        )
        .build(dataSource, topic);
  }

  private void suspendSupervisor(String supervisorId)
  {
    cluster.callApi().serviceClient().onLeaderOverlord(
        mapper -> new RequestBuilder(
            HttpMethod.POST,
            StringUtils.format("/druid/indexer/v1/supervisor/%s/suspend", supervisorId)
        ),
        new TypeReference<Map<String, Object>>() {}
    );
  }

  private int getCurrentTaskCount(String supervisorId)
  {
    final String getSupervisorPath = StringUtils.format("/druid/indexer/v1/supervisor/%s", supervisorId);
    final KafkaSupervisorSpec supervisorSpec = cluster.callApi().serviceClient().onLeaderOverlord(
        mapper -> new RequestBuilder(HttpMethod.GET, getSupervisorPath),
        new TypeReference<>() {}
    );
    Assertions.assertNotNull(supervisorSpec);
    return supervisorSpec.getSpec().getIOConfig().getTaskCount();
  }
}
