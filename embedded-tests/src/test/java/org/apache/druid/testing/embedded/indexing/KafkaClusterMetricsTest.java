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

package org.apache.druid.testing.embedded.indexing;

import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.emitter.kafka.KafkaEmitter;
import org.apache.druid.emitter.kafka.KafkaEmitterModule;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.compact.CompactionSupervisorSpec;
import org.apache.druid.indexing.kafka.KafkaIndexTaskModule;
import org.apache.druid.indexing.kafka.simulate.KafkaResource;
import org.apache.druid.indexing.kafka.supervisor.KafkaSupervisorSpec;
import org.apache.druid.indexing.kafka.supervisor.KafkaSupervisorSpecBuilder;
import org.apache.druid.indexing.overlord.Segments;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.metadata.UnusedSegmentKillerConfig;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.rpc.UpdateResponse;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.compaction.CompactionCandidateSearchPolicy;
import org.apache.druid.server.compaction.MostFragmentedIntervalFirstPolicy;
import org.apache.druid.server.compaction.NewestSegmentFirstPolicy;
import org.apache.druid.server.coordinator.ClusterCompactionConfig;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.InlineSchemaDataSourceCompactionConfig;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedDruidServer;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.emitter.LatchableEmitterModule;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Embedded test to emit cluster metrics using a {@link KafkaEmitter} and then
 * ingest them back into the cluster with a {@code KafkaSupervisor}.
 */
@SuppressWarnings("resource")
public class KafkaClusterMetricsTest extends EmbeddedClusterTestBase
{
  private static final String TOPIC = EmbeddedClusterApis.createTestDatasourceName();

  private final EmbeddedBroker broker = new EmbeddedBroker();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedHistorical historical = new EmbeddedHistorical();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private KafkaResource kafkaServer;

  @Override
  public EmbeddedDruidCluster createCluster()
  {
    final EmbeddedDruidCluster cluster = EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper();

    kafkaServer = new KafkaResource()
    {
      @Override
      public void start()
      {
        super.start();
        createTopicWithPartitions(TOPIC, 10);
        cluster.addCommonProperty("druid.emitter.kafka.bootstrap.servers", kafkaServer.getBootstrapServerUrl());
        cluster.addCommonProperty("druid.emitter.kafka.metric.topic", TOPIC);
        cluster.addCommonProperty("druid.emitter.kafka.alert.topic", TOPIC);
      }

      @Override
      public void stop()
      {
        deleteTopic(TOPIC);
        super.stop();
      }
    };

    final Period killBufferPeriod = Period.millis(100).minus(UnusedSegmentKillerConfig.GRACE_PERIOD);

    indexer.setServerMemory(1_000_000_000L)
           .addProperty("druid.segment.handoff.pollDuration", "PT0.1s")
           .addProperty("druid.worker.capacity", "10");
    overlord.addProperty("druid.indexer.task.default.context", "{\"useConcurrentLocks\": true}")
            .addProperty("druid.manager.segments.useIncrementalCache", "ifSynced")
            .addProperty("druid.manager.segments.pollDuration", "PT0.1s")
            .addProperty("druid.manager.segments.killUnused.enabled", "true")
            .addProperty("druid.manager.segments.killUnused.bufferPeriod", killBufferPeriod.toString())
            .addProperty("druid.manager.segments.killUnused.dutyPeriod", "PT1s");
    coordinator.addProperty("druid.manager.segments.useIncrementalCache", "ifSynced");
    cluster.addExtension(KafkaIndexTaskModule.class)
           .addExtension(KafkaEmitterModule.class)
           .addExtension(LatchableEmitterModule.class)
           .useDefaultTimeoutForLatchableEmitter(60)
           .addCommonProperty("druid.emitter", "composing")
           .addCommonProperty("druid.emitter.composing.emitters", "[\"latching\",\"kafka\"]")
           .addCommonProperty("druid.monitoring.emissionPeriod", "PT0.1s")
           .addCommonProperty(
               "druid.monitoring.monitors",
               "[\"org.apache.druid.java.util.metrics.JvmMonitor\","
               + "\"org.apache.druid.server.metrics.TaskCountStatsMonitor\"]"
           )
           .addResource(kafkaServer)
           .addServer(coordinator)
           .addServer(overlord)
           .addServer(indexer)
           .addServer(broker)
           .addServer(historical)
           .addServer(new EmbeddedRouter());

    return cluster;
  }

  public static Stream<Arguments> getCompactionSupervisorTestParams()
  {
    return Stream.of(
        Arguments.of(
            CompactionEngine.NATIVE,
            new NewestSegmentFirstPolicy(null)
        ),
        Arguments.of(
            CompactionEngine.MSQ,
            new MostFragmentedIntervalFirstPolicy(1, HumanReadableBytes.valueOf(1), null, null, 80, null)
        )
    );
  }

  @Test
  @Timeout(120)
  public void test_ingest10kRows_ofSelfClusterMetrics_andVerifyValues()
  {
    final int maxRowsPerSegment = 1000;
    final int expectedSegmentsHandedOff = 10;

    final int taskCount = 5;

    // Submit and start a supervisor
    final String supervisorId = dataSource + "_supe";
    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisor(
        supervisorId,
        taskCount,
        maxRowsPerSegment
    );

    Assertions.assertEquals(
        supervisorId,
        cluster.callApi().postSupervisor(kafkaSupervisorSpec)
    );

    // Wait for segments to be handed off
    indexer.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("ingest/handoff/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisorId),
        agg -> agg.hasSumAtLeast(expectedSegmentsHandedOff)
    );

    // Verify number of segments and total number of rows in the datasource
    final int numSegments = Integer.parseInt(
        cluster.runSql("SELECT COUNT(*) FROM sys.segments WHERE datasource = '%s'", dataSource)
    );
    Assertions.assertTrue(numSegments >= expectedSegmentsHandedOff);

    final int numRows = Integer.parseInt(
        cluster.runSql("SELECT COUNT(*) FROM %s", dataSource)
    );
    Assertions.assertTrue(numRows >= expectedSegmentsHandedOff * maxRowsPerSegment);

    verifyIngestedMetricCountMatchesEmittedCount("jvm/pool/committed", coordinator);
    verifyIngestedMetricCountMatchesEmittedCount("coordinator/time", coordinator);

    // Suspend the supervisor
    cluster.callApi().postSupervisor(kafkaSupervisorSpec.createSuspendedSpec());
  }

  @MethodSource("getCompactionSupervisorTestParams")
  @ParameterizedTest(name = "engine={0}, policy={1}")
  @Timeout(120)
  public void test_ingestClusterMetrics_withConcurrentCompactionSupervisor_andKillUnusedSegments(
      CompactionEngine engine,
      CompactionCandidateSearchPolicy policy
  )
  {
    final int maxRowsPerSegment = 500;
    final int compactedMaxRowsPerSegment = 5000;

    final int taskCount = 2;

    // Submit and start a supervisor
    final String supervisorId = dataSource + "_supe";
    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisor(
        supervisorId,
        taskCount,
        maxRowsPerSegment
    );
    cluster.callApi().postSupervisor(kafkaSupervisorSpec);

    // Wait for a task to succeed
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("task/success/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisorId),
        agg -> agg.hasSumAtLeast(1)
    );
    // Wait for some segments to be published
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("segment/txn/success")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
    );

    // Enable compaction supervisors on the Overlord
    final ClusterCompactionConfig originalCompactionConfig = cluster.callApi().onLeaderOverlord(
        OverlordClient::getClusterCompactionConfig
    );

    final ClusterCompactionConfig updatedCompactionConfig
        = new ClusterCompactionConfig(1.0, 10, policy, true, engine, null);
    final UpdateResponse updateResponse = cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(updatedCompactionConfig)
    );
    Assertions.assertTrue(updateResponse.isSuccess());

    // Submit a compaction supervisor for this datasource
    final CompactionSupervisorSpec compactionSupervisorSpec = new CompactionSupervisorSpec(
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withMaxRowsPerSegment(compactedMaxRowsPerSegment)
            .withTaskContext(Map.of("useConcurrentLocks", true))
            .build(),
        false,
        null
    );
    cluster.callApi().postSupervisor(compactionSupervisorSpec);

    // Wait until some compaction tasks have finished
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("task/run/time")
                      .hasDimension(DruidMetrics.TASK_TYPE, "compact")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasDimension(DruidMetrics.TASK_STATUS, "SUCCESS"),
        agg -> agg.hasCountAtLeast(10)
    );

    // Verify that some segments have been upgraded due to Concurrent Append and Replace
    final Set<String> allUsedSegmentsIds = overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED)
        .stream()
        .map(s -> s.getId().toString())
        .collect(Collectors.toSet());
    final Map<String, String> upgradedFromSegmentIds = overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveUpgradedFromSegmentIds(dataSource, allUsedSegmentsIds);
    Assertions.assertFalse(upgradedFromSegmentIds.isEmpty());

    // Update Coordinator dynamic config to mark segments as unused as soon as they become overshadowed
    final CoordinatorDynamicConfig originalCoordinatorDynamicConfig = cluster.callApi().onLeaderCoordinator(
        CoordinatorClient::getCoordinatorDynamicConfig
    );
    final CoordinatorDynamicConfig updatedCoordinatorDynamicConfig
        = CoordinatorDynamicConfig.builder()
                                  .withMarkSegmentAsUnusedDelayMillis(10L)
                                  .build(originalCoordinatorDynamicConfig);
    cluster.callApi().onLeaderCoordinator(
        c -> c.updateCoordinatorDynamicConfig(updatedCoordinatorDynamicConfig)
    );

    // Wait for some segments to become unused and be eligible for kill
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/kill/unusedIntervals/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(1)
    );

    // Verify that some unused segments have been killed from metadata store
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/killed/metadataStore/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(1)
    );

    // Stop compaction to prevent it from continuously compacting upgraded segments.
    cluster.callApi().postSupervisor(compactionSupervisorSpec.createSuspendedSpec());

    // Verify that some segments were not deleted from deep store due to being upgraded
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/kill/deepStorageSkipped/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(1)
    );

    // Revert the cluster compaction config and coordinator dynamic config
    cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(originalCompactionConfig)
    );
    cluster.callApi().onLeaderCoordinator(
        c -> c.updateCoordinatorDynamicConfig(originalCoordinatorDynamicConfig)
    );

    // Suspend the Kafka supervisor
    cluster.callApi().postSupervisor(kafkaSupervisorSpec.createSuspendedSpec());
  }

  @Test
  @Timeout(120)
  public void test_ingestClusterMetrics_compactionSkipsLockedIntervals()
  {
    final int maxRowsPerSegment = 500;
    final int compactedMaxRowsPerSegment = 5000;

    final int taskCount = 2;

    // Submit and start a supervisor
    final String supervisorId = dataSource + "_supe";
    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisor(
        supervisorId,
        taskCount,
        maxRowsPerSegment
    );
    cluster.callApi().postSupervisor(kafkaSupervisorSpec);

    // Wait for some segments to be published
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("segment/txn/success")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
    );

    // Enable compaction supervisors on the Overlord
    final ClusterCompactionConfig originalCompactionConfig = cluster.callApi().onLeaderOverlord(
        OverlordClient::getClusterCompactionConfig
    );

    final ClusterCompactionConfig updatedCompactionConfig
        = new ClusterCompactionConfig(1.0, 10, null, true, null, null);
    final UpdateResponse updateResponse = cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(updatedCompactionConfig)
    );
    Assertions.assertTrue(updateResponse.isSuccess());

    // Submit a compaction supervisor for this datasource
    final CompactionSupervisorSpec compactionSupervisorSpec = new CompactionSupervisorSpec(
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withMaxRowsPerSegment(compactedMaxRowsPerSegment)
            .withTaskContext(Map.of("useConcurrentLocks", false))
            .build(),
        false,
        null
    );
    cluster.callApi().postSupervisor(compactionSupervisorSpec);

    // Wait until some skipped metrics have been emitted
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("interval/skipCompact/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(1)
    );

    // Revert the cluster compaction config
    cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(originalCompactionConfig)
    );

    // Suspend the supervisors
    cluster.callApi().postSupervisor(compactionSupervisorSpec.createSuspendedSpec());
    cluster.callApi().postSupervisor(kafkaSupervisorSpec.createSuspendedSpec());
  }

  @Test
  @Timeout(120)
  public void test_rowCountNeverDecreases_whileIngestingWithConcurrentMinorCompaction()
  {
    // Disable rollup so that compaction does not change the number of rows
    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisorBuilder(dataSource + "_supe", 2, 500)
        .withDataSchema(
            schema -> schema.withGranularity(
                new UniformGranularitySpec(Granularities.HOUR, Granularities.NONE, false, null)
            )
        )
        .build(dataSource, TOPIC);
    cluster.callApi().postSupervisor(kafkaSupervisorSpec);

    // Enable minor compaction of this datasource with concurrent locks
    final ClusterCompactionConfig originalCompactionConfig = cluster.callApi().onLeaderOverlord(
        OverlordClient::getClusterCompactionConfig
    );
    cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(
            new ClusterCompactionConfig(
                1.0,
                10,
                new MostFragmentedIntervalFirstPolicy(1, HumanReadableBytes.valueOf(1), null, null, 80, null),
                true,
                CompactionEngine.MSQ,
                null
            )
        )
    );
    final CompactionSupervisorSpec compactionSupervisorSpec = new CompactionSupervisorSpec(
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withMaxRowsPerSegment(5000)
            .withTaskContext(Map.of("useConcurrentLocks", true))
            .build(),
        false,
        null
    );
    cluster.callApi().postSupervisor(compactionSupervisorSpec);

    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("task/run/time")
                      .hasDimension(DruidMetrics.TASK_TYPE, "compact")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasDimension(DruidMetrics.TASK_STATUS, "SUCCESS")
    );

    // Verify that the row count does not decrease after a Kafka task hands off its segments
    long previousRowCount = 0;
    for (int numFinishedTasks = 1; numFinishedTasks <= 20; numFinishedTasks++) {
      final int expectedNumFinishedTasks = numFinishedTasks;
      overlord.latchableEmitter().waitForEventAggregate(
          event -> event.hasMetricName("task/run/time")
                        .hasDimension(DruidMetrics.TASK_TYPE, "index_kafka")
                        .hasDimension(DruidMetrics.DATASOURCE, dataSource),
          agg -> agg.hasCountAtLeast(expectedNumFinishedTasks)
      );

      final long rowCount = Long.parseLong(cluster.runSql("SELECT COUNT(*) FROM %s", dataSource));
      Assertions.assertTrue(
          rowCount >= previousRowCount,
          StringUtils.format("Row count decreased from [%d] to [%d]", previousRowCount, rowCount)
      );
      previousRowCount = rowCount;
    }

    cluster.callApi().onLeaderOverlord(o -> o.updateClusterCompactionConfig(originalCompactionConfig));
    cluster.callApi().postSupervisor(compactionSupervisorSpec.createSuspendedSpec());
    cluster.callApi().postSupervisor(kafkaSupervisorSpec.createSuspendedSpec());
  }

  /**
   * SELECTs the total count of the given metric in the {@link #dataSource} and
   * verifies it against the metrics actually emitted by the server.
   */
  private void verifyIngestedMetricCountMatchesEmittedCount(String metricName, EmbeddedDruidServer<?> server)
  {
    // Get the value of the metric from the datasource
    final DruidNode selfNode = server.bindings().selfNode();
    final int expectedValueForSegmentsAssigned = (int) Double.parseDouble(
        cluster.runSql(
            "SELECT COUNT(*) FROM %s WHERE metric = '%s' AND host = '%s' AND service = '%s'",
            dataSource, metricName, selfNode.getHostAndPort(), selfNode.getServiceName()
        )
    );
    Assertions.assertTrue(expectedValueForSegmentsAssigned > 0);

    // Verify the number of metrics actually emitted from this server
    server.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName(metricName),
        agg -> agg.hasCountAtLeast(expectedValueForSegmentsAssigned)
    );
  }

  private KafkaSupervisorSpec createKafkaSupervisor(
      String supervisorId,
      int taskCount,
      int maxRowsPerSegment
  )
  {
    return createKafkaSupervisorBuilder(supervisorId, taskCount, maxRowsPerSegment).build(dataSource, TOPIC);
  }

  private KafkaSupervisorSpecBuilder createKafkaSupervisorBuilder(
      String supervisorId,
      int taskCount,
      int maxRowsPerSegment
  )
  {
    return MoreResources.Supervisor.KAFKA_JSON
        .get()
        .withDataSchema(schema -> schema.withTimestamp(new TimestampSpec("timestamp", "iso", null)))
        .withTuningConfig(tuningConfig -> tuningConfig.withMaxRowsPerSegment(maxRowsPerSegment))
        .withIoConfig(
            ioConfig -> ioConfig
                .withConsumerProperties(kafkaServer.consumerProperties())
                .withTaskCount(taskCount)
        )
        .withContext(Map.of("useConcurrentLocks", true))
        .withId(supervisorId);
  }
}
