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

import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.indexing.kafka.simulate.KafkaResource;
import org.apache.druid.indexing.kafka.supervisor.KafkaSupervisorSpec;
import org.apache.druid.indexing.overlord.Segments;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.StreamIngestResource;
import org.apache.druid.timeline.DataSegment;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Verifies that rows of a realtime segment remain visible to queries when the
 * segment is handed off while a concurrent compaction has published a newer
 * version of the interval that is only partially loaded on the Historicals.
 * <p>
 * The realtime segment is overshadowed in the metadata store and is never
 * loaded on a Historical. Its handoff must therefore not be considered
 * complete until the newer version is fully loaded and queried by the Broker.
 * Previously, the Coordinator considered handoff complete as soon as a
 * Historical served a segment of the newer version with the same partition
 * number, and the realtime rows were missing from queries until the newer
 * version was fully loaded.
 */
public class KafkaHandoffWithConcurrentCompactionTest extends StreamIndexTestBase
{
  private static final Interval DAY = Intervals.of("2025-01-01/P1D");
  private static final int NUM_BATCH_ROWS = 10;
  private static final int NUM_KAFKA_ROWS = 10;

  private final KafkaResource kafkaServer = new KafkaResource();

  @Override
  protected StreamIngestResource<?> getStreamIngestResource()
  {
    return kafkaServer;
  }

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    // Run the Coordinator less often so that the window in which the newer
    // version is partially loaded lasts several seconds
    coordinator.addProperty("druid.coordinator.period", "PT1S");
    overlord.addProperty("druid.indexer.task.default.context", "{\"useConcurrentLocks\": true}");

    return super.createCluster()
                .addCommonProperty("druid.monitoring.emissionPeriod", "PT0.1s");
  }

  @Test
  public void test_realtimeRowsRemainVisible_afterHandoff_whileCompactedVersionIsBeingLoaded()
  {
    // Append one row per segment, at partitions [0, 9] of version v0
    ingestBatchRowsWithOneRowPerSegment();
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    final Set<DataSegment> batchSegments = getAllUsedSegments();
    Assertions.assertEquals(NUM_BATCH_ROWS, batchSegments.size());

    // Pause the Coordinator so that no new segment is loaded on the Historical
    updateCoordinatorConfig(true);

    // Ingest rows from Kafka into a single realtime segment of the same interval
    final String topic = IdUtils.getRandomId();
    kafkaServer.createTopicWithPartitions(topic, 1);
    final KafkaSupervisorSpec supervisor = createSupervisor(topic);
    cluster.callApi().postSupervisor(supervisor);
    publishKafkaRows(topic);

    indexer.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("ingest/events/processed")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(NUM_KAFKA_ROWS)
    );
    verifyTotalRowCount(NUM_BATCH_ROWS + NUM_KAFKA_ROWS);

    // Suspend the supervisor so that the task publishes its segment and then
    // waits for handoff, which cannot complete while the Coordinator is paused
    cluster.callApi().postSupervisor(supervisor.createSuspendedSpec());
    indexer.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("ingest/rows/published")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasDimension(DruidMetrics.TASK_TYPE, "index_kafka"),
        agg -> agg.hasSumAtLeast(NUM_KAFKA_ROWS)
    );

    final List<DataSegment> realtimeSegments = new ArrayList<>(getAllUsedSegments());
    realtimeSegments.removeAll(batchSegments);
    Assertions.assertEquals(1, realtimeSegments.size());

    final DataSegment realtimeSegment = realtimeSegments.get(0);
    final String batchVersion = batchSegments.iterator().next().getVersion();
    Assertions.assertEquals(batchVersion, realtimeSegment.getVersion());
    Assertions.assertEquals(NUM_BATCH_ROWS, realtimeSegment.getShardSpec().getPartitionNum());

    // Rows are still served by the Historical (batch) and by the task (realtime)
    verifyTotalRowCount(NUM_BATCH_ROWS + NUM_KAFKA_ROWS);

    // Compact the interval into version v1 with one row per segment so that
    // v1 has a partition with the same number as the realtime segment
    final String compactTaskId = EmbeddedClusterApis.newTaskId(dataSource);
    cluster.callApi().runTask(
        TaskBuilder.ofTypeCompact()
                   .dataSource(dataSource)
                   .interval(DAY)
                   .dynamicPartitionWithMaxRows(1)
                   .withId(compactTaskId),
        overlord
    );

    final Set<DataSegment> compactedSegments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord);
    Assertions.assertEquals(NUM_BATCH_ROWS + NUM_KAFKA_ROWS, compactedSegments.size());
    final String compactedVersion = compactedSegments.iterator().next().getVersion();
    Assertions.assertTrue(compactedVersion.compareTo(batchVersion) > 0);

    // v1 is not loaded yet, so the Broker still queries v0
    verifyTotalRowCount(NUM_BATCH_ROWS + NUM_KAFKA_ROWS);

    // Resume the Coordinator but load at most one segment per run, so that
    // v1 is loaded one partition at a time, highest partition number first
    updateCoordinatorConfig(false);

    // Wait for the Kafka task to finish, i.e. for its segment to be considered
    // handed off, which should happen only after v1 is fully loaded
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("task/run/time")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasDimension(DruidMetrics.TASK_TYPE, "index_kafka")
    );

    final String rowCountAfterHandoff = cluster.runSql("SELECT COUNT(*) FROM %s", dataSource);
    final String numLoadedCompactedSegments = cluster.runSql(
        "SELECT COUNT(*) FROM sys.segments"
        + " WHERE datasource = '%s' AND version = '%s' AND is_available = 1",
        dataSource,
        compactedVersion
    );

    // Restore the default Coordinator dynamic config
    cluster.callApi().onLeaderCoordinator(
        c -> c.updateCoordinatorDynamicConfig(CoordinatorDynamicConfig.builder().build())
    );
    kafkaServer.deleteTopic(topic);

    Assertions.assertEquals(
        String.valueOf(NUM_BATCH_ROWS + NUM_KAFKA_ROWS),
        rowCountAfterHandoff,
        StringUtils.format(
            "Rows of realtime segment[%s] are not visible after handoff while [%s] of [%d] segments"
            + " of compacted version[%s] are loaded",
            realtimeSegment.getId(),
            numLoadedCompactedSegments,
            compactedSegments.size(),
            compactedVersion
        )
    );
  }

  /**
   * Updates the Coordinator dynamic config to load at most one segment per run,
   * and optionally pauses coordination so that no segment is loaded at all.
   */
  private void updateCoordinatorConfig(boolean pauseCoordination)
  {
    cluster.callApi().onLeaderCoordinator(
        c -> c.updateCoordinatorDynamicConfig(
            CoordinatorDynamicConfig.builder()
                                    .withPauseCoordination(pauseCoordination)
                                    .withSmartSegmentLoading(false)
                                    .withMaxSegmentsInNodeLoadingQueue(1)
                                    .build()
        )
    );
  }

  private void ingestBatchRowsWithOneRowPerSegment()
  {
    final String data = IntStream
        .range(0, NUM_BATCH_ROWS)
        .mapToObj(i -> StringUtils.format("2025-01-01T00:00:%02d.000Z,batch,%d", i, i))
        .collect(Collectors.joining("\n"));

    cluster.callApi().runTask(
        TaskBuilder.ofTypeIndex()
                   .dataSource(dataSource)
                   .csvInputFormatWithColumns("timestamp", "item", "value")
                   .isoTimestampColumn("timestamp")
                   .inlineInputSourceWithData(data)
                   .segmentGranularity("DAY")
                   .dimensions("item")
                   .appendToExisting(true)
                   .dynamicPartitionWithMaxRows(1)
                   .withId(EmbeddedClusterApis.newTaskId(dataSource)),
        overlord
    );
  }

  private KafkaSupervisorSpec createSupervisor(String topic)
  {
    return createKafkaSupervisor(kafkaServer)
        .withDataSchema(
            schema -> schema
                .withDimensions(DimensionsSpec.getDefaultSchemas(List.of("item")))
                .withGranularity(new UniformGranularitySpec(Granularities.DAY, null, null))
        )
        .withTuningConfig(
            tuningConfig -> tuningConfig
                .withMaxRowsPerSegment(1_000_000)
                .withHandoffConditionTimeout(Period.minutes(10).toStandardDuration().getMillis())
        )
        .withIoConfig(
            ioConfig -> ioConfig
                .withTaskCount(1)
                .withTaskDuration(Period.hours(1))
                .withCompletionTimeout(Period.minutes(10))
        )
        .withId(topic)
        .build(dataSource, topic);
  }

  private void publishKafkaRows(String topic)
  {
    final List<byte[]> records = new ArrayList<>();
    for (int i = 0; i < NUM_KAFKA_ROWS; i++) {
      records.add(
          StringUtils.toUtf8(
              StringUtils.format(
                  "{\"timestamp\": \"2025-01-01T00:01:%02d.000Z\", \"item\": \"kafka\", \"value\": %d}",
                  i,
                  i
              )
          )
      );
    }
    kafkaServer.publishRecordsToTopic(topic, records);
  }

  private void verifyTotalRowCount(int expectedRowCount)
  {
    Assertions.assertEquals(
        String.valueOf(expectedRowCount),
        cluster.runSql("SELECT COUNT(*) FROM %s", dataSource)
    );
  }

  private Set<DataSegment> getAllUsedSegments()
  {
    return overlord.bindings()
                   .segmentsMetadataStorage()
                   .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED);
  }
}
