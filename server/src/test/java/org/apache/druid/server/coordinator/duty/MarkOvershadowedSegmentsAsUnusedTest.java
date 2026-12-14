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

package org.apache.druid.server.coordinator.duty;

import com.google.common.collect.Sets;
import org.apache.druid.client.DruidServer;
import org.apache.druid.client.ImmutableDruidServer;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.DruidCluster;
import org.apache.druid.server.coordinator.DruidCoordinatorRuntimeParams;
import org.apache.druid.server.coordinator.ServerHolder;
import org.apache.druid.server.coordinator.balancer.RandomBalancerStrategy;
import org.apache.druid.server.coordinator.loading.SegmentLoadQueueManager;
import org.apache.druid.server.coordinator.loading.TestLoadQueuePeon;
import org.apache.druid.server.coordinator.simulate.TestSegmentsMetadataManager;
import org.apache.druid.server.coordinator.stats.CoordinatorRunStats;
import org.apache.druid.server.coordinator.stats.Dimension;
import org.apache.druid.server.coordinator.stats.RowKey;
import org.apache.druid.server.coordinator.stats.Stats;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentTimeline;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class MarkOvershadowedSegmentsAsUnusedTest
{
  private static final String DS1 = "ds1";
  private static final String DS2 = "ds2";
  private static final int BATCH_SIZE = 5;
  private static final int MAX_PER_RUN = 20;

  private final DateTime start = DateTimes.of("2012-01-01");

  private final DataSegment segmentV0 = DataSegment.builder(SegmentId.of("test", new Interval(start, start.plusHours(1)), "0", 0))
                                                   .size(0)
                                                   .build();
  private final DataSegment segmentV1 = segmentV0.withVersion("1");
  private final DataSegment segmentV2 = segmentV0.withVersion("2");

  private TestSegmentsMetadataManager segmentsMetadataManager;

  @BeforeEach
  public void setup()
  {
    segmentsMetadataManager = new TestSegmentsMetadataManager();
  }

  @ParameterizedTest
  @ValueSource(strings = {"historical", "broker"})
  public void testRun(String serverType)
  {
    segmentsMetadataManager.addSegment(segmentV0);
    segmentsMetadataManager.addSegment(segmentV1);
    segmentsMetadataManager.addSegment(segmentV2);

    final ImmutableDruidServer druidServer =
        new DruidServer("", "", "", 0L, null, ServerType.fromString(serverType), "", 0)
            .addDataSegment(segmentV1)
            .addDataSegment(segmentV2)
            .toImmutableDruidServer();

    DruidCluster druidCluster = DruidCluster
        .builder()
        .add(new ServerHolder(druidServer, new TestLoadQueuePeon()))
        .build();

    DruidCoordinatorRuntimeParams params = DruidCoordinatorRuntimeParams
        .builder()
        .withDataSourcesSnapshot(
            segmentsMetadataManager.getRecentDataSourcesSnapshot()
        )
        .withDruidCluster(druidCluster)
        .withDynamicConfigs(
            CoordinatorDynamicConfig.builder().withMarkSegmentAsUnusedDelayMillis(0).build()
        )
        .withBalancerStrategy(new RandomBalancerStrategy())
        .withSegmentAssignerUsing(new SegmentLoadQueueManager(null, null))
        .build();

    SegmentTimeline timeline = segmentsMetadataManager.getRecentDataSourcesSnapshot()
                                                      .getUsedSegmentsTimelinesPerDataSource()
                                                      .get("test");

    // Verify that the segments V0 and V1 are overshadowed
    Assertions.assertTrue(timeline.isOvershadowed(segmentV0));
    Assertions.assertTrue(timeline.isOvershadowed(segmentV1));

    // Run the duty and verify that the overshadowed segments are marked unused
    params = new MarkOvershadowedSegmentsAsUnused(
        (ds, segmentIds) -> segmentsMetadataManager.markSegmentsAsUnused(segmentIds)
    ).run(params);

    Set<DataSegment> updatedUsedSegments = Sets.newHashSet(
        segmentsMetadataManager.getRecentDataSourcesSnapshot().iterateAllUsedSegmentsInSnapshot()
    );
    Assertions.assertEquals(1, updatedUsedSegments.size());
    Assertions.assertTrue(updatedUsedSegments.contains(segmentV2));

    CoordinatorRunStats runStats = params.getCoordinatorStats();
    Assertions.assertEquals(
        2L,
        runStats.get(Stats.Segments.OVERSHADOWED, RowKey.of(Dimension.DATASOURCE, "test"))
    );

    // V1 is overshadowed by the served segment V2, so V1 is not reported as overshadowed but served
    Assertions.assertEquals(Set.of(), params.getOvershadowedButServedSegments());
  }

  @Test
  public void testRun_overshadowedSegmentIsServed_isNotMarkedUnused()
  {
    segmentsMetadataManager.addSegment(segmentV0);
    segmentsMetadataManager.addSegment(segmentV1);
    segmentsMetadataManager.addSegment(segmentV2);

    // V1 is served. V2 overshadows V1 but V2 is not loaded yet.
    final DruidCoordinatorRuntimeParams params = runDutyWithServedSegments(segmentV1);

    // V0 is overshadowed by the served segment V1, so V0 is marked unused
    Assertions.assertEquals(
        Set.of(segmentV1, segmentV2),
        Sets.newHashSet(segmentsMetadataManager.getRecentDataSourcesSnapshot().iterateAllUsedSegmentsInSnapshot())
    );
    Assertions.assertEquals(Set.of(segmentV1), params.getOvershadowedButServedSegments());
  }

  @Test
  public void testRun_overshadowedSegmentIsNotServed_isNotOvershadowedButServed()
  {
    segmentsMetadataManager.addSegment(segmentV1);
    segmentsMetadataManager.addSegment(segmentV2);

    // No server has V1 or V2
    final DruidCoordinatorRuntimeParams params = runDutyWithServedSegments();

    Assertions.assertEquals(
        Set.of(segmentV1, segmentV2),
        Sets.newHashSet(segmentsMetadataManager.getRecentDataSourcesSnapshot().iterateAllUsedSegmentsInSnapshot())
    );
    Assertions.assertEquals(Set.of(), params.getOvershadowedButServedSegments());
  }

  private DruidCoordinatorRuntimeParams runDutyWithServedSegments(DataSegment... servedSegments)
  {
    final DruidServer historical = new DruidServer("", "", "", 0L, null, ServerType.HISTORICAL, "", 0);
    for (DataSegment segment : servedSegments) {
      historical.addDataSegment(segment);
    }

    final DruidCluster druidCluster = DruidCluster
        .builder()
        .add(new ServerHolder(historical.toImmutableDruidServer(), new TestLoadQueuePeon()))
        .build();

    final DruidCoordinatorRuntimeParams params = DruidCoordinatorRuntimeParams
        .builder()
        .withDataSourcesSnapshot(segmentsMetadataManager.getRecentDataSourcesSnapshot())
        .withDruidCluster(druidCluster)
        .withDynamicConfigs(
            CoordinatorDynamicConfig.builder().withMarkSegmentAsUnusedDelayMillis(0).build()
        )
        .withBalancerStrategy(new RandomBalancerStrategy())
        .withSegmentAssignerUsing(new SegmentLoadQueueManager(null, null))
        .build();

    return new MarkOvershadowedSegmentsAsUnused(
        (ds, segmentIds) -> segmentsMetadataManager.markSegmentsAsUnused(segmentIds)
    ).run(params);
  }

  @Test
  public void testMarksSegmentsInBatchesUpToLimitPerRun()
  {
    final DruidServer historical = newHistorical();
    addOvershadowedSegments(DS1, MAX_PER_RUN + BATCH_SIZE, historical);

    final List<Integer> batchSizes = new ArrayList<>();
    final DruidCoordinatorRuntimeParams params = newDuty(
        (ds, segmentIds) -> {
          batchSizes.add(segmentIds.size());
          return segmentIds.size();
        }
    ).run(buildParams(historical, BATCH_SIZE, MAX_PER_RUN));

    Assertions.assertEquals(List.of(BATCH_SIZE, BATCH_SIZE, BATCH_SIZE, BATCH_SIZE), batchSizes);

    Assertions.assertEquals(
        MAX_PER_RUN + BATCH_SIZE,
        params.getCoordinatorStats().get(Stats.Segments.OVERSHADOWED, datasourceKey(DS1))
    );
  }

  @Test
  public void testBatchSizeIsCappedAtLimitPerRun()
  {
    final DruidServer historical = newHistorical();
    addOvershadowedSegments(DS1, MAX_PER_RUN + 1, historical);

    final List<Integer> batchSizes = new ArrayList<>();
    newDuty(
        (ds, segmentIds) -> {
          batchSizes.add(segmentIds.size());
          return segmentIds.size();
        }
    ).run(buildParams(historical, MAX_PER_RUN * 2, MAX_PER_RUN));

    Assertions.assertEquals(List.of(MAX_PER_RUN), batchSizes);
  }

  @Test
  public void testMarksRemainingSegmentsOnNextRun()
  {
    final int numOvershadowed = MAX_PER_RUN + BATCH_SIZE;
    final DruidServer historical = newHistorical();
    addOvershadowedSegments(DS1, numOvershadowed, historical);

    final MarkOvershadowedSegmentsAsUnused duty = newDuty(
        (ds, segmentIds) -> segmentsMetadataManager.markSegmentsAsUnused(segmentIds)
    );

    final DruidCoordinatorRuntimeParams firstRun = duty.run(buildParams(historical, BATCH_SIZE, MAX_PER_RUN));
    Assertions.assertEquals(2 * numOvershadowed - MAX_PER_RUN, countUsedSegments());
    Assertions.assertEquals(
        numOvershadowed,
        firstRun.getCoordinatorStats().get(Stats.Segments.OVERSHADOWED, datasourceKey(DS1))
    );

    final DruidCoordinatorRuntimeParams secondRun = duty.run(buildParams(historical, BATCH_SIZE, MAX_PER_RUN));
    Assertions.assertEquals(numOvershadowed, countUsedSegments());

    Assertions.assertEquals(
        BATCH_SIZE,
        secondRun.getCoordinatorStats().get(Stats.Segments.OVERSHADOWED, datasourceKey(DS1))
    );
  }

  @Test
  public void testStopsMarkingForRunWhenBatchUpdatesNoSegments()
  {
    final DruidServer historical = newHistorical();
    addOvershadowedSegments(DS1, 2 * BATCH_SIZE, historical);

    final List<Integer> batchSizes = new ArrayList<>();
    final DruidCoordinatorRuntimeParams params = newDuty(
        (ds, segmentIds) -> {
          batchSizes.add(segmentIds.size());
          return 0;
        }
    ).run(buildParams(historical, BATCH_SIZE, MAX_PER_RUN));

    Assertions.assertEquals(List.of(BATCH_SIZE), batchSizes);

    Assertions.assertEquals(
        2 * BATCH_SIZE,
        params.getCoordinatorStats().get(Stats.Segments.OVERSHADOWED, datasourceKey(DS1))
    );
  }

  @Test
  public void testLimitPerRunIsSharedAcrossDatasources()
  {
    final int numOvershadowedPerDatasource = 15;
    final DruidServer historical = newHistorical();
    addOvershadowedSegments(DS1, numOvershadowedPerDatasource, historical);
    addOvershadowedSegments(DS2, numOvershadowedPerDatasource, historical);

    final List<Integer> batchSizes = new ArrayList<>();
    final DruidCoordinatorRuntimeParams params = newDuty(
        (ds, segmentIds) -> {
          batchSizes.add(segmentIds.size());
          return segmentsMetadataManager.markSegmentsAsUnused(segmentIds);
        }
    ).run(buildParams(historical, BATCH_SIZE, MAX_PER_RUN));

    Assertions.assertTrue(batchSizes.stream().allMatch(size -> size <= BATCH_SIZE));
    Assertions.assertEquals(MAX_PER_RUN, batchSizes.stream().mapToInt(Integer::intValue).sum());
    Assertions.assertEquals(4 * numOvershadowedPerDatasource - MAX_PER_RUN, countUsedSegments());

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(numOvershadowedPerDatasource, stats.get(Stats.Segments.OVERSHADOWED, datasourceKey(DS1)));
    Assertions.assertEquals(numOvershadowedPerDatasource, stats.get(Stats.Segments.OVERSHADOWED, datasourceKey(DS2)));
  }

  @Test
  public void testStopAfterZeroUpdateAppliesToAllDatasources()
  {
    final DruidServer historical = newHistorical();
    addOvershadowedSegments(DS1, BATCH_SIZE, historical);
    addOvershadowedSegments(DS2, BATCH_SIZE, historical);

    final List<String> requestedDatasources = new ArrayList<>();
    final DruidCoordinatorRuntimeParams params = newDuty(
        (ds, segmentIds) -> {
          requestedDatasources.add(ds);
          return 0;
        }
    ).run(buildParams(historical, BATCH_SIZE, MAX_PER_RUN));

    Assertions.assertEquals(1, requestedDatasources.size());

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(BATCH_SIZE, stats.get(Stats.Segments.OVERSHADOWED, datasourceKey(DS1)));
    Assertions.assertEquals(BATCH_SIZE, stats.get(Stats.Segments.OVERSHADOWED, datasourceKey(DS2)));
  }

  private MarkOvershadowedSegmentsAsUnused newDuty(MetadataAction.DeleteSegments deleteHandler)
  {
    return new MarkOvershadowedSegmentsAsUnused(deleteHandler);
  }

  private static DruidServer newHistorical()
  {
    return new DruidServer("", "", "", 0L, null, ServerType.HISTORICAL, "", 0);
  }

  /**
   * Adds the given number of used segments to the datasource, each overshadowed
   * by a newer used segment that is served by the given historical.
   */
  private void addOvershadowedSegments(String datasource, int numOvershadowed, DruidServer historical)
  {
    for (int i = 0; i < numOvershadowed; i++) {
      final DataSegment overshadowed = DataSegment
          .builder(SegmentId.of(datasource, new Interval(start.plusHours(i), start.plusHours(i + 1)), "0", 0))
          .size(0)
          .build();
      final DataSegment overshadowing = overshadowed.withVersion("1");
      segmentsMetadataManager.addSegment(overshadowed);
      segmentsMetadataManager.addSegment(overshadowing);
      historical.addDataSegment(overshadowing);
    }
  }

  private DruidCoordinatorRuntimeParams buildParams(DruidServer historical, int batchSize, int maxPerRun)
  {
    return DruidCoordinatorRuntimeParams
        .builder()
        .withDataSourcesSnapshot(segmentsMetadataManager.getRecentDataSourcesSnapshot())
        .withDruidCluster(
            DruidCluster.builder()
                        .add(new ServerHolder(historical.toImmutableDruidServer(), new TestLoadQueuePeon()))
                        .build()
        )
        .withDynamicConfigs(
            CoordinatorDynamicConfig.builder()
                                    .withMarkSegmentAsUnusedDelayMillis(0)
                                    .withMarkOvershadowedSegmentsUnusedBatchSize(batchSize)
                                    .withMaxOvershadowedSegmentsToMarkUnusedPerRun(maxPerRun)
                                    .build()
        )
        .withBalancerStrategy(new RandomBalancerStrategy())
        .withSegmentAssignerUsing(new SegmentLoadQueueManager(null, null))
        .build();
  }

  private static RowKey datasourceKey(String datasource)
  {
    return RowKey.of(Dimension.DATASOURCE, datasource);
  }

  private int countUsedSegments()
  {
    return Sets.newHashSet(
        segmentsMetadataManager.getRecentDataSourcesSnapshot().iterateAllUsedSegmentsInSnapshot()
    ).size();
  }
}
