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

package org.apache.druid.server.coordinator.loading;

import it.unimi.dsi.fastutil.objects.Object2IntMap;
import it.unimi.dsi.fastutil.objects.Object2LongMap;
import it.unimi.dsi.fastutil.objects.Object2LongOpenHashMap;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.server.coordinator.HistoricalReplicationStatus;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Verifies that {@link SegmentReplicationStatus#computeSegmentStats} produces results
 * identical to computing unavailable, under-replicated and deep-storage-only counts
 * independently via {@link SegmentReplicationStatus#getReplicaCountsInCluster} and
 * {@link SegmentReplicationStatus#getTierToDatasourceToUnderReplicated}.
 * Also verifies {@link SegmentReplicationStatus#computeHistoricalReplicationStatus}.
 */
public class SegmentReplicationStatusTest
{
  private static final String TIER_1 = "tier1";
  private static final String TIER_2 = "tier2";

  private final List<DataSegment> segments = CreateDataSegments
      .ofDatasource("wiki")
      .forIntervals(5, Granularities.DAY)
      .eachOfSize(100);

  @Test
  public void testComputeSegmentStatsMatchesIndependentComputation()
  {
    final Map<SegmentId, Map<String, SegmentReplicaCount>> replicaCountsInTier = new HashMap<>();

    // Segment 0: fully loaded, single tier, no under-replication.
    replicaCountsInTier.put(segments.get(0).getId(), Map.of(TIER_1, countOf(2, 2, 2)));

    // Segment 1: unavailable (required > 0, nothing loaded).
    replicaCountsInTier.put(segments.get(1).getId(), Map.of(TIER_1, countOf(2, 2, 0)));

    // Segment 2: deep-storage-only (required == 0, nothing loaded).
    replicaCountsInTier.put(segments.get(2).getId(), Map.of(TIER_1, countOf(0, 0, 0)));

    // Segment 3: under-replicated in one tier, satisfied in another.
    final Map<String, SegmentReplicaCount> tierMap3 = new HashMap<>();
    tierMap3.put(TIER_1, countOf(2, 2, 1));
    tierMap3.put(TIER_2, countOf(1, 1, 1));
    replicaCountsInTier.put(segments.get(3).getId(), tierMap3);

    // Segment 4: present in the used-segment list but absent from the replication map
    // (e.g. metadata race) -- must be treated as unavailable, not throw.
    // Intentionally not added to replicaCountsInTier.

    final SegmentReplicationStatus status = new SegmentReplicationStatus(replicaCountsInTier);

    for (boolean ignoreMissingServers : new boolean[]{true, false}) {
      final SegmentStatsSnapshot snapshot =
          status.computeSegmentStats(segments, ignoreMissingServers);

      final Object2IntMap<String> expectedUnavailable = computeExpectedUnavailable(status, segments);
      final Object2IntMap<String> expectedDeepStorageOnly = computeExpectedDeepStorageOnly(status, segments);
      final Map<String, Object2LongMap<String>> expectedUnderReplicated =
          status.getTierToDatasourceToUnderReplicated(segments, ignoreMissingServers, false, Set.of());

      Assertions.assertEquals(expectedUnavailable, snapshot.getDatasourceToUnavailableCount());
      Assertions.assertEquals(expectedDeepStorageOnly, snapshot.getDatasourceToDeepStorageOnlyCount());
      Assertions.assertEquals(expectedUnderReplicated, snapshot.getTierToDatasourceToUnderReplicatedCount());
    }
  }

  @Test
  public void testIgnoreMissingServersUsesMissingNotMissingAndLoadable()
  {
    final Map<SegmentId, Map<String, SegmentReplicaCount>> replicaCountsInTier = new HashMap<>();

    // required=3, requiredAndLoadable=1 (only 1 loadable server), loaded=0.
    // missing() = 3, missingAndLoadable() = 1.
    final SegmentReplicaCount count = new SegmentReplicaCount();
    count.setRequired(3, 1);
    replicaCountsInTier.put(segments.get(0).getId(), Map.of(TIER_1, count));

    final SegmentReplicationStatus status = new SegmentReplicationStatus(replicaCountsInTier);
    final List<DataSegment> singleSegment = List.of(segments.get(0));

    final SegmentStatsSnapshot ignoreMissing =
        status.computeSegmentStats(singleSegment, true);
    Assertions.assertEquals(
        3L,
        ignoreMissing.getTierToDatasourceToUnderReplicatedCount().get(TIER_1).getLong("wiki")
    );

    final SegmentStatsSnapshot respectMissing =
        status.computeSegmentStats(singleSegment, false);
    Assertions.assertEquals(
        1L,
        respectMissing.getTierToDatasourceToUnderReplicatedCount().get(TIER_1).getLong("wiki")
    );
  }

  @Test
  public void testConstructorSnapshotsInputAndIsUnaffectedByLaterMutation()
  {
    final Map<SegmentId, Map<String, SegmentReplicaCount>> replicaCountsInTier = new HashMap<>();
    final SegmentReplicaCount count = countOf(2, 2, 1);
    final Map<String, SegmentReplicaCount> tierMap = new HashMap<>();
    tierMap.put(TIER_1, count);
    replicaCountsInTier.put(segments.get(0).getId(), tierMap);

    final SegmentReplicationStatus status = new SegmentReplicationStatus(replicaCountsInTier);
    final SegmentReplicaCount totalBefore = status.getReplicaCountsInCluster(segments.get(0).getId());
    Assertions.assertEquals(1, totalBefore.totalLoaded());

    // Mutate the caller's inputs after construction, as BalanceSegments does later in the same
    // coordinator cycle: add a brand new segment key and mutate an already-tracked count in place.
    count.incrementLoaded();
    tierMap.put(TIER_2, countOf(1, 1, 1));
    replicaCountsInTier.put(segments.get(1).getId(), Map.of(TIER_1, countOf(1, 1, 1)));

    Assertions.assertEquals(1, status.getReplicaCountsInCluster(segments.get(0).getId()).totalLoaded());
    Assertions.assertNull(status.getReplicaCountsInCluster(segments.get(1).getId()));
  }

  @Test
  public void testGetTierToDatasourceToUnderReplicated_segmentWithNoReplica_isCounted()
  {
    // For example, a new batch segment or a segment that lost its replicas
    final SegmentReplicaCount observedCount = countOf(2, 2, 0);
    final Set<SegmentId> overshadowingIds = Set.of();

    Assertions.assertEquals(2, underReplicatedCount(observedCount, overshadowingIds));
    Assertions.assertEquals(2, underReplicatedCountQueryableOnly(observedCount, overshadowingIds));
  }

  @Test
  public void testGetTierToDatasourceToUnderReplicated_partiallyLoadedSegment_isCounted()
  {
    final SegmentReplicaCount observedCount = countOf(2, 2, 1);
    final Set<SegmentId> overshadowingIds = Set.of();

    Assertions.assertEquals(1, underReplicatedCount(observedCount, overshadowingIds));
    Assertions.assertEquals(1, underReplicatedCountQueryableOnly(observedCount, overshadowingIds));
  }

  @Test
  public void testGetTierToDatasourceToUnderReplicated_segmentOnBroker_isCounted()
  {
    final SegmentReplicaCount observedCount = countOf(2, 2, 0);
    observedCount.incrementLoadedOnNonHistoricalServer();
    final Set<SegmentId> overshadowingIds = Set.of();

    Assertions.assertEquals(1, underReplicatedCount(observedCount, overshadowingIds));
    Assertions.assertEquals(1, underReplicatedCountQueryableOnly(observedCount, overshadowingIds));
  }

  @Test
  public void testGetTierToDatasourceToUnderReplicated_segmentOnRealtimeServer_isSkippedIfQueryableOnly()
  {
    // The handoff of the segment is not complete
    final SegmentReplicaCount observedCount = countOf(2, 2, 0);
    observedCount.incrementLoadedOnRealtimeServer();
    final Set<SegmentId> overshadowingIds = Set.of();

    Assertions.assertEquals(1, underReplicatedCount(observedCount, overshadowingIds));
    Assertions.assertEquals(0, underReplicatedCountQueryableOnly(observedCount, overshadowingIds));
  }

  @Test
  public void testGetTierToDatasourceToUnderReplicated_overshadowingSegment_isSkippedIfQueryableOnly()
  {
    // For example, a segment created by compaction which overshadows a used segment
    final SegmentReplicaCount observedCount = countOf(2, 2, 1);
    final Set<SegmentId> overshadowingIds = Set.of(segments.get(0).getId());

    Assertions.assertEquals(1, underReplicatedCount(observedCount, overshadowingIds));
    Assertions.assertEquals(0, underReplicatedCountQueryableOnly(observedCount, overshadowingIds));
  }

  private long underReplicatedCount(SegmentReplicaCount observedCount, Set<SegmentId> overshadowingIds)
  {
    return computeUnderReplicatedCount(observedCount, overshadowingIds, false);
  }

  private long underReplicatedCountQueryableOnly(SegmentReplicaCount observedCount, Set<SegmentId> overshadowingIds)
  {
    return computeUnderReplicatedCount(observedCount, overshadowingIds, true);
  }

  /**
   * Computes the under-replicated count of the first segment in {@link #TIER_1}
   * when the segment has the given replica count.
   */
  private long computeUnderReplicatedCount(
      SegmentReplicaCount observedCount,
      Set<SegmentId> overshadowingIds,
      boolean queryableSegmentsOnly
  )
  {
    final DataSegment segment = segments.get(0);
    final SegmentReplicationStatus status =
        new SegmentReplicationStatus(Map.of(segment.getId(), Map.of(TIER_1, observedCount)));
    return status
        .getTierToDatasourceToUnderReplicated(List.of(segment), false, queryableSegmentsOnly, overshadowingIds)
        .getOrDefault(TIER_1, new Object2LongOpenHashMap<>())
        .getLong(segment.getDataSource());
  }

  @Test
  public void testComputeHistoricalReplicationStatus_allSegmentsHaveAnotherReplica_fullyReplicated()
  {
    final SegmentReplicationStatus status = new SegmentReplicationStatus(
        Map.of(
            segments.get(0).getId(), Map.of(TIER_1, countOf(2, 2, 2)),
            segments.get(1).getId(), Map.of(TIER_1, countOf(2, 2, 2)),
            segments.get(2).getId(), Map.of(TIER_1, countOf(2, 2, 2))
        )
    );

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 3, 0),
        status.computeHistoricalReplicationStatus(segments.subList(0, 3), 1)
    );
  }

  @Test
  public void testComputeHistoricalReplicationStatus_someSegmentsUnderReplicated_countsAllUnderReplicated()
  {
    final SegmentReplicationStatus status = new SegmentReplicationStatus(
        Map.of(
            segments.get(0).getId(), Map.of(TIER_1, countOf(2, 2, 2)),
            segments.get(1).getId(), Map.of(TIER_1, countOf(2, 2, 2)),
            segments.get(2).getId(), Map.of(TIER_1, countOf(2, 2, 2)),
            segments.get(3).getId(), Map.of(TIER_1, countOf(2, 2, 1)),
            segments.get(4).getId(), Map.of(TIER_1, countOf(2, 2, 1))
        )
    );

    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 5, 2),
        status.computeHistoricalReplicationStatus(segments, 1)
    );
  }

  @Test
  public void testComputeHistoricalReplicationStatus_withMinReplicas_excludesReplicaOnHistorical()
  {
    final SegmentReplicationStatus status = new SegmentReplicationStatus(
        Map.of(
            segments.get(0).getId(), Map.of(TIER_1, countOf(3, 3, 3)),
            segments.get(1).getId(), Map.of(TIER_1, countOf(3, 3, 3)),
            segments.get(2).getId(), Map.of(TIER_1, countOf(3, 3, 2))
        )
    );
    final List<DataSegment> segmentsOnHistorical = segments.subList(0, 3);

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 3, 0),
        status.computeHistoricalReplicationStatus(segmentsOnHistorical, 1)
    );
    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 3, 1),
        status.computeHistoricalReplicationStatus(segmentsOnHistorical, 2)
    );
    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 3, 3),
        status.computeHistoricalReplicationStatus(segmentsOnHistorical, 3)
    );
  }

  @Test
  public void testComputeHistoricalReplicationStatus_replicasInOtherTier_fullyReplicated()
  {
    final SegmentReplicationStatus status = new SegmentReplicationStatus(
        Map.of(segments.get(0).getId(), Map.of(TIER_1, countOf(1, 1, 1), TIER_2, countOf(1, 1, 1)))
    );

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 1, 0),
        status.computeHistoricalReplicationStatus(segments.subList(0, 1), 1)
    );
  }

  @Test
  public void testComputeHistoricalReplicationStatus_droppingReplica_underReplicated()
  {
    final SegmentReplicaCount count = countOf(1, 1, 2);
    count.incrementQueued(SegmentAction.DROP);
    final SegmentReplicationStatus status = new SegmentReplicationStatus(
        Map.of(segments.get(0).getId(), Map.of(TIER_1, count))
    );

    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 1, 1),
        status.computeHistoricalReplicationStatus(segments.subList(0, 1), 1)
    );
  }

  @Test
  public void testComputeHistoricalReplicationStatus_segmentMissingFromReplicationStatus_underReplicated()
  {
    final SegmentReplicationStatus status = new SegmentReplicationStatus(
        Map.of(segments.get(0).getId(), Map.of(TIER_1, countOf(2, 2, 2)))
    );

    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 2, 1),
        status.computeHistoricalReplicationStatus(segments.subList(0, 2), 1)
    );
  }

  @Test
  public void testComputeHistoricalReplicationStatus_historicalWithNoSegments_fullyReplicated()
  {
    final SegmentReplicationStatus status = new SegmentReplicationStatus(Map.of());

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 0, 0),
        status.computeHistoricalReplicationStatus(List.of(), 1)
    );
  }

  private static SegmentReplicaCount countOf(int required, int requiredAndLoadable, int loaded)
  {
    final SegmentReplicaCount count = new SegmentReplicaCount();
    count.setRequired(required, requiredAndLoadable);
    for (int i = 0; i < loaded; i++) {
      count.incrementLoaded();
    }
    return count;
  }

  private static Object2IntMap<String> computeExpectedUnavailable(
      SegmentReplicationStatus status,
      List<DataSegment> segments
  )
  {
    final it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap<String> result =
        new it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap<>();
    for (DataSegment segment : segments) {
      final SegmentReplicaCount rc = status.getReplicaCountsInCluster(segment.getId());
      if (rc != null && (rc.totalLoaded() > 0 || rc.required() == 0)) {
        result.addTo(segment.getDataSource(), 0);
      } else {
        result.addTo(segment.getDataSource(), 1);
      }
    }
    return result;
  }

  private static Object2IntMap<String> computeExpectedDeepStorageOnly(
      SegmentReplicationStatus status,
      List<DataSegment> segments
  )
  {
    final it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap<String> result =
        new it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap<>();
    for (DataSegment segment : segments) {
      final SegmentReplicaCount rc = status.getReplicaCountsInCluster(segment.getId());
      if (rc != null && rc.totalLoaded() == 0 && rc.required() == 0) {
        result.addTo(segment.getDataSource(), 1);
      }
    }
    return result;
  }
}
