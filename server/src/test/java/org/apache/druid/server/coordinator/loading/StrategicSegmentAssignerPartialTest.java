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

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.druid.client.DruidServer;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.segment.TestDataSource;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.DruidCluster;
import org.apache.druid.server.coordinator.DruidCoordinatorRuntimeParams;
import org.apache.druid.server.coordinator.ServerHolder;
import org.apache.druid.server.coordinator.balancer.BalancerStrategy;
import org.apache.druid.server.coordinator.balancer.CostBalancerStrategy;
import org.apache.druid.server.coordinator.rules.CannotMatchBehavior;
import org.apache.druid.server.coordinator.rules.ExactProjectionPartialLoadMatcher;
import org.apache.druid.server.coordinator.rules.ForeverPartialLoadRule;
import org.apache.druid.server.coordinator.rules.PartialLoadRule;
import org.apache.druid.server.coordinator.rules.WildcardClusterGroupPartialLoadMatcher;
import org.apache.druid.server.coordinator.stats.CoordinatorRunStats;
import org.apache.druid.server.coordinator.stats.Stats;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.Duration;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that {@link StrategicSegmentAssigner#replicateSegmentPartially} threads the {@link PartialLoadProfile}
 * through the load queue and reconciles fingerprint state correctly: matching replicas count toward the requirement,
 * stale-fingerprint replicas (and full-load replicas under a partial rule) are treated as "loaded but not satisfying"
 * and follow the load-then-drop swap so the cluster never goes unavailable during reconciliation.
 * <p>
 * Also covers the opposite direction, where a segment stops being governed by a partial-load rule and reconciliation
 * arrives through {@link StrategicSegmentAssigner#replicateSegment}: replicas still announcing a profile are pinned
 * by a rule that no longer applies and have to be reloaded in place with the plain unwrapped load spec.
 */
public class StrategicSegmentAssignerPartialTest
{
  private static final String TIER1 = "tier1";
  private static final String TIER2 = "tier2";

  private static final String FP_REVENUE = "v1:deadbeefcafebabe";
  private static final String FP_USERS = "v1:0123456789abcdef";

  private ListeningExecutorService exec;
  private BalancerStrategy balancerStrategy;
  private SegmentLoadQueueManager loadQueueManager;

  private final AtomicInteger serverId = new AtomicInteger();

  @BeforeEach
  public void setUp()
  {
    exec = MoreExecutors.listeningDecorator(Execs.multiThreaded(1, "StrategicSegmentAssignerPartialTest-%d"));
    balancerStrategy = new CostBalancerStrategy(exec);
    loadQueueManager = new SegmentLoadQueueManager(null, null);
  }

  @AfterEach
  public void tearDown()
  {
    exec.shutdown();
  }

  @Test
  public void testReplicateSegmentPartiallyAssignsAndThreadsProfileToPeon()
  {
    final ServerHolder server = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, server).build();

    final DataSegment segment = createSegment();
    final PartialLoadProfile profile = profileForRevenue();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegmentPartially(segment, profile, ImmutableMap.of(TIER1, 1));

    Assertions.assertEquals(
        1L,
        params.getCoordinatorStats().getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource())
    );
    Assertions.assertTrue(server.getLoadingSegments().contains(segment));
    Assertions.assertEquals(profile, ((TestLoadQueuePeon) server.getPeon()).getProfileFor(segment));
  }

  @Test
  public void testReplicateSegmentPartiallyAssignsAcrossTiers()
  {
    final ServerHolder s1 = createServer(TIER1);
    final ServerHolder s2 = createServer(TIER2);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).addTier(TIER2, s2).build();

    final DataSegment segment = createSegment();
    final PartialLoadProfile profile = profileForRevenue();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profile, ImmutableMap.of(TIER1, 1, TIER2, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER2, segment.getDataSource()));
    Assertions.assertEquals(profile, ((TestLoadQueuePeon) s1.getPeon()).getProfileFor(segment));
    Assertions.assertEquals(profile, ((TestLoadQueuePeon) s2.getPeon()).getProfileFor(segment));
  }

  @Test
  public void testReplicateSegmentPartiallyPrefersServerAlreadyServingMatchingLoadSpec()
  {
    // predecessor and segment are distinct segments sharing the same (hardcoded) load spec; predecessor is loaded as
    // a full replica on a server that announces deepStoragePathCacheEntries. segment has no relationship to any
    // server yet, so its fresh partial load should prefer that server over the otherwise-equivalent empty one.
    final DataSegment predecessor = createSegment(Intervals.of("2024-01-01/2024-01-02"));
    final DataSegment segment = createSegment(Intervals.of("2024-01-02/2024-01-03"));

    final ServerHolder matching =
        createServerWithLoadedAnnouncingDeepStoragePathCacheEntries(TIER1, predecessor, null);
    final ServerHolder empty = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, matching, empty).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(
        cluster,
        CoordinatorDynamicConfig.builder()
                                .withSmartSegmentLoading(false)
                                .withUseRoundRobinSegmentAssignment(false)
                                .withPreferAssignmentBySegmentLoadSpec(true),
        segment
    );
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    Assertions.assertTrue(matching.getLoadingSegments().contains(segment));
    Assertions.assertFalse(empty.getLoadingSegments().contains(segment));
  }

  @Test
  public void testServersByLoadSpecIsNotPopulatedWhenPreferenceIsDisabled()
  {
    // matching serves a full-load segment that would otherwise be tracked by load spec. With the preference
    // disabled, SegmentReplicaCountMap must never populate that map at all, not just decline to use it, since it is
    // kept in memory for the life of every coordinator run.
    final DataSegment predecessor = createSegment(Intervals.of("2024-01-01/2024-01-02"));
    final ServerHolder matching =
        createServerWithLoadedAnnouncingDeepStoragePathCacheEntries(TIER1, predecessor, null);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, matching).build();

    final SegmentReplicaCountMap replicaCountMap = SegmentReplicaCountMap.create(cluster, false);
    Assertions.assertTrue(replicaCountMap.isServersByLoadSpecEmpty());
  }

  @Test
  public void testNoActionWhenMatchingReplicaAlreadyLoaded()
  {
    // s1 has the segment loaded with the matching fingerprint; required = 1. Reconciler should do nothing; no
    // load queued on s2, no drop on s1.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder s2 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_ASSIGNED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_STALE_DROPPED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.DROPPED));
    Assertions.assertTrue(s2.getLoadingSegments().isEmpty());
    Assertions.assertTrue(s1.getPeon().getSegmentsToDrop().isEmpty());
  }

  @Test
  public void testFullLoadRuleRevertsPartialProfileReplicaInPlace()
  {
    // The partial-load rule was replaced (or shadowed) by a regular load rule, so reconciliation arrives through
    // replicateSegment instead of replicateSegmentPartially. s1 is still pinned by the old rule, and it is the only
    // replica, so replica counts alone say "satisfied" and nothing would ever be queued. The assigner must notice the
    // announced profile and queue an in-place reload carrying the plain unwrapped segment.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_RULE_REVERTED, TIER1, segment.getDataSource())
    );
    Assertions.assertTrue(
        s1.getLoadingSegments().contains(segment),
        "in-place reload must be queued on the pinned server"
    );
    Assertions.assertNull(
        ((TestLoadQueuePeon) s1.getPeon()).getProfileFor(segment),
        "revert must carry no profile so the historical receives the plain unwrapped load spec"
    );
    Assertions.assertTrue(
        s1.getPeon().getSegmentsToDrop().isEmpty(),
        "the replica is still serving and must not be dropped"
    );
  }

  @Test
  public void testFullLoadRuleLeavesProfilelessReplicaAlone()
  {
    // Ordinary full-load replica under a full-load rule: nothing to reconcile, and the tier must still fast-exit.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, null);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_RULE_REVERTED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.ASSIGNED));
    Assertions.assertTrue(s1.getLoadingSegments().isEmpty());
    Assertions.assertTrue(s1.getPeon().getSegmentsToDrop().isEmpty());
  }

  @Test
  public void testFullLoadRuleDoesNotRevertWhenTierWantsNoReplicas()
  {
    // The tier is being emptied, so the drop is already on its way and dropping clears the rule on the historical.
    // Queueing a reload here would be wasted work on a replica that is about to disappear.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 0));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_RULE_REVERTED));
    Assertions.assertTrue(s1.getLoadingSegments().isEmpty());
    Assertions.assertTrue(s1.getPeon().getSegmentsToDrop().contains(segment));
  }

  @Test
  public void testFullLoadRuleRevertsSurvivorWhileDroppingSurplus()
  {
    // Two pinned replicas but the new full-load rule only wants one. The surplus drop is fingerprint-blind so it may
    // pick either server; whichever survives must still get reverted, and the one being dropped must not also be
    // asked to reload.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder s2 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.DROPPED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_RULE_REVERTED, TIER1, segment.getDataSource())
    );

    final ServerHolder dropped = s1.getPeon().getSegmentsToDrop().contains(segment) ? s1 : s2;
    final ServerHolder survivor = dropped == s1 ? s2 : s1;
    Assertions.assertTrue(dropped.getPeon().getSegmentsToDrop().contains(segment));
    Assertions.assertTrue(
        dropped.getLoadingSegments().isEmpty(),
        "a server queued for drop must not also be reloaded"
    );
    Assertions.assertTrue(survivor.getLoadingSegments().contains(segment));
  }

  @Test
  public void testFullLoadRuleRevertsPinnedReplicaWhileLoadingMissingOne()
  {
    // The new full-load rule wants two replicas and only the pinned one exists. Both things have to happen: a genuine
    // new replica on the empty server, and a revert of the pinned one. The revert must not be mistaken for the
    // deficit load, and it must not consume the deficit.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder s2 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 2));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_RULE_REVERTED, TIER1, segment.getDataSource())
    );
    Assertions.assertTrue(
        s2.getLoadingSegments().contains(segment),
        "deficit must be filled on the empty server"
    );
    Assertions.assertTrue(
        s1.getLoadingSegments().contains(segment),
        "pinned replica must still be reverted"
    );
    Assertions.assertNull(((TestLoadQueuePeon) s1.getPeon()).getProfileFor(segment));
    Assertions.assertNull(((TestLoadQueuePeon) s2.getPeon()).getProfileFor(segment));
  }

  @Test
  public void testRevertsRespectTheLoadQueueBudgetAcrossSegments()
  {
    // Switching a whole datasource back to a full-load rule means every one of its segments is a revert candidate on
    // every historical holding it. ServerHolder.startOperation does not enforce maxSegmentsInNodeLoadingQueue on its
    // own, so without an explicit budget check the reverts for an entire datasource would all be enqueued in a single
    // coordinator run and flood the peon.
    final DataSegment segment1 = createSegment(Intervals.of("2024-01-01/2024-01-02"));
    final DataSegment segment2 = createSegment(Intervals.of("2024-01-02/2024-01-03"));
    final ServerHolder s1 = createServerWithLoadedAndQueueLimit(TIER1, 1, profileForRevenue(), segment1, segment2);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment1, segment2);
    params.getSegmentAssigner().replicateSegment(segment1, ImmutableMap.of(TIER1, 1));
    params.getSegmentAssigner().replicateSegment(segment2, ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_RULE_REVERTED, TIER1, segment1.getDataSource()),
        "only one revert fits in this run's queue budget; the rest wait for a later run"
    );
    Assertions.assertEquals(1, s1.getLoadingSegments().size());
  }

  @Test
  public void testPendingRevertSurvivesTheNextCoordinatorRun()
  {
    // Second run with the revert from the first still sitting in the queue. The server both serves the segment and
    // has a LOAD queued for it, so counting that LOAD as a replica would put projectedReplicas at 2 against a
    // requirement of 1. updateReplicasInTier would then read the phantom surplus and cancel the very reload it queued
    // last run — and since the revert would be requeued at the end of the same run, a backlogged peon could be made
    // to cancel and requeue forever, never completing the transition.
    final DataSegment segment = createSegment();
    final TestLoadQueuePeon peon = new TestLoadQueuePeon();
    peon.addInFlightHolder(new SegmentHolder(
        segment,
        SegmentAction.LOAD,
        // The revert carries no profile; that is what tells the historical to release its rule holds.
        null,
        Duration.standardSeconds(10),
        null
    ));
    final DruidServer server = createDruidServer(TIER1);
    // The historical has not finished the reload yet, so it is still announcing the old partial profile.
    server.addDataSegment(segment, profileForRevenue());
    final ServerHolder s1 = new ServerHolder(server.toImmutableDruidServer(), peon);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertTrue(
        s1.getLoadingSegments().contains(segment),
        "the in-flight revert must still be queued, not cancelled as surplus"
    );
    Assertions.assertFalse(
        stats.hasStat(Stats.Segments.DROPPED),
        "a pending revert must not be mistaken for a surplus replica"
    );
    Assertions.assertTrue(s1.getPeon().getSegmentsToDrop().isEmpty());
    Assertions.assertFalse(
        stats.hasStat(Stats.Segments.PARTIAL_RULE_REVERTED),
        "the revert is already in flight, so this run has nothing more to queue"
    );
  }

  @Test
  public void testRevertSkippedWhenLoadQueueIsAlreadyFull()
  {
    // The budget is the whole load queue, not just what this run has added to it: a queue already at the limit from a
    // previous run leaves no room, so nothing is enqueued at all.
    final DataSegment segment = createSegment();
    final DataSegment queuedFromPriorRun = createSegment(Intervals.of("2023/2024"));
    final TestLoadQueuePeon peon = new TestLoadQueuePeon();
    peon.addInFlightHolder(new SegmentHolder(
        queuedFromPriorRun,
        SegmentAction.LOAD,
        null,
        Duration.standardSeconds(10),
        null
    ));
    final DruidServer server = createDruidServer(TIER1);
    server.addDataSegment(segment, profileForRevenue());
    final ServerHolder s1 = new ServerHolder(server.toImmutableDruidServer(), peon, false, 1, 1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 1));

    Assertions.assertFalse(params.getCoordinatorStats().hasStat(Stats.Segments.PARTIAL_RULE_REVERTED));
    Assertions.assertFalse(s1.getLoadingSegments().contains(segment));
  }

  @Test
  public void testBroadcastRuleRevertsPartialProfileReplicaInPlace()
  {
    // Replacing a partial-load rule with a broadcast rule reconciles through broadcastSegment, not replicateSegment.
    // loadBroadcastSegment returns early for a server that is already serving, so without an explicit revert the old
    // profile and its rule holds would survive indefinitely.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().broadcastSegment(segment);

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_RULE_REVERTED, TIER1, segment.getDataSource())
    );
    Assertions.assertTrue(s1.getLoadingSegments().contains(segment));
    Assertions.assertNull(
        ((TestLoadQueuePeon) s1.getPeon()).getProfileFor(segment),
        "the broadcast revert must carry no profile, same as on the replication path"
    );
    Assertions.assertFalse(
        stats.hasStat(Stats.Segments.ASSIGNED),
        "an in-place revert is not a new assignment"
    );
  }

  @Test
  public void testBroadcastRuleLeavesProfilelessReplicaAlone()
  {
    // The ordinary broadcast no-op must survive: a replica already serving without a profile needs nothing.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, null);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().broadcastSegment(segment);

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_RULE_REVERTED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.ASSIGNED));
    Assertions.assertTrue(s1.getLoadingSegments().isEmpty());
  }

  @Test
  public void testBroadcastRuleLoadsMissingReplicaWithoutRevert()
  {
    // A broadcast target that does not have the segment at all takes an ordinary assignment, and must not be counted
    // as a revert: the two branches are mutually exclusive because a freshly queued load stops the server from being
    // `isServingSegment`.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().broadcastSegment(segment);

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_RULE_REVERTED));
    Assertions.assertTrue(s1.getLoadingSegments().contains(segment));
  }

  @Test
  public void testRevertSkippedOnDecommissioningServer()
  {
    // A decommissioning server's replicas are on their way off it, so reloading them just to release rule holds is
    // wasted work on a server that is trying to shed load.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createDecommissioningServerWithLoaded(TIER1, segment, profileForRevenue());
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegment(segment, ImmutableMap.of(TIER1, 1));

    Assertions.assertFalse(params.getCoordinatorStats().hasStat(Stats.Segments.PARTIAL_RULE_REVERTED));
    Assertions.assertTrue(s1.getLoadingSegments().isEmpty());
  }

  @Test
  public void testFullFallbackLoadedBytesCountsAsMatching()
  {
    // s1 announced with a loaded profile whose loadedBytes equals the full segment size (historical was asked to
    // partial-load but fell back to full). The fingerprint matches the rule, so the rule is satisfied; no further
    // action.
    final DataSegment segment = createSegment();
    final PartialLoadProfile fullSizeLoaded = PartialLoadProfile.forLoaded(
        profileForRevenue().wrappedLoadSpec(),
        FP_REVENUE,
        segment.getSize()
    );
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, fullSizeLoaded);
    final ServerHolder s2 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    Assertions.assertFalse(params.getCoordinatorStats().hasStat(Stats.Segments.PARTIAL_ASSIGNED));
    Assertions.assertTrue(s2.getLoadingSegments().isEmpty());
  }

  @Test
  public void testFullLoadReplicaTreatedAsStaleAgainstPartialRule()
  {
    // s1 holds the segment as a regular full-load (no profile). Under a partial rule it counts as stale, and it is
    // still an in-place candidate: under virtual storage a queried full-load replica is already backed by a partial
    // cache entry that on-demand reads populated, so applying the rule there pins bundles that are largely resident
    // and avoids both a full download onto the empty s2 and the later drop of s1.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, null);
    final ServerHolder s2 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertFalse(
        stats.hasStat(Stats.Segments.PARTIAL_STALE_DROPPED),
        "Stale must not be dropped before matching has actually loaded"
    );
    Assertions.assertEquals(
        profileForRevenue(),
        ((TestLoadQueuePeon) s1.getPeon()).getProfileFor(segment),
        "the profileless stale replica is reloaded in place under the rule's fingerprint"
    );
    Assertions.assertTrue(s2.getLoadingSegments().isEmpty(), "no fresh download is needed on the empty server");
    Assertions.assertTrue(s1.getPeon().getSegmentsToDrop().isEmpty());
  }

  @Test
  public void testInPlaceReloadPreferredOverFreshLoadOnEmptyServer()
  {
    // Same preference, but with a stale *partial* replica rather than a full-load one, and with more empty servers
    // than the deficit: the only thing queued is the in-place reload on the server that already holds a footprint.
    final DataSegment segment = createSegment();
    final PartialLoadProfile usersProfile = PartialLoadProfile.forLoaded(
        Map.of("type", "partialProjection", "projections", List.of("users"), "fingerprint", FP_USERS),
        FP_USERS,
        512L
    );
    final ServerHolder stale = createServerWithLoaded(TIER1, segment, usersProfile);
    final ServerHolder empty1 = createServer(TIER1);
    final ServerHolder empty2 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, stale, empty1, empty2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(profileForRevenue(), ((TestLoadQueuePeon) stale.getPeon()).getProfileFor(segment));
    Assertions.assertTrue(empty1.getLoadingSegments().isEmpty());
    Assertions.assertTrue(empty2.getLoadingSegments().isEmpty());
  }

  @Test
  public void testInPlaceReloadsFirstThenFreshLoadsCoverTheRest()
  {
    // Deficit of 2 with only one stale replica to reload in place: the in-place reload covers one, and a fresh load
    // on an empty server covers the other. The second empty server stays untouched.
    final DataSegment segment = createSegment();
    final ServerHolder stale = createServerWithLoaded(TIER1, segment, staleProfileForUsers());
    final ServerHolder empty1 = createServer(TIER1);
    final ServerHolder empty2 = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, stale, empty1, empty2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 2));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(2L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(profileForRevenue(), ((TestLoadQueuePeon) stale.getPeon()).getProfileFor(segment));
    Assertions.assertEquals(
        1,
        empty1.getLoadingSegments().size() + empty2.getLoadingSegments().size(),
        "exactly one of the empty servers takes the remaining replica"
    );
  }

  @Test
  public void testFreshLoadCoversTheDeficitWhenTheInPlaceReloadCannotBeQueued()
  {
    // The in-place reload is preferred, but if queueing it on the stale server fails the deficit is still real and a
    // fresh candidate has to cover it. Without the fall-through the tier would sit under-replicated for the run while
    // an idle server was available.
    final DataSegment segment = createSegment();
    final DruidServer staleServer = createDruidServer(TIER1);
    staleServer.addDataSegment(segment, staleProfileForUsers());
    final ServerHolder stale =
        new ServerHolder(staleServer.toImmutableDruidServer(), new RefusingLoadQueuePeon());
    final ServerHolder empty = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, stale, empty).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertTrue(
        empty.getLoadingSegments().contains(segment),
        "the fresh candidate covers the deficit the refused in-place reload left"
    );
    Assertions.assertEquals(profileForRevenue(), ((TestLoadQueuePeon) empty.getPeon()).getProfileFor(segment));
    Assertions.assertTrue(
        stale.getPeon().getSegmentsToDrop().isEmpty(),
        "the stale replica keeps serving until the replacement lands"
    );
  }

  @Test
  public void testLoadQueueFullStaleServerIsReplacedByFreshLoad()
  {
    // A stale server already at its per-run load-queue budget is not an in-place candidate, so the empty server takes
    // the replacement instead of the tier stalling on a server that cannot accept the request.
    final DataSegment segment = createSegment();
    final DataSegment other = createSegment(Intervals.of("2020/2021"));
    final ServerHolder stale = createServerWithLoadedAndQueueLimit(TIER1, 1, staleProfileForUsers(), segment);
    // Consume the server's single load-queue slot so canReloadInPlace rejects it.
    stale.getPeon().loadSegment(other, SegmentAction.LOAD, null);
    Assertions.assertTrue(stale.startOperation(SegmentAction.LOAD, other));
    Assertions.assertTrue(stale.isLoadQueueFull());

    final ServerHolder empty = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, stale, empty).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertTrue(empty.getLoadingSegments().contains(segment));
    Assertions.assertNull(((TestLoadQueuePeon) stale.getPeon()).getProfileFor(segment));
  }

  @Test
  public void testDecommissioningStaleServerIsReplacedByFreshLoad()
  {
    // A decommissioning stale replica is on its way out, so reloading it in place would be wasted work. The fresh
    // load on the empty server is what satisfies the rule.
    final DataSegment segment = createSegment();
    final ServerHolder decommStale = createDecommissioningServerWithLoaded(TIER1, segment, staleProfileForUsers());
    final ServerHolder empty = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, decommStale, empty).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertTrue(empty.getLoadingSegments().contains(segment));
    Assertions.assertNull(((TestLoadQueuePeon) decommStale.getPeon()).getProfileFor(segment));
  }

  @Test
  public void testCancelledStaleInFlightOnLoadedServerIsReloadedInPlace()
  {
    // s1 both serves the segment under a stale fingerprint and has another stale load in flight on top of it, so it
    // classifies as stale-in-flight, not stale-loaded, and is missing from the in-place bucket at snapshot time.
    // Cancelling its load leaves it serving the segment, so it must be picked up as an in-place destination: the
    // fresh-load path filters on canLoadSegment, which rejects a server that already has the segment.
    final DataSegment segment = createSegment();
    final PartialLoadProfile usersProfile = PartialLoadProfile.forRequest(
        Map.of("type", "partialProjection", "projections", List.of("users"), "fingerprint", FP_USERS),
        FP_USERS
    );
    final DruidServer druidServer = createDruidServer(TIER1);
    druidServer.addDataSegment(segment, usersProfile);
    final TestLoadQueuePeon peon = new TestLoadQueuePeon();
    peon.addInFlightHolder(
        new SegmentHolder(segment, SegmentAction.LOAD, usersProfile, Duration.standardSeconds(10), null)
    );
    final ServerHolder s1 = new ServerHolder(druidServer.toImmutableDruidServer(), peon);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_STALE_CANCELLED, TIER1, segment.getDataSource())
    );
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()),
        "the cancelled slot is refilled in place rather than left empty"
    );
    Assertions.assertEquals(profileForRevenue(), peon.getProfileFor(segment));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.ASSIGN_SKIPPED));
  }

  @Test
  public void testStaleDroppedAfterMatchingLoadedSatisfiesRequirement()
  {
    // s1 has matching fingerprint already loaded (sufficient to satisfy required=1). s2 holds the segment as
    // full-load (stale). Reconciler should drop s2 in this run because s1's matching count already covers the
    // requirement.
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder s2 = createServerWithLoaded(TIER1, segment, null);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.PARTIAL_STALE_DROPPED, TIER1, segment.getDataSource()));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_ASSIGNED));
    Assertions.assertTrue(s2.getPeon().getSegmentsToDrop().contains(segment));
    Assertions.assertTrue(s1.getPeon().getSegmentsToDrop().isEmpty());
  }

  @Test
  public void testInPlaceReloadOnEveryStaleServer()
  {
    // Both servers hold the segment with mismatched fingerprints. Reconciler queues an in-place reload on each; the
    // historical swaps the rule on the cache entry it already has. matching count is still 0 in the same run, so
    // stale isn't dropped; but next run, after the loads land, the servers reclassify as matching.
    final DataSegment segment = createSegment();
    final PartialLoadProfile usersProfile = PartialLoadProfile.forLoaded(
        Map.of("type", "partialProjection", "projections", List.of("users"), "fingerprint", FP_USERS),
        FP_USERS,
        512L
    );
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, usersProfile);
    final ServerHolder s2 = createServerWithLoaded(TIER1, segment, usersProfile);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 2));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(2L, stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(profileForRevenue(), ((TestLoadQueuePeon) s1.getPeon()).getProfileFor(segment));
    Assertions.assertEquals(profileForRevenue(), ((TestLoadQueuePeon) s2.getPeon()).getProfileFor(segment));
    // Stale must NOT be dropped; matching hasn't loaded yet.
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_STALE_DROPPED));
  }

  @Test
  public void testDropsExcessMatchingReplicas()
  {
    // 2 matching replicas, required = 1. Reconciler drops the excess matching using the regular DROPPED stat (this
    // is the surplus path, not the stale path).
    final DataSegment segment = createSegment();
    final ServerHolder s1 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder s2 = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1, s2).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(1L, stats.getSegmentStat(Stats.Segments.DROPPED, TIER1, segment.getDataSource()));
    Assertions.assertEquals(
        1,
        s1.getPeon().getSegmentsToDrop().size() + s2.getPeon().getSegmentsToDrop().size()
    );
  }

  @Test
  public void testReplicateSegmentPartiallySkipsDecommissioningServer()
  {
    // Decommissioning server must not be picked as a load destination, just like the regular full-load path.
    final ServerHolder decommServer = createDecommissioningServer(TIER1);
    final ServerHolder activeServer = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, decommServer, activeServer).build();

    final DataSegment segment = createSegment();
    final PartialLoadProfile profile = profileForRevenue();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner().replicateSegmentPartially(segment, profile, ImmutableMap.of(TIER1, 1));

    Assertions.assertEquals(
        1L,
        params.getCoordinatorStats().getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource())
    );
    Assertions.assertTrue(decommServer.getLoadingSegments().isEmpty());
    Assertions.assertTrue(activeServer.getLoadingSegments().contains(segment));
    Assertions.assertEquals(profile, ((TestLoadQueuePeon) activeServer.getPeon()).getProfileFor(segment));
    Assertions.assertNull(((TestLoadQueuePeon) decommServer.getPeon()).getProfileFor(segment));
  }

  @Test
  public void testCancelledStaleInFlightIsNotReloadedOntoDecommissioningServer()
  {
    // The tier's only server is decommissioning and carries a stale-fingerprint in-flight load. Cancelling that load
    // frees its slot, but canLoadSegment still rejects the server, so nothing is queued back onto it.
    final DataSegment segment = createSegment();
    final PartialLoadProfile staleInFlightProfile = PartialLoadProfile.forRequest(
        Map.of(
            "type", "partialProjection",
            "projections", List.of("users"),
            "fingerprint", FP_USERS
        ),
        FP_USERS
    );
    final TestLoadQueuePeon peon = new TestLoadQueuePeon();
    peon.addInFlightHolder(new SegmentHolder(
        segment,
        SegmentAction.LOAD,
        staleInFlightProfile,
        Duration.standardSeconds(10),
        null
    ));
    final ServerHolder decommServer =
        new ServerHolder(createDruidServer(TIER1).toImmutableDruidServer(), peon, true);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, decommServer).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_STALE_CANCELLED, TIER1, segment.getDataSource()),
        "the stale in-flight load is still cancelled"
    );
    Assertions.assertEquals(
        0L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource()),
        "no partial load is queued on a decommissioning server"
    );
    Assertions.assertTrue(decommServer.getLoadingSegments().isEmpty());
    Assertions.assertNull(peon.getProfileFor(segment));
  }

  @Test
  public void testStaleInFlightCancelledAndReplaced()
  {
    // s1 has a stale-fingerprint load already in-flight (from a previous coordinator run with a different rule).
    // The current rule wants the revenue fingerprint. Reconciler cancels the stale in-flight on s1 and queues a
    // matching load (additive; same server, same slot).
    final DataSegment segment = createSegment();
    final PartialLoadProfile staleInFlightProfile = PartialLoadProfile.forRequest(
        Map.of(
            "type", "partialProjection",
            "projections", List.of("users"),
            "fingerprint", FP_USERS
        ),
        FP_USERS
    );
    final TestLoadQueuePeon peon = new TestLoadQueuePeon();
    // Pre-seed the peon with an in-flight stale load; simulates a previous coordinator run that queued the load
    // before the rule changed.
    peon.addInFlightHolder(new SegmentHolder(
        segment,
        SegmentAction.LOAD,
        staleInFlightProfile,
        Duration.standardSeconds(10),
        null
    ));
    final DruidServer druidServer = createDruidServer(TIER1);
    final ServerHolder s1 = new ServerHolder(druidServer.toImmutableDruidServer(), peon);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, s1).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_STALE_CANCELLED, TIER1, segment.getDataSource())
    );
    Assertions.assertEquals(
        1L,
        stats.getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource())
    );
    Assertions.assertEquals(profileForRevenue(), peon.getProfileFor(segment));
  }

  @Test
  public void testForeverPartialLoadRuleEndToEndThreadsProfile()
  {
    // Run the full rule.run() → assigner.replicateSegmentPartially() → peon path with a real matcher that resolves
    // to a wrapped projection load spec on a segment carrying the matching projection.
    final ServerHolder server = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, server).build();

    final DataSegment segment = segmentWithProjections(List.of("revenue", "users"));
    final PartialLoadRule rule = new ForeverPartialLoadRule(
        ImmutableMap.of(TIER1, 1),
        null,
        new ExactProjectionPartialLoadMatcher(List.of("revenue")),
        null
    );

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    rule.run(segment, params.getSegmentAssigner());

    Assertions.assertEquals(
        1L,
        params.getCoordinatorStats().getSegmentStat(Stats.Segments.PARTIAL_ASSIGNED, TIER1, segment.getDataSource())
    );
    final PartialLoadProfile profile = ((TestLoadQueuePeon) server.getPeon()).getProfileFor(segment);
    Assertions.assertNotNull(profile, "Matcher matched, profile should be threaded");
    Assertions.assertEquals("partialProjection", profile.wrappedLoadSpec().get("type"));
    Assertions.assertEquals(List.of("revenue"), profile.wrappedLoadSpec().get("projections"));
    Assertions.assertTrue(profile.fingerprint().startsWith("v1:"));
    Assertions.assertNull(profile.loadedBytes(), "Outbound request profile should not carry loadedBytes");
  }

  @Test
  public void testForeverPartialLoadRuleEndToEndLoadOnDemandFallback()
  {
    // Matcher does not apply; LOAD_ON_DEMAND onCannotMatch (the default) → run() routes through replicateSegment, so
    // the peon must not see a profile and the stat is the regular ASSIGNED. A cluster-group matcher supplies the
    // non-match: projection matchers always apply, falling back to a base-table load.
    final ServerHolder server = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, server).build();

    final DataSegment segment = segmentWithProjections(List.of("users"));
    final PartialLoadRule rule = new ForeverPartialLoadRule(
        ImmutableMap.of(TIER1, 1),
        null,
        new WildcardClusterGroupPartialLoadMatcher(List.of(ImmutableMap.of("tenant", "acme")), null),
        CannotMatchBehavior.LOAD_ON_DEMAND
    );

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    rule.run(segment, params.getSegmentAssigner());

    Assertions.assertEquals(
        1L,
        params.getCoordinatorStats().getSegmentStat(Stats.Segments.ASSIGNED, TIER1, segment.getDataSource())
    );
    Assertions.assertTrue(server.getLoadingSegments().contains(segment));
    Assertions.assertNull(
        ((TestLoadQueuePeon) server.getPeon()).getProfileFor(segment),
        "Full-load fallback must not thread a profile to the peon"
    );
  }

  @Test
  public void testMoveOfPartialReplicaCarriesProfileToDestination()
  {
    // Balancing a partial replica must move the same parts of the segment. Without the profile the destination
    // downloads the whole segment, and the reconciler then has to replace it with a partial replica on a later run.
    final DataSegment segment = createSegment();
    final ServerHolder source = createDecommissioningServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder destination = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, source, destination).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    final boolean moved = params.getSegmentAssigner().moveSegment(segment, source, List.of(destination));

    Assertions.assertTrue(moved);
    Assertions.assertEquals(SegmentAction.MOVE_TO, destination.getActionOnSegment(segment));
    final PartialLoadProfile queued = ((TestLoadQueuePeon) destination.getPeon()).getProfileFor(segment);
    Assertions.assertNotNull(queued, "Move destination should be asked for the same parts the source holds");
    Assertions.assertEquals(FP_REVENUE, queued.fingerprint());
  }

  @Test
  public void testMoveOfInFlightPartialLoadCarriesProfileToDestination()
  {
    // The source's load has not completed yet, so the move cancels it and loads on the destination instead. The
    // profile lives on the peon's in-flight holder, and cancelling the operation clears it from the source, so it
    // has to be read before the cancellation.
    final DataSegment segment = createSegment();
    final TestLoadQueuePeon sourcePeon = new TestLoadQueuePeon();
    sourcePeon.addInFlightHolder(new SegmentHolder(
        segment,
        SegmentAction.LOAD,
        profileForRevenue(),
        Duration.standardSeconds(10),
        null
    ));
    final ServerHolder source = new ServerHolder(createDruidServer(TIER1).toImmutableDruidServer(), sourcePeon, true);
    final ServerHolder destination = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, source, destination).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    final boolean moved = params.getSegmentAssigner().moveSegment(segment, source, List.of(destination));

    Assertions.assertTrue(moved);
    final PartialLoadProfile queued = ((TestLoadQueuePeon) destination.getPeon()).getProfileFor(segment);
    Assertions.assertNotNull(queued, "Cancelled in-flight partial load should be reissued to the destination");
    Assertions.assertEquals(FP_REVENUE, queued.fingerprint());
  }

  @Test
  public void testMoveOfFullLoadReplicaCarriesNoProfile()
  {
    final DataSegment segment = createSegment();
    final ServerHolder source = createDecommissioningServerWithLoaded(TIER1, segment, null);
    final ServerHolder destination = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, source, destination).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    final boolean moved = params.getSegmentAssigner().moveSegment(segment, source, List.of(destination));

    Assertions.assertTrue(moved);
    Assertions.assertEquals(SegmentAction.MOVE_TO, destination.getActionOnSegment(segment));
    Assertions.assertNull(
        ((TestLoadQueuePeon) destination.getPeon()).getProfileFor(segment),
        "Moving a regular full-load replica must not thread a profile"
    );
  }

  @Test
  public void testNoExtraReplicaWhileMoveIsInFlight()
  {
    // A move queued by a previous run is still in flight: the source is marked to drop (MOVE_FROM) and the
    // destination has a MOVE_TO carrying the profile cloned from the source. The move is the tier's one replica, so
    // the reconciler must leave the spare server alone; assigning to it here would make every balancer move churn
    // an extra load and then a drop.
    final DataSegment segment = createSegment();
    final ServerHolder source = moveSourceOf(segment, profileForRevenue());
    final ServerHolder destination = moveDestinationOf(segment, profileForRevenue().asCloneRequest());
    final ServerHolder spare = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, source, destination, spare).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_ASSIGNED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.DROPPED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_STALE_DROPPED));
    Assertions.assertTrue(spare.getLoadingSegments().isEmpty());
  }

  @Test
  public void testNoExtraReplicaWhenMoveIsPendingItsDrop()
  {
    // During a segment move, after the destination has finished loading and announced the matching fingerprint,
    // the source is still marked to drop. The destination alone satisfies the replica requirement and no further action
    // should be taken.
    final DataSegment segment = createSegment();
    final ServerHolder source = moveSourceOf(segment, profileForRevenue());
    final ServerHolder destination = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder spare = createServer(TIER1);
    final DruidCluster cluster = DruidCluster.builder().addTier(TIER1, source, destination, spare).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_ASSIGNED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.DROPPED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_STALE_DROPPED));
    Assertions.assertTrue(spare.getLoadingSegments().isEmpty());
  }

  @Test
  public void testMoveOfStaleReplicaDoesNotDisturbMatchingReplica()
  {
    // A stale replica is being moved (the rule changed after the move was queued) while a matching replica serves
    // the requirement elsewhere. The move is counted at its destination and by its own fingerprint, so it neither
    // satisfies nor subtracts from the matching count: nothing to load, and nothing to drop until the move lands.
    final DataSegment segment = createSegment();
    final PartialLoadProfile usersProfile = PartialLoadProfile.forRequest(
        Map.of("type", "partialProjection", "projections", List.of("users"), "fingerprint", FP_USERS),
        FP_USERS
    );
    final ServerHolder source = moveSourceOf(segment, usersProfile);
    final ServerHolder destination = moveDestinationOf(segment, usersProfile);
    final ServerHolder matching = createServerWithLoaded(TIER1, segment, profileForRevenue());
    final ServerHolder spare = createServer(TIER1);
    final DruidCluster cluster =
        DruidCluster.builder().addTier(TIER1, source, destination, matching, spare).build();

    final DruidCoordinatorRuntimeParams params = makeRuntimeParams(cluster, segment);
    params.getSegmentAssigner()
          .replicateSegmentPartially(segment, profileForRevenue(), ImmutableMap.of(TIER1, 1));

    final CoordinatorRunStats stats = params.getCoordinatorStats();
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_ASSIGNED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.DROPPED));
    Assertions.assertFalse(stats.hasStat(Stats.Segments.PARTIAL_STALE_DROPPED));
    Assertions.assertTrue(spare.getLoadingSegments().isEmpty());
    Assertions.assertTrue(matching.getPeon().getSegmentsToDrop().isEmpty());
  }

  private DruidCoordinatorRuntimeParams makeRuntimeParams(DruidCluster cluster, DataSegment... segments)
  {
    return makeRuntimeParams(
        cluster,
        CoordinatorDynamicConfig.builder()
                                .withSmartSegmentLoading(false)
                                .withUseRoundRobinSegmentAssignment(false),
        segments
    );
  }

  private DruidCoordinatorRuntimeParams makeRuntimeParams(
      DruidCluster cluster,
      CoordinatorDynamicConfig.Builder dynamicConfig,
      DataSegment... segments
  )
  {
    return DruidCoordinatorRuntimeParams
        .builder()
        .withDruidCluster(cluster)
        .withBalancerStrategy(balancerStrategy)
        .withUsedSegments(segments)
        .withDynamicConfigs(dynamicConfig.build())
        .withSegmentAssignerUsing(loadQueueManager)
        .build();
  }

  private DruidServer createDruidServer(String tier)
  {
    final String serverName = "hist_" + tier + "_" + serverId.incrementAndGet();
    return new DruidServer(serverName, serverName, null, 10L << 30, null, ServerType.HISTORICAL, tier, 0);
  }

  /**
   * Creates a server that announces {@code deepStoragePathCacheEntries}, for tests exercising assignment preference
   * by matching load spec.
   */
  private DruidServer createDruidServerAnnouncingDeepStoragePathCacheEntries(String tier)
  {
    final String serverName = "hist_" + tier + "_" + serverId.incrementAndGet();
    return new DruidServer(
        new DruidServerMetadata(serverName, serverName, null, 10L << 30, null, ServerType.HISTORICAL, tier, 0, true)
    );
  }

  private ServerHolder createServer(String tier, DataSegment... segments)
  {
    final DruidServer server = createDruidServer(tier);
    for (DataSegment segment : segments) {
      server.addDataSegment(segment);
    }
    return new ServerHolder(server.toImmutableDruidServer(), new TestLoadQueuePeon());
  }

  /**
   * Creates a server that already serves the given segment. If {@code profile} is non-null, the segment is announced
   * with that partial-load profile attached (matching/stale/full-fallback depending on the test's needs); if
   * {@code profile} is null, the segment is loaded as a regular full-load.
   */
  private ServerHolder createServerWithLoaded(String tier, DataSegment segment, @Nullable PartialLoadProfile profile)
  {
    final DruidServer server = createDruidServer(tier);
    server.addDataSegment(segment, profile);
    return new ServerHolder(server.toImmutableDruidServer(), new TestLoadQueuePeon());
  }

  /**
   * Creates a server announcing {@code deepStoragePathCacheEntries} that already serves the given segment.
   */
  private ServerHolder createServerWithLoadedAnnouncingDeepStoragePathCacheEntries(
      String tier,
      DataSegment segment,
      @Nullable PartialLoadProfile profile
  )
  {
    final DruidServer server = createDruidServerAnnouncingDeepStoragePathCacheEntries(tier);
    server.addDataSegment(segment, profile);
    return new ServerHolder(server.toImmutableDruidServer(), new TestLoadQueuePeon());
  }

  /**
   * Creates a server that already serves every given segment under {@code profile}, with its load queue capped at
   * {@code maxSegmentsInLoadQueue} so tests can observe the budget being exhausted.
   */
  private ServerHolder createServerWithLoadedAndQueueLimit(
      String tier,
      int maxSegmentsInLoadQueue,
      @Nullable PartialLoadProfile profile,
      DataSegment... segments
  )
  {
    final DruidServer server = createDruidServer(tier);
    for (DataSegment segment : segments) {
      server.addDataSegment(segment, profile);
    }
    return new ServerHolder(
        server.toImmutableDruidServer(),
        new TestLoadQueuePeon(),
        false,
        maxSegmentsInLoadQueue,
        1
    );
  }

  /**
   * Creates the source server of a move queued by a previous coordinator run: it still serves the segment (under
   * {@code profile}) and is marked to drop, which the ServerHolder reads back as a MOVE_FROM.
   */
  private ServerHolder moveSourceOf(DataSegment segment, @Nullable PartialLoadProfile profile)
  {
    final DruidServer server = createDruidServer(TIER1);
    server.addDataSegment(segment, profile);
    final MarkToDropPeon peon = new MarkToDropPeon();
    peon.markSegmentToDrop(segment);
    return new ServerHolder(server.toImmutableDruidServer(), peon);
  }

  /**
   * Creates the destination server of a move queued by a previous coordinator run: a MOVE_TO sits in its queue,
   * carrying the profile cloned from the move's source.
   */
  private ServerHolder moveDestinationOf(DataSegment segment, @Nullable PartialLoadProfile profile)
  {
    final TestLoadQueuePeon peon = new TestLoadQueuePeon();
    peon.addInFlightHolder(
        new SegmentHolder(segment, SegmentAction.MOVE_TO, profile, org.joda.time.Duration.standardSeconds(10), null)
    );
    return new ServerHolder(createDruidServer(TIER1).toImmutableDruidServer(), peon);
  }

  private ServerHolder createDecommissioningServer(String tier)
  {
    return new ServerHolder(createDruidServer(tier).toImmutableDruidServer(), new TestLoadQueuePeon(), true);
  }

  /**
   * Creates a decommissioning server that already serves the given segment, announced with {@code profile} when it is
   * non-null. Decommissioning keeps the server out of its own move-destination candidates, so the move has exactly
   * one place to go.
   */
  private ServerHolder createDecommissioningServerWithLoaded(
      String tier,
      DataSegment segment,
      @Nullable PartialLoadProfile profile
  )
  {
    final DruidServer server = createDruidServer(tier);
    server.addDataSegment(segment, profile);
    return new ServerHolder(server.toImmutableDruidServer(), new TestLoadQueuePeon(), true);
  }

  private static DataSegment createSegment()
  {
    return DataSegment
        .builder(SegmentId.of(TestDataSource.WIKI, Intervals.of("2024/2025"), DateTimes.nowUtc().toString(), null))
        .loadSpec(Map.of("type", "local", "path", "/var/druid/segments/foo"))
        .dimensions(Collections.emptyList())
        .metrics(Collections.emptyList())
        .size(0)
        .build();
  }

  /**
   * A segment over a specific interval, for tests that need several distinct segments of the same datasource.
   */
  private static DataSegment createSegment(Interval interval)
  {
    return DataSegment
        .builder(SegmentId.of(TestDataSource.WIKI, interval, "v1", null))
        .loadSpec(Map.of("type", "local", "path", "/var/druid/segments/foo"))
        .dimensions(Collections.emptyList())
        .metrics(Collections.emptyList())
        .size(0)
        .build();
  }

  private static DataSegment segmentWithProjections(List<String> projections)
  {
    return DataSegment
        .builder(SegmentId.of(TestDataSource.WIKI, Intervals.of("2024/2025"), DateTimes.nowUtc().toString(),
                              new NumberedShardSpec(0, 0)))
        .loadSpec(Map.of("type", "local", "path", "/var/druid/segments/foo"))
        .projections(projections)
        .size(0)
        .build();
  }

  /**
   * Peon that refuses every load, the way the real peon surfaces an error while queueing. {@link
   * SegmentLoadQueueManager#loadSegment} catches it, rolls the operation back off the {@link ServerHolder} and
   * reports the destination as unusable.
   */
  private static class RefusingLoadQueuePeon extends TestLoadQueuePeon
  {
    @Override
    public void loadSegment(
        DataSegment segment,
        SegmentAction action,
        @Nullable PartialLoadProfile profile,
        @Nullable LoadPeonCallback callback
    )
    {
      throw new IllegalStateException("Cannot queue segment[" + segment.getId() + "]");
    }
  }

  /**
   * Peon that records the segments marked to drop, so that a move source shows up as MOVE_FROM in the
   * {@link ServerHolder}'s queue the way the real peon reports it.
   */
  private static class MarkToDropPeon extends TestLoadQueuePeon
  {
    private final Set<DataSegment> markedToDrop = new HashSet<>();

    @Override
    public void markSegmentToDrop(DataSegment segment)
    {
      markedToDrop.add(segment);
    }

    @Override
    public void unmarkSegmentToDrop(DataSegment segment)
    {
      markedToDrop.remove(segment);
    }

    @Override
    public Set<DataSegment> getSegmentsMarkedToDrop()
    {
      return markedToDrop;
    }
  }

  /**
   * A loaded profile under a fingerprint the tests' rule never asks for, i.e. a stale <em>partial</em> replica. A
   * stale replica announcing no profile at all is an in-place candidate too, this just exercises the partial-to-
   * partial swap specifically.
   */
  private static PartialLoadProfile staleProfileForUsers()
  {
    return PartialLoadProfile.forLoaded(
        Map.of("type", "partialProjection", "projections", List.of("users"), "fingerprint", FP_USERS),
        FP_USERS,
        512L
    );
  }

  private static PartialLoadProfile profileForRevenue()
  {
    return PartialLoadProfile.forRequest(
        Map.of(
            "type", "partialProjection",
            "delegate", Map.of("type", "local", "path", "/var/druid/segments/foo"),
            "projections", List.of("revenue"),
            "fingerprint", FP_REVENUE
        ),
        FP_REVENUE
    );
  }
}
