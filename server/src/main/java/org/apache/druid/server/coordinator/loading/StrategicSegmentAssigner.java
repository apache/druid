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

import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import org.apache.druid.client.DruidServer;
import org.apache.druid.server.coordinator.DruidCluster;
import org.apache.druid.server.coordinator.ServerHolder;
import org.apache.druid.server.coordinator.balancer.BalancerStrategy;
import org.apache.druid.server.coordinator.rules.SegmentActionHandler;
import org.apache.druid.server.coordinator.stats.CoordinatorRunStats;
import org.apache.druid.server.coordinator.stats.CoordinatorStat;
import org.apache.druid.server.coordinator.stats.Dimension;
import org.apache.druid.server.coordinator.stats.RowKey;
import org.apache.druid.server.coordinator.stats.Stats;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Used by the coordinator in each run for segment loading, dropping, balancing
 * and broadcasting.
 * <p>
 * An instance of this class is freshly created for each coordinator run.
 */
@NotThreadSafe
public class StrategicSegmentAssigner implements SegmentActionHandler
{
  private final SegmentLoadQueueManager loadQueueManager;
  private final DruidCluster cluster;
  private final CoordinatorRunStats stats;
  private final SegmentReplicaCountMap replicaCountMap;
  private final ReplicationThrottler replicationThrottler;
  private final RoundRobinServerSelector serverSelector;
  private final BalancerStrategy strategy;

  private final Set<String> allTiersInCluster;

  private final boolean useRoundRobinAssignment;
  private final boolean preferAssignmentBySegmentLoadSpec;
  private final Map<String, Set<String>> historicalTierAliases;
  private final Map<String, String> tierToAliasName;

  private final Map<String, Set<String>> datasourceToInvalidLoadTiers = new HashMap<>();
  private final Map<String, Integer> tierToHistoricalCount = new HashMap<>();
  private final Map<String, Set<SegmentId>> segmentsToDelete = new HashMap<>();
  private final Map<String, Set<DataSegment>> segmentsWithZeroRequiredReplicas = new HashMap<>();
  private final Set<DataSegment> broadcastSegments = new HashSet<>();

  public StrategicSegmentAssigner(
      SegmentLoadQueueManager loadQueueManager,
      DruidCluster cluster,
      BalancerStrategy strategy,
      SegmentLoadingConfig loadingConfig,
      CoordinatorRunStats stats
  )
  {
    this.stats = stats;
    this.cluster = cluster;
    this.strategy = strategy;
    this.loadQueueManager = loadQueueManager;
    this.allTiersInCluster = Set.copyOf(cluster.getTierNames());
    this.preferAssignmentBySegmentLoadSpec = loadingConfig.isPreferAssignmentBySegmentLoadSpec();
    this.replicaCountMap = SegmentReplicaCountMap.create(cluster, preferAssignmentBySegmentLoadSpec);
    this.replicationThrottler = createReplicationThrottler(cluster, loadingConfig);
    this.useRoundRobinAssignment = loadingConfig.isUseRoundRobinSegmentAssignment();
    this.serverSelector = useRoundRobinAssignment ? new RoundRobinServerSelector(cluster) : null;
    this.historicalTierAliases = loadingConfig.getHistoricalTierAliases();
    this.tierToAliasName = loadingConfig.getTierToAliasName();

    cluster.getManagedHistoricals().forEach(
        (tier, historicals) -> tierToHistoricalCount.put(tier, historicals.size())
    );
  }

  public SegmentReplicationStatus getReplicationStatus()
  {
    return replicaCountMap.toReplicationStatus();
  }

  public Map<String, Set<SegmentId>> getSegmentsToDelete()
  {
    return segmentsToDelete;
  }

  public Map<String, Set<DataSegment>> getSegmentsWithZeroRequiredReplicas()
  {
    return segmentsWithZeroRequiredReplicas;
  }

  public Map<String, Set<String>> getDatasourceToInvalidLoadTiers()
  {
    return datasourceToInvalidLoadTiers;
  }

  /**
   * Moves the given segment from the source server to an eligible destination
   * server.
   * <p>
   * An eligible destination server must:
   * <ul>
   *   <li>be present in the given list of destination servers</li>
   *   <li>belong to the same tier as the source server</li>
   *   <li>not already be serving or loading a replica of the segment</li>
   *   <li>have enough space to load the segment</li>
   * </ul>
   * <p>
   * The segment is not moved if:
   * <ul>
   *   <li>there is no eligible destination server</li>
   *   <li>or segment is already optimally placed</li>
   *   <li>or some other error occurs</li>
   * </ul>
   */
  public boolean moveSegment(
      DataSegment segment,
      ServerHolder sourceServer,
      List<ServerHolder> destinationServers
  )
  {
    final String tier = sourceServer.getServer().getTier();
    final List<ServerHolder> eligibleDestinationServers =
        destinationServers.stream()
                          .filter(s -> s.getServer().getTier().equals(tier))
                          .filter(s -> s.canLoadSegment(segment))
                          .collect(Collectors.toList());

    if (eligibleDestinationServers.isEmpty()) {
      incrementSkipStat(Stats.Segments.MOVE_SKIPPED, "No eligible server", segment, sourceServer);
      return false;
    }

    // If the source server is not decommissioning, move can be skipped if the
    // segment is already optimally placed
    if (!sourceServer.isDecommissioning()) {
      eligibleDestinationServers.add(sourceServer);
    }

    final ServerHolder destination =
        strategy.findDestinationServerToMoveSegment(segment, sourceServer, eligibleDestinationServers);

    if (destination == null || destination.getServer().equals(sourceServer.getServer())) {
      incrementSkipStat(Stats.Segments.MOVE_SKIPPED, "Optimally placed", segment, sourceServer);
      return false;
    } else if (moveSegment(segment, sourceServer, destination)) {
      incrementStat(Stats.Segments.MOVED, segment, tier, 1);
      return true;
    } else {
      incrementSkipStat(Stats.Segments.MOVE_SKIPPED, "Encountered error", segment, sourceServer);
      return false;
    }
  }

  /**
   * Moves the given segment from serverA to serverB.
   * <p>
   * If the segment on serverA is a partial load, the partial loadprofile is used to create the request to load
   * the segment on serverB, ensuring that an equivalent partial load is loaded on serverB.
   */
  private boolean moveSegment(DataSegment segment, ServerHolder serverA, ServerHolder serverB)
  {
    final String tier = serverA.getServer().getTier();

    final PartialLoadProfile profile = serverA.getProjectedProfile(segment);
    final PartialLoadProfile request = profile == null ? null : profile.asCloneRequest();

    if (serverA.isLoadingSegment(segment)) {
      // Cancel the load on serverA and load on serverB instead
      if (serverA.cancelLoad(segment)) {
        int loadedCountOnTier = replicaCountMap.get(segment.getId(), tier)
                                               .loadedNotDropping();
        if (loadedCountOnTier >= 1) {
          return replicateSegment(segment, serverB, request);
        } else {
          return loadSegment(segment, serverB, request);
        }
      }

      // Could not cancel load, let the segment load on serverA and count it as unmoved
      return false;
    } else if (serverA.isServingSegment(segment)) {
      return loadQueueManager.moveSegment(segment, serverA, serverB, request);
    } else {
      return false;
    }
  }

  /**
   * Resolves alias tiers in the given tier-to-replica-count map. For each tier
   * that is a key in {@link #historicalTierAliases}, the entry is replaced by
   * one entry per alias value — each receiving the same replica count. The alias
   * key itself is treated as a virtual tier and is not kept in the result. Tiers
   * not present in {@link #historicalTierAliases} are passed through unchanged.
   * Explicit counts already present in the map are not overwritten by alias expansion.
   */
  private Map<String, Integer> expandWithAliases(Map<String, Integer> tierToReplicaCount)
  {
    if (historicalTierAliases.isEmpty()) {
      return tierToReplicaCount;
    }

    final Map<String, Integer> expanded = new HashMap<>();
    tierToReplicaCount.forEach((tier, replicaCount) -> {
      final Set<String> aliases = historicalTierAliases.get(tier);
      if (aliases != null) {
        // tier is a virtual alias key — replace it with its real tiers
        aliases.forEach(alias -> expanded.putIfAbsent(alias, replicaCount));
      } else {
        expanded.put(tier, replicaCount);
      }
    });
    return expanded;
  }

  @Override
  public void replicateSegment(DataSegment segment, Map<String, Integer> tierToReplicaCount)
  {
    final Map<String, Integer> effectiveTierToReplicaCount = expandWithAliases(tierToReplicaCount);

    if (effectiveTierToReplicaCount.isEmpty()) {
      // Track the counts for a segment even if it requires 0 replicas on all tiers
      replicaCountMap.computeIfAbsent(segment.getId(), DruidServer.DEFAULT_TIER);
    } else {
      // Identify empty tiers and determine total required replicas
      effectiveTierToReplicaCount.forEach((tier, requiredReplicas) -> {
        reportTierCapacityStats(segment, requiredReplicas, tier);

        SegmentReplicaCount replicaCount = replicaCountMap.computeIfAbsent(segment.getId(), tier);
        replicaCount.setRequired(requiredReplicas, tierToHistoricalCount.getOrDefault(tier, 0));

        if (!allTiersInCluster.contains(tier)) {
          datasourceToInvalidLoadTiers.computeIfAbsent(segment.getDataSource(), ds -> new HashSet<>())
                                      .add(tier);
        }
      });
    }

    SegmentReplicaCount replicaCountInCluster = replicaCountMap.getTotal(segment.getId());
    if (replicaCountInCluster.required() <= 0) {
      segmentsWithZeroRequiredReplicas
          .computeIfAbsent(segment.getDataSource(), ds -> new HashSet<>())
          .add(segment);
    }

    final int replicaSurplus = replicaCountInCluster.loadedNotDropping()
                               - replicaCountInCluster.requiredAndLoadable();

    // Update replicas in every tier
    int dropsQueued = 0;
    for (String tier : allTiersInCluster) {
      dropsQueued += updateReplicasInTier(
          segment,
          tier,
          effectiveTierToReplicaCount.getOrDefault(tier, 0),
          replicaSurplus - dropsQueued
      );
    }
  }

  /**
   * Fingerprint-aware partial-load reconciler. Mirrors {@link #replicateSegment} for replica-count and surplus
   * accounting, but per-tier the load/drop decisions are made by classifying replicas as matching or stale relative
   * to the requested {@link PartialLoadProfile#fingerprint()} and applying the load-then-drop swap pattern: stale
   * replicas keep serving until matching replicas have actually loaded.
   */
  @Override
  public void replicateSegmentPartially(
      DataSegment segment,
      PartialLoadProfile profile,
      Map<String, Integer> tierToReplicaCount
  )
  {
    final Map<String, Integer> effectiveTierToReplicaCount = expandWithAliases(tierToReplicaCount);

    if (effectiveTierToReplicaCount.isEmpty()) {
      replicaCountMap.computeIfAbsent(segment.getId(), DruidServer.DEFAULT_TIER);
    } else {
      effectiveTierToReplicaCount.forEach((tier, requiredReplicas) -> {
        reportTierCapacityStats(segment, requiredReplicas, tier);

        SegmentReplicaCount replicaCount = replicaCountMap.computeIfAbsent(segment.getId(), tier);
        replicaCount.setRequired(requiredReplicas, tierToHistoricalCount.getOrDefault(tier, 0));

        if (!allTiersInCluster.contains(tier)) {
          datasourceToInvalidLoadTiers.computeIfAbsent(segment.getDataSource(), ds -> new HashSet<>())
                                      .add(tier);
        }
      });
    }

    final SegmentReplicaCount replicaCountInCluster = replicaCountMap.getTotal(segment.getId());
    if (replicaCountInCluster.required() <= 0) {
      segmentsWithZeroRequiredReplicas
          .computeIfAbsent(segment.getDataSource(), ds -> new HashSet<>())
          .add(segment);
    }

    final int replicaSurplus = replicaCountInCluster.loadedNotDropping()
                               - replicaCountInCluster.requiredAndLoadable();

    int dropsQueued = 0;
    for (String tier : allTiersInCluster) {
      dropsQueued += updateReplicasInTierPartial(
          segment,
          profile,
          tier,
          effectiveTierToReplicaCount.getOrDefault(tier, 0),
          replicaSurplus - dropsQueued
      );
    }
  }

  /**
   * Per-tier reconciliation under the partial-load model; partial load equivalent of
   * {@link #updateReplicasInTier(DataSegment, String, int, int)}
   *
   * <h3>Algorithm</h3>
   * <ol>
   *   <li><b>Classify.</b> Build {@link PartialSegmentStatusInTier} for this tier; every server falls into at most
   *       one of: matching-loaded, stale-loaded (optionally also eligible-for-in-place-reload),
   *       matching-in-flight, stale-in-flight, eligible-for-fresh-load, or unclassified (drop or move source
   *       pending; see {@link PartialSegmentStatusInTier#classify} for why). Matching means the announced
   *       fingerprint equals this request's fingerprint; stale is anything else, including a non-profile regular
   *       full-load replica. A balancer move counts once, at its destination.</li>
   *   <li><b>Compute matching count:</b> matching-loaded + matching-in-flight. Unlike
   *       {@link #updateReplicasInTier}, no {@link SegmentReplicaCount#moveCompletedPendingDrop()} correction is
   *       needed, because the classification never counts both endpoints of a move.</li>
   *   <li><b>If matching count is short of {@code requiredReplicas}</b> (deficit):
   *     <ol type="a">
   *       <li>Cancel stale-in-flight loads to free their slots. Canceled servers become same-run load destinations.
   *           </li>
   *       <li>Queue matching partial-load requests up to the deficit. Destination preference order, applied in
   *           {@link #loadPartialReplicas}:
   *           <ol>
   *             <li>Stale-loaded servers eligible for an in-place reload: the historical swaps the rule on the cache
   *                 entry it already has, so only the delta the new fingerprint adds is downloaded, the replica
   *                 keeps serving throughout, and the stale replica retires itself instead of needing a drop.
   *                 Same-run dedup is enforced by {@link ServerHolder#startOperation}, which rejects a second
   *                 queue attempt on a server whose segment is already queued.</li>
   *             <li>Empty servers, and servers whose stale-in-flight load we just canceled in (a), ordered by the
   *                 balancer strategy. These download the whole request from deep storage.</li>
   *           </ol>
   *       </li>
   *     </ol>
   *   </li>
   *   <li><b>If matching count exceeds requirement</b> (surplus): drop the excess like the full-load surplus
   *       path.</li>
   *   <li><b>Drop stale-loaded replicas</b> only when the count of <em>actually-loaded</em> matching replicas
   *       already meets the requirement. This preserves availability across the swap: stale replicas keep serving
   *       until matching replicas have completed loading and announced, then get dropped. The
   *       {@code maxReplicasToDrop} budget caps how many drops we queue per coordinator run to avoid drop
   *       storms. A stale replica this run just queued an in-place reload on is never dropped here even though the
   *       classification snapshot still lists it as stale-loaded: reloads are only queued under a deficit, and a
   *       deficit means matching-loaded is below the requirement, which is exactly what this gate tests.</li>
   * </ol>
   *
   * <h3>Returns</h3>
   * Total number of drop operations queued on this tier (matching surplus + stale), used to budget cross-tier drop
   * pressure across subsequent tier reconciliations in the same run.
   */
  private int updateReplicasInTierPartial(
      DataSegment segment,
      PartialLoadProfile profile,
      String tier,
      int requiredReplicas,
      int maxReplicasToDrop
  )
  {
    final SegmentReplicaCount replicaCountOnTier = replicaCountMap.get(segment.getId(), tier);
    final int movingReplicas = replicaCountOnTier.moving();

    final PartialSegmentStatusInTier status = new PartialSegmentStatusInTier(
        segment,
        profile.fingerprint(),
        cluster.getManagedHistoricalsByTier(tier)
    );

    final int matchingProjected = status.getMatchingLoaded().size()
                                  + status.getMatchingInFlight().size();
    final boolean shouldCancelMoves = requiredReplicas == 0 && movingReplicas > 0;

    // If everything's already in shape and no stale work, fast-exit.
    if (matchingProjected == requiredReplicas
        && !shouldCancelMoves
        && status.getStaleInFlight().isEmpty()
        && (status.getStaleLoaded().isEmpty() || status.getMatchingLoaded().size() < requiredReplicas)) {
      return 0;
    }

    if (shouldCancelMoves) {
      // Convert to SegmentStatusInTier for the existing cancelOperations move-cancel helper.
      final SegmentStatusInTier vanillaStatus =
          new SegmentStatusInTier(segment, cluster.getManagedHistoricalsByTier(tier));
      cancelOperations(SegmentAction.MOVE_TO, movingReplicas, segment, vanillaStatus);
      cancelOperations(SegmentAction.MOVE_FROM, movingReplicas, segment, vanillaStatus);
    }

    // Cancel stale in-flight: when there's a matching deficit we want their slots back; when requirement is 0 we
    // want them gone unconditionally so we don't realize a stale fingerprint nobody asked for. Canceled servers
    // become eligible for a fresh matching load later in this same run.
    final int matchingDeficit = requiredReplicas - matchingProjected;
    final List<ServerHolder> canceledStaleServers = new ArrayList<>();
    if (matchingDeficit > 0 || requiredReplicas == 0) {
      final int toCancel = requiredReplicas == 0 ? status.getStaleInFlight().size() : matchingDeficit;
      cancelLoadsOnServers(segment, status.getStaleInFlight(), toCancel, canceledStaleServers);
      if (!canceledStaleServers.isEmpty()) {
        incrementStat(Stats.Segments.PARTIAL_STALE_CANCELLED, segment, tier, canceledStaleServers.size());
      }
    }

    // Queue fresh matching loads to fill the deficit.
    if (matchingDeficit > 0) {
      final int numLoadedReplicas = status.getMatchingLoaded().size() + status.getStaleLoaded().size();
      final int queued = loadPartialReplicas(
          matchingDeficit,
          numLoadedReplicas,
          segment,
          tier,
          status,
          canceledStaleServers,
          profile
      );
      if (queued > 0) {
        incrementStat(Stats.Segments.PARTIAL_ASSIGNED, segment, tier, queued);
      }
    }

    int dropsQueuedOnTier = 0;
    int dropBudget = maxReplicasToDrop;

    // Surplus matching: drop excess matching replicas. Same shape as the full-load surplus path.
    // Note: cancellations of matching in-flight loads here are intentionally not emitted as a separate stat. Unlike
    // the stale-in-flight cancellations above (a distinct "rule churn" event), these are a surplus-absorption
    // mechanism: each canceled in-flight load just reduces how many physical drops we'd otherwise need to queue
    // (see `surplus - canceledMatching.size()` below). The full-load path in `updateReplicasInTier` follows the same
    // convention: canceled surplus loads aren't statted, only the resulting drops are.
    if (matchingProjected > requiredReplicas) {
      final int surplus = matchingProjected - requiredReplicas;
      final List<ServerHolder> canceledMatching = new ArrayList<>();
      cancelLoadsOnServers(segment, status.getMatchingInFlight(), surplus, canceledMatching);
      final int numToDrop = Math.min(surplus - canceledMatching.size(), dropBudget);
      if (numToDrop > 0) {
        final int dropped = dropFromList(numToDrop, segment, status.getMatchingLoaded());
        incrementStat(Stats.Segments.DROPPED, segment, tier, dropped);
        dropsQueuedOnTier += dropped;
        dropBudget -= dropped;
      }
    }

    // Stale drops: only safe once matching-loaded already satisfies the requirement (i.e., truly-serving matching
    // replicas already cover the rule before we touch any stale). This is the "load then drop" half of the swap.
    if (status.getMatchingLoaded().size() >= requiredReplicas
        && !status.getStaleLoaded().isEmpty()
        && dropBudget > 0) {
      final int numToDrop = Math.min(status.getStaleLoaded().size(), dropBudget);
      final int dropped = dropFromList(numToDrop, segment, status.getStaleLoaded());
      if (dropped > 0) {
        incrementStat(Stats.Segments.PARTIAL_STALE_DROPPED, segment, tier, dropped);
        dropsQueuedOnTier += dropped;
      }
    }

    return dropsQueuedOnTier;
  }

  /**
   * Queues matching partial-load requests on up to {@code numToLoad} eligible servers, preferring in-place reloads,
   * then fresh loads on servers already serving the same deep-storage data under a different segment id, then
   * ordinary fresh loads.
   * <p>
   * A stale-loaded server already holds the segment's metadata plus whatever the previous rule pinned, and the
   * historical honors a partial-load request there by swapping the rule on that cache entry: only the delta the new
   * fingerprint adds comes off deep storage, the replica keeps serving throughout, and the replica it replaces is
   * itself, so no follow-up drop is needed.
   * <p>
   * The fresh-load candidates are the classifier's empty servers together with the {@code canceledStaleServers} that
   * are left empty by the cancellation. {@link ServerHolder#cancelOperation} clears the queued action and restores the
   * projected size, so those can take a fresh load; {@link #serversToLoadSegment} orders them by the balancer strategy
   * (or round robin).
   * <p>
   * A reload the historical <em>fails</em> is retried in place on later runs rather than handed to a fresh server: the
   * failure is asynchronous, so this run only ever learns that the request was queued, and the replica stays serving
   * under its previous profile either way (see
   * {@link org.apache.druid.server.coordination.SegmentLoadDropHandler#addSegment}), so the tier is never short a
   * copy while it retries. Repeated failure does not need a fallback to break out of, because the way for one to
   * persist is a historical too full to pin the new bundles, and that resolves itself: disk-usage balancing moves
   * segments off the fullest server in the tier
   * ({@code SegmentToMoveCalculator.computeSegmentsToMoveToBalanceDiskUsage}) until the reload fits, and a tier with
   * nowhere left to move to is a cluster-wide capacity problem stalling far more than this one segment. Every failed
   * attempt is alerted by the historical and logged by {@code HttpLoadQueuePeon.onRequestFailed}, so a retry loop
   * that is not making progress is visible rather than silent.
   */
  private int loadPartialReplicas(
      int numToLoad,
      int numLoadedReplicas,
      DataSegment segment,
      String tier,
      PartialSegmentStatusInTier status,
      List<ServerHolder> canceledStaleServers,
      PartialLoadProfile profile
  )
  {
    final boolean isAlreadyLoadedOnTier = numLoadedReplicas >= 1;

    if (isAlreadyLoadedOnTier && replicationThrottler.isReplicationThrottledForTier(tier)) {
      return 0;
    }

    // The classifier's lists are already the complete candidate sets when nothing was canceled.
    final List<ServerHolder> inPlaceDestinations;
    final List<ServerHolder> freshCandidates;
    if (canceledStaleServers.isEmpty()) {
      inPlaceDestinations = status.getEligibleForInPlaceReload();
      freshCandidates = status.getEligibleForFreshLoad();
    } else {
      inPlaceDestinations = new ArrayList<>(status.getEligibleForInPlaceReload());
      freshCandidates = new ArrayList<>(status.getEligibleForFreshLoad());
      for (ServerHolder server : canceledStaleServers) {
        if (server.isServingSegment(segment) && PartialSegmentStatusInTier.canReloadInPlace(server)) {
          inPlaceDestinations.add(server);
        } else {
          freshCandidates.add(server);
        }
      }
    }

    int numLoadsQueued = queuePartialLoads(
        numToLoad,
        segment,
        inPlaceDestinations.iterator(),
        isAlreadyLoadedOnTier,
        profile
    );
    if (numLoadsQueued >= numToLoad) {
      return numLoadsQueued;
    }

    // Among the fresh candidates (no relationship to this segment at all), prefer ones already serving a full-load
    // replica backed by the same deep-storage data, same as the full-load path.
    if (preferAssignmentBySegmentLoadSpec) {
      numLoadsQueued += loadPartialReplicasWithMatchingLoadSpec(
          numToLoad - numLoadsQueued,
          segment,
          tier,
          new HashSet<>(freshCandidates),
          isAlreadyLoadedOnTier,
          profile
      );
      if (numLoadsQueued >= numToLoad) {
        return numLoadsQueued;
      }
    }

    // Built only once the in-place reloads have fallen short: RoundRobinServerSelector advances its per-tier cursor
    // past ineligible servers as soon as the iterator is constructed, so an unused one still perturbs placement.
    // Servers already queued just above are excluded, since the snapshot in freshCandidates predates that queuing.
    final List<ServerHolder> remainingFreshCandidates =
        preferAssignmentBySegmentLoadSpec
        ? freshCandidates.stream()
                         .filter(server -> server.getActionOnSegment(segment) == null)
                         .collect(Collectors.toList())
        : freshCandidates;
    final Iterator<ServerHolder> freshDestinations = serversToLoadSegment(segment, tier, remainingFreshCandidates);
    if (inPlaceDestinations.isEmpty() && !freshDestinations.hasNext()) {
      incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, "No eligible server", segment, tier);
      return 0;
    }

    return numLoadsQueued + queuePartialLoads(
        numToLoad - numLoadsQueued,
        segment,
        freshDestinations,
        isAlreadyLoadedOnTier,
        profile
    );
  }

  /**
   * Queues partial-load requests on up to {@code numToLoad} of {@code freshCandidates} that already serve a
   * full-load replica backed by the same deep-storage data, so they can reuse the cached copy. Every member of
   * {@code freshCandidates} already passed {@link ServerHolder#canLoadSegment}, which checks capacity against
   * {@code segment}'s full size, so no additional capacity check is needed here.
   *
   * @return Number of loads successfully queued, up to {@code numToLoad}.
   */
  private int loadPartialReplicasWithMatchingLoadSpec(
      int numToLoad,
      DataSegment segment,
      String tier,
      Set<ServerHolder> freshCandidates,
      boolean isAlreadyLoadedOnTier,
      @Nullable PartialLoadProfile profile
  )
  {
    final Set<ServerHolder> candidates = new LinkedHashSet<>();
    for (SegmentReplicaCountMap.ServerWithSegment candidate :
        replicaCountMap.getServersWithLoadSpec(tier, segment)) {
      final ServerHolder server = candidate.server();
      final DataSegment matched = candidate.segment();
      if (freshCandidates.contains(server)
          && server.getActionOnSegment(matched) == null
          && server.getServer().getMetadata().isDeepStoragePathCacheEntries()) {
        candidates.add(server);
      }
    }
    return queuePartialLoads(numToLoad, segment, candidates.iterator(), isAlreadyLoadedOnTier, profile);
  }

  /**
   * Queues a partial-load request carrying {@code profile} on up to {@code numToLoad} of the given destinations,
   * stopping as soon as the deficit is covered. Servers that refuse the queue attempt (throttled, or a peon error)
   * don't count towards {@code numToLoad}, so the next destination is tried in their place.
   * <p>
   * {@code destinations} is consumed lazily, {@link #serversToLoadSegment} returns iterators whose traversal has
   * placement side effects.
   */
  private int queuePartialLoads(
      int numToLoad,
      DataSegment segment,
      Iterator<ServerHolder> destinations,
      boolean isAlreadyLoadedOnTier,
      PartialLoadProfile profile
  )
  {
    int numLoadsQueued = 0;
    while (numLoadsQueued < numToLoad && destinations.hasNext()) {
      final ServerHolder server = destinations.next();
      final boolean queuedSuccessfully = isAlreadyLoadedOnTier
                                         ? replicateSegment(segment, server, profile)
                                         : loadSegment(segment, server, profile);
      if (queuedSuccessfully) {
        ++numLoadsQueued;
      }
    }
    return numLoadsQueued;
  }

  /**
   * Orders {@code eligibleServers} into the sequence a load should try them in: round robin across the tier when
   * round-robin assignment is enabled, else by the balancer strategy.
   * <p>
   * The round-robin branch ignores {@code eligibleServers} and derives its candidates from the tier, keeping those
   * that pass {@link ServerHolder#canLoadSegment} at the moment each one is taken. Callers pass their complete
   * eligible set: the two branches otherwise disagree on which servers a load may target, and an empty
   * {@code eligibleServers} does not imply an empty iterator.
   * <p>
   * Consume the result lazily. {@link RoundRobinServerSelector} advances a per-tier cursor on every element taken, so
   * draining the iterator for a segment that needs one replica advances the cursor a full lap and hands the next
   * segment the same starting server.
   */
  private Iterator<ServerHolder> serversToLoadSegment(
      DataSegment segment,
      String tier,
      List<ServerHolder> eligibleServers
  )
  {
    return useRoundRobinAssignment
           ? serverSelector.getServersInTierToLoadSegment(tier, segment)
           : strategy.findServersToLoadSegment(segment, eligibleServers);
  }

  /**
   * Cancels up to {@code numToCancel} in-flight load operations across the given list of servers. Successfully
   * canceled servers are appended to {@code canceledOut} so the caller can re-target them as fresh-load
   * destinations within the same run. Used both to release slots taken by stale-fingerprint in-flight loads and to
   * reduce a matching surplus.
   */
  private void cancelLoadsOnServers(
      DataSegment segment,
      List<ServerHolder> servers,
      int numToCancel,
      List<ServerHolder> canceledOut
  )
  {
    if (numToCancel <= 0) {
      return;
    }
    for (ServerHolder server : servers) {
      if (canceledOut.size() >= numToCancel) {
        break;
      }
      // Try to cancel the load operation
      // (either LOAD or REPLICATE, depending on whether this was a primary or a replica).
      if (server.cancelLoad(segment)) {
        canceledOut.add(server);
      }
    }
  }

  /**
   * Drops the segment from up to {@code numToDrop} servers in the given list, preferring decommissioning servers
   * first (they're trying to shed load anyway). Returns the number of drop operations queued.
   */
  private int dropFromList(int numToDrop, DataSegment segment, List<ServerHolder> candidates)
  {
    if (numToDrop <= 0 || candidates.isEmpty()) {
      return 0;
    }
    final List<ServerHolder> ordered = new ArrayList<>(candidates);
    ordered.sort((a, b) -> Boolean.compare(b.isDecommissioning(), a.isDecommissioning()));
    int dropped = 0;
    for (ServerHolder server : ordered) {
      if (dropped >= numToDrop) {
        break;
      }
      if (loadQueueManager.dropSegment(segment, server)) {
        ++dropped;
      }
    }
    return dropped;
  }

  /**
   * Queues load or drop operations on this tier based on the required
   * number of replicas and the current state.
   * <p>
   * The {@code maxReplicasToDrop} helps to maintain the required level of
   * replication in the cluster. This ensures that segment read concurrency does
   * not suffer during a tier shift or load rule change.
   * <p>
   * Returns the number of new drop operations queued on this tier.
   */
  private int updateReplicasInTier(
      DataSegment segment,
      String tier,
      int requiredReplicas,
      int maxReplicasToDrop
  )
  {
    final SegmentReplicaCount replicaCountOnTier
        = replicaCountMap.get(segment.getId(), tier);

    final int projectedReplicas = replicaCountOnTier.loadedNotDropping()
                                  + replicaCountOnTier.loading()
                                  - Math.max(0, replicaCountOnTier.moveCompletedPendingDrop());

    final int movingReplicas = replicaCountOnTier.moving();
    final boolean shouldCancelMoves = requiredReplicas == 0 && movingReplicas > 0;

    // A replica serving under a partial-load profile is pinned by a partial-load rule, but we got here through the
    // regular full-load path, so that rule no longer applies: the datasource's partial-load rule was replaced or
    // shadowed by a higher-priority load rule, or its matcher stopped resolving and fell through to FULL_LOAD. That
    // replica needs an in-place reload carrying the plain unwrapped load spec so the historical releases its rule
    // holds. When the tier wants no replicas at all we skip it, the drops below are already on their way and dropping
    // clears the rule on the historical.
    final int replicasToRevert = requiredReplicas > 0 ? replicaCountOnTier.loadedWithPartialProfile() : 0;

    final boolean shouldPrioritizeLoadOfUnavailableSegment =
        replicaCountOnTier.loadedNotDropping() < 1
        && replicaCountOnTier.replicating() >= 1;

    // Check if there is any action required on this tier
    if (projectedReplicas == requiredReplicas
        && !shouldCancelMoves
        && !shouldPrioritizeLoadOfUnavailableSegment
        && replicasToRevert <= 0) {
      return 0;
    }

    final SegmentStatusInTier segmentStatus =
        new SegmentStatusInTier(segment, cluster.getManagedHistoricalsByTier(tier));

    // Cancel all moves in this tier if it does not need to have replicas
    if (shouldCancelMoves) {
      cancelOperations(SegmentAction.MOVE_TO, movingReplicas, segment, segmentStatus);
      cancelOperations(SegmentAction.MOVE_FROM, movingReplicas, segment, segmentStatus);
    }

    // Cancel drops and queue loads if the projected count is below the requirement
    if (projectedReplicas < requiredReplicas) {
      int replicaDeficit = requiredReplicas - projectedReplicas;
      int canceledDrops =
          cancelOperations(SegmentAction.DROP, replicaDeficit, segment, segmentStatus);

      // Canceled drops can be counted as loaded replicas, thus reducing deficit
      int numReplicasToLoad = replicaDeficit - canceledDrops;
      if (numReplicasToLoad > 0) {
        int numLoadedReplicas = replicaCountOnTier.loadedNotDropping() + canceledDrops;
        int numLoadsQueued = loadReplicas(numReplicasToLoad, numLoadedReplicas, segment, tier, segmentStatus, null);
        incrementStat(Stats.Segments.ASSIGNED, segment, tier, numLoadsQueued);
      }
    }

    // Cancel loads and queue drops if the projected count exceeds the requirement
    int dropsQueuedOnTier = 0;
    if (projectedReplicas > requiredReplicas) {
      int replicaSurplus = projectedReplicas - requiredReplicas;
      int canceledLoads =
          cancelOperations(SegmentAction.REPLICATE, replicaSurplus, segment, segmentStatus);
      canceledLoads +=
          cancelOperations(SegmentAction.LOAD, replicaSurplus - canceledLoads, segment, segmentStatus);

      int numReplicasToDrop = Math.min(replicaSurplus - canceledLoads, maxReplicasToDrop);
      if (numReplicasToDrop > 0) {
        dropsQueuedOnTier = dropReplicas(numReplicasToDrop, segment, tier, segmentStatus);
        incrementStat(Stats.Segments.DROPPED, segment, tier, dropsQueuedOnTier);
      }
    }

    // If segment is unavailable, prioritize load by changing REPLICATE actions to LOAD
    if (shouldPrioritizeLoadOfUnavailableSegment) {
      for (ServerHolder server : segmentStatus.getServersPerforming(SegmentAction.REPLICATE)) {
        prioritizeLoadOfUnavailableSegment(segment, server, null);
      }
    }

    // Release partial-load rules that no longer apply. Done last so the load/drop decisions above claim their
    // servers first: a replica that just picked up an action is no longer `isServingSegment`, so it is skipped here
    // and reverted on a later run if it is still around.
    if (replicasToRevert > 0) {
      final int reverted = revertPartialProfileReplicas(segment, tier);
      if (reverted > 0) {
        incrementStat(Stats.Segments.PARTIAL_RULE_REVERTED, segment, tier, reverted);
      }
    }



    return dropsQueuedOnTier;
  }

  /**
   * Queues an in-place reload on every server in {@code tier} that serves {@code segment} under a
   * {@link PartialLoadProfile}. The request carries the plain unwrapped {@code segment}, which is what tells the
   * historical to release its rule holds rather than apply or swap one.
   * <p>
   * The replica count is deliberately left alone: these servers <em>are</em> serving, so they still satisfy the
   * rule's replication requirement and must not be double-counted as a deficit. This only refreshes what they hold.
   * <p>
   * Servers are skipped when:
   * <ul>
   *   <li>they have any queued action, via {@link ServerHolder#isServingSegment}, which covers both the load/drop
   *       decisions made earlier in this run and operations left over from a previous one;</li>
   *   <li>their load queue is already at the configured {@code maxSegmentsInNodeLoadingQueue} budget for this run.</li>
   *   <li>they are decommissioning, since their replicas are on the way out and reloading them is wasted work.</li>
   * </ul>
   * The last two are {@link PartialSegmentStatusInTier#canReloadInPlace}, shared with the partial-load reconciler's
   * in-place reload.
   */
  private int revertPartialProfileReplicas(DataSegment segment, String tier)
  {
    int numReverted = 0;
    for (ServerHolder server : cluster.getManagedHistoricalsByTier(tier)) {
      if (revertPartialProfileReplica(segment, server)) {
        ++numReverted;
      }
    }
    return numReverted;
  }

  /**
   * Queues the in-place reload described by {@link #revertPartialProfileReplicas} on a single server, if that server
   * is holding {@code segment} under a partial-load rule and has room in its load queue. Returns whether a reload was
   * queued.
   */
  private boolean revertPartialProfileReplica(DataSegment segment, ServerHolder server)
  {
    return server.isServingSegment(segment)
           && PartialSegmentStatusInTier.canReloadInPlace(server)
           && server.getServer().getPartialLoadProfile(segment.getId()) != null
           && loadQueueManager.loadSegment(segment, server, SegmentAction.LOAD, null);
  }

  private void reportTierCapacityStats(DataSegment segment, int requiredReplicas, String tier)
  {
    final RowKey rowKey = tierRowKey(tier);
    final long requiredStorage = segment.getSize() * requiredReplicas;
    stats.updateMax(Stats.Tier.REPLICATION_FACTOR, rowKey, requiredReplicas);
    stats.add(Stats.Tier.REQUIRED_STORAGE, rowKey, requiredStorage);
    // Deprecated alias of tier/storage/required, emitted until the deprecation period is over
    stats.add(Stats.Tier.REQUIRED_CAPACITY, rowKey, requiredStorage);
  }

  /**
   * Builds a {@link RowKey} for the given physical tier, additionally tagging it
   * with {@link Dimension#TIER_ALIAS} when the tier belongs to an alias. This lets
   * metrics for aliased tiers (e.g. blue/green pairs) be aggregated by alias.
   */
  private RowKey tierRowKey(String tier)
  {
    final String alias = tierToAliasName.get(tier);
    if (alias == null) {
      return RowKey.of(Dimension.TIER, tier);
    }
    return RowKey.with(Dimension.TIER, tier).and(Dimension.TIER_ALIAS, alias);
  }

  @Override
  public void broadcastSegment(DataSegment segment)
  {
    final Object2IntOpenHashMap<String> tierToRequiredReplicas = new Object2IntOpenHashMap<>();
    for (ServerHolder server : cluster.getAllManagedServers()) {
      // Ignore servers which are not broadcast targets
      if (!server.getServer().getType().isSegmentBroadcastTarget()) {
        continue;
      }

      final String tier = server.getServer().getTier();

      // Drop from decommissioning servers and load on active servers
      int numDropsQueued = 0;
      int numLoadsQueued = 0;
      int numRevertsQueued = 0;
      if (server.isDecommissioning()) {
        numDropsQueued += dropBroadcastSegment(segment, server) ? 1 : 0;
      } else {
        tierToRequiredReplicas.addTo(tier, 1);
        numLoadsQueued += loadBroadcastSegment(segment, server) ? 1 : 0;
        // A broadcast rule wants the whole segment on every target, so a replica still pinned by a partial-load rule
        // has to be reloaded unwrapped, exactly as on the replication path. loadBroadcastSegment cannot do this
        // itself: it returns early for a server that is already serving, which is precisely the case here. The two
        // are mutually exclusive, since a server that just had a genuine load queued is no longer `isServingSegment`.
        numRevertsQueued += revertPartialProfileReplica(segment, server) ? 1 : 0;
      }

      if (numLoadsQueued > 0) {
        incrementStat(Stats.Segments.ASSIGNED, segment, tier, numLoadsQueued);
      }
      if (numDropsQueued > 0) {
        incrementStat(Stats.Segments.DROPPED, segment, tier, numDropsQueued);
      }
      if (numRevertsQueued > 0) {
        incrementStat(Stats.Segments.PARTIAL_RULE_REVERTED, segment, tier, numRevertsQueued);
      }
    }

    // Update required replica counts
    tierToRequiredReplicas.object2IntEntrySet().fastForEach(
        entry -> replicaCountMap.computeIfAbsent(segment.getId(), entry.getKey())
                                .setRequired(entry.getIntValue(), entry.getIntValue())
    );

    broadcastSegments.add(segment);
  }

  @Override
  public void deleteSegment(DataSegment segment)
  {
    segmentsToDelete
        .computeIfAbsent(segment.getDataSource(), ds -> new HashSet<>())
        .add(segment.getId());
  }

  /**
   * Loads the broadcast segment if it is not already loaded on the given server.
   * Returns true only if the segment was successfully queued for load on the server.
   */
  private boolean loadBroadcastSegment(DataSegment segment, ServerHolder server)
  {
    if (server.isServingSegment(segment) || server.isLoadingSegment(segment)) {
      return false;
    } else if (server.isDroppingSegment(segment)) {
      return server.cancelOperation(SegmentAction.DROP, segment);
    } else if (server.canLoadSegment(segment)) {
      return loadSegment(segment, server, null);
    }

    final String skipReason;
    if (server.getAvailableSize() < segment.getSize()) {
      skipReason = "Not enough disk space";
    } else if (server.isLoadQueueFull()) {
      skipReason = "Load queue is full";
    } else {
      skipReason = "Unknown error";
    }

    incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, skipReason, segment, server);
    return false;
  }

  public Set<DataSegment> getBroadcastSegments()
  {
    return broadcastSegments;
  }

  /**
   * Drops the broadcast segment if it is loaded on the given server.
   * Returns true only if the segment was successfully queued for drop on the server.
   */
  private boolean dropBroadcastSegment(DataSegment segment, ServerHolder server)
  {
    if (server.isLoadingSegment(segment)) {
      return server.cancelLoad(segment);
    } else if (server.isServingSegment(segment)) {
      return loadQueueManager.dropSegment(segment, server);
    } else {
      return false;
    }
  }

  /**
   * Queues drop of {@code numToDrop} replicas of the segment from a tier.
   * Tries to drop replicas first from decommissioning servers and then from
   * active servers.
   * <p>
   * Returns the number of successfully queued drop operations.
   */
  private int dropReplicas(
      final int numToDrop,
      DataSegment segment,
      String tier,
      SegmentStatusInTier segmentStatus
  )
  {
    if (numToDrop <= 0) {
      return 0;
    }

    final List<ServerHolder> eligibleServers = segmentStatus.getServersEligibleToDrop();
    if (eligibleServers.isEmpty()) {
      incrementSkipStat(Stats.Segments.DROP_SKIPPED, "No eligible server", segment, tier);
      return 0;
    }

    // Keep eligible servers sorted by most full first
    final TreeSet<ServerHolder> eligibleLiveServers = new TreeSet<>(Comparator.reverseOrder());
    final TreeSet<ServerHolder> eligibleDyingServers = new TreeSet<>(Comparator.reverseOrder());
    for (ServerHolder server : eligibleServers) {
      if (server.isDecommissioning()) {
        eligibleDyingServers.add(server);
      } else {
        eligibleLiveServers.add(server);
      }
    }

    // Drop as many replicas as possible from decommissioning servers
    int remainingNumToDrop = numToDrop;
    int numDropsQueued =
        dropReplicasFromServers(remainingNumToDrop, segment, eligibleDyingServers.iterator());

    // Drop replicas from active servers if required
    if (numToDrop > numDropsQueued) {
      remainingNumToDrop = numToDrop - numDropsQueued;
      Iterator<ServerHolder> serverIterator =
          (useRoundRobinAssignment || eligibleLiveServers.size() <= remainingNumToDrop)
          ? eligibleLiveServers.iterator()
          : strategy.findServersToDropSegment(segment, new ArrayList<>(eligibleLiveServers));
      numDropsQueued += dropReplicasFromServers(remainingNumToDrop, segment, serverIterator);
    }

    return numDropsQueued;
  }

  /**
   * Queues drop of {@code numToDrop} replicas of the segment from the servers.
   * Returns the number of successfully queued drop operations.
   */
  private int dropReplicasFromServers(
      int numToDrop,
      DataSegment segment,
      Iterator<ServerHolder> serverIterator
  )
  {
    int numDropsQueued = 0;
    while (numToDrop > numDropsQueued && serverIterator.hasNext()) {
      ServerHolder holder = serverIterator.next();
      boolean dropped = loadQueueManager.dropSegment(segment, holder);

      if (dropped) {
        ++numDropsQueued;
      } else {
        incrementSkipStat(Stats.Segments.DROP_SKIPPED, "Encountered error", segment, holder);
      }
    }

    return numDropsQueued;
  }

  /**
   * Queues load of {@code numToLoad} replicas of the segment on a tier.
   */
  private int loadReplicas(
      int numToLoad,
      int numLoadedReplicas,
      DataSegment segment,
      String tier,
      SegmentStatusInTier segmentStatus,
      @Nullable PartialLoadProfile profile
  )
  {
    final boolean isAlreadyLoadedOnTier = numLoadedReplicas >= 1;

    // Do not assign replicas if tier is already busy loading some
    if (isAlreadyLoadedOnTier && replicationThrottler.isReplicationThrottledForTier(tier)) {
      return 0;
    }

    int numLoadsQueued = 0;
    if (preferAssignmentBySegmentLoadSpec) {
      // Try servers already serving a replica with the same load spec first
      numLoadsQueued = loadReplicasWithMatchingLoadSpec(numToLoad, segment, tier, isAlreadyLoadedOnTier, profile);
      if (numLoadsQueued >= numToLoad) {
        return numLoadsQueued;
      }
    }

    // Exclude servers already used above, since getServersEligibleToLoad()'s snapshot predates that queuing.
    final List<ServerHolder> eligibleServers = segmentStatus.getServersEligibleToLoad()
                                                             .stream()
                                                             .filter(server -> server.getActionOnSegment(segment) == null)
                                                             .collect(Collectors.toList());
    if (eligibleServers.isEmpty()) {
      if (numLoadsQueued == 0) {
        incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, "No eligible server", segment, tier);
      }
      return numLoadsQueued;
    }

    final Iterator<ServerHolder> serverIterator = serversToLoadSegment(segment, tier, eligibleServers);
    if (!serverIterator.hasNext()) {
      if (numLoadsQueued == 0) {
        incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, "No strategic server", segment, tier);
      }
      return numLoadsQueued;
    }

    // Load the remaining replicas on this tier
    while (numLoadsQueued < numToLoad && serverIterator.hasNext()) {
      ServerHolder server = serverIterator.next();
      boolean queuedSuccessfully = isAlreadyLoadedOnTier ? replicateSegment(segment, server, profile)
                                                         : loadSegment(segment, server, profile);
      numLoadsQueued += queuedSuccessfully ? 1 : 0;
    }

    return numLoadsQueued;
  }

  /**
   * Queues loads of {@code segment} on servers in {@code tier} already serving a replica backed by the same
   * deep-storage data, so they can reuse the cached copy instead of a fresh download. Restricted to servers
   * announcing {@code deepStoragePathCacheEntries}, since that's what makes the historical actually reuse the
   * cached data instead of just downloading it again under the new segment id.
   *
   * @return Number of loads successfully queued, up to {@code numToLoad}.
   */
  private int loadReplicasWithMatchingLoadSpec(
      int numToLoad,
      DataSegment segment,
      String tier,
      boolean isAlreadyLoadedOnTier,
      @Nullable PartialLoadProfile profile
  )
  {
    final Set<ServerHolder> candidates = new LinkedHashSet<>();
    for (SegmentReplicaCountMap.ServerWithSegment candidate :
        replicaCountMap.getServersWithLoadSpec(tier, segment)) {
      final ServerHolder server = candidate.server();
      final DataSegment matched = candidate.segment();
      // Historical would reuse matched's cached data rather than need full additional space for segment.
      final boolean eligible = !server.isDecommissioning()
                               && !server.isLoadQueueFull()
                               && server.getActionOnSegment(segment) == null
                               && server.getActionOnSegment(matched) == null
                               && !server.isServingSegment(segment)
                               && server.getServer().getMetadata().isDeepStoragePathCacheEntries()
                               && server.getAvailableSize() + matched.getSize() >= segment.getSize();
      if (eligible) {
        candidates.add(server);
      }
    }

    return queuePartialLoads(numToLoad, segment, candidates.iterator(), isAlreadyLoadedOnTier, profile);
  }

  /**
   * Tries to increase the load priority of the given unavailable segment (by
   * changing the action from {@link SegmentAction#REPLICATE} to {@link SegmentAction#LOAD})
   * if it is already present in the queue of the server.
   *
   * @return true only if the priority was increased successfully.
   */
  private boolean prioritizeLoadOfUnavailableSegment(
      DataSegment segment,
      ServerHolder server,
      @Nullable PartialLoadProfile profile
  )
  {
    return server.getActionOnSegment(segment) == SegmentAction.REPLICATE
           && Objects.equals(fingerprintOf(profile), fingerprintOf(server.getProjectedProfile(segment)))
           && server.cancelOperation(SegmentAction.REPLICATE, segment)
           && loadQueueManager.loadSegment(segment, server, SegmentAction.LOAD, profile);
  }

  @Nullable
  private static String fingerprintOf(@Nullable PartialLoadProfile profile)
  {
    return profile == null ? null : profile.fingerprint();
  }

  private boolean loadSegment(DataSegment segment, ServerHolder server, @Nullable PartialLoadProfile profile)
  {
    final boolean assigned = loadQueueManager.loadSegment(segment, server, SegmentAction.LOAD, profile);

    if (!assigned) {
      incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, "Encountered error", segment, server);
    }

    return assigned;
  }

  private boolean replicateSegment(DataSegment segment, ServerHolder server, @Nullable PartialLoadProfile profile)
  {
    final String tier = server.getServer().getTier();
    if (replicationThrottler.isReplicationThrottledForTier(tier)) {
      incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, "Throttled replication", segment, server);
      return false;
    }

    final boolean assigned = loadQueueManager.loadSegment(segment, server, SegmentAction.REPLICATE, profile);
    if (!assigned) {
      incrementSkipStat(Stats.Segments.ASSIGN_SKIPPED, "Encountered error", segment, server);
    } else {
      replicationThrottler.incrementAssignedReplicas(tier);
    }

    return assigned;
  }

  private static ReplicationThrottler createReplicationThrottler(
      DruidCluster cluster,
      SegmentLoadingConfig loadingConfig
  )
  {
    final Map<String, Integer> tierToLoadingReplicaCount = new HashMap<>();

    cluster.getManagedHistoricals().forEach(
        (tier, historicals) -> {
          int numLoadingReplicas = historicals.stream().mapToInt(ServerHolder::getNumLoadingReplicas).sum();
          tierToLoadingReplicaCount.put(tier, numLoadingReplicas);
        }
    );
    return new ReplicationThrottler(
        tierToLoadingReplicaCount,
        loadingConfig.getReplicationThrottleLimit()
    );
  }

  private int cancelOperations(
      SegmentAction action,
      int maxNumToCancel,
      DataSegment segment,
      SegmentStatusInTier segmentStatus
  )
  {
    final List<ServerHolder> servers = segmentStatus.getServersPerforming(action);
    if (servers.isEmpty() || maxNumToCancel <= 0) {
      return 0;
    }

    int numCanceled = 0;
    for (int i = 0; i < servers.size() && numCanceled < maxNumToCancel; ++i) {
      numCanceled += servers.get(i).cancelOperation(action, segment) ? 1 : 0;
    }
    return numCanceled;
  }

  private void incrementSkipStat(CoordinatorStat stat, String reason, DataSegment segment, String tier)
  {
    final RowKey key = RowKey.with(Dimension.TIER, tier)
                             .with(Dimension.DATASOURCE, segment.getDataSource())
                             .and(Dimension.DESCRIPTION, reason);
    stats.add(stat, key, 1);
  }

  private void incrementSkipStat(CoordinatorStat stat, String reason, DataSegment segment, ServerHolder server)
  {
    final RowKey key = RowKey.with(Dimension.TIER, server.getServer().getTier())
                             .with(Dimension.DATASOURCE, segment.getDataSource())
                             .with(Dimension.SERVER, server.getServer().getName())
                             .and(Dimension.DESCRIPTION, reason);
    stats.add(stat, key, 1);
  }

  private void incrementStat(CoordinatorStat stat, DataSegment segment, String tier, long value)
  {
    stats.addToSegmentStat(stat, tier, segment.getDataSource(), value);
  }

}
