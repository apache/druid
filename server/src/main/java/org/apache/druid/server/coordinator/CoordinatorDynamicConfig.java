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

package org.apache.druid.server.coordinator;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.common.config.Configs;
import org.apache.druid.common.config.JacksonConfigManager;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.server.coordinator.balancer.SegmentToMoveCalculator;
import org.apache.druid.server.coordinator.duty.KillUnusedSegments;
import org.apache.druid.server.coordinator.duty.MarkOvershadowedSegmentsAsUnused;
import org.apache.druid.server.coordinator.stats.Dimension;
import org.apache.druid.server.http.SegmentLoadingMode;
import org.apache.druid.utils.JvmUtils;

import javax.annotation.Nullable;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * This class is for users to change their configurations while their Druid cluster is running.
 * These configurations are designed to allow only simple values rather than complicated JSON objects.
 *
 * @see JacksonConfigManager
 * @see org.apache.druid.common.config.ConfigManager
 */
public class CoordinatorDynamicConfig
{
  public static final String CONFIG_KEY = "coordinator.config";

  private final long markSegmentAsUnusedDelayMillis;

  /**
   * Maximum number of overshadowed segments that {@link MarkOvershadowedSegmentsAsUnused}
   * submits to be marked as unused in a single run.
   */
  private final int maxOvershadowedSegmentsToMarkUnusedPerRun;

  /**
   * Maximum number of segments in a single request made by {@link MarkOvershadowedSegmentsAsUnused}
   * to mark segments as unused.
   */
  private final int markOvershadowedSegmentsUnusedBatchSize;

  private final int maxSegmentsToMove;
  private final int replicantLifetime;
  private final int replicationThrottleLimit;
  private final int balancerComputeThreads;
  private final boolean useRoundRobinSegmentAssignment;
  private final boolean smartSegmentLoading;

  /**
   * List of specific data sources for which kill tasks are sent in {@link KillUnusedSegments}.
   */
  private final Set<String> specificDataSourcesToKillUnusedSegmentsIn;

  private final double killTaskSlotRatio;
  private final int maxKillTaskSlots;
  private final Set<String> decommissioningNodes;

  private final Map<String, String> debugDimensions;
  private final Map<Dimension, String> validDebugDimensions;

  private final Set<String> turboLoadingNodes;
  private final Map<String, String> cloneServers;
  private final CloneSyncCriteria cloneSyncCriteria;

  /**
   * Map from alias tier name to the set of actual tier names it represents.
   * For example, "hot" -> {"hot_1", "hot_2"} allows rules targeting "hot" to apply
   * to servers in either tier.
   */
  private final Map<String, Set<String>> historicalTierAliases;

  /**
   * Reverse view of {@link #historicalTierAliases}: maps each physical tier name
   * to the alias tier it belongs to. Derived in the constructor and used to tag
   * coordinator metrics with their {@link Dimension#TIER_ALIAS}.
   */
  private final Map<String, String> tierToAliasName;

  /**
   * Stale pending segments belonging to the data sources in this list are not killed by {@code
   * KillStalePendingSegments}. In other words, segments in these data sources are "protected".
   */
  private final Set<String> dataSourcesToNotKillStalePendingSegmentsIn;

  /**
   * The maximum number of segments that can be queued for loading to any given server.
   */
  private final int maxSegmentsInNodeLoadingQueue;
  private final boolean pauseCoordination;

  /**
   * This decides whether additional replication is needed for segments that have failed to load due to a load timeout.
   * When enabled, the coordinator will attempt to replicate the failed segment on a different historical server.
   * The historical which failed to load the segment may still load the segment later. Therefore, enabling this setting
   * works better if there are a few slow historicals in the cluster and segment availability needs to be sped up.
   */
  private final boolean replicateAfterLoadTimeout;

  @JsonCreator
  public CoordinatorDynamicConfig(
      // Keeping the legacy 'millisToWaitBeforeDeleting' property name for backward compatibility. When the project is
      // updated to Jackson 2.9 it could be changed, see https://github.com/apache/druid/issues/7152
      @JsonProperty("millisToWaitBeforeDeleting")
          long markSegmentAsUnusedDelayMillis,
      @JsonProperty("maxSegmentsToMove") int maxSegmentsToMove,
      @JsonProperty("replicantLifetime") int replicantLifetime,
      @JsonProperty("replicationThrottleLimit") int replicationThrottleLimit,
      @JsonProperty("balancerComputeThreads") int balancerComputeThreads,
      // Type is Object here so that we can support both string and list as Coordinator console can not send array of
      // strings in the update request. See https://github.com/apache/druid/issues/3055.
      // Keeping the legacy 'killDataSourceWhitelist' property name for backward compatibility. When the project is
      // updated to Jackson 2.9 it could be changed, see https://github.com/apache/druid/issues/7152
      @JsonProperty("killDataSourceWhitelist") Object specificDataSourcesToKillUnusedSegmentsIn,
      @JsonProperty("killTaskSlotRatio") @Nullable Double killTaskSlotRatio,
      @JsonProperty("maxKillTaskSlots") @Nullable Integer maxKillTaskSlots,
      // Type is Object here so that we can support both string and list as Coordinator console can not send array of
      // strings in the update request, as well as for specificDataSourcesToKillUnusedSegmentsIn.
      // Keeping the legacy 'killPendingSegmentsSkipList' property name for backward compatibility. When the project is
      // updated to Jackson 2.9 it could be changed, see https://github.com/apache/druid/issues/7152
      @JsonProperty("killPendingSegmentsSkipList") Object dataSourcesToNotKillStalePendingSegmentsIn,
      @JsonProperty("maxSegmentsInNodeLoadingQueue") @Nullable Integer maxSegmentsInNodeLoadingQueue,
      @JsonProperty("decommissioningNodes") Object decommissioningNodes,
      @JsonProperty("pauseCoordination") boolean pauseCoordination,
      @JsonProperty("replicateAfterLoadTimeout") boolean replicateAfterLoadTimeout,
      @JsonProperty("useRoundRobinSegmentAssignment") @Nullable Boolean useRoundRobinSegmentAssignment,
      @JsonProperty("smartSegmentLoading") @Nullable Boolean smartSegmentLoading,
      @JsonProperty("debugDimensions") @Nullable Map<String, String> debugDimensions,
      @JsonProperty("turboLoadingNodes") @Nullable Set<String> turboLoadingNodes,
      @JsonProperty("cloneServers") @Nullable Map<String, String> cloneServers,
      @JsonProperty("cloneSyncCriteria") @Nullable CloneSyncCriteria cloneSyncCriteria,
      @JsonProperty("historicalTierAliases") @Nullable Map<String, Set<String>> historicalTierAliases,
      @JsonProperty("maxOvershadowedSegmentsToMarkUnusedPerRun") @Nullable Integer maxOvershadowedSegmentsToMarkUnusedPerRun,
      @JsonProperty("markOvershadowedSegmentsUnusedBatchSize") @Nullable Integer markOvershadowedSegmentsUnusedBatchSize
  )
  {
    this.markSegmentAsUnusedDelayMillis =
        markSegmentAsUnusedDelayMillis;
    if (null != maxOvershadowedSegmentsToMarkUnusedPerRun && maxOvershadowedSegmentsToMarkUnusedPerRun <= 0) {
      throw InvalidInput.exception(
          "maxOvershadowedSegmentsToMarkUnusedPerRun [%d] is invalid. It must be > 0.",
          maxOvershadowedSegmentsToMarkUnusedPerRun
      );
    }
    this.maxOvershadowedSegmentsToMarkUnusedPerRun = Builder.valueOrDefault(
        maxOvershadowedSegmentsToMarkUnusedPerRun,
        Defaults.MAX_OVERSHADOWED_SEGMENTS_TO_MARK_UNUSED_PER_RUN
    );
    if (null != markOvershadowedSegmentsUnusedBatchSize && markOvershadowedSegmentsUnusedBatchSize <= 0) {
      throw InvalidInput.exception(
          "markOvershadowedSegmentsUnusedBatchSize [%d] is invalid. It must be > 0.",
          markOvershadowedSegmentsUnusedBatchSize
      );
    }
    this.markOvershadowedSegmentsUnusedBatchSize = Builder.valueOrDefault(
        markOvershadowedSegmentsUnusedBatchSize,
        Defaults.MARK_OVERSHADOWED_SEGMENTS_UNUSED_BATCH_SIZE
    );
    this.maxSegmentsToMove = maxSegmentsToMove;
    this.smartSegmentLoading = Builder.valueOrDefault(smartSegmentLoading, Defaults.SMART_SEGMENT_LOADING);

    this.replicantLifetime = replicantLifetime;
    this.replicationThrottleLimit = replicationThrottleLimit;
    this.balancerComputeThreads = Math.max(balancerComputeThreads, 1);
    this.specificDataSourcesToKillUnusedSegmentsIn
        = parseJsonStringOrArray(specificDataSourcesToKillUnusedSegmentsIn);
    if (null != killTaskSlotRatio && (killTaskSlotRatio < 0 || killTaskSlotRatio > 1)) {
      throw InvalidInput.exception(
          "killTaskSlotRatio [%.2f] is invalid. It must be >= 0 and <= 1.",
          killTaskSlotRatio
      );
    }
    this.killTaskSlotRatio = Builder.valueOrDefault(killTaskSlotRatio, Defaults.KILL_TASK_SLOT_RATIO);
    if (null != maxKillTaskSlots && maxKillTaskSlots < 0) {
      throw InvalidInput.exception(
          "maxKillTaskSlots [%d] is invalid. It must be >= 0.",
          maxKillTaskSlots
      );
    }
    this.maxKillTaskSlots = Builder.valueOrDefault(maxKillTaskSlots, Defaults.MAX_KILL_TASK_SLOTS);
    this.dataSourcesToNotKillStalePendingSegmentsIn
        = parseJsonStringOrArray(dataSourcesToNotKillStalePendingSegmentsIn);
    this.maxSegmentsInNodeLoadingQueue = Builder.valueOrDefault(
        maxSegmentsInNodeLoadingQueue,
        Defaults.MAX_SEGMENTS_IN_NODE_LOADING_QUEUE
    );
    this.decommissioningNodes = parseJsonStringOrArray(decommissioningNodes);

    this.pauseCoordination = pauseCoordination;
    this.replicateAfterLoadTimeout = replicateAfterLoadTimeout;

    this.useRoundRobinSegmentAssignment = Builder.valueOrDefault(
        useRoundRobinSegmentAssignment,
        Defaults.USE_ROUND_ROBIN_ASSIGNMENT
    );
    this.debugDimensions = debugDimensions;
    this.validDebugDimensions = validateDebugDimensions(debugDimensions);
    this.turboLoadingNodes = Configs.valueOrDefault(turboLoadingNodes, Set.of());
    this.cloneServers = Configs.valueOrDefault(cloneServers, Map.of());
    this.cloneSyncCriteria = Configs.valueOrDefault(cloneSyncCriteria, new CloneSyncCriteria(null, null));

    this.historicalTierAliases = Configs.valueOrDefault(historicalTierAliases, Map.of());
    final Set<String> aliasKeys = this.historicalTierAliases.keySet();
    final Set<String> seenTiers = new HashSet<>();
    for (Set<String> mappedTiers : this.historicalTierAliases.values()) {
      if (!Sets.intersection(mappedTiers, aliasKeys).isEmpty()) {
        throw InvalidInput.exception(
            "historicalTierAliases [%s] is invalid. A virtual tier alias cannot be a physical tier.",
            this.historicalTierAliases
        );
      }
      final Set<String> duplicateTiers = Sets.intersection(mappedTiers, seenTiers);
      if (!duplicateTiers.isEmpty()) {
        throw InvalidInput.exception(
            "historicalTierAliases [%s] is invalid. Physical tier(s) %s cannot belong to more than one alias.",
            this.historicalTierAliases,
            duplicateTiers
        );
      }
      seenTiers.addAll(mappedTiers);
    }
    this.tierToAliasName = computeTierToAliasName(this.historicalTierAliases);
  }

  /**
   * Builds a reverse lookup from physical tier name to its alias tier name. Each
   * physical tier belongs to at most one alias (enforced during validation), so
   * the mapping is unambiguous.
   */
  private static Map<String, String> computeTierToAliasName(Map<String, Set<String>> aliases)
  {
    if (aliases.isEmpty()) {
      return Map.of();
    }
    final Map<String, String> reverse = new HashMap<>();
    aliases.forEach((alias, tiers) -> tiers.forEach(tier -> reverse.put(tier, alias)));
    return reverse;
  }

  private Map<Dimension, String> validateDebugDimensions(Map<String, String> debugDimensions)
  {
    final Map<Dimension, String> validDebugDimensions = new EnumMap<>(Dimension.class);
    if (debugDimensions == null || debugDimensions.isEmpty()) {
      return validDebugDimensions;
    }

    for (Dimension dimension : Dimension.values()) {
      final String dimensionValue = debugDimensions.get(dimension.reportedName());
      if (dimensionValue != null) {
        validDebugDimensions.put(dimension, dimensionValue);
      }
    }

    return validDebugDimensions;
  }

  private static Set<String> parseJsonStringOrArray(Object jsonStringOrArray)
  {
    if (jsonStringOrArray instanceof String) {
      String[] list = ((String) jsonStringOrArray).split(",");
      Set<String> result = new HashSet<>();
      for (String item : list) {
        String trimmed = item.trim();
        if (!trimmed.isEmpty()) {
          result.add(trimmed);
        }
      }
      return result;
    } else if (jsonStringOrArray instanceof Collection) {
      return ImmutableSet.copyOf((Collection) jsonStringOrArray);
    } else {
      return ImmutableSet.of();
    }
  }

  public SegmentLoadingMode getLoadingModeForServer(String serverName)
  {
    return turboLoadingNodes.contains(serverName) ?
           SegmentLoadingMode.TURBO :
           SegmentLoadingMode.NORMAL;
  }

  @JsonProperty("millisToWaitBeforeDeleting")
  public long getMarkSegmentAsUnusedDelayMillis()
  {
    return markSegmentAsUnusedDelayMillis;
  }

  @JsonProperty
  public int getMaxOvershadowedSegmentsToMarkUnusedPerRun()
  {
    return maxOvershadowedSegmentsToMarkUnusedPerRun;
  }

  @JsonProperty
  public int getMarkOvershadowedSegmentsUnusedBatchSize()
  {
    return markOvershadowedSegmentsUnusedBatchSize;
  }

  @JsonProperty
  public int getMaxSegmentsToMove()
  {
    return maxSegmentsToMove;
  }

  @JsonProperty
  public int getReplicantLifetime()
  {
    return replicantLifetime;
  }

  @JsonProperty
  public int getReplicationThrottleLimit()
  {
    return replicationThrottleLimit;
  }

  @JsonProperty
  public int getBalancerComputeThreads()
  {
    return balancerComputeThreads;
  }

  @JsonProperty("killDataSourceWhitelist")
  public Set<String> getSpecificDataSourcesToKillUnusedSegmentsIn()
  {
    return specificDataSourcesToKillUnusedSegmentsIn;
  }

  @JsonProperty("killTaskSlotRatio")
  public double getKillTaskSlotRatio()
  {
    return killTaskSlotRatio;
  }

  @JsonProperty("maxKillTaskSlots")
  public int getMaxKillTaskSlots()
  {
    return maxKillTaskSlots;
  }

  @JsonProperty("killPendingSegmentsSkipList")
  public Set<String> getDataSourcesToNotKillStalePendingSegmentsIn()
  {
    return dataSourcesToNotKillStalePendingSegmentsIn;
  }

  @JsonProperty
  public int getMaxSegmentsInNodeLoadingQueue()
  {
    return maxSegmentsInNodeLoadingQueue;
  }

  @JsonProperty
  public boolean isUseRoundRobinSegmentAssignment()
  {
    return useRoundRobinSegmentAssignment;
  }

  @JsonProperty
  public boolean isSmartSegmentLoading()
  {
    return smartSegmentLoading;
  }

  /**
   * List of historical servers to 'decommission'. Coordinator will not assign new segments to 'decommissioning'
   * servers, and segments will be moved away from them to be placed on non-decommissioning servers.
   *
   * @return Set of host:port entries
   */
  @JsonProperty
  public Set<String> getDecommissioningNodes()
  {
    return decommissioningNodes;
  }

  @JsonProperty
  public Map<String, String> getDebugDimensions()
  {
    return debugDimensions;
  }

  @JsonIgnore
  public Map<Dimension, String> getValidatedDebugDimensions()
  {
    return validDebugDimensions;
  }

  @JsonProperty
  public boolean getPauseCoordination()
  {
    return pauseCoordination;
  }

  @JsonProperty
  public boolean getReplicateAfterLoadTimeout()
  {
    return replicateAfterLoadTimeout;
  }

  /**
   * Map from target Historical server to source Historical server which should be cloned by the target. The target
   * Historical does not participate in regular segment assignment or balancing. Instead, the Coordinator mirrors any
   * segment assignment made to the source Historical onto the target Historical, so that the target becomes an exact
   * copy of the source. Segments on the target Historical do not count towards replica counts either. If the source
   * disappears, the target remains in the last known state of the source server until removed from the cloneServers.
   */
  @JsonProperty
  public Map<String, String> getCloneServers()
  {
    return cloneServers;
  }

  /**
   * Criteria defining when a target server specified in {@link #cloneServers}
   * can be considered as {@link ServerCloneStatus.State#SYNCED}. A clone once
   * marked as synced may again go out of sync in subsequent coordinator cycles
   * if any of the conditions or sync criteria change.
   */
  @JsonProperty
  public CloneSyncCriteria getCloneSyncCriteria()
  {
    return cloneSyncCriteria;
  }

  @JsonProperty
  public Map<String, Set<String>> getHistoricalTierAliases()
  {
    return historicalTierAliases;
  }

  /**
   * Reverse view of {@link #getHistoricalTierAliases()} mapping each physical tier
   * to the alias tier it belongs to. Used to tag coordinator metrics with
   * {@link Dimension#TIER_ALIAS}. Not serialized; derived from {@code historicalTierAliases}.
   */
  @JsonIgnore
  public Map<String, String> getTierToAliasName()
  {
    return tierToAliasName;
  }

  /**
   * List of servers to put in turbo-loading mode. These servers will use a larger thread pool to load
   * segments. This causes decreases the average time taken to load segments. However, this also means less resources
   * available to query threads which may cause a drop in query performance.
   *
   * @return Set of host:port entries
   */
  @JsonProperty
  public Set<String> getTurboLoadingNodes()
  {
    return turboLoadingNodes;
  }

  @Override
  public String toString()
  {
    return "CoordinatorDynamicConfig{" +
           "leadingTimeMillisBeforeCanMarkAsUnusedOvershadowedSegments="
           + markSegmentAsUnusedDelayMillis +
           ", maxOvershadowedSegmentsToMarkUnusedPerRun=" + maxOvershadowedSegmentsToMarkUnusedPerRun +
           ", markOvershadowedSegmentsUnusedBatchSize=" + markOvershadowedSegmentsUnusedBatchSize +
           ", maxSegmentsToMove=" + maxSegmentsToMove +
           ", replicantLifetime=" + replicantLifetime +
           ", replicationThrottleLimit=" + replicationThrottleLimit +
           ", balancerComputeThreads=" + balancerComputeThreads +
           ", specificDataSourcesToKillUnusedSegmentsIn=" + specificDataSourcesToKillUnusedSegmentsIn +
           ", killTaskSlotRatio=" + killTaskSlotRatio +
           ", maxKillTaskSlots=" + maxKillTaskSlots +
           ", dataSourcesToNotKillStalePendingSegmentsIn=" + dataSourcesToNotKillStalePendingSegmentsIn +
           ", maxSegmentsInNodeLoadingQueue=" + maxSegmentsInNodeLoadingQueue +
           ", decommissioningNodes=" + decommissioningNodes +
           ", pauseCoordination=" + pauseCoordination +
           ", replicateAfterLoadTimeout=" + replicateAfterLoadTimeout +
           ", turboLoadingNodes=" + turboLoadingNodes +
           ", cloneServers=" + cloneServers +
           ", cloneSyncCriteria=" + cloneSyncCriteria +
           ", historicalTierAliases=" + historicalTierAliases +
           '}';
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    CoordinatorDynamicConfig that = (CoordinatorDynamicConfig) o;

    return markSegmentAsUnusedDelayMillis == that.markSegmentAsUnusedDelayMillis
           && maxOvershadowedSegmentsToMarkUnusedPerRun == that.maxOvershadowedSegmentsToMarkUnusedPerRun
           && markOvershadowedSegmentsUnusedBatchSize == that.markOvershadowedSegmentsUnusedBatchSize
           && maxSegmentsToMove == that.maxSegmentsToMove
           && balancerComputeThreads == that.balancerComputeThreads
           && replicantLifetime == that.replicantLifetime
           && replicationThrottleLimit == that.replicationThrottleLimit
           && replicateAfterLoadTimeout == that.replicateAfterLoadTimeout
           && maxSegmentsInNodeLoadingQueue == that.maxSegmentsInNodeLoadingQueue
           && useRoundRobinSegmentAssignment == that.useRoundRobinSegmentAssignment
           && smartSegmentLoading == that.smartSegmentLoading
           && pauseCoordination == that.pauseCoordination
           && Objects.equals(
               specificDataSourcesToKillUnusedSegmentsIn,
               that.specificDataSourcesToKillUnusedSegmentsIn)
           && Objects.equals(killTaskSlotRatio, that.killTaskSlotRatio)
           && Objects.equals(maxKillTaskSlots, that.maxKillTaskSlots)
           && Objects.equals(
               dataSourcesToNotKillStalePendingSegmentsIn,
               that.dataSourcesToNotKillStalePendingSegmentsIn)
           && Objects.equals(decommissioningNodes, that.decommissioningNodes)
           && Objects.equals(turboLoadingNodes, that.turboLoadingNodes)
           && Objects.equals(debugDimensions, that.debugDimensions)
           && Objects.equals(cloneServers, that.cloneServers)
           && Objects.equals(cloneSyncCriteria, that.cloneSyncCriteria)
           && Objects.equals(historicalTierAliases, that.historicalTierAliases);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(
        markSegmentAsUnusedDelayMillis,
        maxOvershadowedSegmentsToMarkUnusedPerRun,
        markOvershadowedSegmentsUnusedBatchSize,
        maxSegmentsToMove,
        replicantLifetime,
        replicationThrottleLimit,
        balancerComputeThreads,
        maxSegmentsInNodeLoadingQueue,
        useRoundRobinSegmentAssignment,
        smartSegmentLoading,
        replicateAfterLoadTimeout,
        specificDataSourcesToKillUnusedSegmentsIn,
        killTaskSlotRatio,
        maxKillTaskSlots,
        dataSourcesToNotKillStalePendingSegmentsIn,
        decommissioningNodes,
        pauseCoordination,
        debugDimensions,
        turboLoadingNodes,
        cloneServers,
        cloneSyncCriteria,
        historicalTierAliases
    );
  }

  public static Builder builder()
  {
    return new Builder();
  }

  /**
   * Returns a value of {@code (num processors / 2)} to ensure that balancing
   * computations do not hog all Coordinator resources.
   */
  public static int getDefaultBalancerComputeThreads()
  {
    return Math.min(
        Math.max(1, JvmUtils.getRuntimeInfo().getAvailableProcessors() / 2),
        SegmentToMoveCalculator.MAX_BALANCER_THREADS
    );
  }

  private static class Defaults
  {
    static final long LEADING_MILLIS_BEFORE_MARK_UNUSED = TimeUnit.MINUTES.toMillis(15);
    static final int MAX_OVERSHADOWED_SEGMENTS_TO_MARK_UNUSED_PER_RUN = 50_000;
    static final int MARK_OVERSHADOWED_SEGMENTS_UNUSED_BATCH_SIZE = 5_000;
    static final int MAX_SEGMENTS_TO_MOVE = 100;
    static final int REPLICANT_LIFETIME = 15;
    static final int REPLICATION_THROTTLE_LIMIT = 500;
    static final int MAX_SEGMENTS_IN_NODE_LOADING_QUEUE = 500;
    static final boolean PAUSE_COORDINATION = false;
    static final boolean REPLICATE_AFTER_LOAD_TIMEOUT = false;
    static final boolean USE_ROUND_ROBIN_ASSIGNMENT = true;
    static final boolean SMART_SEGMENT_LOADING = true;

    static final double KILL_TASK_SLOT_RATIO = 0.1;
    static final int MAX_KILL_TASK_SLOTS = Integer.MAX_VALUE;
  }

  public static class Builder
  {
    private Long markSegmentAsUnusedDelayMillis;
    private Integer maxSegmentsToMove;
    private Integer replicantLifetime;
    private Integer replicationThrottleLimit;
    private Integer balancerComputeThreads;
    private Object specificDataSourcesToKillUnusedSegmentsIn;
    private Double killTaskSlotRatio;
    private Integer maxKillTaskSlots;
    private Object dataSourcesToNotKillStalePendingSegmentsIn;
    private Integer maxSegmentsInNodeLoadingQueue;
    private Object decommissioningNodes;
    private Map<String, String> debugDimensions;
    private Boolean pauseCoordination;
    private Boolean replicateAfterLoadTimeout;
    private Boolean useRoundRobinSegmentAssignment;
    private Boolean smartSegmentLoading;
    private Set<String> turboLoadingNodes;
    private Map<String, String> cloneServers;
    private CloneSyncCriteria cloneSyncCriteria;
    private Map<String, Set<String>> historicalTierAliases;
    private Integer maxOvershadowedSegmentsToMarkUnusedPerRun;
    private Integer markOvershadowedSegmentsUnusedBatchSize;

    public Builder()
    {
    }

    @JsonCreator
    public Builder(
        @JsonProperty("millisToWaitBeforeDeleting") @Nullable Long markSegmentAsUnusedDelayMillis,
        @JsonProperty("maxSegmentsToMove") @Nullable Integer maxSegmentsToMove,
        @JsonProperty("replicantLifetime") @Nullable Integer replicantLifetime,
        @JsonProperty("replicationThrottleLimit") @Nullable Integer replicationThrottleLimit,
        @JsonProperty("balancerComputeThreads") @Nullable Integer balancerComputeThreads,
        @JsonProperty("killDataSourceWhitelist") @Nullable Object specificDataSourcesToKillUnusedSegmentsIn,
        @JsonProperty("killTaskSlotRatio") @Nullable Double killTaskSlotRatio,
        @JsonProperty("maxKillTaskSlots") @Nullable Integer maxKillTaskSlots,
        @JsonProperty("killPendingSegmentsSkipList") @Nullable Object dataSourcesToNotKillStalePendingSegmentsIn,
        @JsonProperty("maxSegmentsInNodeLoadingQueue") @Nullable Integer maxSegmentsInNodeLoadingQueue,
        @JsonProperty("decommissioningNodes") @Nullable Object decommissioningNodes,
        @JsonProperty("pauseCoordination") @Nullable Boolean pauseCoordination,
        @JsonProperty("replicateAfterLoadTimeout") @Nullable Boolean replicateAfterLoadTimeout,
        @JsonProperty("useRoundRobinSegmentAssignment") @Nullable Boolean useRoundRobinSegmentAssignment,
        @JsonProperty("smartSegmentLoading") @Nullable Boolean smartSegmentLoading,
        @JsonProperty("debugDimensions") @Nullable Map<String, String> debugDimensions,
        @JsonProperty("turboLoadingNodes") @Nullable Set<String> turboLoadingNodes,
        @JsonProperty("cloneServers") @Nullable Map<String, String> cloneServers,
        @JsonProperty("cloneSyncCriteria") @Nullable CloneSyncCriteria cloneSyncCriteria,
        @JsonProperty("historicalTierAliases") @Nullable Map<String, Set<String>> historicalTierAliases,
        @JsonProperty("maxOvershadowedSegmentsToMarkUnusedPerRun") @Nullable Integer maxOvershadowedSegmentsToMarkUnusedPerRun,
        @JsonProperty("markOvershadowedSegmentsUnusedBatchSize") @Nullable Integer markOvershadowedSegmentsUnusedBatchSize
    )
    {
      this.markSegmentAsUnusedDelayMillis = markSegmentAsUnusedDelayMillis;
      this.maxSegmentsToMove = maxSegmentsToMove;
      this.replicantLifetime = replicantLifetime;
      this.replicationThrottleLimit = replicationThrottleLimit;
      this.balancerComputeThreads = balancerComputeThreads;
      this.specificDataSourcesToKillUnusedSegmentsIn = specificDataSourcesToKillUnusedSegmentsIn;
      this.killTaskSlotRatio = killTaskSlotRatio;
      this.maxKillTaskSlots = maxKillTaskSlots;
      this.dataSourcesToNotKillStalePendingSegmentsIn = dataSourcesToNotKillStalePendingSegmentsIn;
      this.maxSegmentsInNodeLoadingQueue = maxSegmentsInNodeLoadingQueue;
      this.decommissioningNodes = decommissioningNodes;
      this.pauseCoordination = pauseCoordination;
      this.replicateAfterLoadTimeout = replicateAfterLoadTimeout;
      this.useRoundRobinSegmentAssignment = useRoundRobinSegmentAssignment;
      this.smartSegmentLoading = smartSegmentLoading;
      this.debugDimensions = debugDimensions;
      this.turboLoadingNodes = turboLoadingNodes;
      this.cloneServers = cloneServers;
      this.cloneSyncCriteria = cloneSyncCriteria;
      this.historicalTierAliases = historicalTierAliases;
      this.maxOvershadowedSegmentsToMarkUnusedPerRun = maxOvershadowedSegmentsToMarkUnusedPerRun;
      this.markOvershadowedSegmentsUnusedBatchSize = markOvershadowedSegmentsUnusedBatchSize;
    }

    public Builder withMarkSegmentAsUnusedDelayMillis(long leadingTimeMillis)
    {
      this.markSegmentAsUnusedDelayMillis = leadingTimeMillis;
      return this;
    }

    public Builder withMaxOvershadowedSegmentsToMarkUnusedPerRun(int maxOvershadowedSegmentsToMarkUnusedPerRun)
    {
      this.maxOvershadowedSegmentsToMarkUnusedPerRun = maxOvershadowedSegmentsToMarkUnusedPerRun;
      return this;
    }

    public Builder withMarkOvershadowedSegmentsUnusedBatchSize(int markOvershadowedSegmentsUnusedBatchSize)
    {
      this.markOvershadowedSegmentsUnusedBatchSize = markOvershadowedSegmentsUnusedBatchSize;
      return this;
    }

    public Builder withMaxSegmentsToMove(int maxSegmentsToMove)
    {
      this.maxSegmentsToMove = maxSegmentsToMove;
      return this;
    }

    public Builder withSmartSegmentLoading(boolean smartSegmentLoading)
    {
      this.smartSegmentLoading = smartSegmentLoading;
      return this;
    }

    public Builder withTurboLoadingNodes(Set<String> turboLoadingNodes)
    {
      this.turboLoadingNodes = turboLoadingNodes;
      return this;
    }

    public Builder withReplicantLifetime(int replicantLifetime)
    {
      this.replicantLifetime = replicantLifetime;
      return this;
    }

    public Builder withReplicationThrottleLimit(int replicationThrottleLimit)
    {
      this.replicationThrottleLimit = replicationThrottleLimit;
      return this;
    }

    public Builder withSpecificDataSourcesToKillUnusedSegmentsIn(Set<String> dataSources)
    {
      this.specificDataSourcesToKillUnusedSegmentsIn = dataSources;
      return this;
    }

    public Builder withDatasourcesToNotKillPendingSegmentsIn(Set<String> datasources)
    {
      this.dataSourcesToNotKillStalePendingSegmentsIn = datasources;
      return this;
    }

    public Builder withKillTaskSlotRatio(Double killTaskSlotRatio)
    {
      this.killTaskSlotRatio = killTaskSlotRatio;
      return this;
    }

    public Builder withMaxKillTaskSlots(Integer maxKillTaskSlots)
    {
      this.maxKillTaskSlots = maxKillTaskSlots;
      return this;
    }

    public Builder withMaxSegmentsInNodeLoadingQueue(int maxSegmentsInNodeLoadingQueue)
    {
      this.maxSegmentsInNodeLoadingQueue = maxSegmentsInNodeLoadingQueue;
      return this;
    }

    public Builder withDecommissioningNodes(Set<String> decommissioning)
    {
      this.decommissioningNodes = decommissioning;
      return this;
    }

    public Builder withPauseCoordination(boolean pauseCoordination)
    {
      this.pauseCoordination = pauseCoordination;
      return this;
    }

    public Builder withReplicateAfterLoadTimeout(boolean replicateAfterLoadTimeout)
    {
      this.replicateAfterLoadTimeout = replicateAfterLoadTimeout;
      return this;
    }

    public Builder withUseRoundRobinSegmentAssignment(boolean useRoundRobinSegmentAssignment)
    {
      this.useRoundRobinSegmentAssignment = useRoundRobinSegmentAssignment;
      return this;
    }

    public Builder withCloneServers(Map<String, String> cloneServers)
    {
      this.cloneServers = cloneServers;
      return this;
    }

    public Builder withCloneSyncCriteria(CloneSyncCriteria cloneSyncCriteria)
    {
      this.cloneSyncCriteria = cloneSyncCriteria;
      return this;
    }

    public Builder withHistoricalTierAliases(Map<String, Set<String>> historicalTierAliases)
    {
      this.historicalTierAliases = historicalTierAliases;
      return this;
    }

    /**
     * Builds a CoordinatoryDynamicConfig using either the configured values, or
     * the default value if not configured.
     */
    public CoordinatorDynamicConfig build()
    {
      return new CoordinatorDynamicConfig(
          valueOrDefault(
              markSegmentAsUnusedDelayMillis,
              Defaults.LEADING_MILLIS_BEFORE_MARK_UNUSED
          ),
          valueOrDefault(maxSegmentsToMove, Defaults.MAX_SEGMENTS_TO_MOVE),
          valueOrDefault(replicantLifetime, Defaults.REPLICANT_LIFETIME),
          valueOrDefault(replicationThrottleLimit, Defaults.REPLICATION_THROTTLE_LIMIT),
          valueOrDefault(balancerComputeThreads, getDefaultBalancerComputeThreads()),
          specificDataSourcesToKillUnusedSegmentsIn,
          valueOrDefault(killTaskSlotRatio, Defaults.KILL_TASK_SLOT_RATIO),
          valueOrDefault(maxKillTaskSlots, Defaults.MAX_KILL_TASK_SLOTS),
          dataSourcesToNotKillStalePendingSegmentsIn,
          valueOrDefault(maxSegmentsInNodeLoadingQueue, Defaults.MAX_SEGMENTS_IN_NODE_LOADING_QUEUE),
          decommissioningNodes,
          valueOrDefault(pauseCoordination, Defaults.PAUSE_COORDINATION),
          valueOrDefault(replicateAfterLoadTimeout, Defaults.REPLICATE_AFTER_LOAD_TIMEOUT),
          valueOrDefault(useRoundRobinSegmentAssignment, Defaults.USE_ROUND_ROBIN_ASSIGNMENT),
          valueOrDefault(smartSegmentLoading, Defaults.SMART_SEGMENT_LOADING),
          debugDimensions,
          turboLoadingNodes,
          cloneServers,
          cloneSyncCriteria,
          historicalTierAliases,
          valueOrDefault(
              maxOvershadowedSegmentsToMarkUnusedPerRun,
              Defaults.MAX_OVERSHADOWED_SEGMENTS_TO_MARK_UNUSED_PER_RUN
          ),
          valueOrDefault(
              markOvershadowedSegmentsUnusedBatchSize,
              Defaults.MARK_OVERSHADOWED_SEGMENTS_UNUSED_BATCH_SIZE
          )
      );
    }

    private static <T> T valueOrDefault(@Nullable T value, @NotNull T defaultValue)
    {
      return value == null ? defaultValue : value;
    }

    public CoordinatorDynamicConfig build(CoordinatorDynamicConfig defaults)
    {
      return new CoordinatorDynamicConfig(
          valueOrDefault(
              markSegmentAsUnusedDelayMillis,
              defaults.getMarkSegmentAsUnusedDelayMillis()
          ),
          valueOrDefault(maxSegmentsToMove, defaults.getMaxSegmentsToMove()),
          valueOrDefault(replicantLifetime, defaults.getReplicantLifetime()),
          valueOrDefault(replicationThrottleLimit, defaults.getReplicationThrottleLimit()),
          valueOrDefault(balancerComputeThreads, defaults.getBalancerComputeThreads()),
          valueOrDefault(specificDataSourcesToKillUnusedSegmentsIn, defaults.getSpecificDataSourcesToKillUnusedSegmentsIn()),
          valueOrDefault(killTaskSlotRatio, defaults.killTaskSlotRatio),
          valueOrDefault(maxKillTaskSlots, defaults.maxKillTaskSlots),
          valueOrDefault(dataSourcesToNotKillStalePendingSegmentsIn, defaults.getDataSourcesToNotKillStalePendingSegmentsIn()),
          valueOrDefault(maxSegmentsInNodeLoadingQueue, defaults.getMaxSegmentsInNodeLoadingQueue()),
          valueOrDefault(decommissioningNodes, defaults.getDecommissioningNodes()),
          valueOrDefault(pauseCoordination, defaults.getPauseCoordination()),
          valueOrDefault(replicateAfterLoadTimeout, defaults.getReplicateAfterLoadTimeout()),
          valueOrDefault(useRoundRobinSegmentAssignment, defaults.isUseRoundRobinSegmentAssignment()),
          valueOrDefault(smartSegmentLoading, defaults.isSmartSegmentLoading()),
          valueOrDefault(debugDimensions, defaults.getDebugDimensions()),
          valueOrDefault(turboLoadingNodes, defaults.getTurboLoadingNodes()),
          valueOrDefault(cloneServers, defaults.getCloneServers()),
          valueOrDefault(cloneSyncCriteria, defaults.getCloneSyncCriteria()),
          valueOrDefault(historicalTierAliases, defaults.getHistoricalTierAliases()),
          valueOrDefault(
              maxOvershadowedSegmentsToMarkUnusedPerRun,
              defaults.getMaxOvershadowedSegmentsToMarkUnusedPerRun()
          ),
          valueOrDefault(
              markOvershadowedSegmentsUnusedBatchSize,
              defaults.getMarkOvershadowedSegmentsUnusedBatchSize()
          )
      );
    }
  }
}
