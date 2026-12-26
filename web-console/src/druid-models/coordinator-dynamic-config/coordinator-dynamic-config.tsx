/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { Code } from '@blueprintjs/core';

import type { Field } from '../../components';
import { ExternalLink } from '../../components';
import { getLink } from '../../links';

export interface CoordinatorDynamicConfig {
  maxSegmentsToMove?: number;
  balancerComputeThreads?: number;
  killDataSourceWhitelist?: string[];
  killTaskSlotRatio?: number;
  maxKillTaskSlots?: number;
  killPendingSegmentsSkipList?: string[];
  maxSegmentsInNodeLoadingQueue?: number;
  millisToWaitBeforeDeleting?: number;
  maxOvershadowedSegmentsToMarkUnusedPerRun?: number;
  replicantLifetime?: number;
  replicationThrottleLimit?: number;
  decommissioningNodes?: string[];
  pauseCoordination?: boolean;
  replicateAfterLoadTimeout?: boolean;
  useRoundRobinSegmentAssignment?: boolean;
  smartSegmentLoading?: boolean;
  preferAssignmentBySegmentLoadSpec?: boolean;
  turboLoadingNodes?: string[];
  historicalTierAliases?: Record<string, string[]>;

  // Undocumented
  debugDimensions?: any;
}

export function getTierToAliasLookup(
  config: CoordinatorDynamicConfig | undefined,
): Record<string, string> {
  const lookup: Record<string, string> = {};
  for (const [alias, tiers] of Object.entries(config?.historicalTierAliases || {})) {
    for (const tier of tiers) {
      lookup[tier] = alias;
    }
  }
  return lookup;
}

export const COORDINATOR_DYNAMIC_CONFIG_FIELDS: Field<CoordinatorDynamicConfig>[] = [
  {
    name: 'pauseCoordination',
    type: 'boolean',
    defaultValue: false,
    info: (
      <>
        Boolean flag for whether or not the coordinator should execute its various duties of
        coordinating the cluster. Setting this to true essentially pauses all coordination work
        while allowing the API to remain up. Duties that are paused include all classes that
        implement the <Code>CoordinatorDuty</Code> interface. Such duties include: Segment
        balancing, Segment compaction, Submitting kill tasks for unused segments (if enabled),
        Logging of used segments in the cluster, Marking of newly unused or overshadowed segments,
        Matching and execution of load/drop rules for used segments, Unloading segments that are no
        longer marked as used from Historical servers. An example of when an admin may want to pause
        coordination would be if they are doing deep storage maintenance on HDFS Name Nodes with
        downtime and don&apos;t want the coordinator to be directing Historical Nodes to hit the
        Name Node with API requests until maintenance is done and the deep store is declared healthy
        for use again.
      </>
    ),
  },

  // Start "smart" segment loading section

  {
    name: 'smartSegmentLoading',
    type: 'boolean',
    defaultValue: true,
    info: (
      <>
        Enables{' '}
        <ExternalLink href={`${getLink('DOCS')}/configuration#smart-segment-loading`}>
          &quot;smart&quot; segment loading mode
        </ExternalLink>{' '}
        which dynamically computes the optimal values of several properties that maximize
        Coordinator performance.
      </>
    ),
  },
  {
    name: 'maxSegmentsToMove',
    type: 'number',
    defaultValue: 100,
    defined: cdc => (cdc.smartSegmentLoading === false ? true : undefined),
    info: <>The maximum number of segments that can be moved at any given time.</>,
  },
  {
    name: 'maxSegmentsInNodeLoadingQueue',
    type: 'number',
    defaultValue: 500,
    defined: cdc => (cdc.smartSegmentLoading === false ? true : undefined),
    info: (
      <>
        The maximum number of segments that could be queued for loading to any given server. This
        parameter could be used to speed up segments loading process, especially if there are
        &quot;slow&quot; nodes in the cluster (with low loading speed) or if too much segments
        scheduled to be replicated to some particular node (faster loading could be preferred to
        better segments distribution). Desired value depends on segments loading speed, acceptable
        replication time and number of nodes. Value 1000 could be a start point for a rather big
        cluster. Default value is 500.
      </>
    ),
  },
  {
    name: 'useRoundRobinSegmentAssignment',
    type: 'boolean',
    defaultValue: true,
    defined: cdc => (cdc.smartSegmentLoading === false ? true : undefined),
    info: (
      <>
        Boolean flag for whether segments should be assigned to historicals in a round robin
        fashion. When disabled, segment assignment is done using the chosen balancer strategy. When
        enabled, this can speed up segment assignments leaving balancing to move the segments to
        their optimal locations (based on the balancer strategy) lazily.
      </>
    ),
  },
  {
    name: 'replicationThrottleLimit',
    type: 'number',
    defaultValue: 500,
    defined: cdc => (cdc.smartSegmentLoading === false ? true : undefined),
    info: <>The maximum number of segments that can be replicated at one time.</>,
  },
  {
    name: 'replicantLifetime',
    type: 'number',
    defaultValue: 15,
    defined: cdc => (cdc.smartSegmentLoading === false ? true : undefined),
    info: (
      <>
        The maximum number of Coordinator runs for which a segment can wait in the load queue of a
        Historical before Druid raises an alert.
      </>
    ),
  },

  // End "smart" segment loading section

  {
    name: 'preferAssignmentBySegmentLoadSpec',
    type: 'boolean',
    defaultValue: true,
    info: (
      <>
        Boolean flag for whether segment assignment should prefer a Historical already serving a
        different segment with the same load spec, so the Historical can reuse its cached copy
        instead of downloading from deep storage again. Only applies to Historicals that announce
        support for this.
      </>
    ),
  },
  {
    name: 'decommissioningNodes',
    type: 'string-array',
    emptyValue: [],
    info: (
      <>
        List of historical services to &apos;decommission&apos;. Coordinator will not assign new
        segments to &apos;decommissioning&apos; services, and segments will be moved away from them
        to be placed on non-decommissioning services at the maximum rate specified by{' '}
        <Code>maxSegmentsToMove</Code>.
      </>
    ),
  },
  {
    name: 'killDataSourceWhitelist',
    label: 'Kill datasource whitelist',
    type: 'string-array',
    emptyValue: [],
    info: (
      <>
        List of dataSources for which kill tasks are sent if property{' '}
        <Code>druid.coordinator.kill.on</Code> is true. This can be a list of comma-separated
        dataSources or a JSON array.
      </>
    ),
  },
  {
    name: 'killPendingSegmentsSkipList',
    type: 'string-array',
    emptyValue: [],
    info: (
      <>
        List of dataSources for which pendingSegments are NOT cleaned up if property{' '}
        <Code>druid.coordinator.kill.pendingSegments.on</Code> is true. This can be a list of
        comma-separated dataSources or a JSON array.
      </>
    ),
  },
  {
    name: 'killTaskSlotRatio',
    type: 'ratio',
    defaultValue: 1,
    info: (
      <>
        Ratio of total available task slots, including autoscaling if applicable that will be
        allowed for kill tasks. This limit only applies for kill tasks that are spawned
        automatically by the Coordinator&apos;s auto kill duty, which is enabled when
        <Code>druid.coordinator.kill.on</Code> is true.
      </>
    ),
  },
  {
    name: 'maxKillTaskSlots',
    type: 'number',
    defaultValue: 2147483647,
    info: (
      <>
        Maximum number of tasks that will be allowed for kill tasks. This limit only applies for
        kill tasks that are spawned automatically by the Coordinator&apos;s auto kill duty, which is
        enabled when <Code>druid.coordinator.kill.on</Code> is true.
      </>
    ),
    min: 1,
  },
  {
    name: 'balancerComputeThreads',
    type: 'number',
    defaultValue: 1,
    info: (
      <>
        Thread pool size for computing moving cost of segments during segment balancing. Consider
        increasing this if you have a lot of segments and moving segments begins to stall.
      </>
    ),
  },
  {
    name: 'millisToWaitBeforeDeleting',
    type: 'number',
    defaultValue: 900000,
    info: (
      <>
        How long does the Coordinator need to be a leader before it can start marking overshadowed
        segments as unused in metadata storage.
      </>
    ),
  },
  {
    name: 'maxOvershadowedSegmentsToMarkUnusedPerRun',
    type: 'number',
    defaultValue: 50000,
    min: 1,
    info: (
      <>
        The maximum number of overshadowed segments the Coordinator marks as unused in a single run.
        Remaining overshadowed segments are marked as unused in subsequent runs.
      </>
    ),
  },
  {
    name: 'replicateAfterLoadTimeout',
    type: 'boolean',
    defaultValue: false,
    info: (
      <>
        Boolean flag for whether or not additional replication is needed for segments that have
        failed to load due to the expiry of <Code>druid.coordinator.load.timeout</Code>. If this is
        set to true, the coordinator will attempt to replicate the failed segment on a different
        historical server. This helps improve the segment availability if there are a few slow
        historicals in the cluster. However, the slow historical may still load the segment later
        and the coordinator may issue drop requests if the segment is over-replicated.
      </>
    ),
  },
  {
    name: 'turboLoadingNodes',
    type: 'string-array',
    experimental: true,
    info: (
      <>
        <p>
          List of Historical servers to place in turbo loading mode. These servers use the bootstrap
          thread pool to load segments, potentially at the cost of query performance. Turbo loading
          increases load concurrency only when <Code>druid.segmentCache.numBootstrapThreads</Code>{' '}
          is set higher than <Code>druid.segmentCache.numLoadingThreads</Code>. For servers
          specified in <Code>turboLoadingNodes</Code>,{' '}
          <Code>druid.coordinator.loadqueuepeon.http.batchSize</Code> is ignored and the coordinator
          uses the value of the respective <Code>druid.segmentCache.numBootstrapThreads</Code> as
          the batch size, matching the server&apos;s turbo loading thread count. If{' '}
          <Code>druid.segmentCache.numBootstrapThreads</Code> is unset, both the turbo loading
          thread count and the coordinator&apos;s batch size use{' '}
          <Code>druid.segmentCache.numLoadingThreads</Code>.
        </p>
        <p>
          Please use this config with caution. All servers should eventually be removed from this
          list once the segment loading on the respective historicals is finished.
        </p>
      </>
    ),
  },
  {
    name: 'historicalTierAliases',
    type: 'json',
    placeholder: '{"hot": ["hot_v1", "hot_v2"]}',
    info: (
      <>
        A map of virtual alias tier names to the sets of physical historical tiers they represent.
        Retention rules can reference an alias tier instead of listing each physical tier
        separately. An alias tier cannot itself be a physical tier name.
      </>
    ),
  },
];
