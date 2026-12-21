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

package org.apache.druid.server.coordinator.simulate;

import org.apache.druid.client.DruidServer;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.segment.TestDataSource;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Coordinator simulation test verifying that a loadSpec-upgraded segment (same load spec as its predecessor, bumped
 * version) is preferentially assigned to the historical already serving the predecessor.
 */
public class UpgradedSegmentAssignmentTest extends CoordinatorSimulationBaseTest
{
  private final String datasource = TestDataSource.WIKI;
  private final Map<String, Object> loadSpec = Map.of("type", "test", "key", "wiki-2022-01-01-upgrade");

  private DataSegment v1;
  private DataSegment v2;

  private DruidServer historicalT11;
  private DruidServer historicalT12;
  private DruidServer historicalT13;

  @Override
  @BeforeEach
  public void setUp()
  {
    v1 = segmentOfVersion("1");
    v2 = segmentOfVersion("2");

    historicalT11 = createHistoricalWithDeepStoragePathCacheEntries(1, Tier.T1, 10_000);
    historicalT12 = createHistoricalWithDeepStoragePathCacheEntries(2, Tier.T1, 10_000);
    historicalT13 = createHistoricalWithDeepStoragePathCacheEntries(3, Tier.T1, 10_000);
  }

  private DataSegment segmentOfVersion(String version)
  {
    return CreateDataSegments.ofDatasource(datasource)
                             .forIntervals(1, Granularities.DAY)
                             .startingAt("2022-01-01")
                             .withNumPartitions(1)
                             .withVersion(version)
                             .withLoadSpec(loadSpec)
                             .eachOfSizeInMb(500)
                             .get(0);
  }

  private static CoordinatorDynamicConfig.Builder baseDynamicConfig()
  {
    return CoordinatorDynamicConfig.builder()
                                   .withSmartSegmentLoading(false)
                                   .withMaxSegmentsToMove(0)
                                   .withMaxSegmentsInNodeLoadingQueue(0)
                                   .withReplicationThrottleLimit(10)
                                   .withPreferAssignmentBySegmentLoadSpec(true);
  }

  private CoordinatorSimulation buildSim(
      List<DataSegment> segments,
      int numReplicas,
      CoordinatorDynamicConfig.Builder dynamicConfig,
      DruidServer... servers
  )
  {
    return CoordinatorSimulation.builder()
                                .withSegments(segments)
                                .withServers(servers)
                                .withDynamicConfig(dynamicConfig.build())
                                .withRules(datasource, Load.on(Tier.T1, numReplicas).forever())
                                .build();
  }

  @Test
  public void testUpgradedSegmentIsAssignedToHistoricalAlreadyServingPredecessor()
  {
    final CoordinatorSimulation sim =
        buildSim(List.of(v1, v2), 1, baseDynamicConfig(), historicalT11, historicalT12, historicalT13);

    // v1 is already loaded on histT11; v2 (the loadSpec upgrade) does not exist anywhere yet
    historicalT11.addDataSegment(v1);

    startSimulation(sim);
    runCoordinatorCycle();

    // v2 is assigned to histT11, even though histT12/histT13 are otherwise identical and completely empty, and
    // would be the balancer's natural choice to spread load if the load-spec preference were not in effect.
    verifyValue(Metric.ASSIGNED_COUNT, filterByDatasource(datasource), 1L);

    loadQueuedSegments();
    Assertions.assertEquals(2, historicalT11.getTotalSegments());
    Assertions.assertEquals(0, historicalT12.getTotalSegments());
    Assertions.assertEquals(0, historicalT13.getTotalSegments());
  }

  @Test
  public void testUpgradedSegmentIsNotPreferredWhenFeatureIsDisabled()
  {
    final CoordinatorSimulation sim = buildSim(
        List.of(v1, v2),
        1,
        baseDynamicConfig().withPreferAssignmentBySegmentLoadSpec(false),
        historicalT11,
        historicalT12
    );

    historicalT11.addDataSegment(v1);

    startSimulation(sim);
    runCoordinatorCycle();

    // With the preference disabled, v2 goes through the normal strategic path and lands on the completely empty
    // histT12 instead of histT11, the inverse of the preferred outcome in the test above
    verifyValue(Metric.ASSIGNED_COUNT, filterByDatasource(datasource), 1L);

    loadQueuedSegments();
    Assertions.assertEquals(1, historicalT11.getTotalSegments());
    Assertions.assertEquals(1, historicalT12.getTotalSegments());
  }

  @Test
  public void testUpgradedSegmentIsAssignedToEveryHistoricalAlreadyServingPredecessor()
  {
    final CoordinatorSimulation sim =
        buildSim(List.of(v1, v2), 2, baseDynamicConfig(), historicalT11, historicalT12, historicalT13);

    // v1 is already fully replicated on histT11 and histT12; histT13 has no copy of it
    historicalT11.addDataSegment(v1);
    historicalT12.addDataSegment(v1);

    startSimulation(sim);
    runCoordinatorCycle();

    // Both of v2's replicas go to the servers already serving v1, not histT13, even though it is empty
    verifyValue(Metric.ASSIGNED_COUNT, filterByDatasource(datasource), 2L);

    loadQueuedSegments();
    Assertions.assertEquals(2, historicalT11.getTotalSegments());
    Assertions.assertEquals(2, historicalT12.getTotalSegments());
    Assertions.assertEquals(0, historicalT13.getTotalSegments());
  }

  @Test
  public void testUpgradeIsNotPreferredToDecommissioningHistorical()
  {
    final CoordinatorSimulation sim = buildSim(
        List.of(v1, v2),
        1,
        baseDynamicConfig().withDecommissioningNodes(Collections.singleton(historicalT11.getName())),
        historicalT11,
        historicalT12
    );

    historicalT11.addDataSegment(v1);

    startSimulation(sim);
    runCoordinatorCycle();

    // v2 is assigned to histT12 instead, because histT11 (the predecessor's server) is decommissioning
    verifyValue(Metric.ASSIGNED_COUNT, filterByDatasource(datasource), 1L);

    loadQueuedSegments();
    Assertions.assertEquals(1, historicalT11.getTotalSegments());
    Assertions.assertEquals(1, historicalT12.getTotalSegments());
  }

  @Test
  public void testUpgradePartiallyMatchedByLoadSpecFallsBackToStrategicAssignmentForRemainingReplicas()
  {
    final CoordinatorSimulation sim =
        buildSim(List.of(v1, v2), 2, baseDynamicConfig(), historicalT11, historicalT12);

    // Only histT11 serves v1; histT12 has no copy of it, so only one of v2's two replicas can be reused
    historicalT11.addDataSegment(v1);

    startSimulation(sim);
    runCoordinatorCycle();

    // One replica is placed on histT11 via the load-spec match, the other falls back to histT12
    verifyValue(Metric.ASSIGNED_COUNT, filterByDatasource(datasource), 2L);

    loadQueuedSegments();
    Assertions.assertEquals(2, historicalT11.getTotalSegments());
    Assertions.assertEquals(1, historicalT12.getTotalSegments());
  }
}
