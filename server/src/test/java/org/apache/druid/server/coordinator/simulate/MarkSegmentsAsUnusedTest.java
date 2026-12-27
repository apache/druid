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

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.client.DruidServer;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.rpc.indexing.NoopOverlordClient;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.rpc.indexing.SegmentUpdateResponse;
import org.apache.druid.segment.TestDataSource;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.server.coordinator.DruidCoordinator;
import org.apache.druid.server.http.SegmentsToUpdateFilter;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class MarkSegmentsAsUnusedTest extends CoordinatorSimulationBaseTest
{
  @Override
  @BeforeEach
  public void setUp()
  {

  }

  @Test
  public void testSegmentsOvershadowedByZeroReplicaSegmentsAreMarkedAsUnused()
  {
    final long size1TB = 1_000_000;
    final List<DruidServer> servers = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      servers.add(createHistorical(i, Tier.T1, size1TB));
    }

    final List<DataSegment> segmentsV0 = Segments.WIKI_10X1D;
    final CoordinatorDynamicConfig dynamicConfig
        = CoordinatorDynamicConfig.builder().withMarkSegmentAsUnusedDelayMillis(0).build();
    final CoordinatorSimulation sim =
        CoordinatorSimulation.builder()
                             .withRules(TestDataSource.WIKI, Load.on(Tier.T1, 0).forever())
                             .withServers(servers)
                             .withSegments(segmentsV0)
                             .withDynamicConfig(dynamicConfig)
                             .build();
    startSimulation(sim);

    // Run 1: No segment is loaded
    runCoordinatorCycle();
    verifyNotEmitted(Metric.ASSIGNED_COUNT);

    // Add v1 segments to overshadow v0 segments
    final List<DataSegment> segmentsV1 = segmentsV0.stream().map(
        segment -> segment.withVersion(segment.getVersion() + "__new")
    ).collect(Collectors.toList());
    addSegments(segmentsV1);

    // Run 2: nothing is loaded, v0 segments are overshadowed and marked as unused
    runCoordinatorCycle();
    verifyNotEmitted(Metric.ASSIGNED_COUNT);
    verifyValue(Metric.OVERSHADOWED_COUNT, 10L);
  }

  @Test
  public void testDropRuleMarksSegmentsAsUnusedInBatches()
  {
    final int numSegments = 2 * DruidCoordinator.MARK_UNUSED_BATCH_SIZE + 1;
    final RecordingOverlordClient overlordClient = new RecordingOverlordClient(Integer.MAX_VALUE);
    startSimulation(createDropSimulation(numSegments, overlordClient));

    runCoordinatorCycle();

    Assertions.assertEquals(
        List.of(DruidCoordinator.MARK_UNUSED_BATCH_SIZE, DruidCoordinator.MARK_UNUSED_BATCH_SIZE, 1),
        overlordClient.batchSizes
    );
    Assertions.assertEquals(numSegments, overlordClient.requestedSegmentIds.size());
    verifyValue(Metric.DELETED_COUNT, (long) numSegments);
  }

  @Test
  public void testDropRuleStopsAfterFailedBatchAndReportsSegmentsAlreadyMarked()
  {
    final int numSegments = 3 * DruidCoordinator.MARK_UNUSED_BATCH_SIZE;
    final RecordingOverlordClient overlordClient = new RecordingOverlordClient(1);
    startSimulation(createDropSimulation(numSegments, overlordClient));

    runCoordinatorCycle();

    // The second batch fails and the third is never sent
    Assertions.assertEquals(
        List.of(DruidCoordinator.MARK_UNUSED_BATCH_SIZE, DruidCoordinator.MARK_UNUSED_BATCH_SIZE),
        overlordClient.batchSizes
    );
    verifyValue(Metric.DELETED_COUNT, (long) DruidCoordinator.MARK_UNUSED_BATCH_SIZE);
  }

  private static CoordinatorSimulation createDropSimulation(int numSegments, OverlordClient overlordClient)
  {
    final List<DataSegment> segments =
        CreateDataSegments.ofDatasource(TestDataSource.WIKI)
                          .forIntervals(1, Granularities.DAY)
                          .startingAt("2022-01-01")
                          .withNumPartitions(numSegments)
                          .eachOfSizeInMb(500);
    return CoordinatorSimulation.builder()
                                .withRules(TestDataSource.WIKI, Drop.forever())
                                .withServers(createHistorical(1, Tier.T1, 1_000_000))
                                .withSegments(segments)
                                .withOverlordClient(overlordClient)
                                .build();
  }

  /**
   * Records requests to mark segments as unused, and fails all requests after the
   * first {@code numSuccessfulRequests}.
   */
  private static class RecordingOverlordClient extends NoopOverlordClient
  {
    private final int numSuccessfulRequests;
    private final List<Integer> batchSizes = new ArrayList<>();
    private final Set<String> requestedSegmentIds = new HashSet<>();

    private RecordingOverlordClient(int numSuccessfulRequests)
    {
      this.numSuccessfulRequests = numSuccessfulRequests;
    }

    @Override
    public ListenableFuture<SegmentUpdateResponse> markSegmentsAsUnused(
        String dataSource,
        SegmentsToUpdateFilter filter
    )
    {
      final Set<String> segmentIds = filter.getSegmentIds();
      batchSizes.add(segmentIds.size());
      requestedSegmentIds.addAll(segmentIds);
      return batchSizes.size() > numSuccessfulRequests
             ? Futures.immediateFailedFuture(new ISE("Request timed out"))
             : Futures.immediateFuture(new SegmentUpdateResponse(segmentIds.size()));
    }
  }
}
