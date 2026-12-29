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

package org.apache.druid.server.coordinator.balancer;

import org.apache.druid.server.coordinator.ServerHolder;
import org.apache.druid.server.coordinator.loading.SegmentAction;
import org.apache.druid.timeline.DataSegment;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

public final class ReservoirSegmentSampler
{

  /**
   * Picks segments from the given set of servers that can be moved to other
   * servers for balancing.
   *
   * @param serverHolders        Set of historicals to consider for picking segments
   * @param maxSegmentsToPick    Maximum number of segments to pick
   * @param segmentProvider      Function to extract all movable segments from a
   *                             {@link ServerHolder}.
   * @param broadcastDatasources Segments belonging to these datasources will not
   *                             be picked for balancing, since they should be
   *                             loaded on all servers anyway.
   * @return Iterator over {@link BalancerSegmentHolder}s, each of which contains
   * a segment picked for moving and the server from which it was picked.
   */
  public static List<BalancerSegmentHolder> pickMovableSegmentsFrom(
      List<ServerHolder> serverHolders,
      int maxSegmentsToPick,
      Function<ServerHolder, Collection<DataSegment>> segmentProvider,
      Set<String> broadcastDatasources
  )
  {
    if (maxSegmentsToPick == 0 || serverHolders.isEmpty()) {
      return Collections.emptyList();
    }

    final List<BalancerSegmentHolder> pickedSegments = new ArrayList<>(maxSegmentsToPick);
    int numSoFar = 0;

    for (ServerHolder server : serverHolders) {
      if (!server.getServer().getType().isSegmentReplicationTarget()) {
        // if the server only handles broadcast segments (which don't need to be rebalanced), we have nothing to do
        continue;
      }

      final Collection<DataSegment> movableSegments = segmentProvider.apply(server);
      for (DataSegment segment : movableSegments) {
        if (broadcastDatasources.contains(segment.getDataSource())) {
          // we don't need to rebalance segments that were assigned via broadcast rules
          continue;
        } else if (server.getActionOnSegment(segment) == SegmentAction.MOVE_FROM) {
          // Do not pick a segment which is already being moved
          continue;
        }

        if (numSoFar < maxSegmentsToPick) {
          pickedSegments.add(new BalancerSegmentHolder(server, segment));
          numSoFar++;
          continue;
        }
        int randNum = ThreadLocalRandom.current().nextInt(numSoFar + 1);
        if (randNum < maxSegmentsToPick) {
          pickedSegments.set(randNum, new BalancerSegmentHolder(server, segment));
        }
        numSoFar++;
      }
    }
    return pickedSegments;
  }

  private ReservoirSegmentSampler()
  {
  }
}
