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

package org.apache.druid.segment.realtime.appenderator;

import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.realtime.FireHydrant;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;

public class SwappedIndexReleaseGateTest extends InitializedNullHandlingTest
{
  @Test
  public void testWithinLimitWhileTrackedIndexesFitTheLimit()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    gate.track(newHydrant());
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testWithinLimitAgainOnceQueriesCloseEnoughIndexes() throws IOException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    final FireHydrant first = newHydrant();
    final FireHydrant second = newHydrant();
    gate.track(first);
    gate.track(second);
    final Segment heldByQuery = first.acquireSegment();
    first.swapSegment(null);
    Assertions.assertFalse(gate.isWithinLimit());

    heldByQuery.close();
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testTrackingHydrantTwiceCountsItOnce()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    final FireHydrant hydrant = newHydrant();
    gate.track(hydrant);
    gate.track(hydrant);
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testHydrantsAreCountedByIdentity()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    gate.track(newHydrantEqualToAll());
    gate.track(newHydrantEqualToAll());
    Assertions.assertFalse(gate.isWithinLimit());
  }

  @Test
  public void testIndexClosedBeforeTrackingIsNotCounted()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    hydrant.swapSegment(null);
    gate.track(hydrant);
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testUntrackAllStopsCountingWhileIndexesStayOpen()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    gate.track(hydrant);
    Assertions.assertFalse(gate.isWithinLimit());

    gate.untrackAll();
    Assertions.assertTrue(gate.isWithinLimit());
    Assertions.assertFalse(hydrant.hasSwapped());
  }

  private static FireHydrant newHydrant()
  {
    return new FireHydrant(newIndex(), 0, SegmentId.dummy("test"));
  }

  private static FireHydrant newHydrantEqualToAll()
  {
    return new FireHydrant(newIndex(), 0, SegmentId.dummy("test"))
    {
      @Override
      public boolean equals(Object o)
      {
        return o instanceof FireHydrant;
      }

      @Override
      public int hashCode()
      {
        return 0;
      }
    };
  }

  private static IncrementalIndex newIndex()
  {
    return new OnheapIncrementalIndex.Builder()
        .setSimpleTestingIndexSchema(new CountAggregatorFactory("count"))
        .setMaxRowCount(100)
        .build();
  }
}
