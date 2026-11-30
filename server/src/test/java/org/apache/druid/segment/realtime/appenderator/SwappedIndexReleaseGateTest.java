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

import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.Segment;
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
  public void testOpenWhileTrackedIndexesFitTheLimit()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    gate.track(newHydrant());
    Assertions.assertTrue(gate.whenWithinLimit().isDone());
  }

  @Test
  public void testCompletesOnceQueriesCloseEnoughIndexes() throws IOException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    final FireHydrant first = newHydrant();
    final FireHydrant second = newHydrant();
    gate.track(first);
    gate.track(second);
    final Segment heldByQuery = first.acquireSegment();
    first.swapSegment(null);

    final ListenableFuture<?> withinLimit = gate.whenWithinLimit();
    Assertions.assertFalse(withinLimit.isDone());

    heldByQuery.close();
    Assertions.assertTrue(withinLimit.isDone());
  }

  @Test
  public void testTrackingHydrantTwiceCountsItOnce()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    final FireHydrant hydrant = newHydrant();
    gate.track(hydrant);
    gate.track(hydrant);
    Assertions.assertTrue(gate.whenWithinLimit().isDone());
  }

  @Test
  public void testIndexClosedBeforeTrackingIsNotCounted()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    hydrant.swapSegment(null);
    gate.track(hydrant);
    Assertions.assertTrue(gate.whenWithinLimit().isDone());
  }

  @Test
  public void testUntrackAllCompletesWaitersWhileIndexesStayOpen()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    gate.track(hydrant);
    final ListenableFuture<?> withinLimit = gate.whenWithinLimit();
    Assertions.assertFalse(withinLimit.isDone());

    gate.untrackAll();
    Assertions.assertTrue(withinLimit.isDone());
    Assertions.assertFalse(hydrant.getIndexClosedFuture().isDone());
    Assertions.assertTrue(gate.whenWithinLimit().isDone());
  }

  private static FireHydrant newHydrant()
  {
    return new FireHydrant(
        new OnheapIncrementalIndex.Builder()
            .setSimpleTestingIndexSchema(new CountAggregatorFactory("count"))
            .setMaxRowCount(100)
            .build(),
        0,
        SegmentId.dummy("test")
    );
  }
}
