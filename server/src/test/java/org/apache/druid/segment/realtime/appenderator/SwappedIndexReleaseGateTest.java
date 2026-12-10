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

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.realtime.FireHydrant;
import org.apache.druid.segment.realtime.appenderator.SwappedIndexReleaseGate.WaitResult;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class SwappedIndexReleaseGateTest extends InitializedNullHandlingTest
{
  private static final long LONG_NANOS = TimeUnit.HOURS.toNanos(1);

  @Test
  public void testWithinLimitWhileTrackedGroupsFitTheLimit()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    gate.trackGroup(ImmutableList.of(newHydrant()));
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testWithinLimitAgainOnceQueriesCloseEnoughGroups() throws IOException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    final FireHydrant first = newHydrant();
    final FireHydrant second = newHydrant();
    gate.trackGroup(ImmutableList.of(first));
    gate.trackGroup(ImmutableList.of(second));
    final Segment heldByQuery = first.acquireSegment();
    first.swapSegment(null);
    Assertions.assertFalse(gate.isWithinLimit());

    heldByQuery.close();
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testHydrantsOfOneGroupShareOneSlot()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    gate.trackGroup(ImmutableList.of(newHydrant(), newHydrant(), newHydrant()));
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testGroupStaysOpenUntilEveryIndexOfItIsClosed() throws IOException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant first = newHydrant();
    final FireHydrant second = newHydrant();
    gate.trackGroup(ImmutableList.of(first, second));
    final Segment heldFirst = first.acquireSegment();
    final Segment heldSecond = second.acquireSegment();
    first.swapSegment(null);
    second.swapSegment(null);
    Assertions.assertFalse(gate.isWithinLimit());

    heldFirst.close();
    Assertions.assertFalse(gate.isWithinLimit());

    heldSecond.close();
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testHydrantsOfOneGroupAreComparedByIdentity() throws IOException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant first = newHydrantEqualToAll();
    final FireHydrant second = newHydrantEqualToAll();
    gate.trackGroup(ImmutableList.of(first, second));
    final Segment heldFirst = first.acquireSegment();
    final Segment heldSecond = second.acquireSegment();
    first.swapSegment(null);
    second.swapSegment(null);

    heldFirst.close();
    Assertions.assertFalse(gate.isWithinLimit());

    heldSecond.close();
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testGroupsSharingHydrantReleaseIndependently() throws IOException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    final FireHydrant shared = newHydrant();
    final FireHydrant onlyInSecond = newHydrant();
    gate.trackGroup(ImmutableList.of(shared));
    gate.trackGroup(ImmutableList.of(shared, onlyInSecond));
    final Segment heldShared = shared.acquireSegment();
    final Segment heldOnlyInSecond = onlyInSecond.acquireSegment();
    shared.swapSegment(null);
    onlyInSecond.swapSegment(null);
    Assertions.assertFalse(gate.isWithinLimit());

    heldShared.close();
    Assertions.assertTrue(gate.isWithinLimit());

    heldOnlyInSecond.close();
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testGroupWithoutHydrantsIsNotCounted()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    gate.trackGroup(ImmutableList.of());
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testIndexClosedBeforeTrackingIsNotCounted()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    hydrant.swapSegment(null);
    gate.trackGroup(ImmutableList.of(hydrant));
    Assertions.assertTrue(gate.isWithinLimit());
  }

  @Test
  public void testUntrackAllStopsCountingWhileIndexesStayOpen()
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    gate.trackGroup(ImmutableList.of(hydrant));
    Assertions.assertFalse(gate.isWithinLimit());

    gate.untrackAll();
    Assertions.assertTrue(gate.isWithinLimit());
    Assertions.assertFalse(hydrant.hasSwapped());
  }

  @Test
  public void testAwaitReturnsAtOnceWhileWithinLimit() throws InterruptedException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(1);
    gate.trackGroup(ImmutableList.of(newHydrant()));
    Assertions.assertEquals(WaitResult.WITHIN_LIMIT, gate.awaitWithinLimit(0L, () -> true));
  }

  @Test
  public void testAwaitTimesOutWhileIndexStaysOpen() throws InterruptedException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    gate.trackGroup(ImmutableList.of(newHydrant()));
    Assertions.assertEquals(
        WaitResult.TIMED_OUT,
        gate.awaitWithinLimit(TimeUnit.MILLISECONDS.toNanos(50), () -> false)
    );
  }

  @Test
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  public void testAwaitReturnsAtOnceWhenAlreadyCancelled() throws InterruptedException
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    gate.trackGroup(ImmutableList.of(newHydrant()));
    Assertions.assertEquals(WaitResult.CANCELLED, gate.awaitWithinLimit(LONG_NANOS, () -> true));
  }

  @Test
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  public void testAwaitWakesUpOnceWokenAfterCancel() throws Exception
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    gate.trackGroup(ImmutableList.of(newHydrant()));
    final AtomicBoolean cancelled = new AtomicBoolean();

    final CountDownLatch waiting = new CountDownLatch(1);
    final ExecutorService executor = Execs.singleThreaded("gate-await");
    try {
      final Future<WaitResult> waitResult = executor.submit(
          () -> gate.awaitWithinLimit(LONG_NANOS, () -> {
            waiting.countDown();
            return cancelled.get();
          })
      );
      waiting.await();
      cancelled.set(true);
      gate.wake();
      Assertions.assertEquals(WaitResult.CANCELLED, waitResult.get());
    }
    finally {
      executor.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  public void testAwaitWakesUpOnceQueryClosesIndex() throws Exception
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    final FireHydrant hydrant = newHydrant();
    gate.trackGroup(ImmutableList.of(hydrant));
    final Segment heldByQuery = hydrant.acquireSegment();
    hydrant.swapSegment(null);

    final CountDownLatch waiting = new CountDownLatch(1);
    final ExecutorService executor = Execs.singleThreaded("gate-await");
    try {
      final Future<WaitResult> waitResult = executor.submit(
          () -> gate.awaitWithinLimit(LONG_NANOS, () -> {
            waiting.countDown();
            return false;
          })
      );
      waiting.await();
      heldByQuery.close();
      Assertions.assertEquals(WaitResult.WITHIN_LIMIT, waitResult.get());
    }
    finally {
      executor.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  public void testAwaitWakesUpOnceIndexesAreUntracked() throws Exception
  {
    final SwappedIndexReleaseGate gate = new SwappedIndexReleaseGate(0);
    gate.trackGroup(ImmutableList.of(newHydrant()));

    final CountDownLatch waiting = new CountDownLatch(1);
    final ExecutorService executor = Execs.singleThreaded("gate-await");
    try {
      final Future<WaitResult> waitResult = executor.submit(
          () -> gate.awaitWithinLimit(LONG_NANOS, () -> {
            waiting.countDown();
            return false;
          })
      );
      waiting.await();
      gate.untrackAll();
      Assertions.assertEquals(WaitResult.WITHIN_LIMIT, waitResult.get());
    }
    finally {
      executor.shutdownNow();
    }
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
