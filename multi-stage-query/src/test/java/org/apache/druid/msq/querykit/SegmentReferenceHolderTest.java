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

package org.apache.druid.msq.querykit;

import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.msq.input.InputFileCounter;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.segment.CursorPrefetch;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentReference;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

class SegmentReferenceHolderTest
{
  private static final SegmentDescriptor DESCRIPTOR = SegmentId.dummy("test").toDescriptor();

  /**
   * Segment that records its close in a shared list, to check close order.
   */
  private static class RecordingSegment implements Segment
  {
    private final List<String> closes;

    RecordingSegment(final List<String> closes)
    {
      this.closes = closes;
    }

    @Override
    public SegmentId getId()
    {
      return SegmentId.dummy("test");
    }

    @Override
    public Interval getDataInterval()
    {
      return Intervals.ETERNITY;
    }

    @Nullable
    @Override
    public <T> T as(@Nonnull final Class<T> clazz)
    {
      return null;
    }

    @Override
    public void close()
    {
      closes.add("segment");
    }
  }

  private static SegmentReferenceHolder holderOf(final Segment segment)
  {
    return new SegmentReferenceHolder(
        new SegmentReference(DESCRIPTOR, Optional.of(segment)),
        "test",
        new InputFileCounter(null)
    );
  }

  @Test
  void testAttachedPrefetchIsClosedBeforeTheSegment() throws Exception
  {
    final List<String> closes = new ArrayList<>();
    final RecordingSegment segment = new RecordingSegment(closes);
    final SegmentReferenceHolder holder = holderOf(segment);
    final CursorPrefetch prefetch = new CursorPrefetch(() -> closes.add("prefetch canceled"));

    Assertions.assertEquals(
        SegmentReferenceHolder.PrefetchAttachment.ATTACHED,
        holder.attachPrefetch(s -> {
          Assertions.assertSame(segment, s);
          return prefetch;
        })
    );
    final ListenableFuture<?> ready = holder.prefetchReadyFuture();
    Assertions.assertNotNull(ready);
    Assertions.assertFalse(ready.isDone());
    prefetch.set(CursorPrefetch.Stats.NONE, () -> closes.add("prefetch released"));
    Assertions.assertTrue(ready.isDone(), "the future completes once the prefetch is done");

    final SegmentReference ref = holder.getSegmentReferenceOnce();
    Assertions.assertNotNull(ref);
    final PrefetchedSegment prefetched =
        Assertions.assertInstanceOf(PrefetchedSegment.class, ref.getSegmentReference().orElseThrow());
    Assertions.assertSame(segment, prefetched.getSegment());
    Assertions.assertSame(prefetch, prefetched.getPrefetch());
    Assertions.assertTrue(closes.isEmpty());
    ref.close();
    Assertions.assertEquals(List.of("prefetch released", "segment"), closes);
    Assertions.assertNull(holder.getSegmentReferenceOnce());
  }

  @Test
  void testClosingSegmentBeforePrefetchIsDoneCancelsIt() throws Exception
  {
    final List<String> closes = new ArrayList<>();
    final SegmentReferenceHolder holder = holderOf(new RecordingSegment(closes));
    final CursorPrefetch prefetch = new CursorPrefetch(() -> closes.add("prefetch canceled"));
    holder.attachPrefetch(s -> prefetch);
    final ListenableFuture<?> ready = holder.prefetchReadyFuture();
    Assertions.assertNotNull(ready);

    final SegmentReference ref = holder.getSegmentReferenceOnce();
    Assertions.assertNotNull(ref);
    ref.close();
    Assertions.assertEquals(List.of("prefetch canceled", "segment"), closes);
    Assertions.assertTrue(ready.isDone(), "the future completes when the prefetch is canceled too");
    Assertions.assertFalse(prefetch.set(CursorPrefetch.Stats.NONE, null), "a canceled prefetch cannot complete");
  }

  @Test
  void testFailedPrefetchCompletesTheFuture()
  {
    final SegmentReferenceHolder holder = holderOf(new RecordingSegment(new ArrayList<>()));
    final CursorPrefetch prefetch = new CursorPrefetch(null);
    holder.attachPrefetch(s -> prefetch);
    final ListenableFuture<?> ready = holder.prefetchReadyFuture();
    Assertions.assertNotNull(ready);
    prefetch.setException(new IllegalStateException("prefetch went sideways"));
    Assertions.assertTrue(ready.isDone(), "the future completes whatever the outcome; the processor builds its cursor");
  }

  @Test
  void testAttachAfterReferenceWasTakenDoesNothing()
  {
    final SegmentReferenceHolder holder = holderOf(new RecordingSegment(new ArrayList<>()));
    Assertions.assertNotNull(holder.getSegmentReferenceOnce());
    final AtomicBoolean called = new AtomicBoolean(false);
    Assertions.assertEquals(
        SegmentReferenceHolder.PrefetchAttachment.NOT_HELD,
        holder.attachPrefetch(s -> {
          called.set(true);
          return new CursorPrefetch(null);
        })
    );
    Assertions.assertFalse(called.get(), "nothing to prefetch once the reference is gone");
    Assertions.assertNull(holder.prefetchReadyFuture());
  }

  @Test
  void testAttachToMissingSegmentDoesNothing()
  {
    final SegmentReferenceHolder holder =
        new SegmentReferenceHolder(SegmentReference.missing(DESCRIPTOR), null, new InputFileCounter(null));
    final AtomicBoolean called = new AtomicBoolean(false);
    Assertions.assertEquals(
        SegmentReferenceHolder.PrefetchAttachment.NONE,
        holder.attachPrefetch(s -> {
          called.set(true);
          return new CursorPrefetch(null);
        })
    );
    Assertions.assertFalse(called.get());
    Assertions.assertNull(holder.prefetchReadyFuture());
    final SegmentReference ref = holder.getSegmentReferenceOnce();
    Assertions.assertNotNull(ref);
    Assertions.assertTrue(ref.getSegmentReference().isEmpty());
  }

  @Test
  void testNoPrefetchLeavesReferenceAsIs() throws Exception
  {
    final List<String> closes = new ArrayList<>();
    final RecordingSegment segment = new RecordingSegment(closes);
    final SegmentReferenceHolder holder = holderOf(segment);
    Assertions.assertEquals(SegmentReferenceHolder.PrefetchAttachment.NONE, holder.attachPrefetch(s -> null));
    Assertions.assertNull(holder.prefetchReadyFuture());
    final SegmentReference ref = holder.getSegmentReferenceOnce();
    Assertions.assertNotNull(ref);
    Assertions.assertSame(segment, ref.getSegmentReference().orElseThrow());
    ref.close();
    Assertions.assertEquals(List.of("segment"), closes);
  }

  @Test
  void testThrowingPrefetchFunctionLeavesReferenceAsIs()
  {
    final RecordingSegment segment = new RecordingSegment(new ArrayList<>());
    final SegmentReferenceHolder holder = holderOf(segment);
    final IllegalStateException e = Assertions.assertThrows(
        IllegalStateException.class,
        () -> holder.attachPrefetch(s -> {
          throw new IllegalStateException("prefetch cannot start");
        })
    );
    Assertions.assertEquals("prefetch cannot start", e.getMessage());
    Assertions.assertNull(holder.prefetchReadyFuture());
    final SegmentReference ref = holder.getSegmentReferenceOnce();
    Assertions.assertNotNull(ref);
    Assertions.assertSame(segment, ref.getSegmentReference().orElseThrow());
  }

  @Test
  void testAttachTwiceThrows()
  {
    final SegmentReferenceHolder holder = holderOf(new RecordingSegment(new ArrayList<>()));
    holder.attachPrefetch(s -> new CursorPrefetch(null));
    Assertions.assertThrows(DruidException.class, () -> holder.attachPrefetch(s -> new CursorPrefetch(null)));
  }
}
