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

package org.apache.druid.segment;

import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.policy.NoRestrictionPolicy;
import org.apache.druid.query.policy.RestrictAllTablesPolicyEnforcer;
import org.apache.druid.segment.join.table.IndexedTable;
import org.apache.druid.timeline.SegmentId;
import org.easymock.EasyMock;
import org.joda.time.Days;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 */
public class ReferenceCountingSegmentTest
{
  private ReferenceCountedSegmentProvider segment;
  private ExecutorService exec;

  private final SegmentId segmentId = SegmentId.dummy("test_segment");
  private final Interval dataInterval = new Interval(DateTimes.nowUtc().minus(Days.days(1)), DateTimes.nowUtc());
  private QueryableIndex index;
  private CursorFactory cursorFactory;
  private IndexedTable indexedTable;
  private int underlyingSegmentClosedCount;

  @BeforeEach
  public void setUp()
  {
    underlyingSegmentClosedCount = 0;
    index = EasyMock.createNiceMock(QueryableIndex.class);
    cursorFactory = EasyMock.createNiceMock(CursorFactory.class);
    indexedTable = EasyMock.createNiceMock(IndexedTable.class);

    segment = ReferenceCountedSegmentProvider.of(
        new Segment()
        {
          @Override
          public SegmentId getId()
          {
            return segmentId;
          }

          @Override
          public Interval getDataInterval()
          {
            return dataInterval;
          }

          @Override
          public <T> T as(Class<T> clazz)
          {
            if (clazz.equals(QueryableIndex.class)) {
              return (T) index;
            } else if (clazz.equals(CursorFactory.class)) {
              return (T) cursorFactory;
            } else if (clazz.equals(IndexedTable.class)) {
              return (T) indexedTable;
            }
            return null;
          }

          @Override
          public void close()
          {
            underlyingSegmentClosedCount++;
          }
        }
    );

    exec = Executors.newSingleThreadExecutor();
  }

  @Test
  public void testMultipleClose() throws Exception
  {
    Assertions.assertEquals(0, underlyingSegmentClosedCount);
    Assertions.assertFalse(segment.isClosed());
    Assertions.assertTrue(segment.increment());
    Assertions.assertEquals(1, segment.getNumReferences());

    Closeable closeable = segment.decrementOnceCloseable();
    Assertions.assertEquals(0, underlyingSegmentClosedCount);
    closeable.close();
    Assertions.assertEquals(0, underlyingSegmentClosedCount);
    closeable.close();
    Assertions.assertEquals(0, underlyingSegmentClosedCount);
    exec.submit(
        () -> {
          try {
            closeable.close();
          }
          catch (Exception e) {
            throw new RuntimeException(e);
          }
        }
    ).get();
    Assertions.assertEquals(0, segment.getNumReferences());
    Assertions.assertEquals(0, underlyingSegmentClosedCount);
    Assertions.assertFalse(segment.isClosed());

    // close for reals
    segment.close();
    Assertions.assertTrue(segment.isClosed());
    Assertions.assertEquals(1, underlyingSegmentClosedCount);
    // ... but make sure it only happens once
    segment.close();
    Assertions.assertEquals(1, underlyingSegmentClosedCount);
    exec.submit(
        () -> {
          try {
            segment.close();
          }
          catch (Exception e) {
            throw new RuntimeException(e);
          }
        }
    ).get();

    Assertions.assertEquals(0, segment.getNumReferences());
    Assertions.assertTrue(segment.isClosed());
    Assertions.assertEquals(1, underlyingSegmentClosedCount);

    segment.increment();
    segment.increment();
    segment.increment();
    Assertions.assertEquals(0, segment.getNumReferences());
    Assertions.assertEquals(1, underlyingSegmentClosedCount);
    segment.close();
    Assertions.assertEquals(0, segment.getNumReferences());
    Assertions.assertEquals(1, underlyingSegmentClosedCount);
  }

  @Test
  public void testAcquireReferenceAsOwnIdIsAPlainReference() throws Exception
  {
    final Optional<Segment> maybeReference = segment.acquireReferenceAs(segmentId);
    Assertions.assertTrue(maybeReference.isPresent());
    final Segment reference = maybeReference.get();
    Assertions.assertInstanceOf(ReferenceCountedSegmentProvider.ReferenceClosingSegment.class, reference);
    Assertions.assertEquals(segmentId, reference.getId());
    Assertions.assertEquals(1, segment.getNumReferences());
    reference.close();
    Assertions.assertEquals(0, segment.getNumReferences());
  }

  @Test
  public void testAcquireReferenceAsOtherIdReportsRequestedId() throws Exception
  {
    final SegmentId requestedId = SegmentId.dummy("requested_segment");
    final Optional<Segment> maybeReference = segment.acquireReferenceAs(requestedId);
    Assertions.assertTrue(maybeReference.isPresent());
    final Segment reference = maybeReference.get();

    Assertions.assertInstanceOf(ReferenceCountedSegmentProvider.LeafReference.class, reference);
    Assertions.assertEquals(requestedId, reference.getId());
    Assertions.assertTrue(reference.getDebugString().contains(requestedId.toString()), reference.getDebugString());
    // only the id is replaced, everything else is that of the underlying segment
    Assertions.assertEquals(dataInterval, reference.getDataInterval());
    Assertions.assertFalse(reference.isTombstone());
    Assertions.assertSame(index, reference.as(QueryableIndex.class));
    Assertions.assertSame(cursorFactory, reference.as(CursorFactory.class));
    Assertions.assertSame(indexedTable, reference.as(IndexedTable.class));

    // an ordinary reference acquired alongside still reports the id of the underlying segment
    try (Segment plain = segment.acquireReference().orElseThrow()) {
      Assertions.assertEquals(segmentId, plain.getId());
      Assertions.assertEquals(2, segment.getNumReferences());
    }

    Assertions.assertEquals(1, segment.getNumReferences());
    reference.close();
    Assertions.assertEquals(0, segment.getNumReferences());
    // closing more than once releases the reference only once
    reference.close();
    Assertions.assertEquals(0, segment.getNumReferences());
    Assertions.assertEquals(0, underlyingSegmentClosedCount);
    Assertions.assertThrows(DruidException.class, () -> reference.as(QueryableIndex.class));
  }

  @Test
  public void testAcquireReferenceAsOtherIdCanBeRestrictedAndWrapped() throws Exception
  {
    final SegmentId requestedId = SegmentId.dummy("requested_segment");
    final Segment reference = segment.acquireReferenceAs(requestedId).orElseThrow();

    // RestrictedSegment only accepts leaf references, and has to carry the requested id through
    final RestrictedSegment restricted = new RestrictedSegment(reference, NoRestrictionPolicy.instance());
    Assertions.assertEquals(requestedId, restricted.getId());

    // same for composing an extra closeable onto the reference, as the segment cache does with its holds
    final AtomicInteger extraCloses = new AtomicInteger();
    final Segment wrapped = ReferenceCountedSegmentProvider.wrapCloseable(
        (ReferenceCountedSegmentProvider.LeafReference) reference,
        extraCloses::incrementAndGet
    ).orElseThrow();
    Assertions.assertEquals(requestedId, wrapped.getId());
    Assertions.assertSame(index, wrapped.as(QueryableIndex.class));
    Assertions.assertEquals(1, segment.getNumReferences());
    wrapped.close();
    Assertions.assertEquals(0, segment.getNumReferences());
    Assertions.assertEquals(1, extraCloses.get());
  }

  @Test
  public void testAcquireReferenceAsOtherIdValidatesAsRequestedId() throws Exception
  {
    final SegmentId requestedId = SegmentId.dummy("requested_segment");
    try (Segment reference = segment.acquireReferenceAs(requestedId).orElseThrow()) {
      final DruidException e = Assertions.assertThrows(
          DruidException.class,
          () -> reference.validateOrElseThrow(new RestrictAllTablesPolicyEnforcer(null))
      );
      Assertions.assertTrue(e.getMessage().contains(requestedId.toString()), e.getMessage());
    }
  }

  @Test
  public void testAcquireReferenceAsAfterCloseIsEmpty()
  {
    segment.close();
    Assertions.assertTrue(segment.acquireReferenceAs(SegmentId.dummy("requested_segment")).isEmpty());
    Assertions.assertTrue(segment.acquireReferenceAs(segmentId).isEmpty());
  }
}
