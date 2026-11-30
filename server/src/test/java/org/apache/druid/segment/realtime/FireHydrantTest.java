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

package org.apache.druid.segment.realtime;

import org.apache.druid.java.util.common.ISE;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.IncrementalIndexSegment;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

public class FireHydrantTest extends InitializedNullHandlingTest
{
  private IncrementalIndexSegment incrementalIndexSegment;
  private QueryableIndexSegment queryableIndexSegment;
  private FireHydrant hydrant;

  @BeforeEach
  public void setup()
  {
    incrementalIndexSegment = new IncrementalIndexSegment(TestIndex.getIncrementalTestIndex(), SegmentId.dummy("test"));
    queryableIndexSegment = new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test"));

    // hydrant starts out with incremental segment loaded
    hydrant = new FireHydrant(incrementalIndexSegment, 0);
  }

  @Test
  public void testIndexClosedListenerWaitsForLastReference() throws IOException
  {
    final FireHydrant liveHydrant = new FireHydrant(newIndex(), 0, SegmentId.dummy("test"));
    final AtomicBoolean closed = listenForIndexClosed(liveHydrant);
    final Segment heldByQuery = liveHydrant.acquireSegment();
    liveHydrant.swapSegment(null);
    Assertions.assertTrue(liveHydrant.hasSwapped());
    Assertions.assertFalse(closed.get(), "index must stay open while a query holds it");

    heldByQuery.close();
    Assertions.assertTrue(closed.get());
  }

  @Test
  public void testIndexClosedListenerRunsOnSwapWithoutReferences()
  {
    final FireHydrant liveHydrant = new FireHydrant(newIndex(), 0, SegmentId.dummy("test"));
    final AtomicBoolean closed = listenForIndexClosed(liveHydrant);
    Assertions.assertFalse(closed.get());

    liveHydrant.swapSegment(null);
    Assertions.assertTrue(closed.get());
  }

  @Test
  public void testIndexClosedListenerRunsAtOnceWhenIndexIsClosedAlready()
  {
    final FireHydrant liveHydrant = new FireHydrant(newIndex(), 0, SegmentId.dummy("test"));
    liveHydrant.swapSegment(null);
    Assertions.assertTrue(listenForIndexClosed(liveHydrant).get());
  }

  @Test
  public void testIndexClosedListenerRunsAtOnceForSegmentHydrant()
  {
    Assertions.assertTrue(listenForIndexClosed(hydrant).get());
  }

  @Test
  public void testHydrantDoesNotKeepClosedIndexReachable() throws InterruptedException
  {
    // Closing an index clears its rows but not its value dictionaries, so the hydrant must let go of it.
    final FireHydrant liveHydrant = new FireHydrant(newIndex(), 0, SegmentId.dummy("test"));
    final WeakReference<IncrementalIndex> index = new WeakReference<>(liveHydrant.getIndex());
    liveHydrant.swapSegment(null);

    for (int i = 0; i < 500 && index.get() != null; i++) {
      System.gc();
      Thread.sleep(10);
    }
    Assertions.assertNull(index.get());
  }

  private static AtomicBoolean listenForIndexClosed(final FireHydrant hydrant)
  {
    final AtomicBoolean closed = new AtomicBoolean();
    hydrant.addIndexClosedListener(() -> closed.set(true));
    return closed;
  }

  private static IncrementalIndex newIndex()
  {
    return new OnheapIncrementalIndex.Builder()
        .setSimpleTestingIndexSchema(new CountAggregatorFactory("count"))
        .setMaxRowCount(100)
        .build();
  }

  @Test
  public void testAcquireSegmentNotSwapped()
  {
    Assertions.assertEquals(0, hydrant.getHydrantSegment().getNumReferences());
    Segment segment = hydrant.acquireSegment();
    Assertions.assertNotNull(segment);
    Assertions.assertSame(incrementalIndexSegment, ((ReferenceCountedSegmentProvider.ReferenceClosingSegment) segment).getProvider().getBaseSegment());
    Assertions.assertEquals(1, hydrant.getHydrantSegment().getNumReferences());
  }

  @Test
  public void testAcquireSegmentSwapped()
  {
    ReferenceCountedSegmentProvider incrementalSegmentReference = hydrant.getHydrantSegment();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    hydrant.swapSegment(queryableIndexSegment);
    Segment segment = hydrant.acquireSegment();
    Assertions.assertNotNull(segment);
    Assertions.assertSame(queryableIndexSegment, ((ReferenceCountedSegmentProvider.ReferenceClosingSegment) segment).getProvider().getBaseSegment());
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    Assertions.assertEquals(1, hydrant.getHydrantSegment().getNumReferences());
  }

  @Test
  public void testAcquireSegmentClosed()
  {
    hydrant.getHydrantSegment().close();
    Assertions.assertEquals(0, hydrant.getHydrantSegment().getNumReferences());
    Throwable t = Assertions.assertThrows(ISE.class, hydrant::acquireSegment);
    Assertions.assertEquals("segment.close() is called somewhere outside FireHydrant.swapSegment()", t.getMessage());
  }

  @Test
  public void testGetSegmentForQuery() throws IOException
  {
    ReferenceCountedSegmentProvider incrementalSegmentReference = hydrant.getHydrantSegment();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());

    Optional<Segment> maybeSegmentAndCloseable = hydrant.getSegmentForQuery(
        SegmentMapFunction.IDENTITY
    );
    Assertions.assertTrue(maybeSegmentAndCloseable.isPresent());
    Assertions.assertEquals(1, incrementalSegmentReference.getNumReferences());

    Segment segmentAndCloseable = maybeSegmentAndCloseable.get();
    segmentAndCloseable.close();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
  }

  @Test
  public void testGetSegmentForQuerySwapped() throws IOException
  {
    ReferenceCountedSegmentProvider incrementalSegmentReference = hydrant.getHydrantSegment();
    hydrant.swapSegment(queryableIndexSegment);
    ReferenceCountedSegmentProvider queryableSegmentReference = hydrant.getHydrantSegment();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    Assertions.assertEquals(0, queryableSegmentReference.getNumReferences());

    Optional<Segment> maybeSegmentAndCloseable = hydrant.getSegmentForQuery(
        SegmentMapFunction.IDENTITY
    );
    Assertions.assertTrue(maybeSegmentAndCloseable.isPresent());
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    Assertions.assertEquals(1, queryableSegmentReference.getNumReferences());

    Segment segmentAndCloseable = maybeSegmentAndCloseable.get();
    segmentAndCloseable.close();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    Assertions.assertEquals(0, queryableSegmentReference.getNumReferences());
  }

  @Test
  public void testGetSegmentForQuerySwappedWithNull()
  {
    ReferenceCountedSegmentProvider incrementalSegmentReference = hydrant.getHydrantSegment();
    hydrant.swapSegment(null);
    ReferenceCountedSegmentProvider queryableSegmentReference = hydrant.getHydrantSegment();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    Assertions.assertNull(queryableSegmentReference);

    Optional<Segment> maybeSegmentAndCloseable = hydrant.getSegmentForQuery(
        SegmentMapFunction.IDENTITY
    );
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    Assertions.assertFalse(maybeSegmentAndCloseable.isPresent());
  }

  @Test
  public void testGetSegmentForQueryButNotAbleToAcquireReferencesSegmentClosed()
  {
    ReferenceCountedSegmentProvider incrementalSegmentReference = hydrant.getHydrantSegment();
    Assertions.assertEquals(0, incrementalSegmentReference.getNumReferences());
    incrementalSegmentReference.close();

    Throwable t = Assertions.assertThrows(
        ISE.class,
        () -> hydrant.getSegmentForQuery(SegmentMapFunction.IDENTITY)
    );
    Assertions.assertEquals("segment.close() is called somewhere outside FireHydrant.swapSegment()", t.getMessage());
  }

  @Test
  @SuppressWarnings("ReturnValueIgnored")
  public void testToStringWhenSwappedWithNull()
  {
    hydrant.swapSegment(null);
    hydrant.toString();
  }
}
