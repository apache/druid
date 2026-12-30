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

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import it.unimi.dsi.fastutil.ints.IntList;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.processor.manager.ProcessorAndCallback;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.msq.exec.FrameContext;
import org.apache.druid.msq.input.InputFileCounter;
import org.apache.druid.msq.input.LoadableSegment;
import org.apache.druid.msq.input.PhysicalInputSlice;
import org.apache.druid.msq.input.stage.ReadablePartitions;
import org.apache.druid.msq.querykit.scan.ScanQueryStageProcessor;
import org.apache.druid.query.Druids;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryEngine;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.query.spec.SpecificSegmentSpec;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorPrefetch;
import org.apache.druid.segment.DeferredCursorFactory;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.loading.AcquireMode;
import org.apache.druid.segment.loading.AcquireSegmentAction;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for the prefetching of {@link BaseLeafFrameProcessorManager}; see {@link SegmentPrefetcher}.
 */
public class BaseLeafFrameProcessorManagerTest extends InitializedNullHandlingTest
{
  private static final SegmentDescriptor DESCRIPTOR = SegmentId.dummy("test").toDescriptor();

  /**
   * What a {@link SegmentMapFunction} wraps a segment in: exposes a {@link CursorFactory} of its own, which is what
   * the prefetch must go through, and counts its closes.
   */
  private static class MappedSegment extends ReferenceCountedSegmentProvider.BaseLeafReference
  {
    @Nullable
    private final CursorFactory cursorFactory;
    private final AtomicInteger closes;

    MappedSegment(final Segment baseSegment, @Nullable final CursorFactory cursorFactory, final AtomicInteger closes)
    {
      super(baseSegment);
      this.cursorFactory = cursorFactory;
      this.closes = closes;
    }

    @Nullable
    @Override
    public <T> T as(@Nonnull final Class<T> clazz)
    {
      if (CursorFactory.class.equals(clazz)) {
        return clazz.cast(cursorFactory);
      }
      return baseSegment.as(clazz);
    }

    @Override
    public void close() throws IOException
    {
      closes.incrementAndGet();
      baseSegment.close();
    }
  }

  /**
   * Segment that counts its closes.
   */
  private static class CountingSegment extends ReferenceCountedSegmentProvider.BaseLeafReference
  {
    final AtomicInteger closes = new AtomicInteger();

    CountingSegment(final Segment baseSegment)
    {
      super(baseSegment);
    }

    @Nullable
    @Override
    public <T> T as(@Nonnull final Class<T> clazz)
    {
      return baseSegment.as(clazz);
    }

    @Override
    public void close()
    {
      closes.incrementAndGet();
    }
  }

  /**
   * {@link LoadableSegment} that is cached, delivering the given segment.
   */
  private static class CachedLoadableSegment implements LoadableSegment
  {
    private final Segment segment;
    private final InputFileCounter fileCounter = new InputFileCounter(null);

    CachedLoadableSegment(final Segment segment)
    {
      this.segment = segment;
    }

    @Override
    public SegmentDescriptor descriptor()
    {
      return DESCRIPTOR;
    }

    @Nullable
    @Override
    public String description()
    {
      return "test";
    }

    @Override
    public Optional<Segment> acquireIfCached(final AcquireMode acquireMode)
    {
      return Optional.of(segment);
    }

    @Override
    public AcquireSegmentAction acquire(final AcquireMode acquireMode)
    {
      throw DruidException.defensive("cached; must not be loaded");
    }

    @Override
    public void abandonFailedAcquisition()
    {
      throw DruidException.defensive("never acquired");
    }

    @Override
    public InputFileCounter fileCounter()
    {
      return fileCounter;
    }

    @Override
    public ListenableFuture<DataSegment> dataSegmentFuture()
    {
      return Futures.immediateFailedFuture(DruidException.defensive("not available"));
    }
  }

  private static ScanQuery makeQuery()
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new InputNumberDataSource(0))
                 .intervals(QuerySegmentSpec.ETERNITY)
                 .columns("__time", "market")
                 .build();
  }

  private static CursorBuildSpec expectedSpec(final ScanQuery query)
  {
    return ScanQueryEngine.makeCursorBuildSpec(query.withQuerySegmentSpec(new SpecificSegmentSpec(DESCRIPTOR)), null);
  }

  private static BaseLeafFrameProcessorManager makeManager(
      final ReadableInputQueue queue,
      final SegmentMapFunction segmentMapFn,
      final BaseLeafStageProcessor stageProcessor,
      final boolean prefetch
  )
  {
    final FrameContext frameContext = mock(FrameContext.class);
    when(frameContext.jsonMapper()).thenReturn(new DefaultObjectMapper());
    return new BaseLeafFrameProcessorManager(
        queue,
        List.of(new BaseInputSegmentMapFunction(0, segmentMapFn)),
        new ArrayDeque<>(),
        new ArrayDeque<>(),
        frameContext,
        stageProcessor,
        prefetch
    );
  }

  private static ReadableInputQueue makeQueue(final LoadableSegment... segments)
  {
    return new ReadableInputQueue(
        null,
        IntList.of(0),
        List.of(new PhysicalInputSlice(ReadablePartitions.empty(), List.of(segments), List.of())),
        1,
        AcquireMode.FULL,
        InputPruner.INCLUDE_ALL
    );
  }

  @Test
  public void test_prefetchSegment_mapsSegmentThenPrefetchesThroughMappedCursorFactory() throws Exception
  {
    final ScanQuery query = makeQuery();
    final DeferredCursorFactory deferred =
        new DeferredCursorFactory(new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex()));
    final AtomicInteger mappedCloses = new AtomicInteger();
    final List<Segment> mappedInputs = new ArrayList<>();
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> {
      mappedInputs.add(s);
      return new MappedSegment(s, deferred, mappedCloses);
    });
    final BaseLeafFrameProcessorManager manager =
        makeManager(makeQueue(), segmentMapFn, new ScanQueryStageProcessor(query), true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    final CursorPrefetch prefetch = manager.prefetchSegment(0, segment, DESCRIPTOR);
    Assertions.assertNotNull(prefetch);
    Assertions.assertFalse(prefetch.isReady());
    Assertions.assertEquals(expectedSpec(query), deferred.getPrefetchSpec());
    Assertions.assertEquals(1, mappedInputs.size());
    Assertions.assertInstanceOf(
        ReferenceCountedSegmentProvider.UnmanagedReference.class,
        mappedInputs.get(0),
        "the mapping must not own the segment"
    );
    Assertions.assertEquals(1, mappedCloses.get(), "the mapping is closed once the prefetch has started");
    Assertions.assertEquals(0, segment.closes.get());

    prefetch.close();
    Assertions.assertTrue(deferred.prefetchCanceled.get());
    manager.close();
  }

  @Test
  public void test_prefetchSegment_nothingToPrefetch_returnsNullAndClosesMapping()
  {
    final ScanQuery query = makeQuery();
    final DeferredCursorFactory deferred =
        new DeferredCursorFactory(new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex()));
    final AtomicInteger mappedCloses = new AtomicInteger();
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> new MappedSegment(s, deferred, mappedCloses));
    final BaseLeafStageProcessor nothingToPrefetch = new ScanQueryStageProcessor(query)
    {
      @Nullable
      @Override
      protected CursorBuildSpec makePrefetchCursorBuildSpec(final Segment mappedSegment, final SegmentDescriptor d)
      {
        return null;
      }
    };
    final BaseLeafFrameProcessorManager manager = makeManager(makeQueue(), segmentMapFn, nothingToPrefetch, true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    Assertions.assertNull(manager.prefetchSegment(0, segment, DESCRIPTOR));
    Assertions.assertNull(deferred.getPrefetchSpec());
    Assertions.assertEquals(1, mappedCloses.get());
    Assertions.assertEquals(0, segment.closes.get());
    manager.close();
  }

  @Test
  public void test_prefetchSegment_doneAtOnceWithNothingLoaded_returnsNullAndClosesMapping()
  {
    // A cursor factory over a fully resident source answers with a prefetch that is done at once having loaded
    // nothing: no prefetch at all, so none is reported and the queue leaves the input alone.
    final ScanQuery query = makeQuery();
    final CursorFactory resident = new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex());
    final AtomicInteger mappedCloses = new AtomicInteger();
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> new MappedSegment(s, resident, mappedCloses));
    final BaseLeafFrameProcessorManager manager =
        makeManager(makeQueue(), segmentMapFn, new ScanQueryStageProcessor(query), true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    Assertions.assertNull(manager.prefetchSegment(0, segment, DESCRIPTOR));
    Assertions.assertEquals(1, mappedCloses.get());
    Assertions.assertEquals(0, segment.closes.get());
    manager.close();
  }

  @Test
  public void test_prefetchSegment_failedAtOnce_isReturned()
  {
    // A prefetch that failed right away is one the queue must account for (it backs load-ahead off when the segment
    // cache had no room), so it is returned as is.
    final ScanQuery query = makeQuery();
    final IllegalStateException failure = new IllegalStateException("no room");
    final CursorFactory failing =
        new DeferredCursorFactory(new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex()))
        {
          @Override
          public CursorPrefetch prefetch(final CursorBuildSpec spec)
          {
            return CursorPrefetch.failed(failure);
          }
        };
    final AtomicInteger mappedCloses = new AtomicInteger();
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> new MappedSegment(s, failing, mappedCloses));
    final BaseLeafFrameProcessorManager manager =
        makeManager(makeQueue(), segmentMapFn, new ScanQueryStageProcessor(query), true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    final CursorPrefetch prefetch = manager.prefetchSegment(0, segment, DESCRIPTOR);
    Assertions.assertNotNull(prefetch);
    Assertions.assertTrue(prefetch.isReady());
    Assertions.assertSame(failure, Assertions.assertThrows(IllegalStateException.class, prefetch::get));
    Assertions.assertEquals(1, mappedCloses.get());
    Assertions.assertEquals(0, segment.closes.get());
    prefetch.close();
    manager.close();
  }

  @Test
  public void test_prefetchSegment_mappedSegmentWithoutCursorFactory_returnsNull()
  {
    final AtomicInteger mappedCloses = new AtomicInteger();
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> new MappedSegment(s, null, mappedCloses));
    final BaseLeafFrameProcessorManager manager =
        makeManager(makeQueue(), segmentMapFn, new ScanQueryStageProcessor(makeQuery()), true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    Assertions.assertNull(manager.prefetchSegment(0, segment, DESCRIPTOR));
    Assertions.assertEquals(1, mappedCloses.get());
    manager.close();
  }

  @Test
  public void test_prefetchSegment_emptyMapping_returnsNull()
  {
    final BaseLeafFrameProcessorManager manager =
        makeManager(makeQueue(), segment -> Optional.empty(), new ScanQueryStageProcessor(makeQuery()), true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    Assertions.assertNull(manager.prefetchSegment(0, segment, DESCRIPTOR));
    Assertions.assertEquals(0, segment.closes.get());
    manager.close();
  }

  @Test
  public void test_prefetchSegment_prefetchThrows_closesMappingAndPropagates()
  {
    final AtomicInteger mappedCloses = new AtomicInteger();
    final CursorFactory throwing =
        new DeferredCursorFactory(new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex()))
        {
          @Override
          public CursorPrefetch prefetch(final CursorBuildSpec spec)
          {
            throw new IllegalStateException("prefetch cannot start");
          }
        };
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> new MappedSegment(s, throwing, mappedCloses));
    final BaseLeafFrameProcessorManager manager =
        makeManager(makeQueue(), segmentMapFn, new ScanQueryStageProcessor(makeQuery()), true);
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));

    final IllegalStateException e = Assertions.assertThrows(
        IllegalStateException.class,
        () -> manager.prefetchSegment(0, segment, DESCRIPTOR)
    );
    Assertions.assertEquals("prefetch cannot start", e.getMessage());
    Assertions.assertEquals(1, mappedCloses.get(), "the mapping is closed when the prefetch cannot start");
    Assertions.assertEquals(0, segment.closes.get());
    manager.close();
  }

  /**
   * {@link BaseLeafFrameProcessorManager#next()} starts the input queue with the manager as its prefetcher, unless
   * prefetching is off: a cached segment handed out by the queue is then prefetched through its mapped cursor factory
   * with the stage processor's spec.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void test_next_startsQueueWithPrefetcher(final boolean prefetch) throws Exception
  {
    final ScanQuery query = makeQuery();
    final DeferredCursorFactory deferred =
        new DeferredCursorFactory(new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex()));
    final AtomicInteger mappedCloses = new AtomicInteger();
    final SegmentMapFunction segmentMapFn = segment -> segment.map(s -> new MappedSegment(s, deferred, mappedCloses));
    final CountingSegment segment =
        new CountingSegment(new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test")));
    final BaseLeafFrameProcessorManager manager = makeManager(
        makeQueue(new CachedLoadableSegment(segment)),
        segmentMapFn,
        new ScanQueryStageProcessor(query),
        prefetch
    );

    final ListenableFuture<Optional<ProcessorAndCallback<Object>>> next = manager.next();
    if (prefetch) {
      Assertions.assertEquals(expectedSpec(query), deferred.getPrefetchSpec());
      Assertions.assertEquals(1, mappedCloses.get());
      Assertions.assertFalse(next.isDone(), "the input waits for its prefetch");
      deferred.completePrefetch();
    } else {
      Assertions.assertNull(deferred.getPrefetchSpec());
      Assertions.assertEquals(0, mappedCloses.get());
    }
    Assertions.assertTrue(next.get(10, TimeUnit.SECONDS).isPresent());

    // The processor was never run, so the queue still owns the segment: closing the manager closes it, along with
    // the prefetch.
    manager.close();
    Assertions.assertEquals(1, segment.closes.get());
    Assertions.assertFalse(deferred.prefetchCanceled.get());
  }
}
