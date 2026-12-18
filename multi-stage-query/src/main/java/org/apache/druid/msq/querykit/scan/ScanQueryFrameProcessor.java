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

package org.apache.druid.msq.querykit.scan;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import it.unimi.dsi.fastutil.ints.IntSet;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.channel.ReadableFrameChannel;
import org.apache.druid.frame.channel.WritableFrameChannel;
import org.apache.druid.frame.processor.FrameProcessor;
import org.apache.druid.frame.processor.FrameRowTooLargeException;
import org.apache.druid.frame.processor.ReturnOrAwait;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.segment.FrameSegment;
import org.apache.druid.frame.util.SettableLongVirtualColumn;
import org.apache.druid.frame.write.FrameWriter;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.frame.write.InvalidFieldException;
import org.apache.druid.frame.write.InvalidNullByteException;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.Unit;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.exec.DataServerQueryHandler;
import org.apache.druid.msq.exec.DataServerQueryResult;
import org.apache.druid.msq.input.LoadableSegment;
import org.apache.druid.msq.input.table.SegmentsInputSlice;
import org.apache.druid.msq.querykit.BaseLeafFrameProcessor;
import org.apache.druid.msq.querykit.QueryKitUtils;
import org.apache.druid.msq.querykit.ReadableInput;
import org.apache.druid.msq.querykit.SegmentReferenceHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.IterableRowsCursorHelper;
import org.apache.druid.query.Order;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryEngine;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.spec.SpecificSegmentSpec;
import org.apache.druid.segment.AsyncCursorHolder;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.SegmentReference;
import org.apache.druid.segment.SimpleAscendingOffset;
import org.apache.druid.segment.SimpleSettableOffset;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.shim.ShimCursor;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * A {@link FrameProcessor} that reads one {@link Frame} at a time from a particular segment, writes them
 * to a {@link WritableFrameChannel}, and returns the number of rows output.
 */
public class ScanQueryFrameProcessor extends BaseLeafFrameProcessor
{
  public static final JavaType SCAN_RESULT_VALUE_TYPE =
      TypeFactory.defaultInstance().constructType(ScanResultValue.class);

  private static final Logger log = new Logger(ScanQueryFrameProcessor.class);
  private static final int NO_LIMIT = -1;

  private final ScanQuery query;
  /**
   * Shared across all processors generated by the same {@link ScanQueryStageProcessor}.
   */
  private final ScanLimitTracker limitTracker;
  /**
   * Cached result of {@link #getOffsetPlusLimit(ScanQuery)}.
   */
  private final long queryOffsetPlusLimit;
  private final ObjectMapper jsonMapper;
  private final SettableLongVirtualColumn partitionBoostVirtualColumn;
  private final VirtualColumns frameWriterVirtualColumns;
  private final Closer closer = Closer.create();

  private Cursor cursor;
  /**
   * In-flight {@link CursorFactory#makeCursorHolderAsync} handle for the current segment, when {@link #cursor} has not
   * yet been derived. Registered on {@link #closer} as soon as it is created so the produced {@link CursorHolder} is
   * always disposed regardless of where the underlying load is in its lifecycle. Cleared after the holder is consumed
   * and ownership transitions to {@link #cursorCloser}.
   */
  @Nullable
  private AsyncCursorHolder asyncCursorHolder;
  private ListenableFuture<DataServerQueryResult<Object[]>> dataServerQueryResultFuture;
  /**
   * Cursors not yet read by {@link #runWithDataServerQuery}, one per results yielder. Null unless the data server
   * query result is available.
   */
  @Nullable
  private Iterator<Cursor> dataServerCursors;
  private Closeable cursorCloser;
  /**
   * Description for error messages, from {@link LoadableSegment#description()}.
   */
  @Nullable
  private String descriptionForErrors;
  private final SimpleSettableOffset cursorOffset = new SimpleAscendingOffset(Integer.MAX_VALUE);
  private FrameWriter frameWriter;
  private long currentAllocatorCapacity; // Used for generating FrameRowTooLargeException if needed
  private SegmentsInputSlice handedOffSegments = null;

  /**
   * Number of rows read so far from the current cursor.
   */
  private long cursorRowsRead;

  /**
   * Limit to be pushed down into the current cursor, or a negative number if no limit is pushed down.
   */
  private long cursorPushDownLimit = NO_LIMIT;

  /**
   * Decides which of the current cursor's rows should be written, from {@link #limitTracker}.
   */
  private RowGate cursorRowGate;

  /**
   * Whether {@link #cursorRowGate} stopped the current cursor before it was done.
   */
  private boolean cursorStopped;

  public ScanQueryFrameProcessor(
      final ScanQuery query,
      final ScanLimitTracker limitTracker,
      final ObjectMapper jsonMapper,
      final ReadableInput baseInput,
      final SegmentMapFunction segmentMapFn,
      final ResourceHolder<WritableFrameChannel> outputChannelHolder,
      final ResourceHolder<FrameWriterFactory> frameWriterFactoryHolder
  )
  {
    super(
        baseInput,
        segmentMapFn,
        outputChannelHolder,
        frameWriterFactoryHolder
    );
    this.query = query;
    this.limitTracker = limitTracker;
    this.queryOffsetPlusLimit = getOffsetPlusLimit(query);
    this.jsonMapper = jsonMapper;
    this.partitionBoostVirtualColumn = new SettableLongVirtualColumn(QueryKitUtils.PARTITION_BOOST_COLUMN);

    final List<VirtualColumn> frameWriterVirtualColumns = new ArrayList<>();
    frameWriterVirtualColumns.add(partitionBoostVirtualColumn);

    final VirtualColumn segmentGranularityVirtualColumn =
        QueryKitUtils.makeSegmentGranularityVirtualColumn(jsonMapper, query.context());

    if (segmentGranularityVirtualColumn != null) {
      frameWriterVirtualColumns.add(segmentGranularityVirtualColumn);
    }

    this.frameWriterVirtualColumns = VirtualColumns.create(frameWriterVirtualColumns);
  }

  @Override
  public ReturnOrAwait<Object> runIncrementally(final IntSet readableInputs) throws IOException
  {
    if (limitTracker.isSatisfied()) {
      flushFrameWriter();
      finishSegmentInputEarly();
      return ReturnOrAwait.returnObject(Unit.instance());
    }

    if ((cursorPushDownLimit >= 0 && cursorRowsRead >= cursorPushDownLimit)) {
      finishSegmentInputEarly();
      return ReturnOrAwait.returnObject(Unit.instance());
    }

    return super.runIncrementally(readableInputs);
  }

  @Override
  public void cleanup() throws IOException
  {
    closer.register(cursorCloser);
    closer.register(frameWriter);
    closer.register(super::cleanup);
    closer.close();
  }

  public static Sequence<Object[]> mappingFunction(Sequence<ScanResultValue> inputSequence)
  {
    return inputSequence.flatMap(resultRow -> {
      List<List<Object>> events = (List<List<Object>>) resultRow.getEvents();
      return Sequences.simple(events);
    }).map(List::toArray);
  }

  /**
   * Prepares the scan query to be sent to a data server.
   * If the query contains a non-time ordering, removes the ordering and limit, as the native query stack does not
   * support it.
   */
  private static ScanQuery prepareScanQueryForDataServer(@NotNull ScanQuery scanQuery)
  {
    // Add the offset to the limit, and remove the offset, when pushing down a query.
    final Druids.ScanQueryBuilder builder = Druids.ScanQueryBuilder.copy(scanQuery).offset(0);

    if (Order.NONE.equals(scanQuery.getTimeOrder()) && !scanQuery.getOrderBys().isEmpty()) {
      builder.orderBy(ImmutableList.of()).limit(0);
    } else {
      builder.limit(getOffsetPlusLimit(scanQuery));
    }

    return builder.build();
  }

  @Override
  protected ReturnOrAwait<SegmentsInputSlice> runWithDataServerQuery(final DataServerQueryHandler dataServerQueryHandler)
      throws IOException
  {
    if (dataServerCursors == null) {
      ScanQuery preparedQuery = prepareScanQueryForDataServer(query);

      if (dataServerQueryResultFuture == null) {
        dataServerQueryResultFuture =
            dataServerQueryHandler.fetchRowsFromDataServer(
                preparedQuery,
                ScanQueryFrameProcessor.SCAN_RESULT_VALUE_TYPE,
                ScanQueryFrameProcessor::mappingFunction,
                closer
            );

        // Give up the processing thread while we wait for the query to finish. This is only really asynchronous
        // with Dart. On tasks, the IndexerDataServerQueryHandler does not return from fetchRowsFromDataServer until
        // the response has started to come back.
        return ReturnOrAwait.awaitAllFutures(Collections.singletonList(dataServerQueryResultFuture));
      }

      final DataServerQueryResult<Object[]> dataServerQueryResult =
          FutureUtils.getUncheckedImmediately(dataServerQueryResultFuture);
      dataServerQueryResultFuture = null;
      handedOffSegments = dataServerQueryResult.getHandedOffSegments();
      if (!handedOffSegments.getDescriptors().isEmpty()) {
        log.info(
            "Query to dataserver for segments found [%d] handed off segments",
            handedOffSegments.getDescriptors().size()
        );
      }
      RowSignature rowSignature = ScanQueryKit.getAndValidateSignature(preparedQuery, jsonMapper);
      List<Cursor> cursors = dataServerQueryResult.getResultsYielders().stream().map(yielder -> {
        Pair<Cursor, Closeable> cursorFromIterable = IterableRowsCursorHelper.getCursorFromYielder(
            yielder,
            rowSignature
        );
        closer.register(cursorFromIterable.rhs);
        return cursorFromIterable.lhs;
      }).collect(Collectors.toList());

      dataServerCursors = cursors.iterator();
    }

    if (cursor == null || isCursorDone()) {
      if (dataServerCursors.hasNext()) {
        final long rowsFlushed = setNextCursor(dataServerCursors.next(), Collections.emptyList(), null, null);
        if (rowsFlushed > 0) {
          return ReturnOrAwait.runAgain();
        }
      } else {
        // No more cursors.
        flushFrameWriter();
        return ReturnOrAwait.returnObject(handedOffSegments);
      }
    }

    populateFrameWriterAndFlushIfNeededWithExceptionHandling();

    if (isCursorDone() && !dataServerCursors.hasNext()) {
      flushFrameWriter();
      return ReturnOrAwait.returnObject(handedOffSegments);
    } else {
      return ReturnOrAwait.runAgain();
    }
  }

  @Override
  protected ReturnOrAwait<Unit> runWithSegment(final SegmentReferenceHolder segmentHolder) throws IOException
  {
    if (cursor == null) {
      if (asyncCursorHolder == null) {
        if (limitTracker.canSkip(segmentHolder.getDescriptor().getInterval())) {
          // Claim the reference and release it immediately instead of waiting for queue close at end of stage
          final SegmentReference segmentReference = segmentHolder.getSegmentReferenceOnce();
          if (segmentReference != null) {
            segmentReference.close();
          }
          segmentHolder.fileCounter().skip();
          return ReturnOrAwait.returnObject(Unit.instance());
        }

        final Segment segment = mapSegment(segmentHolder, closer);
        final CursorFactory cursorFactory = segment.as(CursorFactory.class);
        if (cursorFactory == null) {
          throw DruidException.defensive(
              "Null cursor factory found. Probably trying to issue a query against a segment being memory unmapped."
          );
        }

        asyncCursorHolder = closer.register(
            cursorFactory.makeCursorHolderAsync(
                ScanQueryEngine.makeCursorBuildSpec(
                    query.withQuerySegmentSpec(new SpecificSegmentSpec(segmentHolder.getDescriptor())),
                    null
                )
            )
        );
      }

      if (!asyncCursorHolder.isReady()) {
        final SettableFuture<?> awaitFuture = SettableFuture.create();
        asyncCursorHolder.addReadyCallback(() -> awaitFuture.set(null));
        return ReturnOrAwait.awaitAllFutures(ImmutableList.of(awaitFuture));
      }

      // Transfer ownership of the holder out of the AsyncCursorHolder; setNextCursor manages the holder's lifecycle
      // from here on. The wrapper stays registered on closer (close() is now a no-op since release was called) so
      // we don't need to track it further.
      final CursorHolder nextCursorHolder = asyncCursorHolder.release();
      asyncCursorHolder = null;

      final Cursor nextCursor;

      // If asCursor() or asVectorCursor() fails, we need to close nextCursorHolder immediately.
      try {
        if (query.context().getVectorize().shouldVectorize(nextCursorHolder.canVectorize())) {
          final VectorCursor vectorCursor = nextCursorHolder.asVectorCursor();
          nextCursor = vectorCursor == null ? null : new ShimCursor(vectorCursor);
        } else {
          nextCursor = nextCursorHolder.asCursor();
        }
      }
      catch (Throwable t) {
        throw CloseableUtils.closeAndWrapInCatch(t, nextCursorHolder);
      }

      if (nextCursor == null) {
        // No cursors!
        nextCursorHolder.close();
        return ReturnOrAwait.returnObject(Unit.instance());
      } else {
        final long rowsFlushed = setNextCursor(
            nextCursor,
            nextCursorHolder.getOrdering(),
            nextCursorHolder,
            segmentHolder.description()
        );
        assert rowsFlushed == 0; // There's only ever one cursor when running with a segment
      }
    }

    populateFrameWriterAndFlushIfNeededWithExceptionHandling();

    if (isCursorDone()) {
      flushFrameWriter();
    }

    if (isCursorDone() && (frameWriter == null || frameWriter.getNumRows() == 0)) {
      return ReturnOrAwait.returnObject(Unit.instance());
    } else {
      return ReturnOrAwait.runAgain();
    }
  }

  @Override
  protected ReturnOrAwait<Unit> runWithInputChannel(
      final ReadableFrameChannel inputChannel,
      final FrameReader inputFrameReader
  ) throws IOException
  {
    if (cursor == null || isCursorDone()) {
      if (inputChannel.canRead()) {
        final Frame frame = inputChannel.readFrame();
        final FrameSegment frameSegment = new FrameSegment(frame, inputFrameReader);

        final Segment mappedSegment = mapUnmanagedSegment(frameSegment);
        final CursorFactory cursorFactory = mappedSegment.as(CursorFactory.class);
        if (cursorFactory == null) {
          throw new ISE(
              "Null cursor factory found. Probably trying to issue a query against a segment being memory unmapped."
          );
        }

        if (!Intervals.ONLY_ETERNITY.equals(query.getIntervals())) {
          // runWithInputChannel is for running on subquery results, where we don't expect to see "intervals" set.
          // The SQL planner avoid it for subqueries; see DruidQuery#canUseIntervalFiltering.
          throw DruidException.defensive("Expected eternity intervals, but got[%s]", query.getIntervals());
        }

        final CursorHolder nextCursorHolder =
            cursorFactory.makeCursorHolder(ScanQueryEngine.makeCursorBuildSpec(query, null));
        final Cursor nextCursor = nextCursorHolder.asCursor();

        if (nextCursor == null) {
          // no cursor
          nextCursorHolder.close();
          return ReturnOrAwait.returnObject(Unit.instance());
        }
        final long rowsFlushed = setNextCursor(
            nextCursor,
            nextCursorHolder.getOrdering(),
            nextCursorHolder,
            "frame"
        );

        if (rowsFlushed > 0) {
          return ReturnOrAwait.runAgain();
        }
      } else if (inputChannel.isFinished()) {
        flushFrameWriter();
        return ReturnOrAwait.returnObject(Unit.instance());
      } else {
        return ReturnOrAwait.awaitAll(inputChannels().size());
      }
    }

    // Cursor has some more data in it.
    populateFrameWriterAndFlushIfNeededWithExceptionHandling();

    if (isCursorDone()) {
      if (limitTracker.isSatisfied()) {
        flushFrameWriter();
        return ReturnOrAwait.returnObject(Unit.instance());
      }
      return ReturnOrAwait.awaitAll(inputChannels().size());
    } else {
      return ReturnOrAwait.runAgain();
    }
  }

  /**
   * Populates the null exception message with the input source name and the row number
   */
  private void populateFrameWriterAndFlushIfNeededWithExceptionHandling()
  {
    try {
      populateFrameWriterAndFlushIfNeeded();
    }
    catch (InvalidNullByteException inbe) {
      InvalidNullByteException.Builder builder = InvalidNullByteException.builder(inbe);
      throw builder.source(descriptionForErrors)
                   .rowNumber(this.cursorOffset.getOffset() + 1)
                   .build();
    }
    catch (InvalidFieldException ffwe) {
      InvalidFieldException.Builder builder = InvalidFieldException.builder(ffwe);
      throw builder.source(descriptionForErrors)
                   .rowNumber(this.cursorOffset.getOffset() + 1)
                   .cause(ffwe.getCause())
                   .build();
    }
    catch (Exception e) {
      Throwables.throwIfUnchecked(e);
      throw new RuntimeException(e);
    }
  }

  private void populateFrameWriterAndFlushIfNeeded() throws IOException
  {
    createFrameWriterIfNeeded();

    while (!isCursorDone()) {
      final RowGate.Decision rowGateDecision = cursorRowGate.check();
      if (rowGateDecision == RowGate.Decision.STOP) {
        cursorStopped = true;
        flushFrameWriter();
        break;
      } else if (rowGateDecision == RowGate.Decision.SKIP) {
        cursor.advance();
        cursorOffset.increment();
        continue;
      }

      boolean flush;

      if (frameWriter.addSelection()) {
        cursorRowGate.onRowWritten();
        cursorRowsRead++;
        cursor.advance();
        cursorOffset.increment();
        partitionBoostVirtualColumn.setValue(partitionBoostVirtualColumn.getValue() + 1);

        // Flush if we reached cursorPushDownLimit.
        flush = cursorPushDownLimit >= 0 && cursorRowsRead >= cursorPushDownLimit;
      } else {
        // addSelection failed because the frame is full.
        if (frameWriter.getNumRows() == 0) {
          throw new FrameRowTooLargeException(currentAllocatorCapacity);
        }

        flush = true;
      }

      if (flush) {
        flushFrameWriter();
        break;
      }
    }
  }

  private void createFrameWriterIfNeeded()
  {
    if (frameWriter == null) {
      final FrameWriterFactory frameWriterFactory = getFrameWriterFactory();
      final ColumnSelectorFactory frameWriterColumnSelectorFactory =
          frameWriterVirtualColumns.wrap(cursor.getColumnSelectorFactory());
      frameWriter = frameWriterFactory.newFrameWriter(frameWriterColumnSelectorFactory);
      currentAllocatorCapacity = frameWriterFactory.allocatorCapacity();
    }
  }

  private long flushFrameWriter() throws IOException
  {
    if (frameWriter != null && frameWriter.getNumRows() > 0) {
      final Frame frame = Frame.wrap(frameWriter.toByteArray());
      Iterables.getOnlyElement(outputChannels()).write(frame);
      frameWriter.close();
      frameWriter = null;

      cursorRowGate.onFrameFlushed();

      return frame.numRows();
    } else {
      if (frameWriter != null) {
        frameWriter.close();
        frameWriter = null;
      }

      return 0;
    }
  }

  private long setNextCursor(
      final Cursor cursor,
      final List<OrderBy> ordering,
      @Nullable final Closeable cursorCloser,
      @Nullable final String descriptionForErrors
  ) throws IOException
  {
    final long rowsFlushed = flushFrameWriter();
    if (this.cursorCloser != null) {
      // Close here, don't add to the processor-level Closer, to avoid leaking CursorHolders. We may generate many
      // CursorHolders per instance of this processor, and we need to close them as we go, not all at the end.
      this.cursorCloser.close();
    }
    this.cursor = cursor;
    this.cursorCloser = cursorCloser;
    this.descriptionForErrors = descriptionForErrors;
    this.cursorOffset.reset();
    this.cursorRowsRead = 0;
    this.cursorStopped = false;

    if (query.isLimited()
        && ordering.size() >= query.getOrderBys().size()
        && query.getOrderBys().equals(ordering.subList(0, query.getOrderBys().size()))) {
      cursorPushDownLimit = queryOffsetPlusLimit;
    } else {
      cursorPushDownLimit = NO_LIMIT;
    }

    this.cursorRowGate = limitTracker.forCursor(cursor.getColumnSelectorFactory(), ordering);

    return rowsFlushed;
  }

  private boolean isCursorDone()
  {
    return cursorStopped || cursor.isDone();
  }

  /**
   * Returns the {@link ScanQuery#getScanRowsOffset()} plus {@link ScanQuery#getScanRowsLimit()}, or
   * {@link Long#MAX_VALUE} if that addition would overflow.
   */
  static long getOffsetPlusLimit(final ScanQuery query)
  {
    final long sum = query.getScanRowsOffset() + query.getScanRowsLimit();
    if (sum < 0) {
      // Overflow
      return Long.MAX_VALUE;
    } else {
      return sum;
    }
  }
}
