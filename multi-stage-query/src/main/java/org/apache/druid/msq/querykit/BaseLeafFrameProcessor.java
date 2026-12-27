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

import it.unimi.dsi.fastutil.ints.IntSet;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.channel.ReadableFrameChannel;
import org.apache.druid.frame.channel.WritableFrameChannel;
import org.apache.druid.frame.processor.FrameProcessor;
import org.apache.druid.frame.processor.FrameProcessors;
import org.apache.druid.frame.processor.ReturnOrAwait;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.java.util.common.Unit;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.exec.DataServerQueryHandler;
import org.apache.druid.msq.input.table.SegmentsInputSlice;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.SegmentReference;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public abstract class BaseLeafFrameProcessor implements FrameProcessor<Object>
{
  private static final Logger log = new Logger(BaseLeafFrameProcessor.class);
  private final ReadableInput baseInput;
  private final ResourceHolder<WritableFrameChannel> outputChannelHolder;
  private final ResourceHolder<FrameWriterFactory> frameWriterFactoryHolder;
  private final SegmentMapFunction segmentMapFn;

  protected BaseLeafFrameProcessor(
      final ReadableInput baseInput,
      final SegmentMapFunction segmentMapFn,
      final ResourceHolder<WritableFrameChannel> outputChannelHolder,
      final ResourceHolder<FrameWriterFactory> frameWriterFactoryHolder
  )
  {
    this.baseInput = baseInput;
    this.outputChannelHolder = outputChannelHolder;
    this.frameWriterFactoryHolder = frameWriterFactoryHolder;
    this.segmentMapFn = segmentMapFn;
  }

  @Override
  public List<ReadableFrameChannel> inputChannels()
  {
    if (baseInput.hasSegment() || baseInput.hasDataServerQuery()) {
      return Collections.emptyList();
    } else {
      return Collections.singletonList(baseInput.getChannel());
    }
  }

  @Override
  public List<WritableFrameChannel> outputChannels()
  {
    return Collections.singletonList(outputChannelHolder.get());
  }

  @Override
  public ReturnOrAwait<Object> runIncrementally(final IntSet readableInputs) throws IOException
  {
    //noinspection rawtypes
    final ReturnOrAwait retVal;

    if (baseInput.hasSegment()) {
      final SegmentReferenceHolder segmentHolder = baseInput.getSegment();
      segmentHolder.fileCounter().start();
      try {
        retVal = runWithSegment(segmentHolder);
      }
      catch (Exception e) {
        // Did not want to load the segment for exception handling, hence adding the descriptor in the log to figure out failures.
        log.error(e, "Error processing segment descriptor: [%s]", segmentHolder.getDescriptor());
        throw e;
      }
      if (retVal.isReturn()) {
        segmentHolder.fileCounter().finishIfActive();
      }
    } else if (baseInput.hasDataServerQuery()) {
      retVal = runWithDataServerQuery(baseInput.getDataServerQuery());
    } else {
      retVal = runWithInputChannel(baseInput.getChannel(), baseInput.getChannelFrameReader());
    }

    //noinspection rawtype,unchecked
    return retVal;
  }

  @Override
  public void cleanup() throws IOException
  {
    if (baseInput.hasSegment()) {
      baseInput.getSegment().fileCounter().abandonIfActive();
    }

    // Don't close the output channel, because multiple workers write to the same channel.
    // The channel should be closed by the caller.
    FrameProcessors.closeAll(
        inputChannels(),
        Collections.emptyList(),
        outputChannelHolder,
        frameWriterFactoryHolder,
        this::releaseUntakenSegmentReference
    );
  }

  /**
   * Marks this processor's segment as done. Subclasses call this when their {@link #runIncrementally} returns
   * without calling ours. If the segment was being read, it counts as finished; if not, it is released and counts
   * as skipped.
   */
  protected void finishSegmentInputEarly() throws IOException
  {
    if (baseInput.hasSegment()) {
      final SegmentReferenceHolder segmentHolder = baseInput.getSegment();
      segmentHolder.fileCounter().finishIfActive();

      // Null if processing already claimed the reference, in which case the processor's closer releases it.
      final SegmentReference segmentReference = segmentHolder.getSegmentReferenceOnce();
      if (segmentReference != null) {
        segmentReference.close();
      }

      // Does nothing if the segment was finished above.
      segmentHolder.fileCounter().skip();
    }
  }

  protected FrameWriterFactory getFrameWriterFactory()
  {
    return frameWriterFactoryHolder.get();
  }

  /**
   * Runs the leaf processor using a segment described by the {@link SegmentReferenceHolder}.
   */
  protected abstract ReturnOrAwait<Unit> runWithSegment(SegmentReferenceHolder segmentHolder) throws IOException;

  /**
   * Runs the leaf processor using the results from a data server as the input. The query and data server details are
   * described by {@link DataServerQueryHandler}.
   */
  protected abstract ReturnOrAwait<SegmentsInputSlice> runWithDataServerQuery(DataServerQueryHandler dataServerQueryHandler)
      throws IOException;

  protected abstract ReturnOrAwait<Unit> runWithInputChannel(
      ReadableFrameChannel inputChannel,
      FrameReader inputFrameReader
  ) throws IOException;

  /**
   * Helper intended to be used by subclasses. Applies {@link #segmentMapFn}, which applies broadcast joins
   * and other mappings applicable to this query. Registers the {@link SegmentReference} with the provided
   * {@link Closer}.
   */
  protected Segment mapSegment(
      final SegmentReferenceHolder segmentHolder,
      final Closer closer
  )
  {
    final SegmentReference segmentReference = segmentHolder.getSegmentReferenceOnce();
    if (segmentReference == null) {
      throw DruidException.defensive("Missing segmentReference[%s]", segmentHolder.getDescriptor());
    }

    final Segment segment = closer.register(segmentReference.map(segmentMapFn)).getSegmentReference().orElse(null);
    if (segment == null) {
      throw DruidException.defensive("Missing segment[%s]", segmentHolder.getDescriptor());
    }

    return segment;
  }

  /**
   * Helper intended to be used by subclasses. Applies {@link #segmentMapFn}, which applies broadcast joins
   * if applicable to this query.
   */
  protected Segment mapUnmanagedSegment(final Segment segment)
  {
    final Optional<Segment> mappedSegment = segmentMapFn.apply(ReferenceCountedSegmentProvider.unmanaged(segment));
    return mappedSegment.orElseThrow(() -> DruidException.defensive(
        "Segment[%s] went unexpectedly empty after mapping",
        segment.getId()
    ));
  }

  /**
   * Closes the reference of a segment input that {@link #mapSegment} never took, which is the case when this processor
   * is cleaned up without having run. Does nothing once {@link #mapSegment} took the reference.
   */
  private void releaseUntakenSegmentReference() throws IOException
  {
    if (baseInput.hasSegment()) {
      final SegmentReference segmentReference = baseInput.getSegment().getSegmentReferenceOnce();
      if (segmentReference != null) {
        segmentReference.close();
      }
    }
  }
}
