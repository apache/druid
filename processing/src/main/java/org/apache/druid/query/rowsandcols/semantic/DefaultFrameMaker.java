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

package org.apache.druid.query.rowsandcols.semantic;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.allocation.HeapMemoryAllocatorFactory;
import org.apache.druid.frame.write.FrameWriter;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.frame.write.FrameWriters;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.Column;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.column.RowSignature;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;

public class DefaultFrameMaker implements FrameMaker
{
  private final RowsAndColumns rac;
  private final int frameCapacity;

  public DefaultFrameMaker(final RowsAndColumns rac)
  {
    this(rac, 200 << 20);
  }

  @VisibleForTesting
  public DefaultFrameMaker(final RowsAndColumns rac, final int frameCapacity)
  {
    this.rac = rac;
    this.frameCapacity = frameCapacity;
  }

  @Override
  public RowSignature computeSignature()
  {
    final RowSignature.Builder signatureBuilder = RowSignature.builder();
    for (final String column : rac.getColumnNames()) {
      final Column racColumn = rac.findColumn(column);
      if (racColumn == null) {
        continue;
      }
      signatureBuilder.add(column, racColumn.toAccessor().getType());
    }

    return signatureBuilder.build();
  }

  @Override
  public Frame toColumnBasedFrame()
  {
    final Iterator<Frame> frames = toColumnBasedFrames().iterator();
    final Frame frame = frames.next();
    if (frames.hasNext()) {
      throw ResourceLimitExceededException.withMessage(
          "RowsAndColumns exceeds the single frame capacity of [%,d] bytes",
          frameCapacity
      );
    }
    return frame;
  }

  @Override
  public Iterable<Frame> toColumnBasedFrames()
  {
    final int numRows = rac.numRows();
    final FrameWriterFactory factory = FrameWriters.makeColumnBasedFrameWriterFactory(
        new HeapMemoryAllocatorFactory(frameCapacity),
        computeSignature(),
        List.of()
    );

    // Keep only the current output writer alive. A downstream subquery limit may stop consumption after any frame.
    return () -> new Iterator<>()
    {
      private final AtomicInteger rowId = new AtomicInteger();
      private final ColumnSelectorFactory selectors = ColumnSelectorFactoryMaker.fromRAC(rac).make(rowId);
      private boolean first = true;

      @Override
      public boolean hasNext()
      {
        // Preserve the signature in one empty frame for an empty batch.
        return first || rowId.get() < numRows;
      }

      @Override
      public Frame next()
      {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        first = false;
        try (final FrameWriter writer = factory.newFrameWriter(selectors)) {
          while (rowId.get() < numRows) {
            BaseQuery.checkInterrupted();
            if (!writer.addSelection()) {
              if (writer.getNumRows() == 0) {
                throw ResourceLimitExceededException.withMessage(
                    "A result row exceeds the frame capacity of [%,d] bytes",
                    frameCapacity
                );
              }
              // Leave rowId on the rejected row so that the next frame starts with it.
              break;
            }
            rowId.incrementAndGet();
          }
          return Frame.wrap(writer.toByteArray());
        }
      }
    };
  }
}
