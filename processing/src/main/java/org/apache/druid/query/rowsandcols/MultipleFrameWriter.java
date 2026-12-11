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

package org.apache.druid.query.rowsandcols;

import org.apache.druid.frame.Frame;
import org.apache.druid.frame.allocation.HeapMemoryAllocatorFactory;
import org.apache.druid.frame.key.KeyColumn;
import org.apache.druid.frame.write.FrameWriter;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.frame.write.FrameWriters;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.column.RowSignature;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;

/**
 * Writes the rows of a {@link ColumnSelectorFactory} into column-based frames, starting a new frame each time one is
 * full.
 * The rows can then take more memory than one frame holds, up to a limit on the bytes of all the frames.
 * Writing fails once the frames take more bytes than that limit, which is noticed within a few rows, or if a single row
 * doesn't fit in an empty frame.
 */
public class MultipleFrameWriter implements Closeable
{
  /**
   * How often the size of the frame being written is compared with the limit on all the frames, in rows, once the
   * frame could exceed it.
   */
  private static final int ROWS_PER_SIZE_CHECK = 64;

  private final FrameWriterFactory frameWriterFactory;
  private final ColumnSelectorFactory selectorFactory;
  private final RowSignature signature;
  private final long frameCapacity;
  private final long maxTotalBytes;
  /**
   * The most bytes that one frame takes: its capacity, which holds its data, plus its header and region map.
   */
  private final long maxFrameBytes;
  private final List<ColumnBasedFrameRowsAndColumns> frames = new ArrayList<>();
  /**
   * The bytes of the frames in {@link #frames}.
   */
  private long finishedBytes;
  /**
   * The rows written since the size of the frame being written was last compared with the limit on all the frames.
   */
  private int rowsSinceSizeCheck;
  private FrameWriter writer;

  /**
   * @param selectorFactory the selectors of the rows to write, which point at the row that {@link #addSelection()}
   *                        writes
   * @param signature       the columns to write
   * @param sortColumns     the columns that each frame is sorted by, which may be empty
   * @param frameCapacity   the most bytes that one frame takes
   * @param maxTotalBytes   the most bytes that all the frames take
   */
  public MultipleFrameWriter(
      final ColumnSelectorFactory selectorFactory,
      final RowSignature signature,
      final List<KeyColumn> sortColumns,
      final long frameCapacity,
      final long maxTotalBytes
  )
  {
    this.frameWriterFactory = FrameWriters.makeColumnBasedFrameWriterFactory(
        new HeapMemoryAllocatorFactory(frameCapacity),
        signature,
        sortColumns
    );
    this.selectorFactory = selectorFactory;
    this.signature = signature;
    this.frameCapacity = frameCapacity;
    this.maxTotalBytes = maxTotalBytes;
    this.maxFrameBytes = frameCapacity + Frame.HEADER_SIZE + (long) Long.BYTES * signature.size();
    this.writer = frameWriterFactory.newFrameWriter(selectorFactory);
  }

  /**
   * Writes the row that the selector factory currently points at.
   *
   * @throws ResourceLimitExceededException if the frames would take more bytes than the limit on all of them, or if
   *                                        the row doesn't fit in an empty frame
   */
  public void addSelection()
  {
    if (writer.addSelection()) {
      checkTotalBytes();
      return;
    }
    if (writer.getNumRows() > 0) {
      finishFrame();
      writer = frameWriterFactory.newFrameWriter(selectorFactory);
      if (writer.addSelection()) {
        checkTotalBytes();
        return;
      }
    }
    throw ResourceLimitExceededException.withMessage(
        "RowsAndColumns materialization exceeded the configured frame capacity of [%,d] bytes with a single row",
        frameCapacity
    );
  }

  /**
   * Returns the frames that hold the rows written so far, of which there is at least one, which may be empty.
   * No more rows can be written afterwards.
   */
  public List<ColumnBasedFrameRowsAndColumns> finish()
  {
    if (writer != null) {
      finishFrame();
    }
    return frames;
  }

  /**
   * Returns the rows written so far as one {@link RowsAndColumns}, which is the frame that holds them if there is only
   * one.
   * No more rows can be written afterwards.
   */
  public RowsAndColumns toRowsAndColumns()
  {
    return concat(finish());
  }

  /**
   * Returns frames as one {@link RowsAndColumns}, which is the only frame if there is only one.
   */
  public static RowsAndColumns concat(final List<? extends RowsAndColumns> frames)
  {
    return frames.size() == 1 ? frames.get(0) : new ConcatRowsAndColumns(new ArrayList<>(frames));
  }

  @Override
  public void close()
  {
    if (writer != null) {
      writer.close();
      writer = null;
    }
  }

  private void checkTotalBytes()
  {
    // The size of the frame being written takes work to compute, which grows with the frame.
    // So it's only computed when the frame could exceed the limit, and then only every few rows.
    // Each frame's exact size is still compared with the limit when the frame is finished.
    if (finishedBytes + maxFrameBytes <= maxTotalBytes || ++rowsSinceSizeCheck < ROWS_PER_SIZE_CHECK) {
      return;
    }
    rowsSinceSizeCheck = 0;
    checkTotalBytes(writer.getTotalSize());
  }

  private void checkTotalBytes(final long currentFrameBytes)
  {
    if (finishedBytes + currentFrameBytes > maxTotalBytes) {
      throw ResourceLimitExceededException.withMessage(
          "RowsAndColumns materialization exceeded [%,d] bytes. Raise the query context parameter [%s] to allow more.",
          maxTotalBytes,
          QueryContextParameters.MAX_BYTES_MATERIALIZED_IN_WINDOW
      );
    }
  }

  private void finishFrame()
  {
    checkTotalBytes(writer.getTotalSize());
    rowsSinceSizeCheck = 0;
    final Frame frame = Frame.wrap(writer.toByteArray());
    finishedBytes += frame.numBytes();
    frames.add(new ColumnBasedFrameRowsAndColumns(frame, signature));
    writer.close();
    writer = null;
  }
}
