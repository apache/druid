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

package org.apache.druid.frame.channel;

import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.testutil.FrameSequenceBuilder;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

public class ReadableConcatFrameChannelTest extends InitializedNullHandlingTest
{
  @Test
  public void testChannel() throws Exception
  {
    final QueryableIndexCursorFactory cursorFactory = new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex());
    final List<Frame> frames =
        FrameSequenceBuilder.fromCursorFactory(cursorFactory)
                            .frameType(FrameType.latestRowBased())
                            .maxRowsPerFrame(11)
                            .frames()
                            .toList();

    final List<ReadableFrameChannel> channels = new ArrayList<>();
    for (final Frame frame : frames) {
      final BlockingQueueFrameChannel channel = BlockingQueueFrameChannel.minimal();
      channel.writable().write(frame);
      channel.writable().close();
      channels.add(channel.readable());

      // Sprinkle in some empty channels too, to make sure they work.
      channels.add(ReadableNilFrameChannel.INSTANCE);
    }

    final ReadableConcatFrameChannel concatChannel = ReadableConcatFrameChannel.open(channels.iterator());
    FrameTestUtil.assertRowsEqual(
        FrameTestUtil.readRowsFromCursorFactory(cursorFactory),
        FrameTestUtil.readRowsFromFrameChannel(concatChannel, FrameReader.create(cursorFactory.getRowSignature()))
    );
  }

  @Test
  public void testChannelFinishesBetweenChecks() throws Exception
  {
    final QueryableIndexCursorFactory cursorFactory = new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex());
    final List<Frame> frames =
        FrameSequenceBuilder.fromCursorFactory(cursorFactory)
                            .frameType(FrameType.latestRowBased())
                            .maxRowsPerFrame(11)
                            .frames()
                            .limit(2)
                            .toList();

    final BlockingQueueFrameChannel firstChannel = BlockingQueueFrameChannel.minimal();
    firstChannel.writable().write(frames.get(0));

    final BlockingQueueFrameChannel secondChannel = BlockingQueueFrameChannel.minimal();
    secondChannel.writable().write(frames.get(1));
    secondChannel.writable().close();

    final ReadableConcatFrameChannel concatChannel = ReadableConcatFrameChannel.open(
        List.of(new FinishesAfterCheckFrameChannel(firstChannel), secondChannel.readable()).iterator()
    );

    Assertions.assertTrue(concatChannel.canRead());
    Assertions.assertEquals(frames.get(0).numRows(), concatChannel.readFrame().numRows());

    // The first channel finishes just after concatChannel checks it, but the second channel still has a frame.
    Assertions.assertFalse(concatChannel.isFinished());
    Assertions.assertTrue(concatChannel.canRead());
    Assertions.assertEquals(frames.get(1).numRows(), concatChannel.readFrame().numRows());
    Assertions.assertTrue(concatChannel.isFinished());
  }

  /**
   * Channel whose writer finishes right after the first {@link #isFinished()} call that returns false with nothing
   * left to read, like a channel filled by a background thread that reaches the end of its input.
   */
  private static class FinishesAfterCheckFrameChannel implements ReadableFrameChannel
  {
    private final BlockingQueueFrameChannel channel;
    private boolean writerClosed;

    FinishesAfterCheckFrameChannel(final BlockingQueueFrameChannel channel)
    {
      this.channel = channel;
    }

    @Override
    public boolean isFinished()
    {
      final boolean finished = channel.readable().isFinished();
      if (!finished && !channel.readable().canRead() && !writerClosed) {
        try {
          channel.writable().close();
        }
        catch (IOException e) {
          throw new UncheckedIOException(e);
        }
        writerClosed = true;
      }
      return finished;
    }

    @Override
    public boolean canRead()
    {
      return channel.readable().canRead();
    }

    @Override
    public RowsAndColumns read()
    {
      return channel.readable().read();
    }

    @Override
    public ListenableFuture<?> readabilityFuture()
    {
      return channel.readable().readabilityFuture();
    }

    @Override
    public void close()
    {
      channel.readable().close();
    }
  }
}
