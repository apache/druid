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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.io.ByteStreams;
import com.google.common.io.Files;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.allocation.ArenaMemoryAllocator;
import org.apache.druid.frame.file.FrameFileWriter;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.testutil.FrameSequenceBuilder;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.frame.wire.FrameWireTransferable;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.semantic.WireTransferable;
import org.apache.druid.query.rowsandcols.serde.WireTransferableContext;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexCursorFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class ReadableByteChunksFrameChannelTest
{
  /**
   * Non-parameterized test cases. Each one is special.
   */
  public static class NonParameterizedTests extends InitializedNullHandlingTest
  {
    @RegisterExtension
    public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

    @Test
    public void testZeroBytes()
    {
      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null);
      channel.doneWriting();

      Assertions.assertTrue(channel.canRead());
      Assertions.assertFalse(channel.isFinished());
      Assertions.assertTrue(channel.isErrorOrFinished());

      final IllegalStateException exception = Assertions.assertThrows(IllegalStateException.class, channel::readFrame);
      Assertions.assertEquals(
          "Incomplete or missing frame at end of stream (id = test, position = 0)",
          exception.getMessage()
      );
    }

    @Test
    public void testZeroBytesWithSpecialError()
    {
      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null);
      channel.setError(new IllegalArgumentException("test error"));
      channel.doneWriting();

      Assertions.assertTrue(channel.canRead());
      Assertions.assertFalse(channel.isFinished());
      Assertions.assertTrue(channel.isErrorOrFinished());

      final IllegalArgumentException exception = Assertions.assertThrows(IllegalArgumentException.class, channel::readFrame);
      Assertions.assertEquals("test error", exception.getMessage());
    }

    @Test
    public void testCheckedErrorUnblocksReaderAndPreservesCause()
    {
      final IOException failure = new IOException("read failed");
      try (final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null)) {
        final ListenableFuture<?> readable = channel.readabilityFuture();
        Assertions.assertFalse(readable.isDone());

        channel.setError(failure);

        Assertions.assertTrue(readable.isDone());
        Assertions.assertTrue(channel.canRead());
        final RuntimeException thrown = Assertions.assertThrowsExactly(RuntimeException.class, channel::read);
        Assertions.assertSame(failure, thrown.getCause());
      }
    }

    @Test
    public void testEmptyFrameFile() throws IOException
    {
      // File with no frames (but still well-formed).
      final File file = FrameTestUtil.writeFrameFile(Sequences.empty(), temporaryFolder.newFile());

      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null);
      channel.addChunk(Files.toByteArray(file));
      channel.doneWriting();
      Assertions.assertEquals(file.length(), channel.getBytesAdded());

      while (channel.canRead()) {
        Assertions.assertFalse(channel.isFinished());
        Assertions.assertFalse(channel.isErrorOrFinished());
        channel.readFrame();
      }

      Assertions.assertTrue(channel.isFinished());
      channel.close();
    }

    @Test
    public void testAddChunkAfterDoneWriting()
    {
      try (final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null)) {
        channel.doneWriting();

        Assertions.assertThrows(
            ChannelClosedForWritesException.class,
            () -> channel.addChunk(new byte[]{})
        );
      }
    }

    @Test
    public void testTruncatedFrameFile() throws IOException
    {
      final int allocatorSize = 64000;
      final int truncatedSize = 30000; // Holds two full columnar frames + one partial frame, after compression.

      final IncrementalIndexCursorFactory cursorFactory =
          new IncrementalIndexCursorFactory(TestIndex.getIncrementalTestIndex());

      final File file = FrameTestUtil.writeFrameFile(
          FrameSequenceBuilder.fromCursorFactory(cursorFactory)
                              .allocator(ArenaMemoryAllocator.create(ByteBuffer.allocate(allocatorSize)))
                              .frameType(FrameType.latestColumnar()) // No particular reason to test with all types
                              .frames(),
          temporaryFolder.newFile()
      );

      final byte[] truncatedFile = new byte[truncatedSize];

      try (final FileInputStream in = new FileInputStream(file)) {
        ByteStreams.readFully(in, truncatedFile);
      }

      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null);
      channel.addChunk(truncatedFile);
      channel.doneWriting();
      Assertions.assertEquals(truncatedFile.length, channel.getBytesAdded());

      Assertions.assertTrue(channel.canRead());
      Assertions.assertFalse(channel.isFinished());
      Assertions.assertFalse(channel.isErrorOrFinished());
      channel.readFrame(); // Throw away value.

      Assertions.assertTrue(channel.canRead());
      Assertions.assertFalse(channel.isFinished());
      Assertions.assertFalse(channel.isErrorOrFinished());
      channel.readFrame(); // Throw away value.

      Assertions.assertTrue(channel.canRead());
      Assertions.assertFalse(channel.isFinished());
      Assertions.assertTrue(channel.isErrorOrFinished());

      final IllegalStateException exception = Assertions.assertThrows(IllegalStateException.class, channel::readFrame);
      Assertions.assertTrue(exception.getMessage().startsWith("Incomplete or missing frame at end of stream"));
    }

    @Test
    public void testSetError() throws IOException
    {
      final int allocatorSize = 64000;
      final int errorAtBytePosition = 30000; // Holds two full frames + one partial frame, after compression.

      final IncrementalIndexCursorFactory cursorFactory =
          new IncrementalIndexCursorFactory(TestIndex.getIncrementalTestIndex());

      final File file = FrameTestUtil.writeFrameFile(
          FrameSequenceBuilder.fromCursorFactory(cursorFactory)
                              .allocator(ArenaMemoryAllocator.create(ByteBuffer.allocate(allocatorSize)))
                              .frameType(FrameType.latestColumnar()) // No particular reason to test with all types
                              .frames(),
          temporaryFolder.newFile()
      );

      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create("test", false, null);
      final byte[] fileBytes = Files.toByteArray(file);
      final byte[] chunk1 = new byte[errorAtBytePosition];
      System.arraycopy(fileBytes, 0, chunk1, 0, chunk1.length);
      channel.addChunk(chunk1);
      Assertions.assertEquals(chunk1.length, channel.getBytesAdded());

      channel.setError(new ISE("Test error!"));
      channel.doneWriting();
      Assertions.assertEquals(chunk1.length, channel.getBytesAdded());

      final IllegalStateException exception = Assertions.assertThrows(IllegalStateException.class, channel::readFrame);
      Assertions.assertEquals("Test error!", exception.getMessage());
    }
  }

  /**
   * Parameterized test cases that use various FrameFiles built from {@link TestIndex#getIncrementalTestIndex()}.
   */
  @ParameterizedClass
  @MethodSource("constructorFeeder")
  public static class ParameterizedWithTestIndexTests extends InitializedNullHandlingTest
  {
    @RegisterExtension
    public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

    private final FrameType frameType;
    private final int maxRowsPerFrame;
    private final int chunkSize;
    private final boolean useLegacyFrameSerialization;

    public ParameterizedWithTestIndexTests(
        final FrameType frameType,
        final int maxRowsPerFrame,
        final int chunkSize,
        final boolean useLegacyFrameSerialization
    )
    {
      this.frameType = frameType;
      this.maxRowsPerFrame = maxRowsPerFrame;
      this.chunkSize = chunkSize;
      this.useLegacyFrameSerialization = useLegacyFrameSerialization;
    }

    public static Iterable<Object[]> constructorFeeder()
    {
      final List<Object[]> constructors = new ArrayList<>();

      for (FrameType frameType : FrameType.values()) {
        for (int maxRowsPerFrame : new int[]{1, 50, Integer.MAX_VALUE}) {
          for (int chunkSize : new int[]{1, 10, 1_000, 5_000, 50_000, 1_000_000}) {
            for (boolean useLegacyFrameSerialization : new boolean[]{true, false}) {
              constructors.add(new Object[]{frameType, maxRowsPerFrame, chunkSize, useLegacyFrameSerialization});
            }
          }
        }
      }

      return constructors;
    }

    private WireTransferableContext makeWireTransferableContext()
    {
      if (useLegacyFrameSerialization) {
        return FrameTestUtil.WT_CONTEXT_LEGACY;
      } else {
        final ObjectMapper objectMapper = new ObjectMapper();
        final WireTransferable.ConcreteDeserializer deserializer = new WireTransferable.ConcreteDeserializer(
            objectMapper,
            Map.of(
                ByteBuffer.wrap(StringUtils.toUtf8(FrameWireTransferable.TYPE)),
                new FrameWireTransferable.Deserializer()
            )
        );
        return new WireTransferableContext(objectMapper, deserializer, false);
      }
    }

    private File writeFrameFile(final CursorFactory cursorFactory) throws IOException
    {
      final WireTransferableContext wireTransferableContext = makeWireTransferableContext();
      final Sequence<Frame> frames = FrameSequenceBuilder.fromCursorFactory(cursorFactory)
                                                          .maxRowsPerFrame(maxRowsPerFrame)
                                                          .frameType(frameType)
                                                          .frames();

      final File file = temporaryFolder.newFile();
      try (final FrameFileWriter writer = FrameFileWriter.open(
          Channels.newChannel(java.nio.file.Files.newOutputStream(file.toPath())),
          null,
          ByteTracker.unboundedTracker(),
          wireTransferableContext
      )) {
        frames.forEach(frame -> {
          try {
            writer.write(frame.asRAC(), FrameFileWriter.NO_PARTITION);
          }
          catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
      }

      return file;
    }

    @Test
    public void testWriteFullyThenRead() throws IOException
    {
      // Create a frame file.
      final IncrementalIndexCursorFactory cursorFactory =
          new IncrementalIndexCursorFactory(TestIndex.getIncrementalTestIndex());

      final File file = writeFrameFile(cursorFactory);
      final WireTransferableContext wireTransferableContext = makeWireTransferableContext();

      final ReadableByteChunksFrameChannel channel =
          ReadableByteChunksFrameChannel.create("test", false, wireTransferableContext);
      ListenableFuture<?> firstBackpressureFuture = null;

      long totalSize = 0;
      Assertions.assertEquals(0, channel.getBytesBuffered());

      try (final Chunker chunker = new Chunker(new FileInputStream(file), chunkSize)) {
        byte[] chunk;

        while ((chunk = chunker.nextChunk()) != null) {
          totalSize += chunk.length;

          final ListenableFuture<?> backpressureFuture = channel.addChunk(chunk);
          Assertions.assertEquals(channel.getBytesAdded(), totalSize);

          // Minimally-sized channel means backpressure is exerted as soon as a single frame is available.
          Assertions.assertEquals(channel.canRead(), backpressureFuture != null);

          if (backpressureFuture != null) {
            if (firstBackpressureFuture == null) {
              firstBackpressureFuture = backpressureFuture;
            } else {
              Assertions.assertSame(firstBackpressureFuture, backpressureFuture);
            }
          }
        }

        // Backpressure should be exerted right now, since this is a minimal channel with at least one full frame in it.
        Assertions.assertNotNull(firstBackpressureFuture);
        Assertions.assertFalse(firstBackpressureFuture.isDone());

        channel.doneWriting();
      }

      FrameTestUtil.assertRowsEqual(
          FrameTestUtil.readRowsFromCursorFactory(cursorFactory),
          FrameTestUtil.readRowsFromFrameChannel(channel, FrameReader.create(cursorFactory.getRowSignature()))
      );
    }

    @Test
    public void testWriteReadInterleaved() throws IOException
    {
      // Create a frame file.
      final IncrementalIndexCursorFactory cursorFactory =
          new IncrementalIndexCursorFactory(TestIndex.getIncrementalTestIndex());

      final File file = writeFrameFile(cursorFactory);
      final WireTransferableContext wireTransferableContext = makeWireTransferableContext();

      final ReadableByteChunksFrameChannel channel =
          ReadableByteChunksFrameChannel.create("test", false, wireTransferableContext);
      final BlockingQueueFrameChannel outChannel = new BlockingQueueFrameChannel(10_000); // Enough to hold all frames
      ListenableFuture<?> backpressureFuture = null;

      int iteration = 0;
      long totalSize = 0;

      try (final Chunker chunker = new Chunker(new FileInputStream(file), chunkSize)) {
        byte[] chunk;

        while ((chunk = chunker.nextChunk()) != null) {
          // Read one frame every 3 iterations. Read everything every 11 iterations. Otherwise, read nothing.
          if (iteration % 3 == 0) {
            while (channel.canRead()) {
              outChannel.writable().write(channel.readFrame());
            }

            // After reading everything, backpressure should be off.
            Assertions.assertTrue(backpressureFuture == null || backpressureFuture.isDone());
          } else if (iteration % 11 == 0) {
            if (channel.canRead()) {
              outChannel.writable().write(channel.readFrame());
            }
          }

          if (backpressureFuture != null && backpressureFuture.isDone()) {
            backpressureFuture = null;
          }

          iteration++;
          totalSize += chunk.length;

          // Write next chunk.
          final ListenableFuture<?> addVal = channel.addChunk(chunk);
          Assertions.assertEquals(totalSize, channel.getBytesAdded());

          // Minimally-sized channel means backpressure is exerted as soon as a single frame is available.
          Assertions.assertEquals(channel.canRead(), addVal != null);

          if (addVal != null) {
            if (backpressureFuture == null) {
              backpressureFuture = addVal;
            } else {
              Assertions.assertSame(backpressureFuture, addVal);
            }
          }
        }

        channel.doneWriting();

        // Get all the remaining frames.
        while (channel.canRead()) {
          outChannel.writable().write(channel.readFrame());
        }

        outChannel.writable().close();
      }

      FrameTestUtil.assertRowsEqual(
          FrameTestUtil.readRowsFromCursorFactory(cursorFactory),
          FrameTestUtil.readRowsFromFrameChannel(outChannel.readable(), FrameReader.create(cursorFactory.getRowSignature()))
      );
    }

    @Test
    public void testReadRac() throws IOException
    {
      final CursorFactory cursorFactory = new IncrementalIndexCursorFactory(
          TestIndex.getNoRollupIncrementalTestIndex()
      );
      final RowSignature signature = cursorFactory.getRowSignature();
      final FrameReader frameReader = FrameReader.create(signature);

      final File file = writeFrameFile(cursorFactory);
      final WireTransferableContext wireTransferableContext = makeWireTransferableContext();

      // Create channel with wireTransferableContext
      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create(
          "test-rac",
          false,
          wireTransferableContext
      );

      // Add file contents in chunks
      try (final FileInputStream in = new FileInputStream(file)) {
        final byte[] buf = new byte[chunkSize];
        int bytesRead;
        while ((bytesRead = in.read(buf)) >= 0) {
          if (bytesRead > 0) {
            channel.addChunk(Arrays.copyOf(buf, bytesRead));
          }
        }
      }
      channel.doneWriting();

      // Read and verify using readRAC()
      final List<List<Object>> readRows = new ArrayList<>();
      while (channel.canRead()) {
        final RowsAndColumns rac = channel.read();
        final Frame frame = rac.as(Frame.class);
        Assertions.assertNotNull(frame, "Frame should be retrievable from RAC");

        // Read rows from this frame
        final Sequence<List<Object>> frameRows = FrameTestUtil.readRowsFromCursorFactory(
            frameReader.makeCursorFactory(frame)
        );
        readRows.addAll(frameRows.toList());
      }

      Assertions.assertTrue(channel.isFinished());

      // Verify data integrity
      final List<List<Object>> originalRows =
          FrameTestUtil.readRowsFromCursorFactory(cursorFactory).toList();
      Assertions.assertEquals(originalRows, readRows);
    }

    @Test
    public void testReadRacInterleaved() throws IOException
    {
      final CursorFactory cursorFactory = new IncrementalIndexCursorFactory(
          TestIndex.getNoRollupIncrementalTestIndex()
      );
      final RowSignature signature = cursorFactory.getRowSignature();
      final FrameReader frameReader = FrameReader.create(signature);

      final File file = writeFrameFile(cursorFactory);
      final WireTransferableContext wireTransferableContext = makeWireTransferableContext();

      // Create channel with wireTransferableContext
      final ReadableByteChunksFrameChannel channel = ReadableByteChunksFrameChannel.create(
          "test-rac-interleaved",
          false,
          wireTransferableContext
      );

      // Add file contents in chunks, interleaving reads
      final List<List<Object>> readRows = new ArrayList<>();
      int iteration = 0;

      try (final FileInputStream in = new FileInputStream(file)) {
        final byte[] buf = new byte[chunkSize];
        int bytesRead;
        while ((bytesRead = in.read(buf)) >= 0) {
          // Read every 3 iterations
          if (iteration % 3 == 0) {
            while (channel.canRead()) {
              final RowsAndColumns rac = channel.read();
              final Frame frame = rac.as(Frame.class);
              final Sequence<List<Object>> frameRows = FrameTestUtil.readRowsFromCursorFactory(
                  frameReader.makeCursorFactory(frame)
              );
              readRows.addAll(frameRows.toList());
            }
          }

          if (bytesRead > 0) {
            channel.addChunk(Arrays.copyOf(buf, bytesRead));
          }
          iteration++;
        }
      }
      channel.doneWriting();

      // Read remaining frames
      while (channel.canRead()) {
        final RowsAndColumns rac = channel.read();
        final Frame frame = rac.as(Frame.class);
        final Sequence<List<Object>> frameRows = FrameTestUtil.readRowsFromCursorFactory(
            frameReader.makeCursorFactory(frame)
        );
        readRows.addAll(frameRows.toList());
      }

      Assertions.assertTrue(channel.isFinished());

      // Verify data integrity
      final List<List<Object>> originalRows =
          FrameTestUtil.readRowsFromCursorFactory(cursorFactory).toList();
      Assertions.assertEquals(originalRows, readRows);
    }

    private static class Chunker implements Closeable
    {
      private final FileInputStream in;
      private final int chunkSize;
      private final byte[] buf;
      private boolean eof = false;

      public Chunker(final FileInputStream in, final int chunkSize)
      {
        this.in = in;
        this.chunkSize = chunkSize;
        this.buf = new byte[chunkSize];
      }

      @Nullable
      public byte[] nextChunk() throws IOException
      {
        if (eof) {
          return null;
        }

        int p = 0;
        while (p < chunkSize) {
          final int r = in.read(buf, p, chunkSize - p);

          if (r < 0) {
            eof = true;
            break;
          } else {
            p += r;
          }
        }

        if (p > 0) {
          return Arrays.copyOf(buf, p);
        } else {
          return null;
        }
      }

      @Override
      public void close() throws IOException
      {
        in.close();
      }
    }
  }
}
