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

package org.apache.druid.inputsource.hdfs;

import com.google.common.io.ByteStreams;
import org.apache.druid.data.input.SeekableInput;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.storage.hdfs.HdfsDataSegmentKillerTest;
import org.apache.druid.storage.hdfs.HdfsFileSystemHandle;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies the {@link HdfsFileSystemHandle#bind(InputStream)} ownership semantics of
 * {@link HdfsInputEntity#readFrom(long)}: the shared cached FileSystem stays open, while a fresh
 * uncached FileSystem is closed together with the stream.
 */
public class HdfsInputEntityTest
{
  @TempDir
  File tempDir;

  @Test
  public void testReadFromKeepsCachedFileSystemOpen() throws IOException
  {
    assertReadFromOwnership(false);
  }

  @Test
  public void testReadFromClosesUncachedFileSystemWithStream() throws IOException
  {
    assertReadFromOwnership(true);
  }

  @Test
  public void testOpenSeekable() throws IOException
  {
    final byte[] contents = StringUtils.toUtf8("0123456789");
    try (SeekableInput in = failingEntity("data.parquet", contents, 0).openSeekable()) {
      Assertions.assertEquals(10, in.length());

      final byte[] buf = new byte[6];
      in.readFully(7, buf, 2, 3);
      Assertions.assertArrayEquals(new byte[]{0, 0, '7', '8', '9', 0}, buf);
      in.readFully(0, buf, 0, 6);
      Assertions.assertArrayEquals(StringUtils.toUtf8("012345"), buf);

      Assertions.assertThrows(EOFException.class, () -> in.readFully(8, buf, 0, 3));
    }
  }

  @Test
  public void testOpenSeekableRetriesFailedReadOnNewStream() throws IOException
  {
    HdfsDataSegmentKillerTest.CloseTrackingFileSystem.resetCounters();
    try (SeekableInput in = failingEntity("data.parquet", StringUtils.toUtf8("0123456789"), 1).openSeekable()) {
      final byte[] buf = new byte[3];
      in.readFully(4, buf, 0, 3);
      Assertions.assertArrayEquals(StringUtils.toUtf8("456"), buf);
      Assertions.assertEquals(2, FailingFileSystem.OPENED_STREAMS.get());
      // The FileSystem of the failed stream isn't cached, so it's closed too.
      Assertions.assertEquals(1, HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get());
    }

    Assertions.assertEquals(2, HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get());
  }

  @Test
  public void testOpenSeekableUnsupportedForCompressedFile() throws IOException
  {
    // open() decompresses these, so they can't be read in place.
    Assertions.assertNull(failingEntity("data.parquet.gz", new byte[10], 0).openSeekable());
    // A compression codec in the name of a Parquet file is not a compression extension.
    try (SeekableInput in = failingEntity("data.zstd.parquet", new byte[10], 0).openSeekable()) {
      Assertions.assertNotNull(in);
    }
  }

  /**
   * Creates an entity on an uncached {@link FailingFileSystem}, whose first {@code failures} positioned reads fail.
   */
  private HdfsInputEntity failingEntity(String name, byte[] contents, int failures) throws IOException
  {
    final File file = new File(tempDir, name);
    Files.write(file.toPath(), contents);
    FailingFileSystem.OPENED_STREAMS.set(0);
    FailingFileSystem.REMAINING_FAILURES.set(failures);

    final Configuration conf = new Configuration();
    conf.setClass("fs.failing-inputentity.impl", FailingFileSystem.class, FileSystem.class);
    conf.setBoolean("fs.failing-inputentity.impl.disable.cache", true);
    return new HdfsInputEntity(
        conf,
        new Path(StringUtils.format("%s://%s", FailingFileSystem.SCHEME, file.getAbsolutePath()))
    );
  }

  public static class FailingFileSystem extends HdfsDataSegmentKillerTest.CloseTrackingFileSystem
  {
    static final String SCHEME = "failing-inputentity";
    static final AtomicInteger OPENED_STREAMS = new AtomicInteger();
    static final AtomicInteger REMAINING_FAILURES = new AtomicInteger();

    @Override
    public URI getUri()
    {
      return URI.create(SCHEME + ":///");
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) throws IOException
    {
      OPENED_STREAMS.incrementAndGet();
      return new FSDataInputStream(super.open(path, bufferSize))
      {
        @Override
        public void readFully(long position, byte[] buffer, int offset, int length) throws IOException
        {
          if (REMAINING_FAILURES.getAndDecrement() > 0) {
            throw new IOException("Expected failure");
          }

          super.readFully(position, buffer, offset, length);
        }
      };
    }
  }

  /**
   * The tracker is exposed under its own scheme (and thus a distinct {@link FileSystem} cache key)
   * so tests in other classes cannot pollute the CACHE state observed here.
   */
  public static class CloseTrackingInputEntityFileSystem
      extends HdfsDataSegmentKillerTest.CloseTrackingFileSystem
  {
    public static final String SCHEME = "closetracking-inputentity";

    @Override
    public java.net.URI getUri()
    {
      return java.net.URI.create(SCHEME + ":///");
    }
  }

  private void assertReadFromOwnership(final boolean cachingDisabled) throws IOException
  {
    HdfsDataSegmentKillerTest.CloseTrackingFileSystem.resetCounters();

    final File dataFile = new File(tempDir, "data.txt");
    final byte[] contents = StringUtils.toUtf8("content of the input entity");
    Files.write(dataFile.toPath(), contents);

    final Configuration trackingConf = new Configuration();
    trackingConf.set(
        StringUtils.format("fs.%s.impl", CloseTrackingInputEntityFileSystem.SCHEME),
        CloseTrackingInputEntityFileSystem.class.getName()
    );
    if (cachingDisabled) {
      trackingConf.set(
          StringUtils.format("fs.%s.impl.disable.cache", CloseTrackingInputEntityFileSystem.SCHEME),
          "true"
      );
    }

    final Path path = new Path(
        StringUtils.format(
            "%s://%s",
            CloseTrackingInputEntityFileSystem.SCHEME,
            dataFile.getAbsolutePath()
        )
    );

    final HdfsInputEntity entity = new HdfsInputEntity(trackingConf, path);

    try (final InputStream in = entity.readFrom(0)) {
      Assertions.assertEquals(
          0,
          HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get(),
          "FileSystem must not be closed while its stream is open"
      );
      Assertions.assertArrayEquals(
          contents,
          ByteStreams.toByteArray(in)
      );
    }

    Assertions.assertEquals(
        cachingDisabled ? 1 : 0,
        HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get(),
        "after stream close, an owned (uncached) FileSystem must be closed, a cached one kept open"
    );
  }
}
