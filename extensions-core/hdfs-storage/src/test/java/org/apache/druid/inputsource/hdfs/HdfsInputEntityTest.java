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
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.storage.hdfs.HdfsDataSegmentKillerTest;
import org.apache.druid.storage.hdfs.HdfsFileSystemHandle;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;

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
