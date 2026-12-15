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

package org.apache.druid.segment.loading;

import com.google.common.io.ByteStreams;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.storage.hdfs.HdfsFileTimestampVersionFinder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

public class HdfsFileTimestampVersionFinderTest
{

  private static FileSystem fileSystem;
  private static File hdfsTmpDir;
  private static Path filePath = new Path("tmp1/foo");
  private static Path perTestPath = new Path("tmp1/tmp2");
  private static String pathContents = "Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat. Duis aute irure dolor in reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat cupidatat non proident, sunt in culpa qui officia deserunt mollit anim id est laborum";
  private static byte[] pathByteContents = StringUtils.toUtf8(pathContents);
  private static Configuration conf;

  @BeforeAll
  public static void setupStatic() throws IOException
  {
    hdfsTmpDir = FileUtils.createTempDir("hdfsHandlerTest");
    conf = new Configuration(true);
    fileSystem = new LocalFileSystem();
    fileSystem.initialize(hdfsTmpDir.toURI(), conf);
    fileSystem.setWorkingDirectory(new Path(hdfsTmpDir.toURI()));

    final File tmpFile = new File(hdfsTmpDir, "input.data");
    try {
      Files.copy(new ByteArrayInputStream(pathByteContents), tmpFile.toPath());
      try (OutputStream stream = fileSystem.create(filePath)) {
        Files.copy(tmpFile.toPath(), stream);
      }
    }
    finally {
      tmpFile.delete();
    }
  }

  @AfterAll
  public static void tearDownStatic() throws IOException
  {
    FileUtils.deleteDirectory(hdfsTmpDir);
    fileSystem.close();
  }


  private HdfsFileTimestampVersionFinder finder;

  @BeforeEach
  public void setUp()
  {
    finder = new HdfsFileTimestampVersionFinder(conf);
  }

  @AfterEach
  public void tearDown() throws IOException
  {
    fileSystem.delete(perTestPath, true);
  }


  @Test
  public void testSimpleLatestVersion() throws IOException, InterruptedException
  {
    final Path oldPath = new Path(perTestPath, "555test.txt");
    Assertions.assertFalse(fileSystem.exists(oldPath));
    try (final OutputStream outputStream = fileSystem.create(oldPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Thread.sleep(10);

    final Path newPath = new Path(perTestPath, "666test.txt");
    Assertions.assertFalse(fileSystem.exists(newPath));
    try (final OutputStream outputStream = fileSystem.create(newPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Assertions.assertEquals(
        fileSystem.makeQualified(newPath).toUri(),
        finder.getLatestVersion(fileSystem.makeQualified(oldPath).toUri(), Pattern.compile(".*")));
  }

  @Test
  public void testAlreadyLatestVersion() throws IOException, InterruptedException
  {
    final Path oldPath = new Path(perTestPath, "555test.txt");
    Assertions.assertFalse(fileSystem.exists(oldPath));
    try (final OutputStream outputStream = fileSystem.create(oldPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Thread.sleep(10);

    final Path newPath = new Path(perTestPath, "666test.txt");
    Assertions.assertFalse(fileSystem.exists(newPath));
    try (final OutputStream outputStream = fileSystem.create(newPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Assertions.assertEquals(
        fileSystem.makeQualified(newPath).toUri(),
        finder.getLatestVersion(fileSystem.makeQualified(newPath).toUri(), Pattern.compile(".*")));
  }

  @Test
  public void testNoLatestVersion() throws IOException
  {
    final Path oldPath = new Path(perTestPath, "555test.txt");
    Assertions.assertFalse(fileSystem.exists(oldPath));
    Assertions.assertNull(finder.getLatestVersion(fileSystem.makeQualified(oldPath).toUri(), Pattern.compile(".*")));
  }

  @Test
  public void testSimpleLatestVersionInDir() throws IOException, InterruptedException
  {
    final Path oldPath = new Path(perTestPath, "555test.txt");
    Assertions.assertFalse(fileSystem.exists(oldPath));
    try (final OutputStream outputStream = fileSystem.create(oldPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Thread.sleep(10);

    final Path newPath = new Path(perTestPath, "666test.txt");
    Assertions.assertFalse(fileSystem.exists(newPath));
    try (final OutputStream outputStream = fileSystem.create(newPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Assertions.assertEquals(
        fileSystem.makeQualified(newPath).toUri(),
        finder.getLatestVersion(fileSystem.makeQualified(perTestPath).toUri(), Pattern.compile(".*test\\.txt")));
  }

  @Test
  public void testSkipMismatch() throws IOException, InterruptedException
  {
    final Path oldPath = new Path(perTestPath, "555test.txt");
    Assertions.assertFalse(fileSystem.exists(oldPath));
    try (final OutputStream outputStream = fileSystem.create(oldPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Thread.sleep(10);

    final Path newPath = new Path(perTestPath, "666test.txt2");
    Assertions.assertFalse(fileSystem.exists(newPath));
    try (final OutputStream outputStream = fileSystem.create(newPath);
         final InputStream inputStream = new ByteArrayInputStream(pathByteContents)) {
      ByteStreams.copy(inputStream, outputStream);
    }

    Assertions.assertEquals(
        fileSystem.makeQualified(oldPath).toUri(),
        finder.getLatestVersion(fileSystem.makeQualified(perTestPath).toUri(), Pattern.compile(".*test\\.txt")));
  }

  @Test
  public void testLatestVersionDoesNotCloseCachedSharedFileSystem() throws IOException
  {
    final File testRoot = FileUtils.createTempDir();
    CloseTrackingFileSystem.resetCounters();
    final Configuration trackingConf = new Configuration();
    trackingConf.set(
        StringUtils.format("fs.%s.impl", CloseTrackingFileSystem.SCHEME),
        CloseTrackingFileSystem.class.getName()
    );
    // Caching is enabled (default): the FileSystem is shared JVM-wide via FileSystem.CACHE.

    final File dir = new File(testRoot, "dir");
    FileUtils.mkdirp(dir);
    Assertions.assertTrue(new File(dir, "555test.txt").createNewFile());

    final HdfsFileTimestampVersionFinder trackingFinder = new HdfsFileTimestampVersionFinder(trackingConf);
    final String dirUri = StringUtils.format("%s://%s", CloseTrackingFileSystem.SCHEME, dir.getAbsolutePath());

    Assertions.assertNotNull(trackingFinder.getLatestVersion(URI.create(dirUri), Pattern.compile(".*test\\.txt")));

    // A single cached instance was created and it was never closed; closing it would make
    // concurrent users of the same JVM-wide instance fail with "Filesystem closed".
    Assertions.assertEquals(1, CloseTrackingFileSystem.CONSTRUCTED.get());
    Assertions.assertEquals(0, CloseTrackingFileSystem.CLOSED.get());

    FileUtils.deleteDirectory(testRoot);
  }

  @Test
  public void testLatestVersionClosesUncachedFileSystemWhenCachingDisabled() throws IOException
  {
    final File testRoot = FileUtils.createTempDir();
    CloseTrackingFileSystem.resetCounters();
    final Configuration trackingConf = new Configuration();
    trackingConf.set(
        StringUtils.format("fs.%s.impl", CloseTrackingFileSystem.SCHEME),
        CloseTrackingFileSystem.class.getName()
    );
    trackingConf.set(
        StringUtils.format("fs.%s.impl.disable.cache", CloseTrackingFileSystem.SCHEME),
        "true"
    );

    final File dir = new File(testRoot, "dir");
    FileUtils.mkdirp(dir);
    Assertions.assertTrue(new File(dir, "555test.txt").createNewFile());

    final HdfsFileTimestampVersionFinder trackingFinder = new HdfsFileTimestampVersionFinder(trackingConf);
    final String dirUri = StringUtils.format("%s://%s", CloseTrackingFileSystem.SCHEME, dir.getAbsolutePath());

    Assertions.assertNotNull(trackingFinder.getLatestVersion(URI.create(dirUri), Pattern.compile(".*test\\.txt")));

    // With caching disabled, a fresh instance is created per Path#getFileSystem call (one in
    // getLatestVersion and one in mostRecentInDir) and each must be closed to avoid leaking
    // HDFS client resources.
    Assertions.assertEquals(2, CloseTrackingFileSystem.CONSTRUCTED.get());
    Assertions.assertEquals(2, CloseTrackingFileSystem.CLOSED.get());

    FileUtils.deleteDirectory(testRoot);
  }

  /**
   * A local {@link FileSystem} exposed under a dedicated scheme that counts constructed and closed
   * instances, so tests can assert ownership behavior of shared vs. uncached FileSystem instances.
   * Unlike {@link RawLocalFileSystem}, it fails like a real closed HDFS client once closed, so
   * tests also catch use of an instance after its handle has closed it.
   */
  public static class CloseTrackingFileSystem extends RawLocalFileSystem
  {
    private static final String SCHEME = "closetracking-finder";

    private static final AtomicInteger CONSTRUCTED = new AtomicInteger();
    private static final AtomicInteger CLOSED = new AtomicInteger();

    private volatile boolean closed;

    static void resetCounters()
    {
      CONSTRUCTED.set(0);
      CLOSED.set(0);
    }

    public CloseTrackingFileSystem()
    {
      CONSTRUCTED.incrementAndGet();
    }

    @Override
    public URI getUri()
    {
      return URI.create(SCHEME + ":///");
    }

    @Override
    public void close() throws IOException
    {
      CLOSED.incrementAndGet();
      closed = true;
      super.close();
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException
    {
      checkOpen();
      return super.getFileStatus(f);
    }

    @Override
    public FileStatus[] listStatus(Path f) throws IOException
    {
      checkOpen();
      return super.listStatus(f);
    }

    @Override
    public boolean delete(Path p, boolean recursive) throws IOException
    {
      checkOpen();
      return super.delete(p, recursive);
    }

    private void checkOpen() throws IOException
    {
      if (closed) {
        throw new IOException("Filesystem closed");
      }
    }
  }
}
