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

package org.apache.druid.indexing.common.tasklogs;

import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.google.common.io.Files;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.storage.hdfs.HdfsDataSegmentKillerTest;
import org.apache.druid.storage.hdfs.HdfsFileSystemHandle;
import org.apache.druid.storage.hdfs.tasklog.HdfsTaskLogs;
import org.apache.druid.storage.hdfs.tasklog.HdfsTaskLogsConfig;
import org.apache.druid.tasklogs.TaskLogs;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

public class HdfsTaskLogsTest
{
  @RegisterExtension
  public final TemporaryFolderExtension tempFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void testStream() throws Exception
  {
    final File tmpDir = tempFolder.newFolder();
    final File logDir = new File(tmpDir, "logs");
    final File logFile = new File(tmpDir, "log");
    Files.asCharSink(logFile, StandardCharsets.UTF_8).write("blah");
    final TaskLogs taskLogs = new HdfsTaskLogs(new HdfsTaskLogsConfig(logDir.toString()), new Configuration());
    taskLogs.pushTaskLog("foo", logFile);

    final Map<Long, String> expected = ImmutableMap.of(0L, "blah", 1L, "lah", -2L, "ah", -5L, "blah");
    for (Map.Entry<Long, String> entry : expected.entrySet()) {
      final String string = readLog(taskLogs, "foo", entry.getKey());
      Assertions.assertEquals(string, entry.getValue(), StringUtils.format("Read with offset %,d", entry.getKey()));
    }
  }

  @Test
  public void testOverwrite() throws Exception
  {
    final File tmpDir = tempFolder.newFolder();
    final File logDir = new File(tmpDir, "logs");
    final File logFile = new File(tmpDir, "log");
    final TaskLogs taskLogs = new HdfsTaskLogs(new HdfsTaskLogsConfig(logDir.toString()), new Configuration());

    Files.asCharSink(logFile, StandardCharsets.UTF_8).write("blah");
    taskLogs.pushTaskLog("foo", logFile);
    Assertions.assertEquals("blah", readLog(taskLogs, "foo", 0));

    Files.asCharSink(logFile, StandardCharsets.UTF_8).write("blah blah");
    taskLogs.pushTaskLog("foo", logFile);
    Assertions.assertEquals("blah blah", readLog(taskLogs, "foo", 0));
  }

  @Test
  public void test_taskStatus() throws Exception
  {
    final File tmpDir = tempFolder.newFolder();
    final File logDir = new File(tmpDir, "logs");
    final File statusFile = new File(tmpDir, "status.json");
    final TaskLogs taskLogs = new HdfsTaskLogs(new HdfsTaskLogsConfig(logDir.toString()), new Configuration());


    Files.asCharSink(statusFile, StandardCharsets.UTF_8).write("{}");
    taskLogs.pushTaskStatus("id", statusFile);
    Assertions.assertEquals(
        "{}",
        StringUtils.fromUtf8(ByteStreams.toByteArray(taskLogs.streamTaskStatus("id").get()))
    );
  }

  @Test
  public void test_taskPayload() throws Exception
  {
    final File tmpDir = tempFolder.newFolder();
    final File logDir = new File(tmpDir, "logs");
    final File payload = new File(tmpDir, "payload.json");
    final TaskLogs taskLogs = new HdfsTaskLogs(new HdfsTaskLogsConfig(logDir.toString()), new Configuration());

    Files.asCharSink(payload, StandardCharsets.UTF_8).write("{}");
    taskLogs.pushTaskPayload("id", payload);
    Assertions.assertEquals("{}", StringUtils.fromUtf8(ByteStreams.toByteArray(taskLogs.streamTaskPayload("id").get())));
  }

  @Test
  public void testKill() throws Exception
  {
    final File tmpDir = tempFolder.newFolder();
    final File logDir = new File(tmpDir, "logs");
    final File logFile = new File(tmpDir, "log");

    final Path logDirPath = new Path(logDir.toString());
    final HdfsFileSystemHandle handle = HdfsFileSystemHandle.open(
        logDirPath,
        new Configuration()
    );
    final FileSystem fs = handle.get();

    final TaskLogs taskLogs = new HdfsTaskLogs(new HdfsTaskLogsConfig(logDir.toString()), new Configuration());

    Files.asCharSink(logFile, StandardCharsets.UTF_8).write("log1content");
    taskLogs.pushTaskLog("log1", logFile);
    Assertions.assertEquals("log1content", readLog(taskLogs, "log1", 0));

    //File modification timestamp is only maintained to seconds resolution, so artificial delay
    //is necessary to separate 2 file creations by a timestamp that would result in only one
    //of them getting deleted
    Thread.sleep(1500);
    long time = (System.currentTimeMillis() / 1000) * 1000;
    Assertions.assertTrue(fs.getFileStatus(new Path(logDirPath, "log1")).getModificationTime() < time);

    Files.asCharSink(logFile, StandardCharsets.UTF_8).write("log2content");
    taskLogs.pushTaskLog("log2", logFile);
    Assertions.assertEquals("log2content", readLog(taskLogs, "log2", 0));
    Assertions.assertTrue(fs.getFileStatus(new Path(logDirPath, "log2")).getModificationTime() >= time);

    taskLogs.killOlderThan(time);

    Assertions.assertFalse(taskLogs.streamTaskLog("log1", 0).isPresent());
    Assertions.assertEquals("log2content", readLog(taskLogs, "log2", 0));

  }

  /**
   * The tracker is exposed under its own scheme (and thus a distinct {@link FileSystem} cache key)
   * so tests in other classes cannot pollute the CACHE state observed here.
   */
  public static class CloseTrackingTaskLogsFileSystem extends HdfsDataSegmentKillerTest.CloseTrackingFileSystem
  {
    public static final String SCHEME = "closetracking-tasklogs";

    @Override
    public java.net.URI getUri()
    {
      return java.net.URI.create(SCHEME + ":///");
    }
  }

  @Test
  public void test_streamTaskLog_keepsCachedFileSystemOpen() throws Exception
  {
    assertStreamTaskLogOwnership(false);
  }

  @Test
  public void test_streamTaskLog_closesUncachedFileSystemWithStream() throws Exception
  {
    assertStreamTaskLogOwnership(true);
  }

  /**
   * Verifies the {@link HdfsFileSystemHandle#bind(InputStream)} ownership semantics of
   * {@link HdfsTaskLogs#streamTaskLog(String, long)}, including the missing-file branch: the
   * shared cached FileSystem stays open, while a fresh uncached FileSystem is closed together with
   * the stream, or immediately when the file is absent.
   */
  private void assertStreamTaskLogOwnership(final boolean cachingDisabled) throws Exception
  {
    HdfsDataSegmentKillerTest.CloseTrackingFileSystem.resetCounters();
    final File tmpDir = tempFolder.newFolder();
    final File logFile = new File(tmpDir, "log");
    Files.asCharSink(logFile, StandardCharsets.UTF_8).write("blah");

    final Configuration trackingConf = new Configuration();
    trackingConf.set(
        StringUtils.format("fs.%s.impl", CloseTrackingTaskLogsFileSystem.SCHEME),
        CloseTrackingTaskLogsFileSystem.class.getName()
    );
    if (cachingDisabled) {
      trackingConf.set(
          StringUtils.format("fs.%s.impl.disable.cache", CloseTrackingTaskLogsFileSystem.SCHEME),
          "true"
      );
    }

    final TaskLogs taskLogs = new HdfsTaskLogs(
        new HdfsTaskLogsConfig(
            StringUtils.format(
                "%s://%s",
                CloseTrackingTaskLogsFileSystem.SCHEME,
                tmpDir.getAbsolutePath()
            )
        ),
        trackingConf
    );

    taskLogs.pushTaskLog("taskId", logFile);

    // Present file: the bound stream keeps the FileSystem open until the stream itself is closed.
    HdfsDataSegmentKillerTest.CloseTrackingFileSystem.resetCounters();
    try (final InputStream in = taskLogs.streamTaskLog("taskId", 0).get()) {
      Assertions.assertEquals(
          0,
          HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get(),
          "FileSystem must not be closed while its stream is open"
      );
      Assertions.assertEquals("blah", StringUtils.fromUtf8(ByteStreams.toByteArray(in)));
    }
    Assertions.assertEquals(
        cachingDisabled ? 1 : 0,
        HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get(),
        "after stream close, an owned (uncached) FileSystem must be closed, a cached one kept open"
    );

    // Missing file: the handle is closed immediately and no stream is returned.
    HdfsDataSegmentKillerTest.CloseTrackingFileSystem.resetCounters();
    Assertions.assertFalse(taskLogs.streamTaskLog("missingTaskId", 0).isPresent());
    Assertions.assertEquals(
        cachingDisabled ? 1 : 0,
        HdfsDataSegmentKillerTest.CloseTrackingFileSystem.CLOSED.get(),
        "for a missing file, an owned (uncached) FileSystem must be closed, a cached one kept open"
    );
  }

  private String readLog(TaskLogs taskLogs, String logFile, long offset) throws IOException
  {
    return StringUtils.fromUtf8(ByteStreams.toByteArray(taskLogs.streamTaskLog(logFile, offset).get()));
  }

}
