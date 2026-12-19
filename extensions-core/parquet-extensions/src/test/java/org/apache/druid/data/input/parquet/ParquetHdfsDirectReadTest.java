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

package org.apache.druid.data.input.parquet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.data.input.BytesCountingInputEntity;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reads Parquet files from an in-process HDFS ({@link MiniDFSCluster}) both ways:
 * copied to local disk first, as before, and opened in place.
 * Checks the rows are identical, that reading in place writes nothing to the temporary directory,
 * and how many bytes each way reads from HDFS.
 */
public class ParquetHdfsDirectReadTest
{
  private static final int PAYLOAD_COLUMNS = 20;
  private static final int ROWS = 5_000;

  @TempDir
  static java.nio.file.Path temporaryFolder;

  private static final InputRowSchema SCHEMA = new InputRowSchema(
      new TimestampSpec("ts", "millis", null),
      DimensionsSpec.builder().setDimensions(ImmutableList.of(new StringDimensionSchema("a"))).build(),
      ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "a"))
  );

  private static MiniDFSCluster cluster;
  private static FileSystem fs;
  private static URI fileUri;
  private static long fileSize;

  @BeforeAll
  public static void setUpClass() throws IOException
  {
    final Configuration conf = new Configuration();
    conf.set(MiniDFSCluster.HDFS_MINIDFS_BASEDIR, temporaryFolder.resolve("minidfs").toString());
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
    fileUri = writeWideFile("/wide/part-0.parquet");
    fileSize = fs.getFileStatus(new Path(fileUri)).getLen();
  }

  @AfterAll
  public static void tearDownClass()
  {
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @Test
  public void testDirectReadMatchesCopyAndSkipsLocalCopy() throws Exception
  {
    final Result copied = read(new Configuration(), fileUri, false, true);
    final Result direct = read(new Configuration(), fileUri, true, true);

    Assertions.assertEquals(ROWS, direct.rows.size());
    Assertions.assertEquals(copied.rows, direct.rows);
    Assertions.assertTrue(copied.localFilesDuringRead > 0);
    Assertions.assertEquals(0, direct.localFilesDuringRead);
    // Copying transfers the whole file; reading in place with pruning transfers the footer and two column chunks.
    Assertions.assertTrue(copied.hdfsBytesRead >= fileSize);
    Assertions.assertTrue(direct.hdfsBytesRead > 0 && direct.hdfsBytesRead < fileSize / 5);
    // Both report the file size as processed bytes.
    Assertions.assertEquals(fileSize, copied.processedBytes);
    Assertions.assertEquals(fileSize, direct.processedBytes);
  }

  @Test
  public void testDirectReadOffKeepsLocalCopy() throws Exception
  {
    final Result result = read(new Configuration(), fileUri, true, false);

    Assertions.assertEquals(ROWS, result.rows.size());
    Assertions.assertTrue(result.localFilesDuringRead > 0);
    Assertions.assertTrue(result.hdfsBytesRead >= fileSize);
  }

  @Test
  public void testViewfsDirectReadMatchesCopy() throws Exception
  {
    final Configuration conf = new Configuration();
    conf.set("fs.viewfs.mounttable.test.link./mounted", fs.makeQualified(new Path("/wide")).toString());
    final Result direct = read(conf, URI.create("viewfs://test/mounted/part-0.parquet"), true, true);

    Assertions.assertEquals(read(new Configuration(), fileUri, false, true).rows, direct.rows);
    Assertions.assertEquals(0, direct.localFilesDuringRead);
    Assertions.assertEquals(fileSize, direct.processedBytes);
  }

  @ParameterizedTest
  @ValueSource(strings = {"hdfs", "viewfs"})
  public void testDirectReadClosesFileSystemThatIsNotCached(String scheme) throws Exception
  {
    final Configuration conf = new Configuration();
    conf.setBoolean(StringUtils.format("fs.%s.impl.disable.cache", scheme), true);
    conf.setClass("fs.hdfs.impl", CountingFileSystem.class, FileSystem.class);
    conf.set("fs.viewfs.mounttable.test.link./mounted", fs.makeQualified(new Path("/wide")).toString());
    final URI uri = "hdfs".equals(scheme) ? fileUri : URI.create("viewfs://test/mounted/part-0.parquet");
    CountingFileSystem.OPENED.set(0);
    CountingFileSystem.CLOSED.set(0);

    final Result direct = read(conf, uri, true, true);

    Assertions.assertEquals(ROWS, direct.rows.size());
    Assertions.assertEquals(0, direct.localFilesDuringRead);
    Assertions.assertEquals(1, CountingFileSystem.OPENED.get());
    Assertions.assertEquals(1, CountingFileSystem.CLOSED.get());
  }

  @Test
  public void testDirectReadKeepsCachedFileSystemOpen() throws Exception
  {
    final Configuration conf = new Configuration();
    final FileSystem shared = FileSystem.get(fileUri, conf);
    read(conf, fileUri, true, true);
    // Throws "Filesystem closed" if the read closed it.
    Assertions.assertTrue(shared.exists(new Path(fileUri)));
  }

  @Test
  public void testKerberosKeepsLocalCopy() throws Exception
  {
    final Configuration conf = new Configuration();
    conf.set("hadoop.security.authentication", "kerberos");
    final Result result = read(conf, fileUri, true, true);
    Assertions.assertEquals(ROWS, result.rows.size());
    Assertions.assertTrue(result.localFilesDuringRead > 0);
  }

  @Test
  public void testIsDirectReadable()
  {
    Assertions.assertTrue(ParquetReader.isDirectReadable(URI.create("hdfs://nn:8020/t/part-0.parquet")));
    Assertions.assertTrue(ParquetReader.isDirectReadable(URI.create("viewfs://cluster/t/part-0.parquet")));
    Assertions.assertTrue(ParquetReader.isDirectReadable(URI.create("hdfs://nn/t/part-0.c000.zstd.parquet")));
    // Compressed files keep the copy, which decompresses them.
    Assertions.assertFalse(ParquetReader.isDirectReadable(URI.create("hdfs://nn/t/part-0.parquet.gz")));
    Assertions.assertFalse(ParquetReader.isDirectReadable(URI.create("s3://bucket/part-0.parquet")));
    Assertions.assertFalse(ParquetReader.isDirectReadable(null));
  }

  /**
   * Writes a file whose two ingested columns are small and whose 20 payload columns hold incompressible text,
   * like a wide Hive table of which ingestion uses a few columns.
   */
  private static URI writeWideFile(String name) throws IOException
  {
    final StringBuilder schemaText = new StringBuilder("message wide { required int64 ts; optional binary a (UTF8);");
    for (int c = 0; c < PAYLOAD_COLUMNS; c++) {
      schemaText.append(" optional binary payload").append(c).append(" (UTF8);");
    }

    final MessageType schema = MessageTypeParser.parseMessageType(schemaText.append(" }").toString());
    final Path path = fs.makeQualified(new Path(name));
    final SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    final Random random = new Random(42);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
                                                           .withConf(fs.getConf())
                                                           .withType(schema)
                                                           .build()) {
      for (int i = 0; i < ROWS; i++) {
        final Group group = groups.newGroup().append("ts", 1_700_000_000_000L + i * 1000L).append("a", "a" + (i % 7));
        for (int c = 0; c < PAYLOAD_COLUMNS; c++) {
          final char[] payload = new char[200];
          for (int k = 0; k < payload.length; k++) {
            payload[k] = (char) ('!' + random.nextInt(90));
          }

          group.append("payload" + c, new String(payload));
        }

        writer.write(group);
      }
    }

    return path.toUri();
  }

  private static Result read(Configuration conf, URI uri, boolean exposeUri, boolean directRead) throws Exception
  {
    final File tmp = FileUtils.createTempDirInLocation(temporaryFolder, "read");
    final SimpleRowIngestionMeters meters = new SimpleRowIngestionMeters();
    final ParquetReader reader = new ParquetReader(
        conf,
        SCHEMA,
        new BytesCountingInputEntity(new HdfsTestEntity(uri, exposeUri), meters),
        tmp,
        JSONPathSpec.DEFAULT,
        false,
        true,
        directRead
    );
    final Result result = new Result();
    final long bytesBefore = totalHdfsBytesRead();
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      while (iterator.hasNext()) {
        final InputRow row = iterator.next();
        if (result.rows.isEmpty()) {
          final String[] files = tmp.list();
          result.localFilesDuringRead = files == null ? 0 : files.length;
        }

        result.rows.add(row.getTimestampFromEpoch() + "|" + row.getDimension("a"));
      }
    }

    result.hdfsBytesRead = totalHdfsBytesRead() - bytesBefore;
    result.processedBytes = meters.getProcessedBytes();
    return result;
  }

  private static long totalHdfsBytesRead()
  {
    return FileSystem.getGlobalStorageStatistics().get(fs.getScheme()).getLong("bytesRead");
  }

  /**
   * Counts the instances that are opened and closed.
   */
  public static class CountingFileSystem extends DistributedFileSystem
  {
    static final AtomicInteger OPENED = new AtomicInteger();
    static final AtomicInteger CLOSED = new AtomicInteger();

    @Override
    public void initialize(URI uri, Configuration conf) throws IOException
    {
      super.initialize(uri, conf);
      OPENED.incrementAndGet();
    }

    @Override
    public void close() throws IOException
    {
      super.close();
      CLOSED.incrementAndGet();
    }
  }

  private static class Result
  {
    final List<String> rows = new ArrayList<>();
    int localFilesDuringRead;
    long hdfsBytesRead;
    long processedBytes;
  }

  /**
   * Stands in for HdfsInputEntity (druid-hdfs-storage): a fully qualified hdfs:// URI,
   * and a stream that the default {@link InputEntity#fetch} copies to local disk.
   * Without its URI the reader cannot open the file in place, so it copies the stream.
   */
  private static class HdfsTestEntity implements InputEntity
  {
    private final URI uri;
    private final boolean exposeUri;

    HdfsTestEntity(URI uri, boolean exposeUri)
    {
      this.uri = uri;
      this.exposeUri = exposeUri;
    }

    @Nullable
    @Override
    public URI getUri()
    {
      return exposeUri ? uri : null;
    }

    @Override
    public InputStream openRaw() throws IOException
    {
      return fs.open(new Path(uri));
    }
  }
}
