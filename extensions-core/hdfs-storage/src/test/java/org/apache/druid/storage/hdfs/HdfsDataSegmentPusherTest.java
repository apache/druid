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

package org.apache.druid.storage.hdfs;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Files;
import org.apache.druid.jackson.GranularityModule;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.loading.DeepStorageSegmentConfig;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.DataSegment.PruneSpecsHolder;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.utils.CompressionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 */
public class HdfsDataSegmentPusherTest
{
  static final ObjectMapper OBJECT_MAPPER;

  static {
    OBJECT_MAPPER = JsonMapper.builder()
                             .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                             .disable(
                                 MapperFeature.AUTO_DETECT_GETTERS,
                                 MapperFeature.AUTO_DETECT_FIELDS,
                                 MapperFeature.AUTO_DETECT_IS_GETTERS,
                                 MapperFeature.AUTO_DETECT_SETTERS
                             )
                             .disable(SerializationFeature.INDENT_OUTPUT, SerializationFeature.FAIL_ON_EMPTY_BEANS)
                             .addModule(
                                 new TestModule().registerSubtypes(new NamedType(NumberedShardSpec.class, "NumberedShardSpec"))
                             )
                             .addModule(new GranularityModule())
                             .build();
    final InjectableValues.Std injectableValues = new InjectableValues.Std();
    injectableValues.addValue(ObjectMapper.class, OBJECT_MAPPER);
    injectableValues.addValue(PruneSpecsHolder.class, PruneSpecsHolder.DEFAULT);
    OBJECT_MAPPER.setInjectableValues(injectableValues);
  }

  @RegisterExtension
  public final TemporaryFolderExtension tempFolder = TemporaryFolderExtension.testCaseScoped();

  private HdfsDataSegmentPusher hdfsDataSegmentPusher;

  @BeforeEach
  public void setUp()
  {
    HdfsDataSegmentPusherConfig hdfsDataSegmentPusherConf = new HdfsDataSegmentPusherConfig();
    hdfsDataSegmentPusherConf.setStorageDirectory("path/to/");
    hdfsDataSegmentPusher = new HdfsDataSegmentPusher(hdfsDataSegmentPusherConf, new Configuration(true));
  }

  @Test
  public void testPushWithScheme() throws Exception
  {
    testUsingScheme("file");
  }

  @Test
  public void testPushWithBadScheme()
  {
    Throwable exception = assertThrows(RuntimeException.class, () -> {
      testUsingScheme("xyzzy");

      // Not reached
      Assertions.assertTrue(false);
    });
    assertTrue(exception.getMessage().contains("No FileSystem for scheme"));
  }

  @Test
  public void testPushWithoutScheme() throws Exception
  {
    testUsingScheme(null);
  }

  @Test
  public void testPushWithMultipleSegments() throws Exception
  {
    testUsingSchemeForMultipleSegments("file", 3, CompressionUtils.Format.ZIP);
    testUsingSchemeForMultipleSegments("file", 3, CompressionUtils.Format.LZ4);
  }

  @Test
  public void testUsingUniqueFilePath() throws Exception
  {
    Configuration conf = new Configuration(true);

    // Create a mock segment on disk
    File segmentDir = tempFolder.newFolder();
    File tmp = new File(segmentDir, "version.bin");

    final byte[] data = new byte[]{0x0, 0x0, 0x0, 0x1};
    Files.write(data, tmp);
    final long size = data.length;

    HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();

    config.setStorageDirectory(StringUtils.format("file://%s", storageDirectory.getAbsolutePath()));
    HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(config, conf);

    DataSegment segmentToPush = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                           .loadSpec(new HashMap<>())
                                           .dimensions(new ArrayList<>())
                                           .metrics(new ArrayList<>())
                                           .shardSpec(NoneShardSpec.instance())
                                           .binaryVersion(0)
                                           .size(size)
                                           .build();

    DataSegment segment = pusher.push(segmentDir, segmentToPush, true);

    Pattern pattern =
        Pattern.compile(".*/foo/20150101T000000\\.000Z_20160101T000000\\.000Z/0/0_[A-Za-z0-9-]{36}_index\\.zip");
    Assertions.assertTrue(
        pattern.matcher(segment.getLoadSpec().get("path").toString()).matches(),
        segment.getLoadSpec().get("path").toString()
    );
  }

  @Test
  public void testPushToPath() throws Exception
  {
    Configuration conf = new Configuration(true);

    // Create a mock segment on disk
    File segmentDir = tempFolder.newFolder();
    File tmp = new File(segmentDir, "version.bin");

    final byte[] data = new byte[]{0x0, 0x0, 0x0, 0x1};
    Files.write(data, tmp);
    final long size = data.length;

    HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();

    config.setStorageDirectory(StringUtils.format("file://%s", storageDirectory.getAbsolutePath()));
    HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(config, conf);

    DataSegment segmentToPush = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                           .loadSpec(new HashMap<>())
                                           .dimensions(new ArrayList<>())
                                           .metrics(new ArrayList<>())
                                           .shardSpec(NoneShardSpec.instance())
                                           .binaryVersion(0)
                                           .size(size)
                                           .build();

    final String storageDirSuffix = "shuffle-data/index_parallel_session_analysis_test_bkdhhedd_2023-09-08T03:18:21.121Z/2023-08-29T16:00:00.000Z/2023-08-29T17:00:00.000Z";
    DataSegment segment = pusher.pushToPath(segmentDir, segmentToPush, storageDirSuffix);
    
    Assertions.assertTrue(
        segment.getLoadSpec().get("path").toString().endsWith(storageDirSuffix.replace(':', '_') + "/0_index.zip"),
        segment.getLoadSpec().get("path").toString()
    );
  }

  private void testUsingSchemeForMultipleSegments(final String scheme, final int numberOfSegments, CompressionUtils.Format format) throws Exception
  {
    Configuration conf = new Configuration(true);
    DataSegment[] segments = new DataSegment[numberOfSegments];

    // Create a mock segment on disk
    File segmentDir = tempFolder.newFolder();
    File tmp = new File(segmentDir, "version.bin");

    final byte[] data = new byte[]{0x0, 0x0, 0x0, 0x1};
    Files.write(data, tmp);
    final long size = data.length;

    HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();

    config.setStorageDirectory(
        scheme != null
        ? StringUtils.format("%s://%s", scheme, storageDirectory.getAbsolutePath())
        : storageDirectory.getAbsolutePath()
    );

    HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(
        config,
        conf,
        null,
        new DeepStorageSegmentConfig(null, format)
    );

    for (int i = 0; i < numberOfSegments; i++) {
      segments[i] = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", i))
                               .loadSpec(new HashMap<>())
                               .dimensions(new ArrayList<>())
                               .metrics(new ArrayList<>())
                               .shardSpec(new NumberedShardSpec(i, i))
                               .binaryVersion(0)
                               .size(size)
                               .build();
    }

    for (int i = 0; i < numberOfSegments; i++) {
      final DataSegment pushedSegment = pusher.push(segmentDir, segments[i], false);

      final String indexUri;
      try (FileSystem fileSystem = FileSystem.newInstance(conf)) {
        indexUri = StringUtils.format(
            "%s/%s/%d_index.%s",
            fileSystem.makeQualified(new Path(config.getStorageDirectory())).toUri().toString(),
            pusher.getStorageDir(segments[i], false),
            segments[i].getShardSpec().getPartitionNum(),
            format.getExtension()
        );
      }

      Assertions.assertEquals(segments[i].getSize(), pushedSegment.getSize());
      Assertions.assertEquals(segments[i], pushedSegment);
      Assertions.assertEquals(ImmutableMap.of(
          "type",
          "hdfs",
          "path",
          indexUri
      ), pushedSegment.getLoadSpec());
      // rename directory after push
      String segmentPath = pusher.getStorageDir(pushedSegment, false);

      File indexFile = new File(StringUtils.format(
          "%s/%s/%d_index.%s",
          storageDirectory,
          segmentPath,
          pushedSegment.getShardSpec().getPartitionNum(),
          format.getExtension()
      ));
      Assertions.assertTrue(indexFile.exists());

      Assertions.assertEquals(segments[i].getSize(), pushedSegment.getSize());
      Assertions.assertEquals(segments[i], pushedSegment);

      indexFile = new File(StringUtils.format(
          "%s/%s/%d_index.%s",
          storageDirectory,
          segmentPath,
          pushedSegment.getShardSpec().getPartitionNum(),
          format.getExtension()
      ));
      Assertions.assertTrue(indexFile.exists());


      // push twice will fail and temp dir cleaned
      final File outDir = new File(storageDirectory, segmentPath);
      Assertions.assertTrue(outDir.setReadOnly(), "test setup must be able to make the output directory read-only");
      try {
        pusher.push(segmentDir, segments[i], false);
      }
      catch (IOException e) {
        Assertions.fail("should not throw exception");
      }
      finally {
        Assertions.assertTrue(outDir.setWritable(true), "test teardown must restore write permission");
      }
    }
  }

  private void testUsingScheme(final String scheme) throws Exception
  {
    Configuration conf = new Configuration(true);

    // Create a mock segment on disk
    File segmentDir = tempFolder.newFolder();
    File tmp = new File(segmentDir, "version.bin");

    final byte[] data = new byte[]{0x0, 0x0, 0x0, 0x1};
    Files.write(data, tmp);
    final long size = data.length;

    HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();

    config.setStorageDirectory(
        scheme != null
        ? StringUtils.format("%s://%s", scheme, storageDirectory.getAbsolutePath())
        : storageDirectory.getAbsolutePath()
    );
    HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(config, conf);

    DataSegment segmentToPush = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                           .loadSpec(new HashMap<>())
                                           .dimensions(new ArrayList<>())
                                           .metrics(new ArrayList<>())
                                           .shardSpec(NoneShardSpec.instance())
                                           .binaryVersion(0)
                                           .size(size)
                                           .build();

    DataSegment segment = pusher.push(segmentDir, segmentToPush, false);


    final String indexUri;
    try (FileSystem fileSystem = FileSystem.newInstance(conf)) {
      indexUri = StringUtils.format(
          "%s/%s/%d_index.zip",
          fileSystem.makeQualified(new Path(config.getStorageDirectory())).toUri().toString(),
          pusher.getStorageDir(segmentToPush, false),
          segmentToPush.getShardSpec().getPartitionNum()
      );
    }

    Assertions.assertEquals(segmentToPush.getSize(), segment.getSize());
    Assertions.assertEquals(segmentToPush, segment);
    Assertions.assertEquals(ImmutableMap.of(
        "type",
        "hdfs",
        "path",
        indexUri
    ), segment.getLoadSpec());
    // rename directory after push
    final String segmentPath = pusher.getStorageDir(segment, false);

    File indexFile = new File(StringUtils.format(
        "%s/%s/%d_index.zip",
        storageDirectory,
        segmentPath,
        segment.getShardSpec().getPartitionNum()
    ));
    Assertions.assertTrue(indexFile.exists());

    // push twice will fail and temp dir cleaned
    final File outDir = new File(storageDirectory, segmentPath);
    Assertions.assertTrue(outDir.setReadOnly(), "test setup must be able to make the output directory read-only");
    try {
      pusher.push(segmentDir, segmentToPush, false);
    }
    catch (IOException e) {
      Assertions.fail("should not throw exception");
    }
    finally {
      Assertions.assertTrue(outDir.setWritable(true), "test teardown must restore write permission");
    }
  }

  public static class TestModule extends SimpleModule
  {
    TestModule()
    {
      addSerializer(Interval.class, ToStringSerializer.instance);
      addSerializer(NumberedShardSpec.class, ToStringSerializer.instance);
      addDeserializer(
          Interval.class,
          new StdDeserializer<>(Interval.class)
          {
            @Override
            public Interval deserialize(JsonParser jsonParser, DeserializationContext deserializationContext)
                throws IOException
            {
              return Intervals.of(jsonParser.getText());
            }
          }
      );
    }
  }

  @Test
  public void shouldNotHaveColonsInHdfsStorageDir()
  {

    Interval interval = Intervals.of("2011-10-01/2011-10-02");
    ImmutableMap<String, Object> loadSpec = ImmutableMap.of("something", "or_other");

    DataSegment segment = DataSegment.builder(SegmentId.of("something", interval, "brand:new:version", 0))
                                     .loadSpec(loadSpec)
                                     .dimensions(Arrays.asList("dim1", "dim2"))
                                     .metrics(Arrays.asList("met1", "met2"))
                                     .shardSpec(NoneShardSpec.instance())
                                     .binaryVersion(null)
                                     .size(1)
                                     .build();

    String storageDir = hdfsDataSegmentPusher.getStorageDir(segment, false);
    Assertions.assertEquals("something/20111001T000000.000Z_20111002T000000.000Z/brand_new_version", storageDir);

  }

  @Test
  public void testPushNoneDirectorySegment() throws Exception
  {
    final Configuration conf = new Configuration(true);

    final File segmentDir = tempFolder.newFolder();
    final File tmp1 = new File(segmentDir, "version.bin");
    final File tmp2 = new File(segmentDir, "index.smoosh");
    final byte[] data1 = new byte[]{0x0, 0x0, 0x0, 0x1};
    final byte[] data2 = new byte[]{0x1, 0x2, 0x3, 0x4, 0x5};
    Files.write(data1, tmp1);
    Files.write(data2, tmp2);
    final long expectedSize = data1.length + data2.length;

    final HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();
    config.setStorageDirectory(storageDirectory.getAbsolutePath());

    final HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(
        config,
        conf,
        null,
        new DeepStorageSegmentConfig(null, CompressionUtils.Format.NONE)
    );

    final DataSegment segmentToPush = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                                 .loadSpec(new HashMap<>())
                                                 .dimensions(new ArrayList<>())
                                                 .metrics(new ArrayList<>())
                                                 .shardSpec(NoneShardSpec.instance())
                                                 .binaryVersion(0)
                                                 .size(expectedSize)
                                                 .build();

    final DataSegment pushedSegment = pusher.push(segmentDir, segmentToPush, false);

    Assertions.assertEquals(expectedSize, pushedSegment.getSize());
    Assertions.assertEquals(segmentToPush, pushedSegment);

    final String pathUri = pushedSegment.getLoadSpec().get("path").toString();
    Assertions.assertTrue(pathUri.endsWith("/0_index"), pathUri);

    final File segmentOutDir = new File(
        StringUtils.format(
            "%s/%s/%d_index",
            storageDirectory,
            pusher.getStorageDir(pushedSegment, false),
            pushedSegment.getShardSpec().getPartitionNum()
        )
    );
    Assertions.assertTrue(segmentOutDir.exists());
    Assertions.assertTrue(segmentOutDir.isDirectory());
    Assertions.assertTrue(new File(segmentOutDir, "version.bin").exists());
    Assertions.assertTrue(new File(segmentOutDir, "index.smoosh").exists());

    // Pull directory segment and verify contents
    final HdfsDataSegmentPuller puller = new HdfsDataSegmentPuller(conf);
    final File pullTargetDir = tempFolder.newFolder();
    puller.getSegmentFiles(new Path(pathUri), pullTargetDir);
    Assertions.assertTrue(new File(pullTargetDir, "version.bin").exists());
    Assertions.assertTrue(new File(pullTargetDir, "index.smoosh").exists());
    Assertions.assertArrayEquals(data1, Files.toByteArray(new File(pullTargetDir, "version.bin")));
    Assertions.assertArrayEquals(data2, Files.toByteArray(new File(pullTargetDir, "index.smoosh")));
  }

  @ParameterizedTest
  @EnumSource(value = CompressionUtils.Format.class, names = {"NONE", "ZIP", "LZ4"})
  public void testOnlyUniquePathsSkipRename(final CompressionUtils.Format format) throws Exception
  {
    final Configuration conf = new Configuration(true);
    conf.setClass("fs.file.impl", TestLocalFileSystem.class, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);

    final File segmentDir = tempFolder.newFolder();
    final File tmp = new File(segmentDir, "version.bin");
    final byte[] data = new byte[]{0x0, 0x0, 0x0, 0x1};
    Files.write(data, tmp);

    final HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();
    config.setStorageDirectory(storageDirectory.getAbsolutePath());

    final HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(
        config,
        conf,
        null,
        new DeepStorageSegmentConfig(null, format)
    );

    final DataSegment segmentToPush = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                                 .loadSpec(new HashMap<>())
                                                 .dimensions(new ArrayList<>())
                                                 .metrics(new ArrayList<>())
                                                 .shardSpec(NoneShardSpec.instance())
                                                 .binaryVersion(0)
                                                 .size(data.length)
                                                 .build();

    final DataSegment pushedSegment = pusher.push(segmentDir, segmentToPush, true);

    final String path = pushedSegment.getLoadSpec().get("path").toString();
    final Pattern pattern = Pattern.compile(
        ".*/foo/20150101T000000\\.000Z_20160101T000000\\.000Z/0/0_[A-Za-z0-9-]{36}_index"
        + Pattern.quote(format.getSuffix())
    );
    Assertions.assertTrue(pattern.matcher(path).matches(), path);
    Assertions.assertEquals(0, conf.getInt("test.renames", 0));

    final File pullTargetDir = tempFolder.newFolder();
    new HdfsDataSegmentPuller(conf).getSegmentFiles(new Path(path), pullTargetDir);
    Assertions.assertArrayEquals(data, Files.toByteArray(new File(pullTargetDir, "version.bin")));

    pusher.push(segmentDir, segmentToPush, false);
    Assertions.assertEquals(1, conf.getInt("test.renames", 0));
    pusher.pushToPath(segmentDir, segmentToPush, "shuffle-data/segment");
    Assertions.assertEquals(2, conf.getInt("test.renames", 0));

    if (format == CompressionUtils.Format.NONE) {
      final File nested = new File(segmentDir, "nested");
      Assertions.assertTrue(nested.mkdir());
      Files.write(data, new File(nested, "payload"));
      for (final String failure : new String[]{"_index", "nested", "afterCopy"}) {
        conf.set("test.failure", failure);
        final DataSegment retried = pusher.push(segmentDir, segmentToPush, true);
        final File destination = new File(URI.create(retried.getLoadSpec().get("path").toString()));
        Assertions.assertNull(conf.get("test.failure"));
        Assertions.assertFalse(new File(URI.create(conf.get("test.failedPath"))).exists());
        Assertions.assertTrue(new File(URI.create(path)).isDirectory());
        Assertions.assertArrayEquals(data, Files.toByteArray(new File(destination, "version.bin")));
        Assertions.assertArrayEquals(data, Files.toByteArray(new File(destination, "nested/payload")));
        Assertions.assertEquals(2, conf.getInt("test.renames", 0));
      }
    }
  }

  public static class TestLocalFileSystem extends LocalFileSystem
  {
    @Override
    public void copyFromLocalFile(final boolean deleteSource, final boolean overwrite, final Path src, final Path dst)
        throws IOException
    {
      if (getConf().get("test.failure") != null) {
        getConf().set("test.failedPath", dst.toString());
      }
      // Follow FileSystem's copy path so mkdirs is invoked on this test filesystem.
      FileUtil.copy(getRaw(), src, this, dst, deleteSource, overwrite, getConf());
      if ("afterCopy".equals(getConf().get("test.failure"))) {
        getConf().unset("test.failure");
        throw new IOException("Simulated copy failure");
      }
    }

    @Override
    public boolean mkdirs(final Path dst) throws IOException
    {
      final String failure = getConf().get("test.failure");
      if (failure != null && dst.getName().endsWith(failure)) {
        getConf().unset("test.failure");
        return false;
      }
      return super.mkdirs(dst);
    }

    @Override
    public void rename(final Path src, final Path dst, final Options.Rename... options) throws IOException
    {
      getConf().setInt("test.renames", getConf().getInt("test.renames", 0) + 1);
      super.rename(src, dst, options);
    }
  }

  /**
   * V10 segments do not accept external compression, so they are pushed as a directory whatever format is configured,
   * through both {@link HdfsDataSegmentPusher#push} and {@link HdfsDataSegmentPusher#pushToPath}.
   */
  @ParameterizedTest(name = "format={0}")
  @EnumSource(value = CompressionUtils.Format.class, names = {"ZIP", "LZ4"})
  public void testPushV10IsUncompressedWhateverFormat(CompressionUtils.Format format) throws Exception
  {
    final Configuration conf = new Configuration(true);

    // A stand-in for a V10 segment: a lone druid.segment whose leading byte is the version getVersionFromDir reads.
    final File segmentDir = tempFolder.newFolder();
    final byte[] data = new byte[]{IndexIO.V10_VERSION, 0x1, 0x2, 0x3};
    Files.write(data, new File(segmentDir, IndexIO.V10_FILE_NAME));

    final HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    config.setStorageDirectory(tempFolder.newFolder().getAbsolutePath());

    final HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(
        config,
        conf,
        null,
        new DeepStorageSegmentConfig(null, format)
    );

    final DataSegment segmentToPush = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                                 .loadSpec(new HashMap<>())
                                                 .dimensions(new ArrayList<>())
                                                 .metrics(new ArrayList<>())
                                                 .shardSpec(NoneShardSpec.instance())
                                                 .binaryVersion(0)
                                                 .size(data.length)
                                                 .build();

    final DataSegment pushed = pusher.push(segmentDir, segmentToPush, false);
    final DataSegment pushedToPath = pusher.pushToPath(segmentDir, segmentToPush, "shuffle-data/some-directory");

    for (final DataSegment segment : Arrays.asList(pushed, pushedToPath)) {
      Assertions.assertEquals(IndexIO.V10_VERSION, (int) segment.getBinaryVersion());
      Assertions.assertEquals(data.length, segment.getSize());

      final String pathUri = segment.getLoadSpec().get("path").toString();
      Assertions.assertTrue(pathUri.endsWith("/0_index"), pathUri);
      Assertions.assertTrue(new File(URI.create(pathUri).getPath()).isDirectory(), pathUri);

      final File pullTargetDir = tempFolder.newFolder();
      new HdfsDataSegmentPuller(conf).getSegmentFiles(new Path(pathUri), pullTargetDir);
      Assertions.assertArrayEquals(data, Files.toByteArray(new File(pullTargetDir, IndexIO.V10_FILE_NAME)));
    }
  }

  @Test
  public void testPushUnsupportedFormatThrows()
  {
    final HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    config.setStorageDirectory("/tmp");
    final Configuration conf = new Configuration(true);

    Assertions.assertThrows(
        IAE.class,
        () -> new HdfsDataSegmentPusher(
            config,
            conf,
            null,
            new DeepStorageSegmentConfig(null, CompressionUtils.Format.SNAPPY)
        )
    );
  }

  @Test
  public void testPushToPathWithNoneAndDirectorySuffixEndingInIndex() throws Exception
  {
    final Configuration conf = new Configuration(true);
    final File segmentDir = tempFolder.newFolder();
    Files.write(new byte[]{0x0, 0x0, 0x0, 0x9}, new File(segmentDir, "version.bin"));

    final HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();
    config.setStorageDirectory(storageDirectory.getAbsolutePath());

    final HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(
      config,
      conf,
      null,
      new DeepStorageSegmentConfig(null, CompressionUtils.Format.NONE)
    );

    final DataSegment segment = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
      .loadSpec(new HashMap<>())
      .dimensions(new ArrayList<>())
      .metrics(new ArrayList<>())
      .shardSpec(new NumberedShardSpec(0, 0))
      .binaryVersion(0)
      .size(3)
      .build();

    final String suffix = "some-directory/index";
    final DataSegment pushed = pusher.pushToPath(segmentDir, segment, suffix);

    final String path = Objects.requireNonNull(pushed.getLoadSpec()).get("path").toString();
    Assertions.assertTrue(path.endsWith("some-directory/index/0_index"), path);
    Assertions.assertTrue(new File(URI.create(path).getPath()).isDirectory());
  }

  @Test
  public void testPushNoneCleansUpTempDirectoryWhenInputListingFails() throws Exception
  {
    final Configuration conf = new Configuration(true);
    final File invalidSegmentDir = tempFolder.newFile();

    final HdfsDataSegmentPusherConfig config = new HdfsDataSegmentPusherConfig();
    final File storageDirectory = tempFolder.newFolder();
    config.setStorageDirectory(storageDirectory.getAbsolutePath());

    final HdfsDataSegmentPusher pusher = new HdfsDataSegmentPusher(
      config,
      conf,
      null,
      new DeepStorageSegmentConfig(null, CompressionUtils.Format.NONE)
    );

    final DataSegment segment = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
      .loadSpec(new HashMap<>())
      .dimensions(new ArrayList<>())
      .metrics(new ArrayList<>())
      .shardSpec(new NumberedShardSpec(0, 0))
      .binaryVersion(0)
      .size(0)
      .build();

    final FileSystem fs = FileSystem.getLocal(conf);
    final Path storagePath = fs.makeQualified(new Path(storageDirectory.getAbsolutePath()));

    assertThrows(
      IOException.class,
      () -> pusher.push(invalidSegmentDir, segment, false)
    );

    final Path dataSourcePath = new Path(storagePath, segment.getDataSource());
    if (fs.exists(dataSourcePath)) {
      Assertions.assertEquals(
        0,
        fs.listStatus(dataSourcePath).length,
        "Temporary HDFS directory (UUID folder) should be cleaned up"
      );
    }
  }
}
