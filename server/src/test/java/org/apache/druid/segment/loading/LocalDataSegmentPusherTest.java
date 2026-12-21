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

import com.google.common.collect.ImmutableList;
import com.google.common.io.Files;
import com.google.common.primitives.Ints;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.apache.druid.utils.CompressionUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.IOException;
import java.util.regex.Pattern;

public class LocalDataSegmentPusherTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  LocalDataSegmentPusher localDataSegmentPusher;
  LocalDataSegmentPusher localDataSegmentPusherZip;
  LocalDataSegmentPusherConfig config;
  LocalDataSegmentPusherConfig configZip;
  File dataSegmentFiles;
  DataSegment dataSegment = DataSegment.builder(SegmentId.of("ds", Intervals.utc(0, 1), "v1", 0))
                                       .dimensions(ImmutableList.of("dim1"))
                                       .shardSpec(NoneShardSpec.instance())
                                       .binaryVersion(null)
                                       .size(0)
                                       .build();
  DataSegment dataSegment2 = DataSegment.builder(SegmentId.of("ds", Intervals.utc(0, 1), "v1", 0))
                                        .dimensions(ImmutableList.of("dim2"))
                                        .shardSpec(NoneShardSpec.instance())
                                        .binaryVersion(null)
                                        .size(0)
                                        .build();

  @BeforeEach
  public void setUp() throws IOException
  {
    config = new LocalDataSegmentPusherConfig();
    config.storageDirectory = temporaryFolder.newFolder();
    localDataSegmentPusher = new LocalDataSegmentPusher(config, new DeepStorageSegmentConfig(false, null));

    configZip = new LocalDataSegmentPusherConfig();
    configZip.storageDirectory = temporaryFolder.newFolder();
    localDataSegmentPusherZip = new LocalDataSegmentPusher(configZip, new DeepStorageSegmentConfig(true, null));

    dataSegmentFiles = temporaryFolder.newFolder();
    Files.asByteSink(new File(dataSegmentFiles, "version.bin")).write(Ints.toByteArray(0x9));
  }

  @Test
  public void testPushZip() throws IOException
  {
    /* DataSegment - Used to create LoadSpec and Create outDir (Local Deep Storage location in this case)
       File dataSegmentFile - Used to get location of segment files like version.bin, meta.smoosh and xxxxx.smoosh
      */
    final DataSegment dataSegment2 = dataSegment.withVersion("v2");

    DataSegment returnSegment1 = localDataSegmentPusherZip.push(dataSegmentFiles, dataSegment, false);
    DataSegment returnSegment2 = localDataSegmentPusherZip.push(dataSegmentFiles, dataSegment2, false);

    Assertions.assertNotNull(returnSegment1);
    Assertions.assertEquals(dataSegment, returnSegment1);

    Assertions.assertNotNull(returnSegment2);
    Assertions.assertEquals(dataSegment2, returnSegment2);

    Assertions.assertNotEquals(
        localDataSegmentPusherZip.getStorageDir(dataSegment, false),
        localDataSegmentPusherZip.getStorageDir(dataSegment2, false)
    );

    for (DataSegment returnSegment : ImmutableList.of(returnSegment1, returnSegment2)) {
      File outDir = new File(
          configZip.getStorageDirectory(),
          localDataSegmentPusherZip.getStorageDir(returnSegment, false)
      );
      File versionFile = new File(outDir, "index.zip");
      Assertions.assertTrue(versionFile.exists());
    }
  }

  @Test
  public void testPushNoZip() throws IOException
  {
    /* DataSegment - Used to create LoadSpec and Create outDir (Local Deep Storage location in this case)
       File dataSegmentFile - Used to get location of segment files like version.bin, meta.smoosh and xxxxx.smoosh
      */
    final DataSegment dataSegment2 = dataSegment.withVersion("v2");

    DataSegment returnSegment1 = localDataSegmentPusher.push(dataSegmentFiles, dataSegment, false);
    DataSegment returnSegment2 = localDataSegmentPusher.push(dataSegmentFiles, dataSegment2, false);

    Assertions.assertNotNull(returnSegment1);
    Assertions.assertEquals(dataSegment, returnSegment1);

    Assertions.assertNotNull(returnSegment2);
    Assertions.assertEquals(dataSegment2, returnSegment2);

    Assertions.assertNotEquals(
        localDataSegmentPusher.getStorageDir(dataSegment, false),
        localDataSegmentPusher.getStorageDir(dataSegment2, false)
    );

    for (DataSegment returnSegment : ImmutableList.of(returnSegment1, returnSegment2)) {
      File outDir = new File(
          new File(
              config.getStorageDirectory(),
              localDataSegmentPusher.getStorageDir(returnSegment, false)
          ),
          "index"
      );

      // Check against loadSpec.
      Assertions.assertEquals(
          outDir.toURI().getPath(),
          returnSegment.getLoadSpec().get("path")
      );

      // Check for version.bin.
      File versionFile = new File(outDir, "version.bin");
      Assertions.assertTrue(versionFile.exists());
    }
  }

  @Test
  public void testPushNoZipUseUniquePath() throws IOException
  {
    DataSegment segment = localDataSegmentPusher.push(dataSegmentFiles, dataSegment, true);

    String path = segment.getLoadSpec().get("path").toString();
    Pattern pattern = Pattern.compile(
        ".*/ds/1970-01-01T00:00:00\\.000Z_1970-01-01T00:00:00\\.001Z/v1/0/[A-Za-z0-9-]{36}/index/$"
    );
    Assertions.assertTrue(pattern.matcher(path).matches(), path);
    Assertions.assertTrue(new File(path).exists());
  }

  @Test
  public void testPushZipUseUniquePath() throws IOException
  {
    DataSegment segment = localDataSegmentPusherZip.push(dataSegmentFiles, dataSegment, true);

    String path = segment.getLoadSpec().get("path").toString();
    Pattern pattern = Pattern.compile(
        ".*/ds/1970-01-01T00:00:00\\.000Z_1970-01-01T00:00:00\\.001Z/v1/0/[A-Za-z0-9-]{36}/index\\.zip"
    );
    Assertions.assertTrue(pattern.matcher(path).matches(), path);
    Assertions.assertTrue(new File(path).exists());
  }

  @Test
  public void testLastPushWinsForConcurrentNoZipPushes() throws IOException
  {
    // Behavioral difference between zip and no-zip pushes when the same segment identifier is pushed twice:
    // Later zip pushes overwrite earlier ones. Later no-zip pushes throw errors. In situations where the same
    // segment may be pushed twice, we expect "useUniquePath" to be set on the pusher.

    File replicatedDataSegmentFiles = temporaryFolder.newFolder();
    Files.asByteSink(new File(replicatedDataSegmentFiles, "version.bin")).write(Ints.toByteArray(0x8));
    DataSegment returnSegment1 = localDataSegmentPusher.push(dataSegmentFiles, dataSegment, false);
    DataSegment returnSegment2 = localDataSegmentPusher.push(replicatedDataSegmentFiles, dataSegment2, false);

    Assertions.assertEquals(dataSegment.getDimensions(), returnSegment1.getDimensions());
    Assertions.assertEquals(dataSegment2.getDimensions(), returnSegment2.getDimensions());

    final String expectedPath = StringUtils.format(
        "%s/%s",
        config.storageDirectory,
        "ds/1970-01-01T00:00:00.000Z_1970-01-01T00:00:00.001Z/v1/0/index/"
    );

    Assertions.assertEquals(expectedPath, returnSegment1.getLoadSpec().get("path"));
    Assertions.assertEquals(expectedPath, returnSegment2.getLoadSpec().get("path"));

    final File versionFile = new File(expectedPath, "version.bin");
    Assertions.assertEquals(0x8, Ints.fromByteArray(Files.toByteArray(versionFile)));
  }

  @Test
  public void testLastPushWinsForConcurrentZipPushes() throws IOException
  {
    // Behavioral difference between zip and no-zip pushes when the same segment identifier is pushed twice:
    // Later zip pushes overwrite earlier ones. Later no-zip pushes throw errors. In situations where the same
    // segment may be pushed twice, we expect "useUniquePath" to be set on the pusher.

    File replicatedDataSegmentFiles = temporaryFolder.newFolder();
    Files.asByteSink(new File(replicatedDataSegmentFiles, "version.bin")).write(Ints.toByteArray(0x8));
    DataSegment returnSegment1 = localDataSegmentPusherZip.push(dataSegmentFiles, dataSegment, false);
    DataSegment returnSegment2 = localDataSegmentPusherZip.push(replicatedDataSegmentFiles, dataSegment2, false);

    Assertions.assertEquals(dataSegment.getDimensions(), returnSegment1.getDimensions());
    Assertions.assertEquals(dataSegment2.getDimensions(), returnSegment2.getDimensions());

    File unzipDir = new File(configZip.storageDirectory, "unzip");
    FileUtils.mkdirp(unzipDir);
    CompressionUtils.unzip(
        new File(configZip.storageDirectory, "/ds/1970-01-01T00:00:00.000Z_1970-01-01T00:00:00.001Z/v1/0/index.zip"),
        unzipDir
    );

    Assertions.assertEquals(0x8, Ints.fromByteArray(Files.toByteArray(new File(unzipDir, "version.bin"))));
  }

  @Test
  public void testPushZipV10IsPushedUncompressed() throws IOException
  {
    // V10 segments do not accept external compression, so the zip pusher writes them as a directory, which
    // LocalLoadSpec can range-read for partial loads.
    final File v10SegmentFiles = makeV10SegmentFiles();

    final DataSegment returnSegment = localDataSegmentPusherZip.push(v10SegmentFiles, dataSegment, false);
    Assertions.assertEquals(IndexIO.V10_VERSION, (int) returnSegment.getBinaryVersion());

    final File outDir = new File(
        configZip.getStorageDirectory(),
        localDataSegmentPusherZip.getStorageDir(returnSegment, false)
    );
    final File indexDir = new File(outDir, "index");
    Assertions.assertFalse(new File(outDir, "index.zip").exists());
    Assertions.assertEquals(indexDir.toURI().getPath(), returnSegment.getLoadSpec().get("path"));
    Assertions.assertArrayEquals(
        Files.toByteArray(new File(v10SegmentFiles, IndexIO.V10_FILE_NAME)),
        Files.toByteArray(new File(indexDir, IndexIO.V10_FILE_NAME))
    );

    final LocalLoadSpec loadSpec = new LocalLoadSpec(
        new LocalDataSegmentPuller(),
        (String) returnSegment.getLoadSpec().get("path")
    );
    Assertions.assertNotNull(loadSpec.openRangeReader());
  }

  @Test
  public void testPreviouslyZippedV10LoadsThroughFullDownload() throws Exception
  {
    // Before V10 segments were exempt from external compression, the zip pusher wrote them as an index.zip. Such a
    // segment cannot be range-read, but still loads by downloading all of it.
    final File v10SegmentFiles = makeV10SegmentFiles();
    final File zipFile = new File(temporaryFolder.newFolder(), "index.zip");
    CompressionUtils.zip(v10SegmentFiles, zipFile, true);

    final LocalLoadSpec loadSpec = new LocalLoadSpec(new LocalDataSegmentPuller(), zipFile.getAbsolutePath());
    Assertions.assertNull(loadSpec.openRangeReader());

    final File loadDir = temporaryFolder.newFolder();
    loadSpec.loadSegment(loadDir);
    Assertions.assertArrayEquals(
        Files.toByteArray(new File(v10SegmentFiles, IndexIO.V10_FILE_NAME)),
        Files.toByteArray(new File(loadDir, IndexIO.V10_FILE_NAME))
    );
  }

  @Test
  public void testPushCannotCreateDirectory() throws IOException
  {
    config.storageDirectory = new File(config.storageDirectory, "xxx");
    Assertions.assertTrue(config.storageDirectory.mkdir());
    config.storageDirectory.setWritable(false);
    final IOException exception = Assertions.assertThrows(
        IOException.class,
        () -> localDataSegmentPusher.push(dataSegmentFiles, dataSegment, false)
    );
    Assertions.assertTrue(exception.getMessage().contains("Cannot create directory"));
  }

  @Test
  public void testPushZipCannotCreateDirectory() throws IOException
  {
    configZip.storageDirectory = new File(configZip.storageDirectory, "xxx");
    Assertions.assertTrue(configZip.storageDirectory.mkdir());
    configZip.storageDirectory.setWritable(false);
    final IOException exception = Assertions.assertThrows(
        IOException.class,
        () -> localDataSegmentPusherZip.push(dataSegmentFiles, dataSegment, false)
    );
    Assertions.assertTrue(exception.getMessage().contains("Cannot create directory"));
  }

  @Test
  public void testDefaultCompressionFormatIsNone() throws IOException
  {
    final LocalDataSegmentPusherConfig defaultConfig = new LocalDataSegmentPusherConfig();
    defaultConfig.storageDirectory = temporaryFolder.newFolder();
    final LocalDataSegmentPusher pusher = new LocalDataSegmentPusher(defaultConfig, new DeepStorageSegmentConfig());

    final DataSegment returnSegment = pusher.push(dataSegmentFiles, dataSegment, false);
    Assertions.assertNotNull(returnSegment);
    final File outDir = new File(
        defaultConfig.getStorageDirectory(),
        pusher.getStorageDir(returnSegment, false)
    );
    Assertions.assertTrue(new File(outDir, "index").isDirectory());
    Assertions.assertFalse(new File(outDir, "index.zip").exists());
  }

  @Test
  public void testPushExplicitZip() throws IOException
  {
    final LocalDataSegmentPusherConfig explicitZipConfig = new LocalDataSegmentPusherConfig();
    explicitZipConfig.storageDirectory = temporaryFolder.newFolder();
    final LocalDataSegmentPusher pusher = new LocalDataSegmentPusher(
        explicitZipConfig,
        new DeepStorageSegmentConfig(null, CompressionUtils.Format.ZIP)
    );

    final DataSegment returnSegment = pusher.push(dataSegmentFiles, dataSegment, false);
    Assertions.assertNotNull(returnSegment);
    final File outDir = new File(
        explicitZipConfig.getStorageDirectory(),
        pusher.getStorageDir(returnSegment, false)
    );
    Assertions.assertTrue(new File(outDir, "index.zip").exists());
    Assertions.assertFalse(new File(outDir, "index").exists());
  }

  @Test
  public void testPushExplicitNone() throws IOException
  {
    final LocalDataSegmentPusherConfig explicitNoneConfig = new LocalDataSegmentPusherConfig();
    explicitNoneConfig.storageDirectory = temporaryFolder.newFolder();
    final LocalDataSegmentPusher pusher = new LocalDataSegmentPusher(
        explicitNoneConfig,
        new DeepStorageSegmentConfig(null, CompressionUtils.Format.NONE)
    );

    final DataSegment returnSegment = pusher.push(dataSegmentFiles, dataSegment, false);
    Assertions.assertNotNull(returnSegment);
    final File outDir = new File(
        explicitNoneConfig.getStorageDirectory(),
        pusher.getStorageDir(returnSegment, false)
    );
    Assertions.assertTrue(new File(outDir, "index").isDirectory());
    Assertions.assertFalse(new File(outDir, "index.zip").exists());
  }

  /**
   * A stand-in for a V10 segment: a lone {@link IndexIO#V10_FILE_NAME} whose leading byte is the version
   * {@link org.apache.druid.segment.SegmentUtils#getVersionFromDir} reads. The pusher only copies or zips the bytes,
   * so they need not be a loadable segment.
   */
  private File makeV10SegmentFiles() throws IOException
  {
    final File dir = temporaryFolder.newFolder();
    Files.asByteSink(new File(dir, IndexIO.V10_FILE_NAME)).write(new byte[]{IndexIO.V10_VERSION, 0x1, 0x2, 0x3});
    return dir;
  }

  @Test
  public void testUnsupportedFormatThrows() throws IOException
  {
    final LocalDataSegmentPusherConfig badConfig = new LocalDataSegmentPusherConfig();
    badConfig.storageDirectory = temporaryFolder.newFolder();

    Assertions.assertThrows(
        IAE.class,
        () -> new LocalDataSegmentPusher(
            badConfig,
            new DeepStorageSegmentConfig(null, CompressionUtils.Format.LZ4)
        )
    );
  }
}
