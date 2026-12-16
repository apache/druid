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

package org.apache.druid.storage.azure;

import com.azure.storage.blob.models.BlobStorageException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Files;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.MapUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.loading.DeepStorageSegmentConfig;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.apache.druid.utils.CompressionUtils;
import org.easymock.Capture;
import org.easymock.EasyMock;
import org.easymock.EasyMockSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AzureDataSegmentPusherTest extends EasyMockSupport
{
  private static final String ACCOUNT = "account";
  private static final String CONTAINER_NAME = "container";
  private static final String PREFIX = "prefix";
  private static final String BLOB_PATH = " Россия 한국 中国!?/2015-04-12T00:00:00.000Z_2015-04-13T00:00:00.000Z/1/0/index.zip";
  private static final DataSegment DATA_SEGMENT = DataSegment.builder(SegmentId.of(" Россия 한국 中国!?", Intervals.of("2015-04-12/2015-04-13"), "1", 0))
                                                             .loadSpec(ImmutableMap.of("containerName", CONTAINER_NAME, "blobPath", BLOB_PATH))
                                                             .shardSpec(new LinearShardSpec(0))
                                                             .binaryVersion(0)
                                                             .size(1)
                                                             .build();
  private static final DeepStorageSegmentConfig ZIP_CONFIG = new DeepStorageSegmentConfig(true, null);
  private static final DeepStorageSegmentConfig NO_ZIP_CONFIG = new DeepStorageSegmentConfig(false, null);
  private static final byte[] DATA = new byte[]{0x0, 0x0, 0x0, 0x1};
  private static final String UNIQUE_MATCHER_NO_PREFIX = "foo/20150101T000000\\.000Z_20160101T000000\\.000Z/0/0/[A-Za-z0-9-]{36}/index\\.zip";
  private static final String UNIQUE_MATCHER_PREFIX = PREFIX + "/" + UNIQUE_MATCHER_NO_PREFIX;
  private static final String NON_UNIQUE_NO_PREFIX_MATCHER = "foo/20150101T000000\\.000Z_20160101T000000\\.000Z/0/0/index\\.zip";
  private static final String NON_UNIQUE_WITH_PREFIX_MATCHER = PREFIX + "/" + "foo/20150101T000000\\.000Z_20160101T000000\\.000Z/0/0/index\\.zip";
  private static final int MAX_TRIES = 3;

  private static final DataSegment SEGMENT_TO_PUSH = DataSegment.builder(SegmentId.of("foo", Intervals.of("2015/2016"), "0", 0))
                                                                .loadSpec(new HashMap<>())
                                                                .dimensions(new ArrayList<>())
                                                                .metrics(new ArrayList<>())
                                                                .shardSpec(new LinearShardSpec(0))
                                                                .binaryVersion(0)
                                                                .size(DATA.length)
                                                                .build();

  private AzureStorage azureStorage;
  private AzureAccountConfig azureAccountConfig;
  private AzureDataSegmentConfig segmentConfigWithPrefix;
  private AzureDataSegmentConfig segmentConfigWithoutPrefix;

  @BeforeEach
  public void before()
  {
    azureStorage = createMock(AzureStorage.class);
    azureAccountConfig = new AzureAccountConfig();
    azureAccountConfig.setMaxTries(MAX_TRIES);
    azureAccountConfig.setAccount(ACCOUNT);

    segmentConfigWithPrefix = new AzureDataSegmentConfig();
    segmentConfigWithPrefix.setContainer(CONTAINER_NAME);
    segmentConfigWithPrefix.setPrefix(PREFIX + "/");

    segmentConfigWithoutPrefix = new AzureDataSegmentConfig();
    segmentConfigWithoutPrefix.setContainer(CONTAINER_NAME);
  }

  @Test
  public void test_push_nonUniquePathNoPrefix_succeeds(@TempDir Path tempPath) throws Exception
  {
    boolean useUniquePath = false;
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithoutPrefix, ZIP_CONFIG);

    // Create a mock segment on disk
    File tmp = tempPath.resolve("version.bin").toFile();
    Files.write(DATA, tmp);

    String azurePath = pusher.getAzurePath(SEGMENT_TO_PUSH, useUniquePath);
    azureStorage.uploadBlockBlob(EasyMock.anyObject(File.class), EasyMock.eq(CONTAINER_NAME), EasyMock.eq(azurePath), EasyMock.eq(MAX_TRIES));
    EasyMock.expectLastCall();

    replayAll();

    DataSegment segment = pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, useUniquePath);

    assertTrue(
        Pattern.compile(NON_UNIQUE_NO_PREFIX_MATCHER)
               .matcher(segment.getLoadSpec().get("blobPath").toString())
               .matches(),
        segment.getLoadSpec().get("blobPath").toString()
    );

    assertEquals(SEGMENT_TO_PUSH.getSize(), segment.getSize());

    verifyAll();
  }

  @Test
  public void test_push_nonUniquePathWithPrefix_succeeds(@TempDir Path tempPath) throws Exception
  {
    boolean useUniquePath = false;
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);

    // Create a mock segment on disk
    File tmp = tempPath.resolve("version.bin").toFile();
    Files.write(DATA, tmp);

    String azurePath = pusher.getAzurePath(SEGMENT_TO_PUSH, useUniquePath);
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.eq(PREFIX + "/" + azurePath),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    replayAll();

    DataSegment segment = pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, useUniquePath);

    assertTrue(Pattern.compile(NON_UNIQUE_WITH_PREFIX_MATCHER).matcher(segment.getLoadSpec().get("blobPath").toString()).matches(),
                          segment.getLoadSpec().get("blobPath").toString());

    assertEquals(SEGMENT_TO_PUSH.getSize(), segment.getSize());

    verifyAll();
  }

  @Test
  public void test_push_uniquePathNoPrefix_succeeds(@TempDir Path tempPath) throws Exception
  {
    boolean useUniquePath = true;
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithoutPrefix, ZIP_CONFIG);

    // Create a mock segment on disk
    File tmp = tempPath.resolve("version.bin").toFile();

    Files.write(DATA, tmp);

    String azurePath = pusher.getAzurePath(SEGMENT_TO_PUSH, useUniquePath);
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.matches(UNIQUE_MATCHER_NO_PREFIX),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    replayAll();

    DataSegment segment = pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, useUniquePath);

    assertTrue(
        Pattern.compile(UNIQUE_MATCHER_NO_PREFIX)
               .matcher(segment.getLoadSpec().get("blobPath").toString())
               .matches(),
        segment.getLoadSpec().get("blobPath").toString());

    assertEquals(SEGMENT_TO_PUSH.getSize(), segment.getSize());

    verifyAll();
  }

  @Test
  public void test_push_uniquePath_succeeds(@TempDir Path tempPath) throws Exception
  {
    boolean useUniquePath = true;
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);

    // Create a mock segment on disk
    File tmp = tempPath.resolve("version.bin").toFile();

    Files.write(DATA, tmp);

    String azurePath = pusher.getAzurePath(SEGMENT_TO_PUSH, useUniquePath);
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.matches(UNIQUE_MATCHER_PREFIX),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    replayAll();

    DataSegment segment = pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, useUniquePath);

    assertTrue(
        Pattern.compile(UNIQUE_MATCHER_PREFIX)
               .matcher(segment.getLoadSpec().get("blobPath").toString())
               .matches(),
        segment.getLoadSpec().get("blobPath").toString()
    );

    assertEquals(SEGMENT_TO_PUSH.getSize(), segment.getSize());

    verifyAll();
  }

  @Test
  public void test_pushNoZip_uploadsEachFile_succeeds(@TempDir Path tempPath) throws Exception
  {
    AzureDataSegmentPusher pusher =
        new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, NO_ZIP_CONFIG);

    // Create a mock segment on disk, of more than one file, since the point of not zipping is to keep them separate
    Files.write(DATA, tempPath.resolve("version.bin").toFile());
    Files.write(DATA, tempPath.resolve("meta.smoosh").toFile());

    final String expectedDir = PREFIX + "/" + pusher.getStorageDir(SEGMENT_TO_PUSH, false);
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.eq(expectedDir + "/version.bin"),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.eq(expectedDir + "/meta.smoosh"),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    // nothing else is under the path, so there is nothing to clean up
    EasyMock.expect(azureStorage.listBlobs(CONTAINER_NAME, expectedDir + "/", null, MAX_TRIES))
            .andReturn(ImmutableList.of(expectedDir + "/version.bin", expectedDir + "/meta.smoosh"));

    replayAll();

    DataSegment segment = pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, false);

    // the trailing slash is what marks the blobPath as a directory of files rather than a single blob
    assertEquals(expectedDir + "/", segment.getLoadSpec().get("blobPath"));
    assertEquals(CONTAINER_NAME, segment.getLoadSpec().get("containerName"));
    assertEquals(AzureStorageDruidModule.SCHEME, segment.getLoadSpec().get("type"));
    assertEquals(2 * DATA.length, segment.getSize());
    // V1 (test fixture) → not V10 → rangeable stamped as false
    assertEquals(Boolean.FALSE, segment.getLoadSpec().get("rangeable"));

    verifyAll();
  }

  /**
   * V10 segments do not accept external compression, so with zip on they are pushed exactly as with zip off, keeping
   * them range-readable for partial loads.
   */
  @ParameterizedTest(name = "zip={0}")
  @ValueSource(booleans = {false, true})
  public void test_push_v10_isUncompressedAndStampsRangeableTrue(boolean zip, @TempDir Path tempPath) throws Exception
  {
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(
        azureStorage,
        azureAccountConfig,
        segmentConfigWithPrefix,
        zip ? ZIP_CONFIG : NO_ZIP_CONFIG
    );

    // A real V10 segment rather than a hand-made file, so the layout under test is whatever IndexMergerV10 actually
    // writes: one druid.segment whose leading byte is the version getVersionFromDir reads.
    final File segmentDir = buildV10Segment(tempPath);
    final File[] segmentFiles = segmentDir.listFiles();
    assertNotNull(segmentFiles);

    final String expectedDir = PREFIX + "/" + pusher.getStorageDir(SEGMENT_TO_PUSH, false);
    final ImmutableList.Builder<String> listing = ImmutableList.builder();
    for (final File file : segmentFiles) {
      azureStorage.uploadBlockBlob(
          EasyMock.anyObject(File.class),
          EasyMock.eq(CONTAINER_NAME),
          EasyMock.eq(expectedDir + "/" + file.getName()),
          EasyMock.eq(MAX_TRIES)
      );
      EasyMock.expectLastCall();
      listing.add(expectedDir + "/" + file.getName());
    }
    // everything under the path was written by this push, so there is nothing to clean up
    EasyMock.expect(azureStorage.listBlobs(CONTAINER_NAME, expectedDir + "/", null, MAX_TRIES))
            .andReturn(listing.build());

    replayAll();

    DataSegment segment = pusher.push(segmentDir, SEGMENT_TO_PUSH, false);

    // a V10 segment is a single file, and that is what makes it range-readable
    assertEquals(1, segmentFiles.length);
    assertEquals(IndexIO.V10_FILE_NAME, segmentFiles[0].getName());
    assertEquals(IndexIO.V10_VERSION, (int) segment.getBinaryVersion());
    assertEquals(Boolean.TRUE, segment.getLoadSpec().get("rangeable"));

    verifyAll();
  }

  private static File buildV10Segment(Path tempPath)
  {
    return IndexBuilder.create()
                       .useV10()
                       .tmpDir(tempPath.resolve("v10").toFile())
                       .rows(ImmutableList.of(
                           new MapBasedInputRow(
                               DateTimes.of("2015-01-01"),
                               ImmutableList.of("dim"),
                               ImmutableMap.of("dim", "a")
                           )
                       ))
                       .buildMMappedIndexFile();
  }

  @Test
  public void test_pushZip_doesNotStampRangeable(@TempDir Path tempPath) throws Exception
  {
    // The zip path uses the no-flag makeLoadSpec overload; openRangeReader returns null on the zip short circuit
    // regardless, but the loadSpec stays compact for zipped segments by omitting the field entirely.
    AzureDataSegmentPusher pusher =
        new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);

    Files.write(DATA, tempPath.resolve("version.bin").toFile());

    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.anyString(),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    replayAll();

    DataSegment segment = pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, false);

    assertFalse(segment.getLoadSpec().containsKey("rangeable"));

    verifyAll();
  }

  @Test
  public void test_pushNoZip_removesBlobsLeftByPreviousPush(@TempDir Path tempPath) throws Exception
  {
    AzureDataSegmentPusher pusher =
        new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, NO_ZIP_CONFIG);

    Files.write(DATA, tempPath.resolve("version.bin").toFile());

    final String expectedDir = PREFIX + "/" + pusher.getStorageDir(SEGMENT_TO_PUSH, false);
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.eq(expectedDir + "/version.bin"),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    // an index.zip from a zipped push and a smoosh chunk from a larger prior segment: nothing in the new segment
    // references either, but the puller would list and download both
    final String staleZip = expectedDir + "/index.zip";
    final String staleChunk = expectedDir + "/00001.smoosh";
    EasyMock.expect(azureStorage.listBlobs(CONTAINER_NAME, expectedDir + "/", null, MAX_TRIES))
            .andReturn(ImmutableList.of(expectedDir + "/version.bin", staleZip, staleChunk));

    final Capture<Iterable<String>> deleted = Capture.newInstance();
    EasyMock.expect(azureStorage.batchDeleteFiles(
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.capture(deleted),
        EasyMock.eq(MAX_TRIES)
    )).andReturn(true);

    replayAll();

    pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, false);

    verifyAll();

    // only the blobs this push did not write are removed
    assertEquals(ImmutableSet.of(staleZip, staleChunk), ImmutableSet.copyOf(deleted.getValue()));
  }

  @Test
  public void test_pushNoZip_staleBlobDeleteFails_throwsException(@TempDir Path tempPath) throws Exception
  {
    AzureDataSegmentPusher pusher =
        new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, NO_ZIP_CONFIG);

    Files.write(DATA, tempPath.resolve("version.bin").toFile());

    final String expectedDir = PREFIX + "/" + pusher.getStorageDir(SEGMENT_TO_PUSH, false);
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.eq(expectedDir + "/version.bin"),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    EasyMock.expect(azureStorage.listBlobs(CONTAINER_NAME, expectedDir + "/", null, MAX_TRIES))
            .andReturn(ImmutableList.of(expectedDir + "/index.zip"));
    EasyMock.expect(azureStorage.batchDeleteFiles(
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.anyObject(),
        EasyMock.eq(MAX_TRIES)
    )).andReturn(false);

    replayAll();

    // failing the push is better than publishing a segment that would load the leftovers alongside its own files
    assertThrows(
        RuntimeException.class,
        () -> pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, false)
    );

    verifyAll();
  }

  @Test
  public void test_pushNoZip_subdirectory_throwsException(@TempDir Path tempPath) throws Exception
  {
    AzureDataSegmentPusher pusher =
        new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, NO_ZIP_CONFIG);

    Files.write(DATA, tempPath.resolve("version.bin").toFile());
    // Segment directories are expected to be flat.
    java.nio.file.Files.createDirectory(tempPath.resolve("nested"));

    // version.bin may be uploaded first or not at all, depending on the order the directory lists in
    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.anyString(),
        EasyMock.anyString(),
        EasyMock.anyInt()
    );
    EasyMock.expectLastCall().anyTimes();

    replayAll();

    assertThrows(
        RuntimeException.class,
        () -> pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, false)
    );

    verifyAll();
  }

  @Test
  public void test_pushToPath_nonSegmentDirSuffix_appendsIndexZip(@TempDir Path tempPath) throws Exception
  {
    // The shuffle intermediary data manager pushes to a path of its own choosing, which is a directory like any other
    AzureDataSegmentPusher pusher =
        new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithoutPrefix, ZIP_CONFIG);

    Files.write(DATA, tempPath.resolve("version.bin").toFile());

    azureStorage.uploadBlockBlob(
        EasyMock.anyObject(File.class),
        EasyMock.eq(CONTAINER_NAME),
        EasyMock.eq("shuffle-data/supervisorId/partition/index.zip"),
        EasyMock.eq(MAX_TRIES)
    );
    EasyMock.expectLastCall();

    replayAll();

    DataSegment segment = pusher.pushToPath(tempPath.toFile(), SEGMENT_TO_PUSH, "shuffle-data/supervisorId/partition");

    assertEquals("shuffle-data/supervisorId/partition/index.zip", segment.getLoadSpec().get("blobPath"));

    verifyAll();
  }

  @Test
  public void test_push_exception_throwsException(@TempDir Path tempPath) throws Exception
  {
    boolean useUniquePath = true;
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);

    // Create a mock segment on disk
    File tmp = tempPath.resolve("version.bin").toFile();

    Files.write(DATA, tmp);

    azureStorage.uploadBlockBlob(EasyMock.anyObject(File.class), EasyMock.eq(CONTAINER_NAME), EasyMock.anyString(), EasyMock.eq(MAX_TRIES));
    EasyMock.expectLastCall().andThrow(new BlobStorageException("", null, null));

    replayAll();

    assertThrows(
        RuntimeException.class,
        () -> pusher.push(tempPath.toFile(), SEGMENT_TO_PUSH, useUniquePath)
    );

    verifyAll();
  }

  @Test
  public void getAzurePathsTest()
  {
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);
    final String storageDir = pusher.getStorageDir(DATA_SEGMENT, false);
    final String azurePath = pusher.getAzurePath(DATA_SEGMENT, false);

    assertEquals(
        StringUtils.format("%s/%s", storageDir, AzureStorageDruidModule.INDEX_ZIP_FILE_NAME),
        azurePath
    );
  }

  @Test
  public void uploadDataSegmentTest() throws BlobStorageException, IOException
  {
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);
    final int binaryVersion = 9;
    final File compressedSegmentData = new File("index.zip");
    final String azurePath = pusher.getAzurePath(DATA_SEGMENT, false);

    azureStorage.uploadBlockBlob(compressedSegmentData, CONTAINER_NAME, azurePath, MAX_TRIES);
    EasyMock.expectLastCall();

    replayAll();

    DataSegment pushedDataSegment = pusher.uploadDataSegment(
        DATA_SEGMENT,
        binaryVersion,
        0, // empty file
        compressedSegmentData,
        azurePath
    );

    assertEquals(compressedSegmentData.length(), pushedDataSegment.getSize());
    assertEquals(binaryVersion, (int) pushedDataSegment.getBinaryVersion());
    Map<String, Object> loadSpec = pushedDataSegment.getLoadSpec();
    assertEquals(AzureStorageDruidModule.SCHEME, MapUtils.getString(loadSpec, "type"));
    assertEquals(azurePath, MapUtils.getString(loadSpec, "blobPath"));

    verifyAll();
  }

  @Test
  public void storageDirContainsNoColonsTest()
  {
    AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(azureStorage, azureAccountConfig, segmentConfigWithPrefix, ZIP_CONFIG);
    DataSegment withColons = DATA_SEGMENT.withVersion("2018-01-05T14:54:09.295Z");
    String segmentPath = pusher.getStorageDir(withColons, false);
    assertFalse(segmentPath.contains(":"), "Path should not contain any columns");
  }

  @Test
  public void testUnsupportedCompressionFormatThrows()
  {
    assertThrows(
        IAE.class,
        () -> new AzureDataSegmentPusher(
            azureStorage,
            azureAccountConfig,
            segmentConfigWithPrefix,
            new DeepStorageSegmentConfig(null, CompressionUtils.Format.LZ4)
        )
    );
  }

  @Test
  public void testExplicitCompressionFormatZip()
  {
    final AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(
        azureStorage,
        azureAccountConfig,
        segmentConfigWithPrefix,
        new DeepStorageSegmentConfig(null, CompressionUtils.Format.ZIP)
    );
    assertNotNull(pusher);
  }

  @Test
  public void testExplicitCompressionFormatNone()
  {
    final AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(
        azureStorage,
        azureAccountConfig,
        segmentConfigWithPrefix,
        new DeepStorageSegmentConfig(null, CompressionUtils.Format.NONE)
    );
    assertNotNull(pusher);
  }

  @Test
  public void testDefaultCompressionFormatIsZip()
  {
    final AzureDataSegmentPusher pusher = new AzureDataSegmentPusher(
        azureStorage,
        azureAccountConfig,
        segmentConfigWithPrefix,
        new DeepStorageSegmentConfig()
    );
    assertNotNull(pusher);
  }
}
