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

import com.fasterxml.jackson.annotation.JsonTypeName;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentLazyLoadFailCallback;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.TestSegmentUtils;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Verifies that {@link SegmentLocalCacheManager#bootstrap} asks the configured
 * {@link org.apache.druid.server.coordination.startup.HistoricalStartupCacheLoadStrategy} whether to load each segment
 * lazily, and that segments loaded after startup are always loaded eagerly.
 */
class SegmentLocalCacheManagerStartupLoadStrategyTest
{
  /**
   * Records the {@code lazy} flag that {@link SegmentLocalCacheManager} passes to {@link SegmentizerFactory#factorize}.
   * Static because Jackson instantiates the factory from each segment's {@code factory.json}.
   */
  private static final Map<SegmentId, Boolean> LAZY_FLAGS = new ConcurrentHashMap<>();

  private static final SegmentLazyLoadFailCallback BOOTSTRAP_CALLBACK = () -> {};

  @TempDir
  File tempDir;

  private ObjectMapper jsonMapper;
  private File cacheDir;
  private File infoDir;
  private DataSegment recentSegment;
  private DataSegment oldSegment;

  @BeforeEach
  void setUp() throws IOException
  {
    EmittingLogger.registerEmitter(new NoopServiceEmitter());
    jsonMapper = TestHelper.makeJsonMapper();
    jsonMapper.registerSubtypes(RecordingSegmentizerFactory.class);
    jsonMapper.setInjectableValues(
        new InjectableValues.Std()
            .addValue(RuntimeInfo.class, new RuntimeInfo())
            .addValue(ObjectMapper.class, jsonMapper)
            .addValue(DataSegment.PruneSpecsHolder.class, DataSegment.PruneSpecsHolder.DEFAULT)
    );
    cacheDir = new File(tempDir, "cache");
    infoDir = new File(tempDir, "info");
    FileUtils.mkdirp(cacheDir);
    FileUtils.mkdirp(infoDir);

    final DateTime now = DateTimes.nowUtc();
    recentSegment = makeSegment(new Interval(now.minusDays(1), now.plusDays(1)));
    oldSegment = makeSegment(Intervals.of("2020-01-01/2020-01-02"));
    LAZY_FLAGS.clear();
  }

  @AfterEach
  void tearDown()
  {
    LAZY_FLAGS.clear();
  }

  @Test
  void testDefaultLoadsEverySegmentEagerly() throws Exception
  {
    bootstrapAll(makeManager(""));

    Assertions.assertEquals(Map.of(recentSegment.getId(), false, oldSegment.getId(), false), LAZY_FLAGS);
  }

  @Test
  void testLazyLoadOnStartLoadsEverySegmentLazily() throws Exception
  {
    bootstrapAll(makeManager("""
        "lazyLoadOnStart": true
        """));

    Assertions.assertEquals(Map.of(recentSegment.getId(), true, oldSegment.getId(), true), LAZY_FLAGS);
  }

  @Test
  void testRecentLoadsOnlyOldSegmentsLazily() throws Exception
  {
    bootstrapAll(
        makeManager("""
            "startupLoadStrategy": {"type": "recent", "period": "P7D"}
            """)
    );

    Assertions.assertEquals(Map.of(recentSegment.getId(), false, oldSegment.getId(), true), LAZY_FLAGS);
  }

  /**
   * With virtual storage, bootstrap mounts the entries that {@link SegmentLocalCacheManager#getCachedSegments}
   * reserved from the info files instead of going through {@code assignLocationAndMount}.
   */
  @Test
  void testRecentWithVirtualStorage() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(
        """
        "startupLoadStrategy": {"type": "recent", "period": "P7D"}, "virtualStorage": true
        """
    );
    writeInfoFile(recentSegment);
    writeInfoFile(oldSegment);
    Assertions.assertEquals(2, manager.getCachedSegments().size());

    bootstrapAll(manager);

    Assertions.assertEquals(Map.of(recentSegment.getId(), false, oldSegment.getId(), true), LAZY_FLAGS);
  }

  /**
   * The startup strategy only applies to bootstrap, so a segment loaded later is eager even with the `lazy` strategy.
   */
  @Test
  void testLoadAfterStartupIsAlwaysEager() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager("""
        "startupLoadStrategy": {"type": "lazy"}
        """);
    writeSegmentFiles(oldSegment);

    manager.load(oldSegment);
    assertAcquirable(manager, oldSegment);

    Assertions.assertEquals(Map.of(oldSegment.getId(), false), LAZY_FLAGS);
  }

  /**
   * With virtual storage, a segment that was not bootstrapped is mounted on demand by the first query and is eager
   * even with the `lazy` strategy.
   */
  @Test
  void testOnDemandVirtualStorageLoadIsAlwaysEager() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(
        """
        "startupLoadStrategy": {"type": "lazy"}, "virtualStorage": true
        """
    );
    writeSegmentFiles(oldSegment);

    final AcquireSegmentAction action = manager.acquireSegment(oldSegment, AcquireMode.FULL);
    action.await();
    final Optional<Segment> segment = action.release().getSegment();
    Assertions.assertTrue(segment.isPresent());
    segment.get().close();
    action.close();

    Assertions.assertEquals(Map.of(oldSegment.getId(), false), LAZY_FLAGS);
  }

  private void bootstrapAll(final SegmentLocalCacheManager manager) throws Exception
  {
    for (final DataSegment segment : List.of(recentSegment, oldSegment)) {
      writeSegmentFiles(segment);
      manager.bootstrap(segment, BOOTSTRAP_CALLBACK);
      assertAcquirable(manager, segment);
    }
  }

  private static void assertAcquirable(final SegmentLocalCacheManager manager, final DataSegment segment)
      throws IOException
  {
    final Segment acquired = manager.acquireCachedSegment(segment.getId(), AcquireMode.FULL).orElse(null);
    Assertions.assertNotNull(acquired);
    Assertions.assertEquals(segment.getId(), acquired.getId());
    acquired.close();
  }

  private SegmentLocalCacheManager makeManager(final String extraConfig) throws IOException
  {
    final String locations = StringUtils.format(
        """
        "locations": [{"path": %s, "maxSize": 100000}], "infoDir": %s
        """,
        jsonMapper.writeValueAsString(cacheDir.getAbsolutePath()),
        jsonMapper.writeValueAsString(infoDir.getAbsolutePath())
    );
    final String json = extraConfig.isEmpty()
                        ? "{" + locations + "}"
                        : "{" + locations + ", " + extraConfig + "}";
    final SegmentLoaderConfig config = jsonMapper.readValue(json, SegmentLoaderConfig.class);
    final List<StorageLocation> storageLocations = config.toStorageLocations();
    return new SegmentLocalCacheManager(
        storageLocations,
        config,
        StorageLoadingThreadPool.createFromConfig(config),
        new LeastBytesUsedStorageLocationSelectorStrategy(storageLocations),
        TestHelper.getTestIndexIO(jsonMapper, ColumnConfig.DEFAULT),
        jsonMapper
    );
  }

  /**
   * Places the segment in the local cache as if it had been downloaded before the restart.
   */
  private void writeSegmentFiles(final DataSegment segment) throws IOException
  {
    final File segmentDir = new File(cacheDir, segment.getId().toString());
    FileUtils.mkdirp(segmentDir);
    Files.write(new File(segmentDir, "segment").toPath(), new byte[]{1});
    Files.write(
        new File(segmentDir, "factory.json").toPath(),
        """
        {"type":"recordingLazySegmentFactory"}
        """.getBytes(StandardCharsets.UTF_8)
    );
  }

  private void writeInfoFile(final DataSegment segment) throws IOException
  {
    writeSegmentFiles(segment);
    jsonMapper.writeValue(new File(infoDir, segment.getId().toString()), segment);
  }

  private static DataSegment makeSegment(final Interval interval)
  {
    return TestSegmentUtils.makeSegment("foo", "v1", interval);
  }

  @JsonTypeName("recordingLazySegmentFactory")
  public static class RecordingSegmentizerFactory implements SegmentizerFactory
  {
    @Override
    public Segment factorize(
        final DataSegment segment,
        final File parentDir,
        final boolean lazy,
        final SegmentLazyLoadFailCallback loadFailed
    )
    {
      LAZY_FLAGS.put(segment.getId(), lazy);
      return new TestSegmentUtils.SegmentForTesting(
          segment.getDataSource(),
          segment.getInterval(),
          segment.getVersion()
      );
    }
  }
}
