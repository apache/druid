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

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import org.apache.druid.client.DataSegmentAndLoadProfile;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.ListBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.guice.LocalDataStorageDruidModule;
import org.apache.druid.jackson.SegmentizerModule;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.segment.AsyncCursorHolder;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.PartialQueryableIndexSegment;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentLazyLoadFailCallback;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.file.PartialSegmentFileMapperV10;
import org.apache.druid.segment.file.SegmentFileBuilder;
import org.apache.druid.segment.file.SegmentFileContainerMetadata;
import org.apache.druid.segment.file.SegmentFileMetadata;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.projections.Projections;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.server.coordinator.loading.PartialLoadProfile;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.joda.time.DateTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Manager-level tests for the partial-load-rule {@link SegmentLocalCacheManager#load} path: a segment whose
 * {@code loadSpec} is a {@link PartialLoadSpec} wrapper drives
 * {@link PartialSegmentMetadataCacheEntry#applyRule} on the metadata entry, which installs a self-referential
 * {@link StorageLocation.ReservationHold} to keep the metadata resident and holds on each selected bundle already
 * registered. Selected bundles not yet registered get eager-downloads submitted to the loading pool; {@code load}
 * blocks until every eager download completes so the announced fingerprint reflects "rule fully realized". On any
 * eager-download failure the rule state is cleared and a {@link SegmentLoadingException} propagates so the
 * coordinator's load queue retries. The cache entries themselves live in {@code weakCacheEntries} exactly as they
 * would from an on-demand acquire; the rule-holds keep them from being SIEVE-evicted for as long as the coordinator
 * considers the segment loaded.
 * <p>
 * {@code drop} calls {@link PartialSegmentMetadataCacheEntry#clearRule} — entries become unheld weak (subject to any
 * remaining query holds) and SIEVE reclaims them naturally.
 */
class SegmentLocalCacheManagerPartialRuleLoadTest
{
  private static final SegmentId SEGMENT_ID = SegmentId.of("test", Intervals.of("2025/2026"), "v1", 0);
  private static final DateTime TIME = DateTimes.of("2025-01-01");
  private static final String AGG_BUNDLE = "dim1_metric1_sum";
  private static final String OTHER_AGG_BUNDLE = "dim1_count";
  private static final String FINGERPRINT = "v1:rule-bundle-test";

  private static final RowSignature ROW_SIGNATURE = RowSignature.builder()
                                                                .add("dim1", ColumnType.STRING)
                                                                .add("metric1", ColumnType.LONG)
                                                                .build();

  private static final List<AggregateProjectionSpec> PROJECTIONS = Arrays.asList(
      AggregateProjectionSpec.builder(AGG_BUNDLE)
                             .groupingColumns(new StringDimensionSchema("dim1"))
                             .aggregators(
                                 new LongSumAggregatorFactory("_metric1_sum", "metric1"),
                                 new CountAggregatorFactory("_count")
                             )
                             .build(),
      // A second aggregate projection so tests can verify that non-selected bundles are NOT pre-mounted while
      // selected + parent bundles ARE.
      AggregateProjectionSpec.builder(OTHER_AGG_BUNDLE)
                             .groupingColumns(new StringDimensionSchema("dim1"))
                             .aggregators(new CountAggregatorFactory("_count"))
                             .build()
  );

  // group by dim1 + count, which both projections can answer
  private static final CursorBuildSpec COUNT_BY_DIM1 =
      CursorBuildSpec.builder()
                     .setGroupingColumns(List.of("dim1"))
                     .setAggregators(List.of(new CountAggregatorFactory("_count")))
                     .setPhysicalColumns(Set.of("dim1"))
                     .build();

  // group by dim1 + sum(metric1), which only AGG_BUNDLE (or the base table) can answer
  private static final CursorBuildSpec SUM_BY_DIM1 =
      CursorBuildSpec.builder()
                     .setGroupingColumns(List.of("dim1"))
                     .setAggregators(List.of(new LongSumAggregatorFactory("_metric1_sum", "metric1")))
                     .setPhysicalColumns(Set.of("dim1", "metric1"))
                     .build();

  private static final List<InputRow> ROWS = Arrays.asList(
      new ListBasedInputRow(ROW_SIGNATURE, TIME, ROW_SIGNATURE.getColumnNames(), Arrays.asList("a", 1L)),
      new ListBasedInputRow(ROW_SIGNATURE, TIME.plusMinutes(1), ROW_SIGNATURE.getColumnNames(), Arrays.asList("a", 2L)),
      new ListBasedInputRow(ROW_SIGNATURE, TIME.plusMinutes(2), ROW_SIGNATURE.getColumnNames(), Arrays.asList("b", 3L)),
      new ListBasedInputRow(ROW_SIGNATURE, TIME.plusMinutes(3), ROW_SIGNATURE.getColumnNames(), Arrays.asList("b", 4L))
  );

  @RegisterExtension
  public static final TemporaryFolderExtension SHARED_TEMPORARY_FOLDER = TemporaryFolderExtension.classScoped();

  private static File DEEP_STORAGE_DIR;
  // the same segment, laid out as a legacy V10 segment whose only bundle is the root bundle
  private static File LEGACY_ROOT_ONLY_DEEP_STORAGE_DIR;
  // as above, but also without per-column file lists
  private static File LEGACY_ROOT_ONLY_NO_COLUMN_FILES_DEEP_STORAGE_DIR;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private ObjectMapper jsonMapper;
  private File cacheRoot;
  private SegmentLocalCacheManager manager;
  // what the managers made by this test have SegmentLoaderConfig#isDeepStoragePathCacheEntries set to
  private boolean deepStoragePathCacheEntries = false;

  @BeforeAll
  static void buildSegment() throws IOException
  {
    final File tmp = SHARED_TEMPORARY_FOLDER.newFolder("build_" + ThreadLocalRandom.current().nextInt());
    DEEP_STORAGE_DIR = IndexBuilder.create()
                                   .useV10()
                                   .tmpDir(tmp)
                                   .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
                                   .schema(
                                       IncrementalIndexSchema.builder()
                                                             .withDimensionsSpec(
                                                                 DimensionsSpec.builder()
                                                                               .setDimensions(
                                                                                   List.of(
                                                                                       new StringDimensionSchema("dim1"),
                                                                                       new LongDimensionSchema("metric1")
                                                                                   )
                                                                               )
                                                                               .build()
                                                             )
                                                             .withRollup(false)
                                                             .withMinTimestamp(TIME.getMillis())
                                                             .withProjections(PROJECTIONS)
                                                             .build()
                                   )
                                   .indexSpec(IndexSpec.builder()
                                                       .withMetadataCompression(CompressionStrategy.NONE)
                                                       .build())
                                   .rows(ROWS)
                                   .buildMMappedIndexFile();
    LEGACY_ROOT_ONLY_DEEP_STORAGE_DIR = writeRootOnlyCopy(
        DEEP_STORAGE_DIR,
        SHARED_TEMPORARY_FOLDER.newFolder("legacy_" + ThreadLocalRandom.current().nextInt()),
        false
    );
    LEGACY_ROOT_ONLY_NO_COLUMN_FILES_DEEP_STORAGE_DIR = writeRootOnlyCopy(
        DEEP_STORAGE_DIR,
        SHARED_TEMPORARY_FOLDER.newFolder("legacy_no_column_files_" + ThreadLocalRandom.current().nextInt()),
        true
    );
    EmittingLogger.registerEmitter(new NoopServiceEmitter());
  }

  /**
   * Writes a copy of the V10 segment in {@code sourceDir} to {@code targetDir} with every container re-tagged to the
   * root bundle, the layout of a legacy segment written before bundle names were recorded. Container offsets are
   * relative to the end of the header, so only the metadata changes.
   *
   * @param dropColumnFiles also drop the per-column file lists, which legacy segments predate, so prefetches fall back
   *                        to downloading whole bundles
   */
  private static File writeRootOnlyCopy(File sourceDir, File targetDir, boolean dropColumnFiles) throws IOException
  {
    final ObjectMapper mapper = TestHelper.makeJsonMapper();
    final byte[] source = Files.readAllBytes(new File(sourceDir, IndexIO.V10_FILE_NAME).toPath());
    Assertions.assertEquals(IndexIO.V10_VERSION, source[0]);
    Assertions.assertEquals(CompressionStrategy.NONE.getId(), source[1], "fixture metadata must be uncompressed");
    final int metadataLength = ByteBuffer.wrap(source, 2, Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).getInt();
    final int headerLength = 2 + Integer.BYTES + metadataLength;
    final SegmentFileMetadata metadata =
        mapper.readValue(source, 2 + Integer.BYTES, metadataLength, SegmentFileMetadata.class);
    final SegmentFileMetadata rootOnly = new SegmentFileMetadata(
        metadata.getContainers()
                .stream()
                .map(container -> new SegmentFileContainerMetadata(container.getStartOffset(), container.getSize(), null))
                .toList(),
        metadata.getFiles(),
        metadata.getInterval(),
        metadata.getColumnDescriptors(),
        dropColumnFiles ? null : metadata.getColumnFiles(),
        metadata.getProjections(),
        metadata.getBitmapEncoding()
    );
    final byte[] rootOnlyMetadata = mapper.writeValueAsBytes(rootOnly);
    try (OutputStream out = new FileOutputStream(new File(targetDir, IndexIO.V10_FILE_NAME))) {
      out.write(new byte[]{IndexIO.V10_VERSION, CompressionStrategy.NONE.getId()});
      out.write(ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(rootOnlyMetadata.length).array());
      out.write(rootOnlyMetadata);
      out.write(source, headerLength, source.length - headerLength);
    }
    return targetDir;
  }

  @BeforeEach
  void setup() throws IOException
  {
    jsonMapper = TestHelper.makeJsonMapper();
    jsonMapper.registerSubtypes(new NamedType(LocalLoadSpec.class, "local"));
    jsonMapper.registerSubtypes(new NamedType(PartialProjectionLoadSpec.class, PartialProjectionLoadSpec.TYPE));
    jsonMapper.registerSubtypes(new NamedType(CompositePartialLoadSpec.class, CompositePartialLoadSpec.TYPE));
    jsonMapper.registerSubtypes(new NamedType(PartialBaseTableLoadSpec.class, PartialBaseTableLoadSpec.TYPE));
    jsonMapper.registerSubtypes(new NamedType(PartialFullSegmentLoadSpec.class, PartialFullSegmentLoadSpec.TYPE));
    jsonMapper.registerModule(new SegmentizerModule());
    jsonMapper.registerModules(new LocalDataStorageDruidModule().getJacksonModules());
    jsonMapper.setInjectableValues(
        new InjectableValues.Std()
            .addValue(LocalDataSegmentPuller.class, new LocalDataSegmentPuller())
            .addValue(IndexIO.class, TestHelper.getTestIndexIO(jsonMapper, ColumnConfig.DEFAULT))
            .addValue(ObjectMapper.class, jsonMapper)
            .addValue(DataSegment.PruneSpecsHolder.class, DataSegment.PruneSpecsHolder.DEFAULT)
            .addValue(ExprMacroTable.class, TestExprMacroTable.INSTANCE)
    );

    cacheRoot = temporaryFolder.newFolder("cache_" + ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE));
  }

  @AfterEach
  void tearDown() throws InterruptedException
  {
    if (manager != null) {
      try {
        drainLoadingPool(manager);
      }
      finally {
        // Drop the segment to release rule-holds and unmount mmap'd bundle files before
        // TemporaryFolderExtension cleans up.
        // the cache directory. Without this, on some platforms the temp-dir cleanup fails on still-mapped files.
        try {
          manager.drop(partialWrapperSegment(List.of(AGG_BUNDLE)));
        }
        catch (Throwable ignored) {
          // best-effort — some tests never installed a rule on this segment
        }
        manager.shutdown();
      }
    }
  }

  /**
   * Waits for on-demand loads still running on {@code cacheManager}'s loading pool to finish. Closing an
   * {@link AcquireSegmentAction} does not interrupt a load that has already started, so the load can keep writing to
   * the cache directory (or deleting from it, once abandoned) while it is being cleaned up or reused by a restarted
   * manager. {@link SegmentLocalCacheManager#shutdown()} does not stop this pool, since the manager does not own it.
   */
  private static void drainLoadingPool(SegmentLocalCacheManager cacheManager) throws InterruptedException
  {
    final StorageLoadingThreadPool loadingPool = cacheManager.getLoadingThreadPool();
    if (loadingPool.isAvailable()) {
      final ExecutorService loadingExec = loadingPool.getExecutorService();
      loadingExec.shutdown();
      Assertions.assertTrue(
          loadingExec.awaitTermination(1, TimeUnit.MINUTES),
          "on-demand loads did not finish before shutdown"
      );
    }
  }

  /**
   * Shuts down {@code cacheManager} after {@link #drainLoadingPool draining} its loading pool. The manager is shut
   * down even if draining fails.
   */
  private static void shutdownManager(SegmentLocalCacheManager cacheManager) throws InterruptedException
  {
    try {
      drainLoadingPool(cacheManager);
    }
    finally {
      cacheManager.shutdown();
    }
  }

  @Test
  void testLoadInstallsRuleHoldsOnMetadataAndSelectedBundle() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    // The metadata entry now carries the rule state.
    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertTrue(metadata.isRuleHeld(), "rule must be applied to the metadata entry");
    Assertions.assertEquals(
        FINGERPRINT,
        metadata.getRuleFingerprint(SEGMENT_ID),
        "fingerprint must be stored on the entry"
    );
    // Metadata + selected bundle + its base parent are weak-reserved on the location; NOT static.
    final SegmentCacheEntryIdentifier metaId = new SegmentCacheEntryIdentifier(SEGMENT_ID);
    final PartialSegmentBundleCacheEntryIdentifier aggId =
        bundleId(SEGMENT_ID, AGG_BUNDLE);
    final PartialSegmentBundleCacheEntryIdentifier baseId =
        bundleId(SEGMENT_ID, Projections.BASE_TABLE_PROJECTION_NAME);
    Assertions.assertTrue(location.isWeakReserved(metaId), "metadata entry should be weak-reserved");
    Assertions.assertTrue(location.isWeakReserved(aggId), "selected bundle should be weak-reserved");
    Assertions.assertTrue(location.isWeakReserved(baseId), "base dependency should be weak-reserved");
    Assertions.assertFalse(location.isReserved(metaId), "metadata entry should NOT be in staticCacheEntries");
    Assertions.assertFalse(location.isReserved(aggId), "selected bundle should NOT be in staticCacheEntries");
  }

  @Test
  void testLoadBaseTableWrapperHoldsOnlyTheBaseBundle() throws Exception
  {
    // What a projection matcher emits when none of its projections are on the segment. This fixture is unclustered,
    // so the base table is the single __base bundle and none of the projections come along for the ride. The
    // clustered branch (every __base$* group) is covered in PartialBaseTableLoadSpecTest.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(baseTableWrapperSegment());

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertTrue(metadata.isRuleHeld(), "rule must be applied to the metadata entry");
    Assertions.assertEquals(PartialBaseTableLoadSpec.FINGERPRINT, metadata.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertTrue(
        metadata.isBundleRuleHeld(Projections.BASE_TABLE_PROJECTION_NAME),
        "__base should be rule-held by a base-table load"
    );

    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper, "metadata mount should produce a file mapper");
    Assertions.assertTrue(
        mapper.isBundleFullyDownloaded(Projections.BASE_TABLE_PROJECTION_NAME),
        "__base must be fully downloaded eagerly"
    );

    for (String projectionBundle : List.of(AGG_BUNDLE, OTHER_AGG_BUNDLE)) {
      Assertions.assertFalse(
          location.isWeakReserved(bundleId(SEGMENT_ID, projectionBundle)),
          "projection bundle[" + projectionBundle + "] must not be reserved by a base-table load"
      );
    }
  }

  @Test
  void testLoadFullSegmentWrapperHoldsEveryBundle() throws Exception
  {
    // What CannotMatchBehavior.FULL_LOAD emits. Unlike dispatching with no wrapper — which on a virtual-storage
    // historical only makes the segment available on demand — this pins every bundle up front.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(fullSegmentWrapperSegment());

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertTrue(metadata.isRuleHeld(), "rule must be applied to the metadata entry");
    Assertions.assertEquals(PartialFullSegmentLoadSpec.FINGERPRINT, metadata.getRuleFingerprint(SEGMENT_ID));

    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper, "metadata mount should produce a file mapper");
    for (String bundleName : List.of(Projections.BASE_TABLE_PROJECTION_NAME, AGG_BUNDLE, OTHER_AGG_BUNDLE)) {
      Assertions.assertTrue(
          metadata.isBundleRuleHeld(bundleName),
          "bundle[" + bundleName + "] should be rule-held by a full-segment load"
      );
      Assertions.assertTrue(
          mapper.isBundleFullyDownloaded(bundleName),
          "bundle[" + bundleName + "] must be fully downloaded eagerly"
      );
    }
    // Nothing on the segment was left out: not just the three bundles named above, but every bundle the file carries.
    for (String bundleName : PartialSegmentBundleCacheEntry.bundleNames(mapper)) {
      Assertions.assertTrue(
          metadata.isBundleRuleHeld(bundleName),
          "bundle[" + bundleName + "] present on the segment but not rule-held"
      );
    }
  }

  @Test
  void testLoadCompositeWrapperInstallsRuleHoldsOnUnionOfMemberBundles() throws Exception
  {
    // A partialComposite wrapper must survive the whole historical-side path: materialize each member with the
    // composite's delegate spliced in, union their bundles, then rule-hold and eagerly download every one. Cross-scheme
    // unions (projections + cluster groups) are covered by CompositePartialLoadSpecTest; here both members are
    // projections because this fixture is not clustered.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    final String compositeFingerprint = "v1:composite-bundle-test";

    manager.load(compositeWrapperSegment(List.of(AGG_BUNDLE, OTHER_AGG_BUNDLE), compositeFingerprint));

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertTrue(metadata.isRuleHeld(), "rule must be applied to the metadata entry");
    Assertions.assertEquals(compositeFingerprint, metadata.getRuleFingerprint(SEGMENT_ID));

    // Every member's bundle is rule-held: the union, not just the first member's selection.
    for (String bundleName : List.of(AGG_BUNDLE, OTHER_AGG_BUNDLE)) {
      Assertions.assertTrue(
          metadata.isBundleRuleHeld(bundleName),
          "bundle[" + bundleName + "] should be rule-held by the composite rule"
      );
    }
    // __base is reserved as a mount-time dependency of both members rather than by a rule hold of its own.
    Assertions.assertFalse(
        metadata.isBundleRuleHeld(Projections.BASE_TABLE_PROJECTION_NAME),
        "__base is a mount-time dependency, not a rule-selected bundle"
    );
    for (String bundleName : List.of(AGG_BUNDLE, OTHER_AGG_BUNDLE, Projections.BASE_TABLE_PROJECTION_NAME)) {
      Assertions.assertTrue(
          location.isWeakReserved(bundleId(SEGMENT_ID, bundleName)),
          "bundle[" + bundleName + "] should be weak-reserved by the composite rule"
      );
    }

    // Eager downloads completed before load() returned, for both members and the shared dependency.
    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper, "metadata mount should produce a file mapper");
    for (String bundleName : List.of(AGG_BUNDLE, OTHER_AGG_BUNDLE, Projections.BASE_TABLE_PROJECTION_NAME)) {
      Assertions.assertTrue(
          mapper.isBundleFullyDownloaded(bundleName),
          "bundle[" + bundleName + "] must be fully downloaded eagerly"
      );
    }
  }

  @Test
  void testLoadCompositeWrapperWithOverlappingMembersHoldsBundleOnce() throws Exception
  {
    // Two members selecting the same projection: getSelectedBundleNames dedupes, so this must behave exactly like a
    // single selection rather than double-holding or failing.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(compositeWrapperSegment(List.of(AGG_BUNDLE, AGG_BUNDLE), "v1:composite-overlap-test"));

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertTrue(metadata.isBundleRuleHeld(AGG_BUNDLE));
    Assertions.assertFalse(
        location.isWeakReserved(bundleId(SEGMENT_ID, OTHER_AGG_BUNDLE)),
        "unselected bundle must not be reserved"
    );
  }

  @Test
  void testLoadDoesNotReserveNonSelectedBundles() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    final PartialSegmentBundleCacheEntryIdentifier otherAggId =
        bundleId(SEGMENT_ID, OTHER_AGG_BUNDLE);
    Assertions.assertFalse(
        location.isWeakReserved(otherAggId),
        "non-selected bundle must not be reserved by loadPartial"
    );
    Assertions.assertNull(
        location.getCacheEntry(otherAggId),
        "non-selected bundle must not be in the cache at all after load"
    );
  }

  @Test
  void testLoadEagerlyDownloadsSelectedBundleContainers() throws Exception
  {
    // ensureBundleDownloaded should be a no-op after load — the eager-download pool task already downloaded the
    // bundle.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper, "metadata mount should produce a file mapper");
    final long downloadedBefore = mapper.getDownloadedBytes();
    mapper.ensureBundleDownloaded(AGG_BUNDLE);
    Assertions.assertEquals(
        downloadedBefore,
        mapper.getDownloadedBytes(),
        "ensureBundleDownloaded must be a no-op — the eager task already downloaded the bundle"
    );
  }

  @Test
  void testLoadEagerlyDownloadsBaseDependencyOfSelectedProjection() throws Exception
  {
    // when the rule selects a projection bundle, __base is an implicit mount-time dependency (parent hold + sparse
    // allocation) but its container bytes are NOT downloaded by ensureBundleDownloaded(projection).
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper, "metadata mount should produce a file mapper");
    Assertions.assertTrue(
        mapper.isBundleFullyDownloaded(Projections.BASE_TABLE_PROJECTION_NAME),
        "base dependency of the selected projection must be fully downloaded eagerly, not just sparse-mounted"
    );
  }

  @Test
  void testLoadPartialReturnsDataSegmentAndLoadProfileWithRealizedBytes() throws Exception
  {
    // load() on the partial-load path returns a DataSegmentAndLoadProfile carrying a PartialLoadProfile.forLoaded with
    // the actual on-disk footprint. Under a projection rule, that footprint is metadata header + rule-selected
    // projection bundle + __base (transitive dependency pinned via the projection's parent-hold). Anything less
    // would under-report to the coordinator: the historical downloads __base as part of the rule (see
    // awaitEagerDownloadsOrClearRule's dep expansion), so its bytes belong in the announcement's loadedBytes.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    final DataSegment loaded = manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    Assertions.assertInstanceOf(
        DataSegmentAndLoadProfile.class,
        loaded,
        "load on the partial-rule path must return a DataSegmentAndLoadProfile so the announcer can report actual footprint"
    );
    final PartialLoadProfile profile = ((DataSegmentAndLoadProfile) loaded).profile();
    Assertions.assertEquals(FINGERPRINT, profile.fingerprint(), "profile's fingerprint must match the applied rule");

    // Sum the parts we expect: metadata + AGG_BUNDLE (rule-selected) + __base (transitive dep).
    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    final PartialSegmentBundleCacheEntry aggEntry = location.getCacheEntry(
        bundleId(SEGMENT_ID, AGG_BUNDLE)
    );
    final PartialSegmentBundleCacheEntry baseEntry = location.getCacheEntry(
        bundleId(SEGMENT_ID, Projections.BASE_TABLE_PROJECTION_NAME)
    );
    Assertions.assertNotNull(aggEntry, "rule-selected projection bundle should be present");
    Assertions.assertNotNull(baseEntry, "transitive __base dependency should be present");
    final long expectedRealizedBytes = metadata.getSize() + aggEntry.getSize() + baseEntry.getSize();

    Assertions.assertEquals(
        Long.valueOf(expectedRealizedBytes),
        profile.loadedBytes(),
        "profile's loadedBytes must include metadata + rule-selected projection + __base dependency; missing any of "
        + "these would under-report the on-disk footprint to the coordinator"
    );
    Assertions.assertTrue(
        baseEntry.getSize() > 0,
        "sanity check: __base's size should be non-zero (so the dep-inclusion assertion is meaningful)"
    );
  }
  @Test
  void testRealizedBytesIncludesPinnedBaseDependency() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    final long metadataBytes = metadata.getSize();
    final long aggBytes = bundleEntry(location, AGG_BUNDLE).getSize();
    final long baseBytes = bundleEntry(location, Projections.BASE_TABLE_PROJECTION_NAME).getSize();

    Assertions.assertTrue(baseBytes > 0, "base dependency must occupy real on-disk bytes");

    final long realized = metadata.getRealizedBytes(SEGMENT_ID);

    Assertions.assertEquals(
        metadataBytes + aggBytes + baseBytes,
        realized,
        StringUtils.format(
            "realizedBytes must include the pinned __base dependency: metadata=%d + selected=%d + base=%d = %d, "
            + "but got %d (short by %d, exactly the base footprint)",
            metadataBytes, aggBytes, baseBytes, metadataBytes + aggBytes + baseBytes,
            realized, (metadataBytes + aggBytes + baseBytes) - realized
        )
    );
  }

  @Test
  void testRealizedBytesCountsSharedBaseDependencyOnce() throws Exception
  {
    // Two projections in a single rule both pin the same __base. The base bytes must be counted exactly once.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE, OTHER_AGG_BUNDLE)));

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    final long metadataBytes = metadata.getSize();
    final long aggBytes = bundleEntry(location, AGG_BUNDLE).getSize();
    final long otherBytes = bundleEntry(location, OTHER_AGG_BUNDLE).getSize();
    final long baseBytes = bundleEntry(location, Projections.BASE_TABLE_PROJECTION_NAME).getSize();

    Assertions.assertEquals(
        metadataBytes + aggBytes + otherBytes + baseBytes,
        metadata.getRealizedBytes(SEGMENT_ID),
        "realizedBytes must include the shared __base exactly once across both dependent projections"
    );
  }

  @Test
  void testLoadWithoutVirtualStorageDoesNotInstallRuleHolds() throws Exception
  {
    // virtualStorage=false: partial-load rules aren't a concept here. load() takes the eager full-load path (via
    // PartialLoadSpec.loadSegment → the materialized inner LocalLoadSpec), and no rule state is created.
    manager = makeManager(false, false);
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));
    Assertions.assertNull(
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "no rule state on the eager path"
    );
  }

  @Test
  void testLoadWithPartialsDisabledIsNoop() throws Exception
  {
    manager = makeManager(true, false);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    Assertions.assertNull(
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "with partial downloads disabled, loadPartial must not run"
    );
    Assertions.assertFalse(
        location.isWeakReserved(new SegmentCacheEntryIdentifier(SEGMENT_ID)),
        "with partial downloads disabled, no reservation should be installed at load time"
    );
  }

  @Test
  void testSameFingerprintReIssueIsIdempotent() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));
    final PartialSegmentMetadataCacheEntry firstMeta = weakReservedMetadata(location, SEGMENT_ID);

    // Second load with the same fingerprint must be idempotent — same metadata entry, unchanged rule state.
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));
    final PartialSegmentMetadataCacheEntry secondMeta = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertSame(firstMeta, secondMeta, "same-fingerprint re-issue must not create a new metadata entry");
    Assertions.assertEquals(
        FINGERPRINT,
        secondMeta.getRuleFingerprint(SEGMENT_ID),
        "fingerprint unchanged after re-issue"
    );
  }

  @Test
  void testRuleChangeSwapsHoldsWithoutDroppingSharedMetadata() throws Exception
  {
    // Same segment, different fingerprint: the rule's bundle selection changes but the underlying metadata entry is
    // the same weak entry (its self-hold is never released during the swap; only bundle rule-holds diff).
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE), "v1:rule-original"));
    final PartialSegmentMetadataCacheEntry meta = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertEquals("v1:rule-original", meta.getRuleFingerprint(SEGMENT_ID));

    manager.load(partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), "v2:rule-updated"));

    // Metadata entry is the SAME instance across the swap.
    final PartialSegmentMetadataCacheEntry metaAfter = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertSame(meta, metaAfter, "rule change must reuse the underlying metadata entry");
    Assertions.assertEquals("v2:rule-updated", metaAfter.getRuleFingerprint(SEGMENT_ID), "fingerprint must swap");
    // New rule's bundle is rule-held.
    Assertions.assertTrue(
        location.isWeakReserved(bundleId(SEGMENT_ID, OTHER_AGG_BUNDLE)),
        "new rule's bundle should be reserved"
    );
    Assertions.assertFalse(metaAfter.isBundleRuleHeld(AGG_BUNDLE));
  }

  @Test
  void testRuleSwapRewritesInfoFileOnDisk() throws Exception
  {
    // findOrReservePartial returns the existing entry on a rule swap, make sure we rewrite the
    // info file.
    manager = makeManager(true, true);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE), "v1:rule-original"));
    manager.load(partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), "v2:rule-updated"));

    final File infoDir = new File(cacheRoot, "info_dir");
    final File infoFile = new File(infoDir, SEGMENT_ID.toString());
    Assertions.assertTrue(infoFile.exists(), "info file must exist after loadPartial");
    final DataSegment onDisk = jsonMapper.readValue(infoFile, DataSegment.class);
    Assertions.assertEquals(
        "v2:rule-updated",
        onDisk.getLoadSpec().get("fingerprint"),
        "info file on disk must carry the latest rule's fingerprint after a swap, not the prior rule's"
    );
    Assertions.assertEquals(
        List.of(OTHER_AGG_BUNDLE),
        onDisk.getLoadSpec().get("projections"),
        "info file on disk must carry the latest rule's projection selection"
    );
  }

  @Test
  void testFullLoadRequestReleasesRuleAndRewritesInfoFile() throws Exception
  {
    // An unwrapped load request for a segment held under a rule is the coordinator asking for the whole segment again.
    // The rule's holds have to come off, so the pinned parts become evictable like any other virtual-storage full load,
    // and the info file has to stop describing the rule so a restart doesn't reinstate it.
    manager = makeManager(true, true);
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));
    Assertions.assertEquals(FINGERPRINT, manager.getRuleFingerprintForSegment(SEGMENT_ID));

    manager.load(plainSegment());

    Assertions.assertNull(
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "a full load request must release the applied rule"
    );
    final File infoFile = new File(new File(cacheRoot, "info_dir"), SEGMENT_ID.toString());
    final DataSegment onDisk = jsonMapper.readValue(infoFile, DataSegment.class);
    Assertions.assertFalse(
        PartialLoadSpec.detectPartialLoadSpec(onDisk.getLoadSpec()),
        "info file on disk must no longer carry a partial-load wrapper"
    );
  }

  @Test
  void testFullLoadRequestFailsWhenTheInfoFileCannotBeRewritten() throws Exception
  {
    // The release has to reach disk or not happen at all: an unwrapped request announces as a full load either way, so
    // a rule released only in memory would leave the coordinator recording a replica with no profile while a restart
    // reinstates the rule. Failing the load instead sends the historical down its drop path, which cleans both up.
    manager = makeManager(true, true);
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

    final File infoDir = new File(cacheRoot, "info_dir");
    Assertions.assertTrue(infoDir.setReadOnly(), "test setup must be able to make the info dir read-only");
    try {
      Assertions.assertThrows(
          SegmentLoadingException.class,
          () -> manager.load(plainSegment())
      );
      Assertions.assertEquals(
          FINGERPRINT,
          manager.getRuleFingerprintForSegment(SEGMENT_ID),
          "the rule must still be applied when the release could not be persisted"
      );
    }
    finally {
      Assertions.assertTrue(infoDir.setWritable(true), "test teardown must restore write permission");
    }
  }

  @Test
  void testRestartAfterFullLoadRequestDoesNotReinstateRule() throws Exception
  {
    // The released rule has to stay released across a restart: bootstrap reads the rewritten info file, so it restores
    // the partial layout that is still on disk without reapplying the rule, and announces no profile for it.
    manager = makeManager(true, true);
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));
    manager.load(plainSegment());
    shutdownManager(manager);
    manager = null;

    final SegmentLocalCacheManager restarted = makeManager(true, true);
    try {
      final DataSegment cached = restarted.getCachedSegments()
                                          .stream()
                                          .filter(s -> s.getId().equals(SEGMENT_ID))
                                          .findFirst()
                                          .orElse(null);
      Assertions.assertNotNull(cached, "restarted historical must rediscover the segment via its info file");

      final DataSegment bootstrapped = restarted.bootstrap(cached, SegmentLazyLoadFailCallback.NOOP);

      Assertions.assertNull(
          restarted.getRuleFingerprintForSegment(SEGMENT_ID),
          "bootstrap must not reapply a rule that a full load request released"
      );
      Assertions.assertFalse(
          bootstrapped instanceof DataSegmentAndLoadProfile,
          "bootstrap must not announce a partial-load profile for a released rule"
      );
    }
    finally {
      shutdownManager(restarted);
    }
  }

  @Test
  void testDropClearsRule() throws Exception
  {
    manager = makeManager(true, true);
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));
    Assertions.assertNotNull(manager.getRuleFingerprintForSegment(SEGMENT_ID));

    manager.drop(partialWrapperSegment(List.of(AGG_BUNDLE)));

    Assertions.assertNull(
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "drop must clear the rule state on the metadata entry"
    );
  }

  @Test
  void testRangeReaderNullDropsPriorRule() throws Exception
  {
    // Prior rule installed. Second load with a wrapper whose delegate can't produce a range reader releases the rule
    // via clearRule so subsequent queries fall through to weak-full-load semantics.
    manager = makeManager(true, true);
    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE), "v1:rule-original"));
    Assertions.assertNotNull(manager.getRuleFingerprintForSegment(SEGMENT_ID));

    manager.load(partialWrapperSegmentWithNullRangeReader(List.of(AGG_BUNDLE), "v2:rule-updated"));

    Assertions.assertNull(
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "null range reader must clear the prior rule"
    );
  }

  @Test
  void testRangeReaderNullNoopWhenNoPriorRule() throws Exception
  {
    // No prior rule, no range reader → no rule installed, but also no failure. Segment simply doesn't get a rule;
    // a later query would drive weak-full-load via the on-demand path.
    manager = makeManager(true, true);
    manager.load(partialWrapperSegmentWithNullRangeReader(List.of(AGG_BUNDLE), "v1:rule-noop"));
    Assertions.assertNull(manager.getRuleFingerprintForSegment(SEGMENT_ID));
  }

  @Test
  void testRangeReaderNullDoesNotDisturbANonPartialEntry() throws Exception
  {
    // A non-partial cache entry sits at this segment id and the coordinator asks for a rule this historical cannot
    // honor. Giving up on the rule must leave that entry alone: it is not going to be replaced by a partial one, so
    // there is nothing to clear out of the way, and discarding its cached data would buy nothing. Evicting it used
    // to be attempted before the range-reader check, which both destroyed cache for nothing when the entry was
    // unheld and failed the load outright when it was held, as it is here.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    final SegmentCacheEntryIdentifier id = new SegmentCacheEntryIdentifier(SEGMENT_ID);

    final DataSegment noRangeReader =
        partialWrapperSegmentWithNullRangeReader(List.of(AGG_BUNDLE), "v1:cannot-honor");
    // An on-demand acquire of a segment whose load spec cannot range-read registers a non-partial entry, held for
    // as long as the action is open.
    final AcquireSegmentAction inFlightQuery = manager.acquireSegment(noRangeReader, AcquireMode.PARTIAL);
    try {
      Assertions.assertNotNull(
          location.getCacheEntry(id),
          "precondition: an in-flight on-demand acquire holds a non-partial entry"
      );

      manager.load(noRangeReader);

      Assertions.assertNotNull(location.getCacheEntry(id), "the non-partial entry is untouched");
      Assertions.assertNull(manager.getRuleFingerprintForSegment(SEGMENT_ID), "and no rule is applied");
    }
    finally {
      inFlightQuery.close();
    }
  }

  @Test
  void testLoadFailureLeavesNoRuleApplied() throws Exception
  {
    // Wrapper referring to a non-existent projection — wrapper.getSelectedBundleNames throws before applyRule fires.
    // In the v2 design there is no rollback-nuke of the partial dir on failure; the transient hold releases and the
    // now-unheld weak metadata entry becomes SIEVE-eligible naturally (info-file cleanup fires via the entry's
    // onUnmount hook when SIEVE eventually reclaims it). The important correctness invariant is: no stranded rule
    // state, no partial rule fingerprint applied.
    manager = makeManager(true, true);
    final DataSegment segment = partialWrapperSegment(List.of("does_not_exist"));

    final Throwable thrown = Assertions.assertThrows(
        Throwable.class,
        () -> manager.load(segment)
    );
    Assertions.assertTrue(
        thrown.getMessage() != null && thrown.getMessage().contains("does not contain projection[does_not_exist]")
        || thrown.getCause() != null
           && thrown.getCause().getMessage().contains("does not contain projection[does_not_exist]"),
        "unexpected throwable: " + thrown
    );
    Assertions.assertNull(
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "failed load must not leave a rule applied on the metadata entry"
    );
  }

  @Test
  void testFailedEagerDownloadRestoresThePriorRule() throws Exception
  {
    // A reload whose eager downloads fail must put the PRIOR rule back rather than clear the rule outright. The
    // historical keeps serving the replica and keeps announcing the prior profile (the failed load never announces a
    // new one), so the coordinator has to still find that profile's bundles pinned; clearing would leave the replica
    // advertising a footprint it no longer holds, with every bundle of it evictable.
    final StorageLoadingThreadPool loadingPool = StorageLoadingThreadPool.createFromConfig(
        SegmentLoaderConfig.builder()
                           .locations(List.of(new StorageLocationConfig(cacheRoot, 1024L * 1024L * 1024L, null)))
                           .virtualStorage(true)
                           .virtualStoragePartialDownloadsEnabled(true)
                           .build()
    );
    manager = makeManagerAtLocations(true, true, List.of(cacheRoot), loadingPool);
    final StorageLocation location = manager.getLocations().get(0);

    manager.load(partialWrapperSegment(List.of(AGG_BUNDLE), "v1:rule-original"));
    final PartialSegmentMetadataCacheEntry meta = weakReservedMetadata(location, SEGMENT_ID);
    Assertions.assertEquals("v1:rule-original", meta.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertTrue(meta.isBundleRuleHeld(AGG_BUNDLE));

    // Stopping the loading pool makes every eager download for the new rule's bundle fail to even be submitted.
    loadingPool.stop();

    Assertions.assertThrows(
        SegmentLoadingException.class,
        () -> manager.load(partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), "v2:rule-updated"))
    );

    Assertions.assertEquals(
        "v1:rule-original",
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "a failed reload must restore the prior rule's fingerprint, not clear it"
    );
    Assertions.assertTrue(
        meta.isBundleRuleHeld(AGG_BUNDLE),
        "the prior rule's bundle must still be pinned after the failed reload"
    );
    Assertions.assertTrue(
        location.isWeakReserved(bundleId(SEGMENT_ID, AGG_BUNDLE)),
        "the prior rule's bundle must never have been unreserved during the attempt, so it was never evictable"
    );
    Assertions.assertFalse(
        meta.isBundleRuleHeld(OTHER_AGG_BUNDLE),
        "the attempted rule's bundle must not be left pinned"
    );
  }

  @Test
  void testRestartAfterFailedReloadReappliesThePriorRuleNotTheFailedOne() throws Exception
  {
    // The durable half of the rollback. A failed reload restores the prior rule in memory and the replica keeps
    // announcing it, so the info file has to still describe that rule too. If it described the rule that just
    // failed, a restart would reapply it from disk, and a second failure there takes the replica down entirely:
    // SegmentManager.loadSegmentOnBootstrap drops on failure and the segment never gets announced.
    final StorageLoadingThreadPool loadingPool = StorageLoadingThreadPool.createFromConfig(
        SegmentLoaderConfig.builder()
                           .locations(List.of(new StorageLocationConfig(cacheRoot, 1024L * 1024L * 1024L, null)))
                           .virtualStorage(true)
                           .virtualStoragePartialDownloadsEnabled(true)
                           .build()
    );
    final SegmentLocalCacheManager beforeRestart =
        makeManagerAtLocations(true, true, List.of(cacheRoot), loadingPool);
    try {
      beforeRestart.load(partialWrapperSegment(List.of(AGG_BUNDLE), "v1:rule-original"));
      Assertions.assertEquals("v1:rule-original", beforeRestart.getRuleFingerprintForSegment(SEGMENT_ID));

      loadingPool.stop();
      Assertions.assertThrows(
          SegmentLoadingException.class,
          () -> beforeRestart.load(partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), "v2:rule-updated"))
      );
      Assertions.assertEquals(
          "v1:rule-original",
          beforeRestart.getRuleFingerprintForSegment(SEGMENT_ID),
          "precondition: the failed reload rolled the in-memory rule back"
      );
    }
    finally {
      shutdownManager(beforeRestart);
    }

    // Restart over the same cache directory.
    manager = makeManager(true, true);
    final List<DataSegment> cached = manager.getCachedSegments();
    final DataSegment rediscovered = cached.stream()
                                           .filter(s -> s.getId().equals(SEGMENT_ID))
                                           .findFirst()
                                           .orElseThrow();
    Assertions.assertEquals(
        "v1:rule-original",
        rediscovered.getLoadSpec().get("fingerprint"),
        "the persisted load spec must describe the rule the replica is serving under, not the failed one"
    );

    manager.bootstrap(rediscovered, SegmentLazyLoadFailCallback.NOOP);
    Assertions.assertEquals(
        "v1:rule-original",
        manager.getRuleFingerprintForSegment(SEGMENT_ID),
        "bootstrap must reapply the prior rule, not the one that failed"
    );
    Assertions.assertTrue(
        manager.getLocations().get(0).isWeakReserved(
            bundleId(SEGMENT_ID, AGG_BUNDLE)
        ),
        "and pin that rule's bundle"
    );
  }

  @Test
  void testBootstrapReinstallsRuleHoldsFromPersistedInfoFile() throws Exception
  {
    // on historical restart, getCachedSegments+bootstrap must reapply the rule using the persisted DataSegment's
    // loadSpec (the wire-form PartialLoadSpec is stored in the info file), so a rule-pinned segment is protected from
    // eviction as soon as bootstrap completes
    manager = makeManager(true, true);
    final DataSegment segment = partialWrapperSegment(List.of(AGG_BUNDLE));

    manager.load(segment);
    Assertions.assertEquals(FINGERPRINT, manager.getRuleFingerprintForSegment(SEGMENT_ID));
    shutdownManager(manager);
    manager = null;

    // Fresh manager over the same cacheRoot — simulates a restart.
    final SegmentLocalCacheManager restarted = makeManager(true, true);
    try {
      final List<DataSegment> cached = restarted.getCachedSegments();
      Assertions.assertTrue(
          cached.stream().anyMatch(s -> s.getId().equals(SEGMENT_ID)),
          "restarted historical must rediscover the segment via its info file"
      );

      restarted.bootstrap(segment, SegmentLazyLoadFailCallback.NOOP);

      // Fingerprint round-trips through the info file → wrapper → applyRule.
      Assertions.assertEquals(
          FINGERPRINT,
          restarted.getRuleFingerprintForSegment(SEGMENT_ID),
          "bootstrap must reapply the persisted PartialLoadSpec wrapper's fingerprint"
      );
      // Selected bundle + its base dependency are held after bootstrap restore (they were on disk and got
      // restored by the metadata mount's own bundle restore, which registers them with the metadata; applyRule picks
      // up their rule-holds from the linkedBundles state).
      final StorageLocation loc = restarted.getLocations().get(0);
      Assertions.assertTrue(
          loc.isWeakReserved(bundleId(SEGMENT_ID, AGG_BUNDLE)),
          "selected bundle must be reserved after bootstrap reapply"
      );
      Assertions.assertTrue(
          loc.isWeakReserved(
              bundleId(SEGMENT_ID, Projections.BASE_TABLE_PROJECTION_NAME)
          ),
          "base dependency must be reserved after bootstrap reapply"
      );
    }
    finally {
      shutdownManager(restarted);
    }
  }

  @Test
  void testReserveMkdirpFailureFallsThroughToNextLocation() throws Exception
  {
    // Setup: writable first (so info_dir defaults there), read-only second, dummy reservation on writable so
    // LeastBytesUsed picks the read-only location first. mkdirp on read-only fails → release + continue to writable.
    final File writable = temporaryFolder.newFolder(
        "loc_rw_" + ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE)
    );
    final File readOnly = temporaryFolder.newFolder(
        "loc_ro_" + ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE)
    );
    manager = makeManagerAtLocations(true, true, List.of(writable, readOnly));

    // Bump writable's usage so LeastBytesUsed picks readOnly first.
    final SegmentId dummy = SegmentId.of("dummy", Intervals.of("2020/2021"), "v", 0);
    final CacheEntry filler = stubCacheEntry(new SegmentCacheEntryIdentifier(dummy), 4096L);
    final StorageLocation.ReservationHold<CacheEntry> fillerHold =
        manager.getLocations().get(0).addWeakReservationHold(filler.getId(), () -> filler);
    Assertions.assertNotNull(fillerHold);
    filler.mount(manager.getLocations().get(0));
    fillerHold.close();
    Assertions.assertTrue(readOnly.setReadOnly(), "test setup must be able to make readOnly location read-only");
    try {
      manager.load(partialWrapperSegment(List.of(AGG_BUNDLE)));

      Assertions.assertFalse(
          new File(readOnly, SEGMENT_ID.toString()).exists(),
          "read-only location must NOT receive the segment"
      );
      Assertions.assertTrue(
          new File(writable, SEGMENT_ID.toString()).isDirectory(),
          "load must fall through to the writable location"
      );
      Assertions.assertNotNull(manager.getRuleFingerprintForSegment(SEGMENT_ID));
    }
    finally {
      Assertions.assertTrue(readOnly.setWritable(true), "test teardown must restore write permission");
    }
  }

  @Test
  void testLoadReusesExistingWeakEntryHeldByConcurrentQuery() throws Exception
  {
    // A concurrent query is holding a weak metadata entry from an on-demand acquire when the coordinator issues a
    // partial-load rule for the same segment. loadPartial must reuse that entry — addWeakReservationHoldIfExists
    // adds another party to the same phaser rather than installing a fresh entry alongside.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    final SegmentCacheEntryIdentifier id = new SegmentCacheEntryIdentifier(SEGMENT_ID);

    final DataSegment segment = partialWrapperSegment(List.of(AGG_BUNDLE));
    final File partialDir = new File(cacheRoot, SEGMENT_ID.toString());
    FileUtils.mkdirp(partialDir);
    final PartialSegmentMetadataCacheEntry preExisting = new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        partialDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        new DirectoryBackedRangeReader(DEEP_STORAGE_DIR),
        jsonMapper,
        null,
        16L * 1024L * 1024L,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
    final StorageLocation.ReservationHold<PartialSegmentMetadataCacheEntry> queryHold =
        location.addWeakReservationHold(id, () -> preExisting);
    Assertions.assertNotNull(queryHold, "precondition: on-demand-style weak reserve must succeed");
    try {
      Assertions.assertTrue(location.isWeakReserved(id));

      manager.load(segment);

      // The rule hold reuses the pre-existing entry — same instance across the load.
      final PartialSegmentMetadataCacheEntry ruleHeld = weakReservedMetadata(location, SEGMENT_ID);
      Assertions.assertSame(
          preExisting,
          ruleHeld,
          "loadPartial must add its hold to the pre-existing weak entry, not install a fresh one"
      );
      Assertions.assertNotNull(manager.getRuleFingerprintForSegment(SEGMENT_ID));
    }
    finally {
      queryHold.close();
    }
  }

  @Test
  void testRuleHeldAcquireServesOnlySelectedBundles() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    final DataSegment segment = partialWrapperSegment(List.of(OTHER_AGG_BUNDLE));
    manager.load(segment);
    final long loadsAfterRule = location.getWeakStats().getLoadCount();

    try (AcquireSegmentAction action = manager.acquireSegment(segment, AcquireMode.PARTIAL_RULE_HELD)) {
      action.await();
      try (Segment acquired = action.release().getSegment().orElseThrow()) {
        Assertions.assertInstanceOf(PartialQueryableIndexSegment.class, acquired);
        Assertions.assertEquals(2, countRows(acquired, COUNT_BY_DIM1), "served from the selected projection");
        // only the unselected projection has the sum, and the base table fallback is resident (as a dependency of the
        // selected projection) but was not selected itself
        Assertions.assertEquals(0, countRows(acquired, SUM_BY_DIM1));
        Assertions.assertEquals(0, countRows(acquired, CursorBuildSpec.FULL_SCAN));
      }
    }

    // the cached fast path is restricted the same way
    final Segment cached = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL_RULE_HELD).orElseThrow();
    try (cached) {
      Assertions.assertEquals(2, countRows(cached, COUNT_BY_DIM1));
      Assertions.assertEquals(0, countRows(cached, SUM_BY_DIM1));
    }

    Assertions.assertNull(
        location.getCacheEntry(bundleId(SEGMENT_ID, AGG_BUNDLE)),
        "the unselected projection must never be loaded"
    );
    Assertions.assertEquals(loadsAfterRule, location.getWeakStats().getLoadCount(), "nothing new was loaded");
  }

  @Test
  void testRuleHeldAcquireDownloadsSelectedBundleOnDemand() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    final PartialSegmentBundleCacheEntryIdentifier aggId =
        bundleId(SEGMENT_ID, AGG_BUNDLE);

    // mount the metadata the way an on-demand query would, then select a bundle that has not been loaded, as the rule
    // state looks while a rule's eager downloads are still running
    try (AcquireSegmentAction action = manager.acquireSegment(plainSegment(), AcquireMode.PARTIAL)) {
      action.await();
      action.release().getSegment().orElseThrow().close();
    }
    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    metadata.applyRule(SEGMENT_ID, FINGERPRINT, Set.of(AGG_BUNDLE));
    Assertions.assertNull(location.getCacheEntry(aggId), "precondition: the selected bundle is not loaded yet");

    final Segment cached = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL_RULE_HELD).orElseThrow();
    try (cached) {
      Assertions.assertEquals(2, countRows(cached, SUM_BY_DIM1));
      Assertions.assertEquals(0, countRows(cached, CursorBuildSpec.FULL_SCAN), "the base table was not selected");
    }
    Assertions.assertTrue(location.isWeakReserved(aggId), "the selected bundle was loaded on demand");
  }

  @Test
  void testRuleHeldReferenceServesTheRuleOfTheRequestedSegment() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    // more segment ids for the entry of SEGMENT_ID to act on behalf of, as it would for copies of the segment that have
    // the same files under a new version
    final SegmentId secondId = SegmentId.of("test", Intervals.of("2025/2026"), "v2", 0);
    final SegmentId idWithoutRule = SegmentId.of("test", Intervals.of("2025/2026"), "v3", 0);

    try (AcquireSegmentAction action = manager.acquireSegment(plainSegment(), AcquireMode.PARTIAL)) {
      action.await();
      action.release().getSegment().orElseThrow().close();
    }
    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    metadata.applyRule(SEGMENT_ID, FINGERPRINT, Set.of(AGG_BUNDLE));
    metadata.applyRule(secondId, "v1:rule-of-second-segment", Set.of(OTHER_AGG_BUNDLE));
    try {
      // each reference reports the id it was requested for, and serves what the rule of that segment selects
      try (Segment first = metadata.acquireRuleHeldReference(SEGMENT_ID, null).orElseThrow()) {
        Assertions.assertEquals(SEGMENT_ID, first.getId());
        Assertions.assertEquals(2, countRows(first, SUM_BY_DIM1));
      }
      try (Segment second = metadata.acquireRuleHeldReference(secondId, null).orElseThrow()) {
        Assertions.assertEquals(secondId, second.getId());
        Assertions.assertEquals(2, countRows(second, COUNT_BY_DIM1));
        Assertions.assertEquals(0, countRows(second, SUM_BY_DIM1), "only the rule of the other segment selects the sum");
      }
      try (Segment none = metadata.acquireRuleHeldReference(idWithoutRule, null).orElseThrow()) {
        Assertions.assertEquals(idWithoutRule, none.getId());
        Assertions.assertEquals(0, countRows(none, COUNT_BY_DIM1));
        Assertions.assertEquals(0, countRows(none, SUM_BY_DIM1));
      }

      // an unrestricted reference reports the requested id too, and is not limited by any rule
      final AtomicInteger extraCloses = new AtomicInteger();
      try (Segment unrestricted = metadata.acquireReference(idWithoutRule, extraCloses::incrementAndGet).orElseThrow()) {
        Assertions.assertEquals(idWithoutRule, unrestricted.getId());
        Assertions.assertInstanceOf(ReferenceCountedSegmentProvider.LeafReference.class, unrestricted);
        Assertions.assertEquals(4, countRows(unrestricted, CursorBuildSpec.FULL_SCAN));
      }
      Assertions.assertEquals(1, extraCloses.get());
    }
    finally {
      // the rule of SEGMENT_ID is cleared when the test drops the segment
      metadata.clearRule(secondId);
    }
  }

  @Test
  void testSegmentsSharingAnEntryEachHoldTheirOwnRule() throws Exception
  {
    deepStoragePathCacheEntries = true;
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    // the same files under a new version, as Druid makes when it upgrades a segment, selected by a different rule
    final String upgradedFingerprint = "v1:rule-of-upgraded-segment";
    final DataSegment original = partialWrapperSegment(List.of(AGG_BUNDLE));
    final DataSegment upgraded = upgradedCopyOf(partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), upgradedFingerprint));

    final DataSegment loadedOriginal = manager.load(original);
    manager.storeInfoFile(original);
    final DataSegment loadedUpgraded = manager.load(upgraded);
    manager.storeInfoFile(upgraded);
    try {
      // one entry, named after the files rather than after either rule or either id
      final CacheEntryIdentifier id = manager.identifierFor(original);
      Assertions.assertInstanceOf(DeepStoragePathCacheEntryIdentifier.class, id);
      Assertions.assertEquals(id, manager.identifierFor(upgraded));
      Assertions.assertEquals(id, manager.identifierFor(plainSegment()));
      Assertions.assertEquals(Set.of(id.toString()), cacheDirectories());
      final PartialSegmentMetadataCacheEntry metadata = location.getCacheEntry(id);

      Assertions.assertEquals(FINGERPRINT, manager.getRuleFingerprintForSegment(SEGMENT_ID));
      Assertions.assertEquals(upgradedFingerprint, manager.getRuleFingerprintForSegment(upgraded.getId()));
      Assertions.assertTrue(metadata.isBundleRuleHeld(AGG_BUNDLE));
      Assertions.assertTrue(metadata.isBundleRuleHeld(OTHER_AGG_BUNDLE));

      // each segment announces what its own rule takes up, not everything the entry holds on to
      final long metadataBytes = metadata.getSize();
      final long baseBytes = bundleBytes(location, id, Projections.BASE_TABLE_PROJECTION_NAME);
      Assertions.assertEquals(
          Long.valueOf(metadataBytes + baseBytes + bundleBytes(location, id, AGG_BUNDLE)),
          ((DataSegmentAndLoadProfile) loadedOriginal).profile().loadedBytes()
      );
      Assertions.assertEquals(
          Long.valueOf(metadataBytes + baseBytes + bundleBytes(location, id, OTHER_AGG_BUNDLE)),
          ((DataSegmentAndLoadProfile) loadedUpgraded).profile().loadedBytes()
      );
      Assertions.assertEquals(upgradedFingerprint, ((DataSegmentAndLoadProfile) loadedUpgraded).profile().fingerprint());

      // and each is served what its own rule selects, under its own id
      try (Segment first = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL_RULE_HELD).orElseThrow()) {
        Assertions.assertEquals(SEGMENT_ID, first.getId());
        Assertions.assertEquals(2, countRows(first, SUM_BY_DIM1));
      }
      try (Segment second =
               manager.acquireCachedSegment(upgraded.getId(), AcquireMode.PARTIAL_RULE_HELD).orElseThrow()) {
        Assertions.assertEquals(upgraded.getId(), second.getId());
        Assertions.assertEquals(2, countRows(second, COUNT_BY_DIM1));
        Assertions.assertEquals(0, countRows(second, SUM_BY_DIM1), "only the rule of the other segment selects the sum");
      }

      // asking for all of one segment lets go of its rule, and leaves the rule of the other alone
      manager.load(upgradedCopyOf(plainSegment()));
      Assertions.assertNull(manager.getRuleFingerprintForSegment(upgraded.getId()));
      Assertions.assertEquals(FINGERPRINT, manager.getRuleFingerprintForSegment(SEGMENT_ID));
      Assertions.assertTrue(metadata.isBundleRuleHeld(AGG_BUNDLE));
      Assertions.assertFalse(metadata.isBundleRuleHeld(OTHER_AGG_BUNDLE));

      // as does dropping one, whose info file goes right away since the info file of the other accounts for the files
      manager.removeInfoFile(original);
      manager.drop(original);
      Assertions.assertFalse(metadata.isRuleHeld());
      Assertions.assertFalse(infoFile(original).exists());
      Assertions.assertTrue(infoFile(upgraded).exists());
      Assertions.assertEquals(Set.of(id.toString()), cacheDirectories());
      try (Segment second = manager.acquireCachedSegment(upgraded.getId(), AcquireMode.PARTIAL).orElseThrow()) {
        Assertions.assertEquals(upgraded.getId(), second.getId());
        Assertions.assertEquals(4, countRows(second, CursorBuildSpec.FULL_SCAN));
      }
    }
    finally {
      manager.drop(upgraded);
    }
  }

  @Test
  void testBootstrapRestoresTheRuleOfEachSegmentSharingAnEntry() throws Exception
  {
    deepStoragePathCacheEntries = true;
    manager = makeManager(true, true);
    final String upgradedFingerprint = "v1:rule-of-upgraded-segment";
    final DataSegment original = partialWrapperSegment(List.of(AGG_BUNDLE));
    final DataSegment upgraded = upgradedCopyOf(partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), upgradedFingerprint));
    for (DataSegment segment : List.of(original, upgraded)) {
      manager.load(segment);
      manager.storeInfoFile(segment);
    }
    shutdownManager(manager);
    manager = null;

    final SegmentLocalCacheManager restarted = makeManager(true, true);
    try {
      final List<DataSegment> cached = restarted.getCachedSegments();
      Assertions.assertEquals(Set.of(original, upgraded), Set.copyOf(cached));
      for (DataSegment segment : cached) {
        Assertions.assertInstanceOf(
            DataSegmentAndLoadProfile.class,
            restarted.bootstrap(segment, SegmentLazyLoadFailCallback.NOOP)
        );
      }

      final CacheEntryIdentifier id = restarted.identifierFor(original);
      Assertions.assertEquals(Set.of(id.toString()), cacheDirectories());
      final PartialSegmentMetadataCacheEntry metadata = restarted.getLocations().get(0).getCacheEntry(id);
      Assertions.assertEquals(FINGERPRINT, restarted.getRuleFingerprintForSegment(SEGMENT_ID));
      Assertions.assertEquals(upgradedFingerprint, restarted.getRuleFingerprintForSegment(upgraded.getId()));
      Assertions.assertTrue(metadata.isBundleRuleHeld(AGG_BUNDLE));
      Assertions.assertTrue(metadata.isBundleRuleHeld(OTHER_AGG_BUNDLE));
    }
    finally {
      restarted.drop(original);
      restarted.drop(upgraded);
      shutdownManager(restarted);
    }
  }

  @Test
  void testRuleOfSegmentSharingAnEntryReplacesNonPartialEntryThatServesTheOtherSegment() throws Exception
  {
    // A rule for one segment has to clear a non-partial entry out of the way even when that entry is what another
    // segment with the same load spec is served out of. Both segments are served out of the partial entry afterwards.
    deepStoragePathCacheEntries = true;
    final String upgradedFingerprint = "v1:rule-of-upgraded-segment";
    final DataSegment original = plainSegment();
    final DataSegment upgraded = upgradedCopyOf(partialWrapperSegment(List.of(AGG_BUNDLE), upgradedFingerprint));

    // With partial downloads off, a query downloads all of the original into a non-partial entry.
    final SegmentLocalCacheManager partialsOff = makeManager(true, false);
    try {
      partialsOff.load(original);
      partialsOff.storeInfoFile(original);
      try (AcquireSegmentAction action = partialsOff.acquireSegment(original, AcquireMode.FULL)) {
        action.await();
        action.release().getSegment().orElseThrow().close();
      }
    }
    finally {
      shutdownManager(partialsOff);
    }

    // After a restart with partial downloads on, the non-partial entry is back and serves the original.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    Assertions.assertEquals(List.of(original), manager.getCachedSegments());
    manager.bootstrap(original, SegmentLazyLoadFailCallback.NOOP);
    final CacheEntryIdentifier id = manager.identifierFor(original);
    Assertions.assertEquals(id, manager.identifierFor(upgraded));
    final CacheEntry nonPartial = location.getCacheEntry(id);
    Assertions.assertNotNull(nonPartial);
    Assertions.assertFalse(nonPartial instanceof PartialSegmentMetadataCacheEntry);
    try {
      // While a query of the original holds that entry, the rule of the upgraded segment cannot be applied.
      try (Segment held = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.FULL).orElseThrow()) {
        Assertions.assertThrows(SegmentLoadingException.class, () -> manager.load(upgraded));
        Assertions.assertSame(nonPartial, location.<CacheEntry>getCacheEntry(id));
        Assertions.assertEquals(4, countRows(held, CursorBuildSpec.FULL_SCAN));
      }

      // Once nothing holds it, the rule is applied, and a partial entry takes the place of the non-partial one.
      manager.load(upgraded);
      manager.storeInfoFile(upgraded);
      final CacheEntry partial = location.getCacheEntry(id);
      Assertions.assertInstanceOf(PartialSegmentMetadataCacheEntry.class, partial);
      Assertions.assertEquals(upgradedFingerprint, manager.getRuleFingerprintForSegment(upgraded.getId()));
      Assertions.assertNull(manager.getRuleFingerprintForSegment(SEGMENT_ID));
      Assertions.assertEquals(Set.of(id.toString()), cacheDirectories());
      Assertions.assertTrue(infoFile(original).exists());
      Assertions.assertTrue(infoFile(upgraded).exists());

      // The original is still served, under its own id and with all of its rows, out of the partial entry.
      try (Segment cached = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL).orElseThrow()) {
        Assertions.assertEquals(SEGMENT_ID, cached.getId());
        Assertions.assertEquals(4, countRows(cached, CursorBuildSpec.FULL_SCAN));
      }
      try (AcquireSegmentAction action = manager.acquireSegment(original, AcquireMode.FULL)) {
        action.await();
        try (Segment acquired = action.release().getSegment().orElseThrow()) {
          Assertions.assertEquals(SEGMENT_ID, acquired.getId());
          Assertions.assertEquals(4, countRows(acquired, CursorBuildSpec.FULL_SCAN));
        }
      }
      Assertions.assertSame(partial, location.<CacheEntry>getCacheEntry(id));

      // And so is the upgraded segment: what its rule selects, and all of its rows.
      try (Segment ruleHeld =
               manager.acquireCachedSegment(upgraded.getId(), AcquireMode.PARTIAL_RULE_HELD).orElseThrow()) {
        Assertions.assertEquals(upgraded.getId(), ruleHeld.getId());
        Assertions.assertEquals(2, countRows(ruleHeld, SUM_BY_DIM1));
      }
      try (Segment cached = manager.acquireCachedSegment(upgraded.getId(), AcquireMode.PARTIAL).orElseThrow()) {
        Assertions.assertEquals(upgraded.getId(), cached.getId());
        Assertions.assertEquals(4, countRows(cached, CursorBuildSpec.FULL_SCAN));
      }
    }
    finally {
      manager.drop(original);
      manager.drop(upgraded);
    }
  }

  @Test
  void testEnablingDeepStoragePathCacheEntriesKeepsPartialLayoutOnDisk() throws Exception
  {
    manager = makeManager(true, true);
    final DataSegment segment = partialWrapperSegment(List.of(AGG_BUNDLE));
    manager.load(segment);
    manager.storeInfoFile(segment);
    Assertions.assertEquals(Set.of(SEGMENT_ID.toString()), cacheDirectories());
    shutdownManager(manager);
    manager = null;

    deepStoragePathCacheEntries = true;
    final SegmentLocalCacheManager restarted = makeManager(true, true);
    try {
      Assertions.assertEquals(List.of(segment), restarted.getCachedSegments());
      final CacheEntryIdentifier id = restarted.identifierFor(segment);
      Assertions.assertInstanceOf(DeepStoragePathCacheEntryIdentifier.class, id);
      Assertions.assertEquals(Set.of(id.toString()), cacheDirectories(), "the layout was renamed, not thrown away");

      final StorageLocation location = restarted.getLocations().get(0);
      restarted.bootstrap(segment, SegmentLazyLoadFailCallback.NOOP);
      Assertions.assertEquals(FINGERPRINT, restarted.getRuleFingerprintForSegment(SEGMENT_ID));
      final PartialSegmentMetadataCacheEntry metadata = location.getCacheEntry(id);
      Assertions.assertTrue(metadata.isBundleRuleHeld(AGG_BUNDLE));
      Assertions.assertEquals(0, location.getWeakStats().getLoadBytes(), "everything the rule selects was restored from disk");
    }
    finally {
      restarted.drop(segment);
      shutdownManager(restarted);
    }
  }

  @Test
  void testRuleHeldAcquireOfEntryWithoutRuleServesNothing() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    // an entry that exists only because a query loaded it has no rule applied
    try (AcquireSegmentAction action = manager.acquireSegment(plainSegment(), AcquireMode.PARTIAL)) {
      action.await();
      action.release().getSegment().orElseThrow().close();
    }
    final long loadsBefore = location.getWeakStats().getLoadCount();

    final Segment cached = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL_RULE_HELD).orElseThrow();
    try (cached) {
      Assertions.assertEquals(0, countRows(cached, COUNT_BY_DIM1));
      Assertions.assertEquals(0, countRows(cached, CursorBuildSpec.FULL_SCAN));
    }
    Assertions.assertEquals(loadsBefore, location.getWeakStats().getLoadCount(), "nothing was loaded");
  }

  @Test
  void testRuleHeldAcquireOfUncachedSegmentLoadsNothing() throws Exception
  {
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    Assertions.assertTrue(manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL_RULE_HELD).isEmpty());
    try (AcquireSegmentAction action = manager.acquireSegment(plainSegment(), AcquireMode.PARTIAL_RULE_HELD)) {
      Assertions.assertTrue(action.isReady(), "nothing to load, so the action is ready immediately");
      try (Segment acquired = action.release().getSegment().orElseThrow()) {
        Assertions.assertInstanceOf(VirtualPlaceholderSegment.class, acquired);
        Assertions.assertEquals(SEGMENT_ID, acquired.getId());
        Assertions.assertEquals(0, countRows(acquired, COUNT_BY_DIM1));
        Assertions.assertEquals(0, countRows(acquired, CursorBuildSpec.FULL_SCAN));
      }
    }
    Assertions.assertNull(
        location.getCacheEntry(new SegmentCacheEntryIdentifier(SEGMENT_ID)),
        "no cache entry may be created"
    );
    Assertions.assertEquals(0, location.getWeakStats().getLoadCount());
  }

  @Test
  void testProjectionRuleOnLegacyRootOnlySegmentHoldsRootBundle() throws Exception
  {
    // On a legacy segment the root bundle physically holds everything, including the selected projection, so the rule
    // must resolve its selection to the root bundle: that's what gets rule-held, eagerly downloaded, and served under
    // PARTIAL_RULE_HELD. Without resolving, the rule holds and downloads nothing, and PARTIAL_RULE_HELD reads nothing.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);
    final DataSegment segment =
        partialWrapperSegment(List.of(OTHER_AGG_BUNDLE), FINGERPRINT, LEGACY_ROOT_ONLY_DEEP_STORAGE_DIR);
    manager.load(segment);

    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper);
    Assertions.assertEquals(
        Set.of(SegmentFileBuilder.ROOT_BUNDLE_NAME),
        PartialSegmentBundleCacheEntry.bundleNames(mapper),
        "test setup: the segment must have only the root bundle"
    );
    Assertions.assertEquals(
        Set.of(SegmentFileBuilder.ROOT_BUNDLE_NAME),
        metadata.getRuleSelectedBundleNames(SEGMENT_ID)
    );
    Assertions.assertTrue(metadata.isBundleRuleHeld(SegmentFileBuilder.ROOT_BUNDLE_NAME));
    Assertions.assertTrue(mapper.isBundleFullyDownloaded(SegmentFileBuilder.ROOT_BUNDLE_NAME));
    final long loadsAfterRule = location.getWeakStats().getLoadCount();

    try (AcquireSegmentAction action = manager.acquireSegment(segment, AcquireMode.PARTIAL_RULE_HELD)) {
      action.await();
      try (Segment acquired = action.release().getSegment().orElseThrow()) {
        Assertions.assertEquals(2, countRows(acquired, COUNT_BY_DIM1), "served from the selected projection");
        // the root bundle is the only bundle, and it holds the other projection and the base table too
        Assertions.assertEquals(2, countRows(acquired, SUM_BY_DIM1));
        Assertions.assertEquals(4, countRows(acquired, CursorBuildSpec.FULL_SCAN));
      }
    }
    Assertions.assertEquals(loadsAfterRule, location.getWeakStats().getLoadCount(), "nothing new was loaded");
  }

  @Test
  void testOnDemandAcquireOfLegacyRootOnlySegmentWithoutColumnFiles() throws Exception
  {
    // Without column file lists the prefetch downloads whole bundles, and it must resolve the projection it matched
    // to the root bundle that physically holds it, or it plans nothing and reading the columns fails.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    try (AcquireSegmentAction action =
             manager.acquireSegment(plainSegment(LEGACY_ROOT_ONLY_NO_COLUMN_FILES_DEEP_STORAGE_DIR), AcquireMode.PARTIAL)) {
      action.await();
      try (Segment acquired = action.release().getSegment().orElseThrow()) {
        final PartialSegmentFileMapperV10 mapper = weakReservedMetadata(location, SEGMENT_ID).getFileMapper();
        Assertions.assertNotNull(mapper);
        Assertions.assertNull(mapper.getSegmentFileMetadata().getColumnFiles(), "test setup: no column file lists");
        Assertions.assertFalse(mapper.isBundleFullyDownloaded(SegmentFileBuilder.ROOT_BUNDLE_NAME));

        Assertions.assertEquals(2, countRows(acquired, COUNT_BY_DIM1));
        Assertions.assertTrue(mapper.isBundleFullyDownloaded(SegmentFileBuilder.ROOT_BUNDLE_NAME));
      }
    }
  }

  @Test
  void testRuleHeldAcquireDownloadsSelectedRootBundleOfLegacySegmentWithoutColumnFiles() throws Exception
  {
    // The selected root bundle is not resident yet, so PARTIAL_RULE_HELD must download it on demand through the same
    // whole-bundle prefetch.
    manager = makeManager(true, true);
    final StorageLocation location = manager.getLocations().get(0);

    try (AcquireSegmentAction action =
             manager.acquireSegment(plainSegment(LEGACY_ROOT_ONLY_NO_COLUMN_FILES_DEEP_STORAGE_DIR), AcquireMode.PARTIAL)) {
      action.await();
      action.release().getSegment().orElseThrow().close();
    }
    final PartialSegmentMetadataCacheEntry metadata = weakReservedMetadata(location, SEGMENT_ID);
    metadata.applyRule(SEGMENT_ID, FINGERPRINT, Set.of(SegmentFileBuilder.ROOT_BUNDLE_NAME));
    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper);
    Assertions.assertFalse(mapper.isBundleFullyDownloaded(SegmentFileBuilder.ROOT_BUNDLE_NAME));

    final Segment cached = manager.acquireCachedSegment(SEGMENT_ID, AcquireMode.PARTIAL_RULE_HELD).orElseThrow();
    try (cached) {
      Assertions.assertEquals(2, countRows(cached, COUNT_BY_DIM1));
    }
    Assertions.assertTrue(mapper.isBundleFullyDownloaded(SegmentFileBuilder.ROOT_BUNDLE_NAME));
  }

  /**
   * Builds an async cursor over {@code segment} for {@code spec}, waits for it, and counts the rows it reads.
   */
  private static int countRows(Segment segment, CursorBuildSpec spec) throws InterruptedException
  {
    try (AsyncCursorHolder asyncHolder = segment.as(CursorFactory.class).makeCursorHolderAsync(spec)) {
      final CountDownLatch ready = new CountDownLatch(1);
      asyncHolder.addReadyCallback(ready::countDown);
      Assertions.assertTrue(ready.await(15, TimeUnit.SECONDS), "async cursor must materialize within the test timeout");
      try (CursorHolder holder = asyncHolder.release()) {
        final Cursor cursor = holder.asCursor();
        if (cursor == null) {
          return 0;
        }
        int rows = 0;
        while (!cursor.isDone()) {
          rows++;
          cursor.advance();
        }
        return rows;
      }
    }
  }

  private static CacheEntry bundleEntry(StorageLocation location, String bundleName)
  {
    final CacheEntry entry =
        location.getCacheEntry(bundleId(SEGMENT_ID, bundleName));
    Assertions.assertNotNull(entry, "bundle[" + bundleName + "] must be resident after load");
    return entry;
  }

  private SegmentLocalCacheManager makeManager(boolean virtualStorage, boolean partialDownloadsEnabled)
  {
    return makeManagerAtLocations(virtualStorage, partialDownloadsEnabled, List.of(cacheRoot));
  }

  private SegmentLocalCacheManager makeManagerAtLocations(
      boolean virtualStorage,
      boolean partialDownloadsEnabled,
      List<File> locationRoots
  )
  {
    return makeManagerAtLocations(virtualStorage, partialDownloadsEnabled, locationRoots, null);
  }

  /**
   * @param loadingPool the loading pool to use, or null to build one from the config. Pass one in to keep a handle on
   *                    it, e.g. to {@link StorageLoadingThreadPool#stop()} it mid-test and make eager downloads fail.
   */
  private SegmentLocalCacheManager makeManagerAtLocations(
      boolean virtualStorage,
      boolean partialDownloadsEnabled,
      List<File> locationRoots,
      @Nullable StorageLoadingThreadPool loadingPool
  )
  {
    final List<StorageLocationConfig> locConfigs = locationRoots.stream()
        .map(root -> new StorageLocationConfig(root, 1024L * 1024L * 1024L, null))
        .toList();
    final SegmentLoaderConfig loaderConfig = SegmentLoaderConfig.builder()
        .locations(locConfigs)
        .virtualStorage(virtualStorage)
        .virtualStoragePartialDownloadsEnabled(partialDownloadsEnabled)
        .deepStoragePathCacheEntries(deepStoragePathCacheEntries)
        .build();
    final List<StorageLocation> storageLocations = loaderConfig.toStorageLocations();
    return new SegmentLocalCacheManager(
        storageLocations,
        loaderConfig,
        loadingPool == null ? StorageLoadingThreadPool.createFromConfig(loaderConfig) : loadingPool,
        new LeastBytesUsedStorageLocationSelectorStrategy(storageLocations),
        TestHelper.getTestIndexIO(jsonMapper, ColumnConfig.DEFAULT),
        jsonMapper
    );
  }

  private DataSegment partialWrapperSegment(List<String> selectedProjections)
  {
    return partialWrapperSegment(selectedProjections, FINGERPRINT);
  }

  private DataSegment partialWrapperSegment(List<String> selectedProjections, String fingerprint)
  {
    return partialWrapperSegment(selectedProjections, fingerprint, DEEP_STORAGE_DIR);
  }

  private DataSegment partialWrapperSegment(List<String> selectedProjections, String fingerprint, File deepStorageDir)
  {
    final Map<String, Object> delegate = Map.of(
        "type", "local",
        "path", deepStorageDir.getAbsolutePath()
    );
    final Map<String, Object> wrapperWire =
        PartialProjectionLoadSpec.wireForm(delegate, selectedProjections, fingerprint);
    return DataSegment.builder(SEGMENT_ID)
                      .shardSpec(NoneShardSpec.instance())
                      .loadSpec(wrapperWire)
                      .size(0)
                      .build();
  }

  /**
   * A {@code partialFullSegment} wrapper, matching what {@code CannotMatchBehavior.FULL_LOAD} emits.
   */
  private DataSegment fullSegmentWrapperSegment()
  {
    final Map<String, Object> delegate = Map.of(
        "type", "local",
        "path", DEEP_STORAGE_DIR.getAbsolutePath()
    );
    return DataSegment.builder(SEGMENT_ID)
                      .shardSpec(NoneShardSpec.instance())
                      .loadSpec(
                          PartialFullSegmentLoadSpec.wireForm(delegate, PartialFullSegmentLoadSpec.FINGERPRINT)
                      )
                      .size(0)
                      .build();
  }

  /**
   * A {@code partialBaseTable} wrapper, matching what a projection matcher emits when none of its configured
   * projections are present on the segment.
   */
  private DataSegment baseTableWrapperSegment()
  {
    final Map<String, Object> delegate = Map.of(
        "type", "local",
        "path", DEEP_STORAGE_DIR.getAbsolutePath()
    );
    return DataSegment.builder(SEGMENT_ID)
                      .shardSpec(NoneShardSpec.instance())
                      .loadSpec(
                          PartialBaseTableLoadSpec.wireForm(delegate, PartialBaseTableLoadSpec.FINGERPRINT)
                      )
                      .size(0)
                      .build();
  }

  /**
   * A {@code partialComposite} wrapper whose members each select one projection, matching what
   * {@code CompositePartialLoadMatcher} emits: the delegate lives once at the top level and members carry none.
   */
  private DataSegment compositeWrapperSegment(List<String> projectionPerMember, String fingerprint)
  {
    final Map<String, Object> delegate = Map.of(
        "type", "local",
        "path", DEEP_STORAGE_DIR.getAbsolutePath()
    );
    final List<Map<String, Object>> members = projectionPerMember
        .stream()
        .map(projection -> {
          final Map<String, Object> member = new HashMap<>(
              PartialProjectionLoadSpec.wireForm(delegate, List.of(projection), fingerprint + ":" + projection)
          );
          member.remove(PartialLoadSpec.DELEGATE_FIELD);
          return member;
        })
        .toList();
    return DataSegment.builder(SEGMENT_ID)
                      .shardSpec(NoneShardSpec.instance())
                      .loadSpec(CompositePartialLoadSpec.wireForm(delegate, members, fingerprint))
                      .size(0)
                      .build();
  }

  /**
   * The same segment as {@link #partialWrapperSegment}, but with the plain deep-storage load spec the coordinator sends
   * for a regular full load.
   */
  private DataSegment plainSegment()
  {
    return plainSegment(DEEP_STORAGE_DIR);
  }

  private DataSegment plainSegment(File deepStorageDir)
  {
    return DataSegment.builder(SEGMENT_ID)
                      .shardSpec(NoneShardSpec.instance())
                      .loadSpec(Map.of("type", "local", "path", deepStorageDir.getAbsolutePath()))
                      .size(0)
                      .build();
  }

  /**
   * A wrapper whose inner LoadSpec resolves via {@code LocalLoadSpec} against a directory that holds no V10 file, so
   * {@code openRangeReader()} returns {@code null}. Simulates the "backend doesn't support range reads" case.
   */
  private DataSegment partialWrapperSegmentWithNullRangeReader(List<String> selectedProjections, String fingerprint)
      throws IOException
  {
    final File noRangeReaderDir = temporaryFolder.newFolder(
        "no_range_reader_" + fingerprint.replace(':', '_').replace('.', '_')
    );
    final Map<String, Object> delegate = Map.of(
        "type", "local",
        "path", noRangeReaderDir.getAbsolutePath()
    );
    final Map<String, Object> wrapperWire =
        PartialProjectionLoadSpec.wireForm(delegate, selectedProjections, fingerprint);
    return DataSegment.builder(SEGMENT_ID)
                      .shardSpec(NoneShardSpec.instance())
                      .loadSpec(wrapperWire)
                      .size(0)
                      .build();
  }

  /**
   * Post-load lookup of the mounted partial metadata entry, verifying it's in weak — not static. loadPartial's
   * install is synchronous by the time load() returns; the entry is either fully mounted or the call threw.
   */
  private static PartialSegmentMetadataCacheEntry weakReservedMetadata(StorageLocation location, SegmentId segmentId)
  {
    final CacheEntry entry = location.getCacheEntry(new SegmentCacheEntryIdentifier(segmentId));
    Assertions.assertInstanceOf(PartialSegmentMetadataCacheEntry.class, entry);
    final PartialSegmentMetadataCacheEntry partial = (PartialSegmentMetadataCacheEntry) entry;
    Assertions.assertTrue(partial.isMounted(), "metadata entry for " + segmentId + " should be mounted after load()");
    return partial;
  }

  private static CacheEntry stubCacheEntry(CacheEntryIdentifier id, long size)
  {
    return new CacheEntry()
    {
      @Override
      public CacheEntryIdentifier getId()
      {
        return id;
      }

      @Override
      public long getSize()
      {
        return size;
      }

      @Override
      public boolean isMounted()
      {
        return false;
      }

      @Override
      public void mount(StorageLocation location)
      {
      }

      @Override
      public void unmount()
      {
      }
    };
  }

  private static PartialSegmentBundleCacheEntryIdentifier bundleId(SegmentId segmentId, String bundleName)
  {
    return new PartialSegmentBundleCacheEntryIdentifier(new SegmentCacheEntryIdentifier(segmentId), bundleName);
  }

  private static long bundleBytes(StorageLocation location, CacheEntryIdentifier metadataId, String bundleName)
  {
    final CacheEntry bundle = location.getCacheEntry(new PartialSegmentBundleCacheEntryIdentifier(metadataId, bundleName));
    Assertions.assertNotNull(bundle, "bundle[" + bundleName + "] must be resident");
    return bundle.getSize();
  }

  /**
   * What Druid makes when it upgrades {@code segment} to a new version without rewriting it: a segment with a new id
   * whose load spec is that of {@code segment}.
   */
  private static DataSegment upgradedCopyOf(DataSegment segment)
  {
    return DataSegment.builder(segment).version("v2").build();
  }

  private File infoFile(DataSegment segment)
  {
    return new File(new File(cacheRoot, "info_dir"), segment.getId().toString());
  }

  private Set<String> cacheDirectories()
  {
    final File[] directories = cacheRoot.listFiles(
        f -> f.isDirectory() && !"info_dir".equals(f.getName()) && !"__drop".equals(f.getName())
    );
    Assertions.assertNotNull(directories);
    return Arrays.stream(directories).map(File::getName).collect(Collectors.toSet());
  }
}
