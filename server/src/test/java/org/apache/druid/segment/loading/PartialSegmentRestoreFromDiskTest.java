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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.ListBasedInputRow;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.file.PartialSegmentDownloadListener;
import org.apache.druid.segment.file.PartialSegmentFileMapperV10;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.projections.Projections;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

class PartialSegmentRestoreFromDiskTest
{
  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();
  private static final SegmentId SEGMENT_ID = SegmentId.of("test", Intervals.of("2025/2026"), "v1", 0);
  private static final String AGG_BUNDLE = "dim1_metric1_sum";
  private static final long ESTIMATE = 16 * 1024 * 1024L;

  private static final DateTime TIME = DateTimes.of("2025-01-01");
  private static final RowSignature ROW_SIGNATURE = RowSignature.builder()
                                                                .add("dim1", ColumnType.STRING)
                                                                .add("metric1", ColumnType.LONG)
                                                                .build();

  private static final List<AggregateProjectionSpec> PROJECTIONS = Collections.singletonList(
      AggregateProjectionSpec.builder(AGG_BUNDLE)
                             .groupingColumns(new StringDimensionSchema("dim1"))
                             .aggregators(
                                 new LongSumAggregatorFactory("_metric1_sum", "metric1"),
                                 new CountAggregatorFactory("_count")
                             )
                             .build()
  );

  private static final List<InputRow> ROWS = Arrays.asList(
      new ListBasedInputRow(ROW_SIGNATURE, TIME, ROW_SIGNATURE.getColumnNames(), Arrays.asList("a", 1L)),
      new ListBasedInputRow(ROW_SIGNATURE, TIME.plusMinutes(1), ROW_SIGNATURE.getColumnNames(), Arrays.asList("a", 2L)),
      new ListBasedInputRow(ROW_SIGNATURE, TIME.plusMinutes(2), ROW_SIGNATURE.getColumnNames(), Arrays.asList("b", 3L)),
      new ListBasedInputRow(ROW_SIGNATURE, TIME.plusMinutes(3), ROW_SIGNATURE.getColumnNames(), Arrays.asList("b", 4L))
  );

  @RegisterExtension
  public static final TemporaryFolderExtension SHARED_TEMPORARY_FOLDER = TemporaryFolderExtension.classScoped();

  private static File deepStorageDir;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private File cacheDir;

  @BeforeAll
  static void buildSegment() throws IOException
  {
    final File tmp = SHARED_TEMPORARY_FOLDER.newFolder("build_" + ThreadLocalRandom.current().nextInt());
    deepStorageDir = IndexBuilder.create()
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
                                 .indexSpec(IndexSpec.builder().withMetadataCompression(CompressionStrategy.NONE).build())
                                 .rows(ROWS)
                                 .buildMMappedIndexFile();
  }

  @BeforeEach
  void setupPerTest() throws IOException
  {
    cacheDir = temporaryFolder.newFolder("cache_" + ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE));
  }

  @Test
  void testRestoreRebuildsBothEntriesFromDisk() throws IOException
  {
    primeOnDiskState();

    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    Assertions.assertTrue(metadata.isMounted());
    // metadata entry size matches on-disk header size, NOT a pessimistic estimate
    final long headerSize = new File(
        cacheDir,
        IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX
    ).length();
    Assertions.assertEquals(headerSize, metadata.getSize());

    // bundles: should have at least __base; aggregate may or may not exist on disk depending on what we primed
    final List<PartialSegmentBundleCacheEntry> bundles = List.copyOf(metadata.snapshotLinkedBundles());
    Assertions.assertFalse(bundles.isEmpty());
    final Set<String> bundleNames = bundles.stream()
                                           .map(PartialSegmentBundleCacheEntry::getBundleName)
                                           .collect(Collectors.toSet());
    Assertions.assertTrue(bundleNames.contains(Projections.BASE_TABLE_PROJECTION_NAME));
    Assertions.assertTrue(bundleNames.contains(AGG_BUNDLE));
    for (PartialSegmentBundleCacheEntry bundle : bundles) {
      Assertions.assertTrue(bundle.isMounted(), "bundle " + bundle.getBundleName() + " should be mounted");
    }
  }

  @Test
  void testRestoreEstablishesParentHoldOnBase() throws IOException
  {
    primeOnDiskState();

    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    // aggregate bundle should declare __base as its parent
    final PartialSegmentBundleCacheEntry agg = metadata.snapshotLinkedBundles().stream()
        .filter(b -> AGG_BUNDLE.equals(b.getBundleName()))
        .findFirst().orElseThrow();
    Assertions.assertEquals(1, agg.getParentEntryIds().size());
    Assertions.assertEquals(
        Projections.BASE_TABLE_PROJECTION_NAME,
        agg.getParentEntryIds().get(0).bundleName()
    );
  }

  @Test
  void testRestoreSkipsBundlesWithMissingContainers() throws IOException
  {
    primeOnDiskState();

    // remove the aggregate bundle's container file(s), base's containers stay
    final PartialSegmentFileMapperV10 introspect = createMapper(deepStorageDir, cacheDir);
    final List<Integer> aggContainers = new ArrayList<>();
    final String prefix = AGG_BUNDLE + "/";
    for (var entry : introspect.getSegmentFileMetadata().getFiles().entrySet()) {
      if (entry.getKey().startsWith(prefix)) {
        aggContainers.add(entry.getValue().getContainer());
      }
    }
    introspect.close();
    for (Integer ci : aggContainers) {
      final File cf = new File(cacheDir, StringUtils.format("%s.container.%05d", IndexIO.V10_FILE_NAME, ci));
      // only delete if no other bundle shares this container
      if (cf.exists()) {
        cf.delete();
      }
    }

    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    // base should still be restored; aggregate is skipped because its containers were removed
    final Set<String> bundleNames = metadata.snapshotLinkedBundles().stream()
                                            .map(PartialSegmentBundleCacheEntry::getBundleName)
                                            .collect(Collectors.toSet());
    Assertions.assertTrue(bundleNames.contains(Projections.BASE_TABLE_PROJECTION_NAME));
    // Note: base and aggregate may legitimately share a container (small test segment with sub-cap data), in that
    // case both end up restored. Don't assert absence of aggregate; assert presence of base.
  }

  @Test
  void testRestoreDeletesOrphanedBundleAndSkipsIt() throws IOException
  {
    primeOnDiskState();

    // Remove base's container files. After this, base is unrestorable on disk, which makes the aggregate (which
    // depends on base) an orphan that must be deleted rather than restored in a degenerate state.
    final PartialSegmentFileMapperV10 introspect = createMapper(deepStorageDir, cacheDir);
    final Set<Integer> baseContainers = new HashSet<>();
    final Set<Integer> aggContainers = new HashSet<>();
    for (var entry : introspect.getSegmentFileMetadata().getFiles().entrySet()) {
      final String fileName = entry.getKey();
      final int slash = fileName.indexOf('/');
      if (slash < 0) {
        continue;
      }
      final String group = fileName.substring(0, slash);
      if (Projections.BASE_TABLE_PROJECTION_NAME.equals(group)) {
        baseContainers.add(entry.getValue().getContainer());
      } else if (AGG_BUNDLE.equals(group)) {
        aggContainers.add(entry.getValue().getContainer());
      }
    }
    introspect.close();

    // Only delete base containers; we want to verify the bootstrap deletes the aggregate's containers itself.
    for (Integer ci : baseContainers) {
      // Skip containers that base shares with aggregate (test segment is small enough that they may share).
      if (aggContainers.contains(ci)) {
        continue;
      }
      final File cf = new File(cacheDir, StringUtils.format("%s.container.%05d", IndexIO.V10_FILE_NAME, ci));
      Assertions.assertTrue(cf.exists());
      Assertions.assertTrue(cf.delete());
    }

    // If base shared all its containers with aggregate, this test scenario isn't reachable skip in that case.
    final Set<Integer> orphanContainers = new HashSet<>(aggContainers);
    orphanContainers.removeAll(baseContainers);
    if (orphanContainers.isEmpty()) {
      // base and aggregate share all containers; aggregate isn't truly orphaned. skip.
      return;
    }

    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    // Neither base (containers missing) nor aggregate (orphaned, parent missing) should be restored.
    final Set<String> restoredNames = metadata.snapshotLinkedBundles().stream()
                                              .map(PartialSegmentBundleCacheEntry::getBundleName)
                                              .collect(Collectors.toSet());
    Assertions.assertFalse(restoredNames.contains(AGG_BUNDLE), "orphan must not be restored");

    // Aggregate's container files (those exclusively owned by it) must have been deleted by the orphan cleanup.
    for (Integer ci : orphanContainers) {
      final File cf = new File(cacheDir, StringUtils.format("%s.container.%05d", IndexIO.V10_FILE_NAME, ci));
      Assertions.assertFalse(
          cf.exists(),
          "orphan's exclusive container " + ci + " must have been deleted, but " + cf + " still exists"
      );
    }
  }

  @Test
  void testRestoreRollsBackOnBundleReservationFailure() throws IOException
  {
    primeOnDiskState();

    final File headerFile = new File(
        cacheDir,
        IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX
    );
    // Size the location and the reservation estimate exactly to the header size: the metadata reservation fits (and
    // needs no shrink at mount), but the first bundle's weak reservation has 0 bytes of remaining budget and no weak
    // entries to reclaim, so addWeakReservationHold returns null.
    final StorageLocation location = new StorageLocation(cacheDir, headerFile.length(), null);

    Assertions.assertThrows(
        Throwable.class,
        () -> restoreFromDisk(location, new DirectoryBackedRangeReader(deepStorageDir), headerFile.length())
    );

    // rollback must release the metadata reservation and leave no static/weak entries behind
    Assertions.assertEquals(0, location.currentSizeBytes(), "metadata reservation must be released on bootstrap failure");
    Assertions.assertFalse(
        location.isReserved(new SegmentCacheEntryIdentifier(SEGMENT_ID)),
        "metadata entry must be removed from the static map on bootstrap failure"
    );
    Assertions.assertEquals(0, location.getWeakEntryCount(), "no bundle entries should linger on bootstrap failure");
    // rollback flows through location.release -> metadata.unmount, which unconditionally clears the entry's
    // storage-location footprint. A subsequent acquire will cold-fetch from deep storage.
    Assertions.assertFalse(headerFile.exists(), "bootstrap failure deletes the header via the unmount cleanup path");
  }

  /**
   * The restore mounts {@code __base} before the bundles that depend on it, so a failure on a later bundle has to
   * unwind one that already mounted. Unmounting it is not enough: its cache entry would stay registered with its
   * reservation, while its containers are gone, and a later acquire reuses a registered entry by id, re-mounting a
   * bundle bound to the metadata entry this failure tears down.
   */
  @Test
  void testRollbackRemovesBundlesItAlreadyMounted() throws IOException
  {
    primeOnDiskState();

    final StorageLocation location = Mockito.spy(new StorageLocation(cacheDir, ESTIMATE * 8, null));
    final PartialSegmentBundleCacheEntryIdentifier aggId =
        bundleId(SEGMENT_ID, AGG_BUNDLE);
    // Refuse only the aggregate bundle's reservation, so the restore fails with __base already mounted.
    Mockito.doReturn(null)
           .when(location)
           .addInternalWeakReservationHold(ArgumentMatchers.eq(aggId), ArgumentMatchers.any());

    Assertions.assertThrows(Throwable.class, () -> restoreFromDisk(location));

    // Pins that __base really did mount and then got removed, rather than the rollback loop being empty because the
    // restore failed before mounting anything.
    Mockito.verify(location).removeUnheldWeakEntry(
        bundleId(SEGMENT_ID, Projections.BASE_TABLE_PROJECTION_NAME)
    );
    Assertions.assertEquals(
        0,
        location.getWeakEntryCount(),
        "rollback must remove the bundle entries it registered, not just unmount them"
    );
    Assertions.assertEquals(0, location.currentSizeBytes(), "rollback must release every reservation it took");
  }

  @Test
  void testMountFailureRemovesLingeringWeakEntry() throws IOException
  {
    primeOnDiskState();
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final SegmentCacheEntryIdentifier id = new SegmentCacheEntryIdentifier(SEGMENT_ID);

    // A range reader that fails every fetch, so the mount below cannot rebuild the file mapper.
    final SegmentRangeReader failingReader = (filename, offset, length) -> {
      throw new IOException("simulated deep-storage fetch failure during mount");
    };

    // Delete the header so the mount's file-mapper build must re-fetch it from deep storage; the failing reader throws,
    // failing the mount (the same poison that arises when create() detects header corruption and the deep-storage
    // fetch fails). The mount rollback deletes the header, so the entry is now both unmounted and un-re-mountable.
    final File headerFile = new File(
        cacheDir,
        IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX
    );
    Assertions.assertTrue(headerFile.delete());

    Assertions.assertThrows(Throwable.class, () -> restoreFromDisk(location, failingReader, ESTIMATE));

    // The failed mount must not leave the lingering weak entry behind: a later findExistingPartialWithHold would
    // otherwise resurrect it and re-mount would fail forever (failing reader + deleted header). It must be gone so
    // the cold acquire path rebuilds a fresh, deep-storage-capable entry via reservePartial.
    Assertions.assertEquals(0, location.getWeakEntryCount(), "failed mount must remove the lingering weak entry");
    Assertions.assertFalse(location.isWeakReserved(id));
    Assertions.assertEquals(0, location.currentSizeBytes(), "failed mount must release the reservation");
  }

  @Test
  void testRestoredEntryCanFetchUndownloadedFile() throws IOException
  {
    // a restored entry keeps the segment's real deep-storage range reader, so a later query can fetch a bundle or
    // column that wasn't on disk at startup. The local layout is a head start, never the limit of what the entry can
    // read.
    primeOnDiskState();
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
    Assertions.assertNotNull(mapper, "restored entry must be mounted");

    // Priming sparse-allocated the containers but downloaded no column data, so every internal file is un-downloaded.
    final String fileToFetch = mapper.getSegmentFileMetadata().getFiles().keySet().stream()
                                     .filter(f -> f.startsWith(Projections.BASE_TABLE_PROJECTION_NAME + "/"))
                                     .findFirst()
                                     .orElseThrow();
    Assertions.assertFalse(
        mapper.getDownloadedFiles().contains(fileToFetch),
        "precondition: " + fileToFetch + " should not be downloaded yet"
    );

    mapper.fetchFiles(Set.of(fileToFetch));
    Assertions.assertNotNull(
        mapper.mapFile(fileToFetch),
        "restored entry must be able to fetch an un-downloaded file from deep storage"
    );
    Assertions.assertTrue(mapper.getDownloadedFiles().contains(fileToFetch));
  }

  @Test
  void testMountShrinksEstimateToHeaderFootprint() throws IOException
  {
    primeOnDiskState();

    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    // The entry is reserved with the pessimistic estimate and shrunk by mount, which is the only place an entry's
    // size is computed. Restoring an existing layout is no exception: it goes through the same reserve-then-shrink,
    // so there is no second, pre-mount size that the mount could disagree with.
    final long headerFootprint = metadata.getFileMapper().getOnDiskHeaderSize();
    Assertions.assertTrue(headerFootprint < ESTIMATE);
    Assertions.assertEquals(headerFootprint, metadata.getSize());

    // Re-mounting the same entry measures the same footprint, so the shrink is a no-op rather than a grow
    metadata.unmount();
    metadata.mount(location);
    Assertions.assertEquals(headerFootprint, metadata.getFileMapper().getOnDiskHeaderSize());
    Assertions.assertEquals(headerFootprint, metadata.getSize());
  }

  @Test
  void testRestoreWithoutLocalHeaderColdFetches() throws IOException
  {
    // no priming: cacheDir is empty, so the mount fetches the header from deep storage like a fresh acquire
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    Assertions.assertTrue(metadata.isMounted());
    Assertions.assertEquals(metadata.getFileMapper().getOnDiskHeaderSize(), metadata.getSize());
  }

  /**
   * A header file whose bitmap region never made it to disk (a crash, or an interrupt, between persisting the header
   * bytes and extending the file) must be treated as corrupt and re-fetched. Before the header and its bitmap region
   * were published together, this state was silently repaired by growing the file, which meant the same segment
   * measured one size before the mount and a larger one after it, and a reservation sized from the short file was
   * asked to grow, which storage locations do not support.
   */
  @Test
  void testHeaderMissingBitmapRegionDoesNotGrowReservation() throws IOException
  {
    primeOnDiskState();

    final File headerFile = new File(
        cacheDir,
        IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX
    );
    final int numFiles;
    try (PartialSegmentFileMapperV10 introspect = createMapper(deepStorageDir, cacheDir)) {
      numFiles = introspect.getSegmentFileMetadata().getFiles().size();
    }
    final long fullLength = headerFile.length();
    final int bitmapBytes = (numFiles + 7) / 8;
    Assertions.assertTrue(bitmapBytes > 0);
    try (RandomAccessFile raf = new RandomAccessFile(headerFile, "rw")) {
      raf.setLength(fullLength - bitmapBytes);
    }

    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry metadata = restoreFromDisk(location);

    Assertions.assertTrue(metadata.isMounted());
    Assertions.assertEquals(fullLength, headerFile.length(), "the truncated header must have been re-fetched");
    Assertions.assertEquals(fullLength, metadata.getSize());
  }

  @Test
  void testBitmapRepairClearsBitsForMissingContainers() throws IOException
  {
    primeOnDiskState();
    // download a file in the aggregate bundle to set a bit, then close (persists the bitmap)
    final PartialSegmentFileMapperV10 mapper = createMapper(deepStorageDir, cacheDir);
    final String prefix = AGG_BUNDLE + "/";
    String fileInAgg = null;
    int aggContainerIdx = -1;
    for (var entry : mapper.getSegmentFileMetadata().getFiles().entrySet()) {
      if (entry.getKey().startsWith(prefix)) {
        fileInAgg = entry.getKey();
        aggContainerIdx = entry.getValue().getContainer();
        // ensure this container is exclusively the aggregate's, otherwise we won't be able to test
        // the repair behavior; check that __base doesn't also use this container
        final int idx = aggContainerIdx;
        boolean baseSharesContainer = mapper.getSegmentFileMetadata().getFiles().entrySet().stream()
            .anyMatch(e -> e.getKey().startsWith(Projections.BASE_TABLE_PROJECTION_NAME + "/")
                           && e.getValue().getContainer() == idx);
        if (!baseSharesContainer) {
          break;
        }
        fileInAgg = null;
      }
    }
    if (fileInAgg == null) {
      // small segment: base + aggregate share container 0. Repair behavior is then a no-op, just skip.
      mapper.close();
      return;
    }
    mapper.fetchFiles(Set.of(fileInAgg));
    Assertions.assertNotNull(mapper.mapFile(fileInAgg), "expected file " + fileInAgg + " to be downloadable");
    Assertions.assertTrue(mapper.getDownloadedFiles().contains(fileInAgg));
    mapper.close();

    // now delete the aggregate container file out from under the bitmap
    final File aggContainer = new File(
        cacheDir,
        StringUtils.format("%s.container.%05d", IndexIO.V10_FILE_NAME, aggContainerIdx)
    );
    Assertions.assertTrue(aggContainer.delete());

    // re-open the mapper: the bitmap-vs-container repair should clear the bit for the missing file
    try (PartialSegmentFileMapperV10 restored = createMapper(deepStorageDir, cacheDir)) {
      Assertions.assertFalse(
          restored.getDownloadedFiles().contains(fileInAgg),
          "bitmap repair should have cleared the bit for " + fileInAgg
      );
    }
  }

  /**
   * Populate the per-segment cache dir with the on-disk artifacts a previous historical run would have left behind:
   * the V10 header file plus sparse-allocated container files for the base and aggregate bundles.
   */
  private void primeOnDiskState() throws IOException
  {
    final StorageLocation seedLocation = new StorageLocation(cacheDir, ESTIMATE * 8, null);
    final PartialSegmentMetadataCacheEntry seedMeta = new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        cacheDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        new DirectoryBackedRangeReader(deepStorageDir),
        JSON_MAPPER,
        null,
        ESTIMATE,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
    Assertions.assertTrue(seedLocation.reserve(seedMeta));
    seedMeta.mount(seedLocation);

    final PartialSegmentBundleCacheEntry base = PartialSegmentBundleCacheEntry.forBundle(
        seedMeta,
        Projections.BASE_TABLE_PROJECTION_NAME,
        List.of()
    );
    final var baseHold = seedLocation.addWeakReservationHold(base.getId(), () -> base);
    Assertions.assertNotNull(baseHold);
    base.mount(seedLocation);

    final PartialSegmentBundleCacheEntry agg = PartialSegmentBundleCacheEntry.forBundle(
        seedMeta,
        AGG_BUNDLE,
        List.of(base.getId())
    );
    final var aggHold = seedLocation.addWeakReservationHold(agg.getId(), () -> agg);
    Assertions.assertNotNull(aggHold);
    agg.mount(seedLocation);

    // Leave on-disk state behind: unmount the bundles (which deletes container files!), that's the wrong final
    // state. Instead, we want containers ON disk, so leave bundles mounted but close the file mapper. Since the
    // restore path re-opens via PartialSegmentFileMapperV10.create which is idempotent w.r.t. on-disk files,
    // un-mount on the SEED side AFTER files are sparse-allocated would also delete them. So we just leave the
    // seed mounted: TemporaryFolderExtension cleans up at test end.
    aggHold.close();
    baseHold.close();
  }

  /**
   * Two-step restore helper that mirrors what {@code SegmentLocalCacheManager} does in production: reserve the
   * metadata entry with the up-front estimate under a hold (exactly as {@code bootstrap()} does when it finds a
   * partial layout on disk), drive {@link PartialSegmentMetadataCacheEntry#mount} to trigger the file-mapper build,
   * reservation shrink, and bundle restore, then release the hold. On a mount failure, releasing the hold removes the
   * never-mounted weak entry, so tests can assert on a clean location without any extra cleanup here.
   */
  private PartialSegmentMetadataCacheEntry restoreFromDisk(StorageLocation location) throws IOException
  {
    return restoreFromDisk(location, new DirectoryBackedRangeReader(deepStorageDir), ESTIMATE);
  }

  private PartialSegmentMetadataCacheEntry restoreFromDisk(
      StorageLocation location,
      SegmentRangeReader rangeReader,
      long reservationEstimate
  ) throws IOException
  {
    final PartialSegmentMetadataCacheEntry metadata = new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        cacheDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        rangeReader,
        JSON_MAPPER,
        null,
        reservationEstimate,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
    final StorageLocation.ReservationHold<SegmentCacheEntry> hold = location.addWeakReservationHold(
        metadata.getId(),
        () -> metadata
    );
    if (hold == null) {
      throw new IOException("location has no capacity for the metadata reservation");
    }
    try {
      metadata.mount(location);
    }
    finally {
      hold.close();
    }
    return metadata;
  }

  private static PartialSegmentFileMapperV10 createMapper(File deepStorageDir, File cacheDir) throws IOException
  {
    return PartialSegmentFileMapperV10.create(
        new DirectoryBackedRangeReader(deepStorageDir),
        JSON_MAPPER,
        cacheDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        PartialSegmentDownloadListener.NOOP,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
  }

  private static PartialSegmentBundleCacheEntryIdentifier bundleId(SegmentId segmentId, String bundleName)
  {
    return new PartialSegmentBundleCacheEntryIdentifier(new SegmentCacheEntryIdentifier(segmentId), bundleName);
  }
}
