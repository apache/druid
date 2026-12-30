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
import com.google.common.io.Files;
import com.google.common.primitives.Ints;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.file.CountingRangeReader;
import org.apache.druid.segment.file.PartialSegmentFileMapperV10;
import org.apache.druid.segment.file.SegmentFileBuilder;
import org.apache.druid.segment.file.SegmentFileBuilderV10;
import org.apache.druid.segment.projections.Projections;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class PartialSegmentMetadataCacheEntryTest
{
  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();
  private static final SegmentId SEGMENT_ID = SegmentId.of("test", Intervals.of("2025/2026"), "v1", 0);
  private static final SegmentId OTHER_SEGMENT_ID = SegmentId.of("other", Intervals.of("2025/2026"), "v1", 0);
  // a second segment id for the same entry to act on behalf of, as it would for a copy of SEGMENT_ID that has the same
  // files under a new version
  private static final SegmentId SECOND_SEGMENT_ID = SegmentId.of("test", Intervals.of("2025/2026"), "v2", 0);
  private static final long ESTIMATE = 16 * 1024 * 1024L;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private File segmentFile;
  private File cacheDir;
  private int fixtureSeq;

  @BeforeEach
  void setup() throws IOException
  {
    segmentFile = buildTestSegment(20);
    cacheDir = temporaryFolder.newFolder("cache");
  }

  @Test
  void testMountFetchesHeaderAndShrinksReservation() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    Assertions.assertEquals(ESTIMATE, entry.getSize());
    Assertions.assertEquals(ESTIMATE, location.currentSizeBytes());

    entry.mount(location);

    Assertions.assertTrue(entry.isMounted());
    Assertions.assertNotNull(entry.getFileMapper());
    Assertions.assertNotNull(entry.getSegmentFileMetadata());
    final long actualSize = entry.getSize();
    Assertions.assertTrue(actualSize > 0 && actualSize < ESTIMATE, "expected shrink, got " + actualSize);
    Assertions.assertEquals(actualSize, location.currentSizeBytes());

    final File headerFile = new File(cacheDir, IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX);
    Assertions.assertTrue(headerFile.exists());
    Assertions.assertEquals(headerFile.length(), actualSize);
  }

  @Test
  void testMountFailsWhenActualExceedsEstimate()
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    // estimate of 8 bytes is way too small for any real V10 header
    final PartialSegmentMetadataCacheEntry entry = newEntry(8);
    Assertions.assertTrue(location.reserve(entry));

    final DruidException thrown = Assertions.assertThrows(
        DruidException.class,
        () -> entry.mount(location)
    );
    Assertions.assertTrue(
        thrown.getMessage().contains("virtualStorageMetadataReservationEstimate"),
        "expected operator-facing config hint, got: " + thrown.getMessage()
    );
    Assertions.assertFalse(entry.isMounted());
    Assertions.assertNull(entry.getFileMapper());
    // reservation accounting is unchanged
    Assertions.assertEquals(8, entry.getSize());
    Assertions.assertEquals(8, location.currentSizeBytes());
    // mount failure must delete the on-disk header so a retry starts clean (matches eager SegmentCacheEntry behavior)
    final File headerFile = new File(cacheDir, IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX);
    Assertions.assertFalse(headerFile.exists(), "mount failure must delete the on-disk header file");
  }

  @Test
  void testReclaimCannotEvictAnEntryWhileItIsMounting() throws Exception
  {
    // Room for one entry's reservation and no more, so a second reservation can only succeed by reclaiming the first.
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE, null);
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final PartialSegmentMetadataCacheEntry entry = newGatedEntry(ESTIMATE, entered, release);

    final StorageLocation.ReservationHold<SegmentCacheEntry> reserver =
        location.addWeakReservationHold(entry.getId(), () -> entry);
    Assertions.assertNotNull(reserver);

    final ExecutorService exec = Execs.multiThreaded(1, "mount-self-hold-test-%d");
    try {
      final Future<?> mounting = exec.submit(() -> {
        entry.mount(location);
        return null;
      });
      Assertions.assertTrue(entered.await(30, TimeUnit.SECONDS), "mount must reach the gated read");

      // The acquire that started this mount gives up. Nothing outside the mount holds the entry now, which is
      // exactly when reclaim would previously have been free to take it.
      reserver.close();

      // A reservation that only fits if this entry is evicted. It must fail rather than pull the entry out from
      // under the mount that is still filling it.
      final PartialSegmentMetadataCacheEntry other = new PartialSegmentMetadataCacheEntry(
          new SegmentCacheEntryIdentifier(OTHER_SEGMENT_ID),
          OTHER_SEGMENT_ID,
          cacheDir,
          IndexIO.V10_FILE_NAME,
          List.of(),
          new DirectoryBackedRangeReader(segmentFile.getParentFile()),
          JSON_MAPPER,
          null,
          ESTIMATE,
          PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
          PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
      );
      final StorageLocation.ReservationHold<SegmentCacheEntry> contender =
          location.addWeakReservationHold(other.getId(), () -> other);
      Assertions.assertNull(contender, "reclaim must not evict an entry whose mount is still in flight");
      Assertions.assertNotNull(
          location.getCacheEntry(entry.getId()),
          "the mounting entry must still be registered"
      );

      release.countDown();
      mounting.get(30, TimeUnit.SECONDS);
    }
    finally {
      release.countDown();
      exec.shutdownNow();
    }

    // The mount ran to completion against an entry the location still knows about.
    Assertions.assertTrue(entry.isMounted());
    Assertions.assertNotNull(location.getCacheEntry(entry.getId()));
  }

  @Test
  void testMountIsIdempotentInSameLocation() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));

    entry.mount(location);
    final PartialSegmentFileMapperV10 firstMapper = entry.getFileMapper();
    Assertions.assertNotNull(firstMapper);

    entry.mount(location);
    Assertions.assertSame(firstMapper, entry.getFileMapper());
  }

  @Test
  void testMountInDifferentLocationThrows() throws IOException
  {
    final StorageLocation location1 = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final File otherDir = temporaryFolder.newFolder("other");
    final StorageLocation location2 = new StorageLocation(otherDir, ESTIMATE * 4, null);

    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location1.reserve(entry));
    entry.mount(location1);

    Assertions.assertThrows(DruidException.class, () -> entry.mount(location2));
  }

  @Test
  void testUnmountClearsState() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);
    Assertions.assertTrue(entry.isMounted());

    entry.unmount();

    Assertions.assertFalse(entry.isMounted());
    Assertions.assertNull(entry.getFileMapper());
    Assertions.assertNull(entry.getSegmentFileMetadata());
  }

  @Test
  void testUnmountIsIdempotent() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);
    entry.unmount();
    entry.unmount(); // second call is a no-op
  }

  @Test
  void testUnmountDeletesHeaderFile() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);

    final File headerFile = new File(cacheDir, IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX);
    Assertions.assertTrue(headerFile.exists());

    entry.unmount();
    Assertions.assertFalse(headerFile.exists(), "unmount must delete the entry's storage-location header file");
  }

  @Test
  void testOnUnmountHookRunsAfterStorageLocationCleanup() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);

    final File headerFile = new File(cacheDir, IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX);
    final AtomicReference<Boolean> headerExistsWhenHookFired = new AtomicReference<>();
    final AtomicReference<Boolean> hookFired = new AtomicReference<>(false);
    entry.setOnUnmount(SEGMENT_ID, () -> {
      hookFired.set(true);
      headerExistsWhenHookFired.set(headerFile.exists());
    });

    entry.unmount();
    Assertions.assertTrue(hookFired.get(), "onUnmount hook must run");
    Assertions.assertEquals(
        Boolean.FALSE,
        headerExistsWhenHookFired.get(),
        "hook must observe header already deleted (storage-location cleanup runs first)"
    );
  }

  @Test
  void testOnUnmountHookRunsOnReleaseBeforeMount()
  {
    // if a caller sets the onUnmount hook before mount() and then releases the reservation on a mount-failure path
    // (or without ever calling mount), unmount() must still fire the hook — otherwise external cleanup
    // (e.g. info-file deletion) would leak.
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    final AtomicReference<Boolean> hookFired = new AtomicReference<>(false);
    entry.setOnUnmount(SEGMENT_ID, () -> hookFired.set(true));

    entry.unmount();
    Assertions.assertTrue(hookFired.get(), "onUnmount hook must run even when the entry was never mounted");

    // Second unmount is a no-op — the hook must not double-fire.
    hookFired.set(false);
    entry.unmount();
    Assertions.assertFalse(hookFired.get(), "onUnmount hook must fire exactly once across repeated unmount() calls");
  }

  @Test
  void testOnUnmountHooksAreKeptPerSegment() throws IOException
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);

    final AtomicInteger replacedRuns = new AtomicInteger();
    final AtomicInteger firstRuns = new AtomicInteger();
    final AtomicInteger secondRuns = new AtomicInteger();
    final AtomicInteger clearedRuns = new AtomicInteger();
    entry.setOnUnmount(SEGMENT_ID, replacedRuns::incrementAndGet);
    entry.setOnUnmount(SECOND_SEGMENT_ID, secondRuns::incrementAndGet);
    // setting a hook again replaces the hook of that segment only
    entry.setOnUnmount(SEGMENT_ID, firstRuns::incrementAndGet);
    // and null clears the hook of that segment only
    entry.setOnUnmount(OTHER_SEGMENT_ID, clearedRuns::incrementAndGet);
    entry.setOnUnmount(OTHER_SEGMENT_ID, null);

    entry.unmount();
    Assertions.assertEquals(1, firstRuns.get());
    Assertions.assertEquals(1, secondRuns.get());
    Assertions.assertEquals(0, replacedRuns.get(), "a replaced hook must not run");
    Assertions.assertEquals(0, clearedRuns.get(), "a cleared hook must not run");

    entry.unmount();
    Assertions.assertEquals(1, firstRuns.get(), "hooks run once");
    Assertions.assertEquals(1, secondRuns.get(), "hooks run once");
  }

  @Test
  void testOnUnmountHookThatThrowsDoesNotStopTheOthers()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    final AtomicInteger firstRuns = new AtomicInteger();
    final AtomicInteger secondRuns = new AtomicInteger();
    // hooks run in no particular order, so put a failing one between two others
    entry.setOnUnmount(SEGMENT_ID, firstRuns::incrementAndGet);
    entry.setOnUnmount(OTHER_SEGMENT_ID, () -> {
      throw new IllegalStateException("hook failure");
    });
    entry.setOnUnmount(SECOND_SEGMENT_ID, secondRuns::incrementAndGet);

    entry.unmount();
    Assertions.assertEquals(1, firstRuns.get());
    Assertions.assertEquals(1, secondRuns.get());
  }

  @Test
  void testBundlesInMountOrderReturnsRootsInInputOrderWhenNoBase()
  {
    // With no __base bundle in the mapped segment (entry not mounted), inferBundleDependencies returns [] for every
    // input, so the walker returns roots in their original iteration order.
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertEquals(
        List.of("a", "b", "c"),
        entry.bundlesInMountOrder(List.of("a", "b", "c"))
    );
  }

  @Test
  void testBundlesInMountOrderExpandsWithBaseWhenPresent() throws IOException
  {
    // A segment carrying __base: dependents' expansion places __base first, then the dependent itself.
    final PartialSegmentMetadataCacheEntry entry = mountedEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "some_projection")
    );
    Assertions.assertEquals(
        List.of(Projections.BASE_TABLE_PROJECTION_NAME, "some_projection"),
        entry.bundlesInMountOrder(List.of("some_projection"))
    );
  }

  @Test
  void testBundlesInMountOrderDedupsBaseAcrossMultipleDependents() throws IOException
  {
    // When multiple dependents share a common dependency, mount order emits it exactly once at the front.
    final PartialSegmentMetadataCacheEntry entry = mountedEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a", "projection_b")
    );
    Assertions.assertEquals(
        List.of(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a", "projection_b"),
        entry.bundlesInMountOrder(List.of("projection_a", "projection_b"))
    );
  }

  @Test
  void testRuleStateEmptyByDefault()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertFalse(entry.isRuleHeld());
    Assertions.assertNull(entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of(), entry.getRuleSelectedBundleNames(SEGMENT_ID));
  }

  @Test
  void testApplyRuleBeforeMountThrows()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertThrows(
        DruidException.class,
        () -> entry.applyRule(SEGMENT_ID, "fp", Set.of("bundle"))
    );
  }

  @Test
  void testApplyRuleSetsFingerprintAndSelection() throws IOException
  {
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    Assertions.assertTrue(entry.isRuleHeld());
    Assertions.assertEquals("fp1", entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of("projection_a"), entry.getRuleSelectedBundleNames(SEGMENT_ID));
  }

  @Test
  void testApplyRuleSameArgsIsIdempotent() throws IOException
  {
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    Assertions.assertEquals("fp1", entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of("projection_a"), entry.getRuleSelectedBundleNames(SEGMENT_ID));
  }

  @Test
  void testApplyRuleSwapUpdatesFingerprintAndSelection() throws IOException
  {
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a", "projection_b")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    entry.applyRule(SEGMENT_ID, "fp2", Set.of("projection_b"));
    Assertions.assertEquals("fp2", entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of("projection_b"), entry.getRuleSelectedBundleNames(SEGMENT_ID));
  }

  @Test
  void testClearRuleReleasesState() throws IOException
  {
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    Assertions.assertTrue(entry.isRuleHeld());
    entry.clearRule(SEGMENT_ID);
    Assertions.assertFalse(entry.isRuleHeld());
    Assertions.assertNull(entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of(), entry.getRuleSelectedBundleNames(SEGMENT_ID));
  }

  @Test
  void testClearRuleOnNoRuleIsNoop() throws IOException
  {
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME)
    );
    entry.clearRule(SEGMENT_ID);
    Assertions.assertFalse(entry.isRuleHeld());
  }

  @Test
  void testRulesOfTwoSegmentsPinTheUnionOfTheirSelections() throws IOException
  {
    final StorageLocation location = newLocation();
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryAt(
        location,
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a", "projection_b")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    entry.applyRule(SECOND_SEGMENT_ID, "fp2", Set.of("projection_b"));

    // each segment has its own rule
    Assertions.assertTrue(entry.isRuleHeld(SEGMENT_ID));
    Assertions.assertEquals("fp1", entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of("projection_a"), entry.getRuleSelectedBundleNames(SEGMENT_ID));
    Assertions.assertTrue(entry.isRuleHeld(SECOND_SEGMENT_ID));
    Assertions.assertEquals("fp2", entry.getRuleFingerprint(SECOND_SEGMENT_ID));
    Assertions.assertEquals(Set.of("projection_b"), entry.getRuleSelectedBundleNames(SECOND_SEGMENT_ID));
    Assertions.assertFalse(entry.isRuleHeld(OTHER_SEGMENT_ID));
    Assertions.assertNull(entry.getRuleFingerprint(OTHER_SEGMENT_ID));
    Assertions.assertEquals(Set.of(), entry.getRuleSelectedBundleNames(OTHER_SEGMENT_ID));

    // the entry pins what either rule selects
    entry.ensureBundleResidentForRule("projection_a");
    entry.ensureBundleResidentForRule("projection_b");
    Assertions.assertTrue(entry.isBundleRuleHeld("projection_a"));
    Assertions.assertTrue(entry.isBundleRuleHeld("projection_b"));

    // clearing the rule of one segment narrows that to what the other still selects
    entry.clearRule(SEGMENT_ID);
    Assertions.assertFalse(entry.isRuleHeld(SEGMENT_ID));
    Assertions.assertNull(entry.getRuleFingerprint(SEGMENT_ID));
    Assertions.assertEquals(Set.of(), entry.getRuleSelectedBundleNames(SEGMENT_ID));
    Assertions.assertTrue(entry.isRuleHeld(SECOND_SEGMENT_ID));
    Assertions.assertEquals("fp2", entry.getRuleFingerprint(SECOND_SEGMENT_ID));
    Assertions.assertTrue(entry.isRuleHeld(), "a rule is still applied for the other segment");
    Assertions.assertFalse(entry.isBundleRuleHeld("projection_a"));
    Assertions.assertTrue(entry.isBundleRuleHeld("projection_b"));

    // the bundle that only the cleared rule selected is evictable now, the other is not
    location.removeUnheldWeakEntry(bundleId(entry, "projection_a"));
    location.removeUnheldWeakEntry(bundleId(entry, "projection_b"));
    Assertions.assertFalse(location.isWeakReserved(bundleId(entry, "projection_a")));
    Assertions.assertTrue(location.isWeakReserved(bundleId(entry, "projection_b")));

    entry.clearRule(SECOND_SEGMENT_ID);
    Assertions.assertFalse(entry.isRuleHeld());
    Assertions.assertFalse(entry.isBundleRuleHeld("projection_b"));
    location.removeUnheldWeakEntry(bundleId(entry, "projection_b"));
    Assertions.assertFalse(location.isWeakReserved(bundleId(entry, "projection_b")));
  }

  @Test
  void testBundleSelectedForTwoSegmentsStaysPinnedUntilBothRulesLetGo() throws IOException
  {
    final StorageLocation location = newLocation();
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryAt(
        location,
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a", "projection_b")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    entry.applyRule(SECOND_SEGMENT_ID, "fp2", Set.of("projection_a", "projection_b"));
    entry.ensureBundleResidentForRule("projection_a");
    entry.ensureBundleResidentForRule("projection_b");

    // swapping the rule of one segment only releases what no other rule selects
    entry.applyRule(SECOND_SEGMENT_ID, "fp3", Set.of());
    Assertions.assertEquals("fp3", entry.getRuleFingerprint(SECOND_SEGMENT_ID));
    Assertions.assertEquals(Set.of(), entry.getRuleSelectedBundleNames(SECOND_SEGMENT_ID));
    Assertions.assertEquals("fp1", entry.getRuleFingerprint(SEGMENT_ID), "the rule of the other segment is untouched");
    Assertions.assertEquals(Set.of("projection_a"), entry.getRuleSelectedBundleNames(SEGMENT_ID));
    Assertions.assertTrue(entry.isBundleRuleHeld("projection_a"), "still selected for the other segment");
    Assertions.assertFalse(entry.isBundleRuleHeld("projection_b"));

    // and a swap that selects a bundle which is still resident pins it again
    entry.applyRule(SEGMENT_ID, "fp4", Set.of("projection_b"));
    Assertions.assertFalse(entry.isBundleRuleHeld("projection_a"));
    Assertions.assertTrue(entry.isBundleRuleHeld("projection_b"));

    entry.clearRule(SEGMENT_ID);
    Assertions.assertFalse(entry.isBundleRuleHeld("projection_b"));
    Assertions.assertTrue(entry.isRuleHeld(), "the rule with the empty selection is still applied");
    entry.clearRule(SECOND_SEGMENT_ID);
    Assertions.assertFalse(entry.isRuleHeld());
  }

  @Test
  void testMetadataStaysPinnedUntilTheLastRuleIsCleared() throws IOException
  {
    final StorageLocation location = newLocation();
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryAt(
        location,
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a")
    );
    final long holdsWithoutRules = location.getWeakStats().getInternalHoldCount();

    // no bundle is mounted in this test, so the hold the entry takes on itself is all that pins it
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    Assertions.assertEquals(holdsWithoutRules + 1, location.getWeakStats().getInternalHoldCount());
    // a rule that selects nothing pins the metadata as well, and the entry holds itself once however many rules it has
    entry.applyRule(SECOND_SEGMENT_ID, "fp2", Set.of());
    Assertions.assertEquals(holdsWithoutRules + 1, location.getWeakStats().getInternalHoldCount());

    entry.clearRule(SEGMENT_ID);
    Assertions.assertEquals(holdsWithoutRules + 1, location.getWeakStats().getInternalHoldCount());
    location.removeUnheldWeakEntry(entry.getId());
    Assertions.assertTrue(location.isWeakReserved(entry.getId()), "still pinned by the rule of the other segment");
    Assertions.assertTrue(entry.isMounted());

    entry.clearRule(SECOND_SEGMENT_ID);
    Assertions.assertEquals(holdsWithoutRules, location.getWeakStats().getInternalHoldCount());
    location.removeUnheldWeakEntry(entry.getId());
    Assertions.assertFalse(location.isWeakReserved(entry.getId()), "evictable once the last rule is cleared");
    Assertions.assertFalse(entry.isMounted());
  }

  @Test
  void testGetRealizedBytesCountsTheSelectionOfTheGivenSegment() throws IOException
  {
    final StorageLocation location = newLocation();
    final PartialSegmentMetadataCacheEntry entry = mountedWeakEntryAt(
        location,
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "projection_a", "projection_b")
    );
    entry.applyRule(SEGMENT_ID, "fp1", Set.of("projection_a"));
    entry.applyRule(SECOND_SEGMENT_ID, "fp2", Set.of("projection_a", "projection_b"));
    entry.ensureBundleResidentForRule("projection_a");
    entry.ensureBundleResidentForRule("projection_b");

    final long metadataBytes = entry.getSize();
    final long baseBytes = bundleSize(location, entry, Projections.BASE_TABLE_PROJECTION_NAME);
    final long aBytes = bundleSize(location, entry, "projection_a");
    final long bBytes = bundleSize(location, entry, "projection_b");

    // each segment reports what its own rule selects, plus the base bundle those selections depend on
    Assertions.assertEquals(metadataBytes + baseBytes + aBytes, entry.getRealizedBytes(SEGMENT_ID));
    Assertions.assertEquals(metadataBytes + baseBytes + aBytes + bBytes, entry.getRealizedBytes(SECOND_SEGMENT_ID));
    Assertions.assertEquals(metadataBytes, entry.getRealizedBytes(OTHER_SEGMENT_ID), "no rule for this segment");

    entry.clearRule(SECOND_SEGMENT_ID);
    Assertions.assertEquals(metadataBytes + baseBytes + aBytes, entry.getRealizedBytes(SEGMENT_ID));
    Assertions.assertEquals(metadataBytes, entry.getRealizedBytes(SECOND_SEGMENT_ID));
    entry.clearRule(SEGMENT_ID);
  }

  @Test
  void testConstructorRejectsNonPositiveEstimate()
  {
    Assertions.assertThrows(
        DruidException.class,
        () -> new PartialSegmentMetadataCacheEntry(
            new SegmentCacheEntryIdentifier(SEGMENT_ID),
            SEGMENT_ID,
            cacheDir,
            IndexIO.V10_FILE_NAME,
            List.of(),
            new DirectoryBackedRangeReader(segmentFile.getParentFile()),
            JSON_MAPPER,
            null,
            0,
            PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
            PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
        )
    );
  }

  @Test
  void testGettersReturnNullBeforeMount()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertFalse(entry.isMounted());
    Assertions.assertNull(entry.getFileMapper());
    Assertions.assertNull(entry.getSegmentFileMetadata());
  }

  @Test
  void testUnmountDefersHeaderDeleteWhileReferenceHeld() throws Exception
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);

    final File headerFile = new File(
        cacheDir,
        IndexIO.V10_FILE_NAME + PartialSegmentFileMapperV10.METADATA_HEADER_SUFFIX
    );
    Assertions.assertTrue(headerFile.exists());

    final Closeable ref = entry.acquireMetadataReference();
    Assertions.assertTrue(entry.isMounted());

    entry.unmount();
    // Header file MUST persist while the reference is held, even though unmount has been called.
    Assertions.assertTrue(headerFile.exists(), "header file should persist while reference is held");
    Assertions.assertTrue(entry.isMounted(), "fileMapper should not be closed while reference is held");

    ref.close();
    // Last reference released, deferred cleanup fires on this thread.
    Assertions.assertFalse(headerFile.exists(), "header file should be deleted after last reference releases");
    Assertions.assertFalse(entry.isMounted());
  }

  @Test
  void testConcurrentMountIsDeduplicated() throws Exception
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final CountingRangeReader rangeReader = new CountingRangeReader(segmentFile.getParentFile());
    final PartialSegmentMetadataCacheEntry entry = new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        cacheDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        rangeReader,
        JSON_MAPPER,
        null,
        ESTIMATE,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
    Assertions.assertTrue(location.reserve(entry));

    final int threads = 8;
    final CountDownLatch start = new CountDownLatch(1);
    final CountDownLatch done = new CountDownLatch(threads);
    final AtomicInteger errors = new AtomicInteger();
    final ExecutorService exec = Execs.multiThreaded(threads, "partial-segment-tests-%d");
    try {
      for (int i = 0; i < threads; i++) {
        exec.submit(() -> {
          try {
            start.await();
            entry.mount(location);
          }
          catch (Throwable t) {
            errors.incrementAndGet();
          }
          finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      Assertions.assertTrue(done.await(30, TimeUnit.SECONDS));
      Assertions.assertEquals(0, errors.get());
      Assertions.assertTrue(entry.isMounted());
      // Dedup proof: even with 8 concurrent mount() callers, the slow PartialSegmentFileMapperV10.create() path
      // (which range-reads the header) ran exactly once. Without CAS+SettableFuture dedup, every caller would
      // serialize through entryLock and each would still skip the actual fetch (early-return on already-mounted),
      // but the FIRST few callers racing past the pre-check would re-fetch, counting range reads is the cleanest
      // way to assert the slow work was deduped end to end.
      Assertions.assertEquals(
          1,
          rangeReader.getHeaderReadCount(),
          "expected exactly one range-read of the header across 8 concurrent mounters"
      );
    }
    finally {
      exec.shutdownNow();
    }
  }

  @Test
  void testMountRollsBackIfEntryNoLongerReservedAtLocation() throws Exception
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));

    // Externally evict the entry by releasing it (without going through entry.unmount() ourselves). This simulates
    // the race where a hold/reservation gets dropped (concurrent cancellation, coordinator drop) and the location
    // no longer knows about the entry by the time mount() finishes its work.
    location.release(entry);
    Assertions.assertFalse(entry.isMounted(), "release should have triggered cleanup");
    Assertions.assertFalse(location.isReserved(entry.getId()));

    // Call mount() again without re-reserving. doMount will succeed (on-disk header is still present and the
    // file mapper opens), but the post-mount check should detect the missing reservation and roll back.
    entry.mount(location);
    Assertions.assertFalse(
        entry.isMounted(),
        "mount must roll back when post-mount check detects the entry is no longer reserved with the location"
    );
    Assertions.assertEquals(0, location.currentSizeBytes(), "no reservation should linger after rollback");
  }

  @Test
  void testAcquireMetadataReferenceBeforeMountThrows()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertThrows(DruidException.class, entry::acquireMetadataReference);
  }

  @Test
  void testAcquireMetadataReferenceAfterCleanupCompletesThrows() throws Exception
  {
    final StorageLocation location = new StorageLocation(cacheDir, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);
    entry.unmount(); // no references; cleanup runs synchronously
    Assertions.assertFalse(entry.isMounted());
    Assertions.assertThrows(DruidException.class, entry::acquireMetadataReference);
  }

  @Test
  void testAcquireReferenceBeforeMountReturnsEmpty()
  {
    // Segment-level acquireReference returns empty (not throw) when the entry isn't mounted, matches the
    // SegmentCacheEntry contract used by SegmentLocalCacheManager.acquireCachedSegment to skip locations that don't
    // have the segment.
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertEquals(Optional.empty(), entry.acquireReference(SEGMENT_ID));
  }

  @Test
  void testInferBundleDependenciesForBaseReturnsEmpty()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertEquals(
        List.of(),
        entry.inferBundleDependencies(Projections.BASE_TABLE_PROJECTION_NAME)
    );
  }

  @Test
  void testInferBundleDependenciesForRootReturnsEmpty()
  {
    final PartialSegmentMetadataCacheEntry entry = newEntry(ESTIMATE);
    Assertions.assertEquals(
        List.of(),
        entry.inferBundleDependencies(SegmentFileBuilder.ROOT_BUNDLE_NAME)
    );
  }

  @Test
  void testInferBundleDependenciesIncludesBaseWhenBaseBundlePresent() throws IOException
  {
    // A segment that carries a __base bundle (the non-clustered base+projection shape): every non-base/root bundle
    // depends on it. Asserted uniformly for an aggregate-projection bundle and for a cluster-group bundle name (the
    // latter standing in for the future clustered+shared-columns layout, where groups will share __base).
    final PartialSegmentMetadataCacheEntry entry = mountedEntryOver(
        buildSegmentWithBundles(Projections.BASE_TABLE_PROJECTION_NAME, "some_projection")
    );
    for (String dependent : List.of("some_projection", Projections.getClusterGroupBundleName(List.of(0, 1)))) {
      final List<PartialSegmentBundleCacheEntryIdentifier> deps = entry.inferBundleDependencies(dependent);
      Assertions.assertEquals(1, deps.size(), "expected a __base dependency for bundle[" + dependent + "]");
      Assertions.assertEquals(entry.getId(), deps.getFirst().parentId());
      Assertions.assertEquals(Projections.BASE_TABLE_PROJECTION_NAME, deps.getFirst().bundleName());
    }
  }

  @Test
  void testInferBundleDependenciesEmptyWhenSegmentHasNoBaseBundle() throws IOException
  {
    // A clustered + aggregate-projection segment with no shared columns has no __base bundle: the base data lives in
    // per-group __base$<ids> bundles and the aggregate projection is self-contained. So neither a cluster group nor
    // the aggregate projection has a dependency. (Pre-shared-columns; the old "aggregate always depends on __base"
    // rule would have wrongly tried to mount a nonexistent __base for the projection bundle.)
    final PartialSegmentMetadataCacheEntry entry = mountedEntryOver(
        buildSegmentWithBundles(
            Projections.getClusterGroupBundleName(List.of(0)),
            Projections.getClusterGroupBundleName(List.of(1)),
            "some_projection"
        )
    );
    Assertions.assertEquals(
        List.of(),
        entry.inferBundleDependencies(Projections.getClusterGroupBundleName(List.of(0)))
    );
    Assertions.assertEquals(List.of(), entry.inferBundleDependencies("some_projection"));
  }

  /**
   * A range reader that parks the first read until the test lets it through, so a mount can be held mid-flight.
   */
  private PartialSegmentMetadataCacheEntry newGatedEntry(long estimate, CountDownLatch entered, CountDownLatch release)
  {
    final SegmentRangeReader delegate = new DirectoryBackedRangeReader(segmentFile.getParentFile());
    final AtomicBoolean gated = new AtomicBoolean(false);
    final SegmentRangeReader gatedReader = (filename, offset, length) -> {
      if (gated.compareAndSet(false, true)) {
        entered.countDown();
        try {
          if (!release.await(30, TimeUnit.SECONDS)) {
            throw new IOException("timed out waiting for the test to release the mount");
          }
        }
        catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException(e);
        }
      }
      return delegate.readRange(filename, offset, length);
    };
    return new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        cacheDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        gatedReader,
        JSON_MAPPER,
        null,
        estimate,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
  }

  private PartialSegmentMetadataCacheEntry newEntry(long estimate)
  {
    return new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        cacheDir,
        IndexIO.V10_FILE_NAME,
        List.of(),
        new DirectoryBackedRangeReader(segmentFile.getParentFile()),
        JSON_MAPPER,
        null,
        estimate,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
  }

  private File buildTestSegment(int numFiles) throws IOException
  {
    final File baseDir = temporaryFolder.newFolder("deep_storage");
    try (SegmentFileBuilderV10 builder = SegmentFileBuilderV10.create(JSON_MAPPER, baseDir, CompressionStrategy.NONE)) {
      for (int i = 0; i < numFiles; ++i) {
        File tmpFile = temporaryFolder.newFile(StringUtils.format("smoosh-%d.bin", i));
        Files.write(Ints.toByteArray(i), tmpFile);
        builder.add(StringUtils.format("%d", i), tmpFile);
      }
    }
    return new File(baseDir, IndexIO.V10_FILE_NAME);
  }

  /**
   * Build a V10 segment whose containers are tagged with exactly the given bundle names (one column file per bundle),
   * so {@link PartialSegmentMetadataCacheEntry#inferBundleDependencies} can be exercised against a known bundle set
   * without a full ingestion. Returns the deep-storage directory containing the V10 file.
   */
  private File buildSegmentWithBundles(String... bundleNames) throws IOException
  {
    final int seq = fixtureSeq++;
    final File baseDir = temporaryFolder.newFolder("deep_" + seq);
    try (SegmentFileBuilderV10 builder = SegmentFileBuilderV10.create(JSON_MAPPER, baseDir, CompressionStrategy.NONE)) {
      for (int i = 0; i < bundleNames.length; ++i) {
        builder.startFileBundle(bundleNames[i]);
        final File tmpFile = temporaryFolder.newFile(StringUtils.format("fixture-%d-%d.bin", seq, i));
        Files.write(Ints.toByteArray(i), tmpFile);
        builder.add(bundleNames[i] + "/col", tmpFile);
      }
    }
    return baseDir;
  }

  /**
   * Reserve and mount a fresh metadata entry over the segment in {@code deepStorageDir}, into a per-call cache
   * directory. The mounted entry's file mapper is what {@code inferBundleDependencies} probes for base-bundle presence.
   */
  private PartialSegmentMetadataCacheEntry mountedEntryOver(File deepStorageDir) throws IOException
  {
    final File cache = temporaryFolder.newFolder("cache_" + (fixtureSeq++));
    final StorageLocation location = new StorageLocation(cache, ESTIMATE * 4, null);
    final PartialSegmentMetadataCacheEntry entry = new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        cache,
        IndexIO.V10_FILE_NAME,
        List.of(),
        new DirectoryBackedRangeReader(deepStorageDir),
        JSON_MAPPER,
        null,
        ESTIMATE,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
    Assertions.assertTrue(location.reserve(entry));
    entry.mount(location);
    return entry;
  }

  /**
   * Variant of {@link #mountedEntryOver} that leaves the entry registered but unheld, so the mounted entry is a real
   * weak reservation — needed by the rule-holds state machine, which calls
   * {@link StorageLocation#addWeakReservationHoldIfExists} on itself when {@code applyRule} runs.
   */
  private PartialSegmentMetadataCacheEntry mountedWeakEntryOver(File deepStorageDir) throws IOException
  {
    return mountedWeakEntryAt(newLocation(), deepStorageDir);
  }

  /**
   * {@link #mountedWeakEntryOver} at a location the test keeps a handle on, to look at what is reserved and held there.
   */
  private PartialSegmentMetadataCacheEntry mountedWeakEntryAt(StorageLocation location, File deepStorageDir)
      throws IOException
  {
    final PartialSegmentMetadataCacheEntry entry = new PartialSegmentMetadataCacheEntry(
        new SegmentCacheEntryIdentifier(SEGMENT_ID),
        SEGMENT_ID,
        location.getPath(),
        IndexIO.V10_FILE_NAME,
        List.of(),
        new DirectoryBackedRangeReader(deepStorageDir),
        JSON_MAPPER,
        null,
        ESTIMATE,
        PartialSegmentFileMapperV10.DEFAULT_COALESCE_GAP_BYTES,
        PartialSegmentFileMapperV10.DEFAULT_MAX_FETCH_RUN_BYTES
    );
    // Reserve under a hold, mount, then release: the entry stays registered but unheld, as it would after a
    // bootstrap restore.
    final StorageLocation.ReservationHold<SegmentCacheEntry> hold =
        location.addWeakReservationHold(entry.getId(), () -> entry);
    Assertions.assertNotNull(hold);
    entry.mount(location);
    hold.close();
    return entry;
  }

  private StorageLocation newLocation() throws IOException
  {
    return new StorageLocation(temporaryFolder.newFolder("cache_" + (fixtureSeq++)), ESTIMATE * 4, null);
  }

  private static PartialSegmentBundleCacheEntryIdentifier bundleId(
      PartialSegmentMetadataCacheEntry entry,
      String bundleName
  )
  {
    return new PartialSegmentBundleCacheEntryIdentifier(entry.getId(), bundleName);
  }

  private static long bundleSize(StorageLocation location, PartialSegmentMetadataCacheEntry entry, String bundleName)
  {
    final CacheEntry bundle = location.getCacheEntry(bundleId(entry, bundleName));
    Assertions.assertNotNull(bundle, "bundle[" + bundleName + "] must be resident");
    Assertions.assertTrue(bundle.getSize() > 0, "bundle[" + bundleName + "] must have a size");
    return bundle.getSize();
  }
}
