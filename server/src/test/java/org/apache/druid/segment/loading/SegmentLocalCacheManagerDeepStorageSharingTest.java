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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import org.apache.druid.jackson.SegmentizerModule;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentLazyLoadFailCallback;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.TestSegmentUtils;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.apache.druid.timeline.partition.TombstoneShardSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Tests for {@link SegmentLoaderConfig#isDeepStoragePathCacheEntries()}, where segments that have the same load spec
 * are served out of a single cache entry. The segments here are complete ones, for both a regular cache and virtual
 * storage; partial segments are covered by {@link SegmentLocalCacheManagerPartialRuleLoadTest}.
 */
class SegmentLocalCacheManagerDeepStorageSharingTest
{
  @TempDir
  File tempDir;

  private ObjectMapper jsonMapper;
  private File cacheRoot;

  @BeforeEach
  void setUp() throws IOException
  {
    jsonMapper = TestHelper.makeJsonMapper();
    jsonMapper.registerSubtypes(new NamedType(CountingLoadSpec.class, "counting"));
    jsonMapper.registerSubtypes(new NamedType(TombstoneLoadSpec.class, "tombstone"));
    jsonMapper.registerSubtypes(TestSegmentUtils.TestSegmentizerFactory.class);
    jsonMapper.registerSubtypes(CallbackCapturingSegmentizerFactory.class);
    jsonMapper.registerModule(new SegmentizerModule());
    jsonMapper.setInjectableValues(
        new InjectableValues.Std()
            .addValue(IndexIO.class, TestHelper.getTestIndexIO(jsonMapper, ColumnConfig.DEFAULT))
            .addValue(ObjectMapper.class, jsonMapper)
            .addValue(DataSegment.PruneSpecsHolder.class, DataSegment.PruneSpecsHolder.DEFAULT)
            .addValue(ExprMacroTable.class, TestExprMacroTable.INSTANCE)
    );
    EmittingLogger.registerEmitter(new NoopServiceEmitter());
    cacheRoot = new File(tempDir, "segment_cache");
    FileUtils.mkdirp(cacheRoot);
    CountingLoadSpec.LOADS.set(0);
    CallbackCapturingSegmentizerFactory.CALLBACK = null;
    CallbackCapturingSegmentizerFactory.LAZY = null;
  }

  @Test
  void testSegmentsWithTheSameLoadSpecAreDownloadedOnce() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");

    manager.load(original);
    manager.load(upgraded);

    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(Set.of(manager.identifierFor(original).toString()), cacheDirectories());
    Assertions.assertEquals(manager.identifierFor(original), manager.identifierFor(upgraded));

    // the segment that was mounted was made for the first id, each reference still reports the id it was asked for
    try (Segment first = acquireCached(manager, original); Segment second = acquireCached(manager, upgraded)) {
      Assertions.assertEquals(original.getId(), first.getId());
      Assertions.assertEquals(upgraded.getId(), second.getId());
    }
  }

  @Test
  void testSegmentsWithDifferentLoadSpecsDoNotShare() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment one = segment("v1", "one");
    final DataSegment other = segment("v2", "other");

    manager.load(one);
    manager.load(other);

    Assertions.assertEquals(2, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(
        Set.of(manager.identifierFor(one).toString(), manager.identifierFor(other).toString()),
        cacheDirectories()
    );
  }

  @Test
  void testWithoutTheConfigEntriesAreNamedAfterSegmentIds() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(false, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");

    manager.load(original);
    manager.load(upgraded);

    Assertions.assertEquals(2, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(Set.of(original.getId().toString(), upgraded.getId().toString()), cacheDirectories());
    Assertions.assertEquals(new SegmentCacheEntryIdentifier(original.getId()), manager.identifierFor(original));
  }

  @Test
  void testEntryIsKeptUntilTheLastSegmentIsDropped() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    manager.load(original);
    manager.load(upgraded);

    manager.drop(original);

    Assertions.assertEquals(1, cacheDirectories().size());
    Assertions.assertTrue(manager.acquireCachedSegment(original.getId(), AcquireMode.FULL).isEmpty());
    try (Segment second = acquireCached(manager, upgraded)) {
      Assertions.assertEquals(upgraded.getId(), second.getId());
    }

    manager.drop(upgraded);

    Assertions.assertEquals(Set.of(), cacheDirectories());
    Assertions.assertTrue(manager.acquireCachedSegment(upgraded.getId(), AcquireMode.FULL).isEmpty());

    // nothing is left over from the first time around
    manager.load(original);
    Assertions.assertEquals(2, CountingLoadSpec.LOADS.get());
    try (Segment first = acquireCached(manager, original)) {
      Assertions.assertEquals(original.getId(), first.getId());
    }
  }

  @Test
  void testDropOfSegmentThatWasNeverLoadedLeavesSharedEntryAlone() throws Exception
  {
    // what SegmentManager does to clean up after a bootstrap that failed
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment neverLoaded = segment("v2", "shared");
    manager.load(original);

    manager.drop(neverLoaded);

    Assertions.assertEquals(1, cacheDirectories().size());
    try (Segment first = acquireCached(manager, original)) {
      Assertions.assertEquals(original.getId(), first.getId());
    }
  }

  @Test
  void testCleanupAfterLoadThatFailedLeavesSharedEntryAndItsInfoFileAlone() throws Exception
  {
    // SegmentManager cleans up after a load that failed the way it drops a segment: info file first, then the segment
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment failed = segment("v2", "shared");
    manager.load(original);
    manager.storeInfoFile(original);

    // once for a load that failed before the segment was put on the entry, and once for one that failed after that
    // and before its info file was written
    for (boolean loaded : new boolean[]{false, true}) {
      if (loaded) {
        manager.load(failed);
      }
      manager.removeInfoFile(failed);
      manager.drop(failed);

      Assertions.assertEquals(Set.of(original.getId().toString()), infoFiles());
      Assertions.assertEquals(1, cacheDirectories().size());
      Assertions.assertTrue(manager.acquireCachedSegment(failed.getId(), AcquireMode.FULL).isEmpty());
      try (Segment first = acquireCached(manager, original)) {
        Assertions.assertEquals(original.getId(), first.getId());
      }
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());

    // and nothing of it is left behind to keep the entry or its info file around
    manager.removeInfoFile(original);
    manager.drop(original);
    Assertions.assertEquals(Set.of(), infoFiles());
    Assertions.assertEquals(Set.of(), cacheDirectories());
  }

  @Test
  void testInfoFileOfDroppedSegmentIsDeletedWhileEntryLivesOn() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    manager.load(original);
    manager.storeInfoFile(original);
    manager.load(upgraded);
    manager.storeInfoFile(upgraded);

    manager.removeInfoFile(original);
    Assertions.assertTrue(infoFile(original).exists(), "deferred while the entry is mounted");
    manager.drop(original);

    // the other segment accounts for the directory now
    Assertions.assertFalse(infoFile(original).exists());
    Assertions.assertTrue(infoFile(upgraded).exists());
    Assertions.assertEquals(1, cacheDirectories().size());

    manager.removeInfoFile(upgraded);
    Assertions.assertTrue(infoFile(upgraded).exists(), "the last info file stays for as long as the directory does");
    manager.drop(upgraded);

    Assertions.assertFalse(infoFile(upgraded).exists());
    Assertions.assertEquals(Set.of(), cacheDirectories());
  }

  @Test
  void testInfoFileOfDroppedSegmentIsKeptUntilAnotherOneIsWritten() throws Exception
  {
    // SegmentManager writes the info file of a segment some time after loading it, and a drop of another segment that
    // shares the entry can land in between
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    manager.load(original);
    manager.storeInfoFile(original);
    manager.load(upgraded);

    manager.removeInfoFile(original);
    manager.drop(original);

    Assertions.assertTrue(infoFile(original).exists(), "nothing else accounts for the directory yet");
    Assertions.assertEquals(1, cacheDirectories().size());

    manager.storeInfoFile(upgraded);

    Assertions.assertFalse(infoFile(original).exists());
    Assertions.assertTrue(infoFile(upgraded).exists());
  }

  @Test
  void testInfoFilesWhenSegmentsSharingAnEntryAreDroppedTogether() throws Exception
  {
    // drops of different segments are not serialized against each other, so both info files can be given up before
    // either segment has let go of the entry
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    manager.load(original);
    manager.storeInfoFile(original);
    manager.load(upgraded);
    manager.storeInfoFile(upgraded);

    manager.removeInfoFile(original);
    manager.removeInfoFile(upgraded);
    manager.drop(original);

    Assertions.assertFalse(infoFile(original).exists());
    Assertions.assertTrue(infoFile(upgraded).exists(), "still the only record of the directory");
    Assertions.assertEquals(1, cacheDirectories().size());

    manager.drop(upgraded);

    Assertions.assertFalse(infoFile(upgraded).exists());
    Assertions.assertEquals(Set.of(), cacheDirectories());
  }

  @Test
  void testBootstrapRestoresSegmentsOntoOneEntry() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, false);
    manager.load(original);
    manager.storeInfoFile(original);
    manager.load(upgraded);
    manager.storeInfoFile(upgraded);

    final SegmentLocalCacheManager restarted = makeManager(true, false);
    Assertions.assertEquals(Set.of(original, upgraded), Set.copyOf(restarted.getCachedSegments()));
    restarted.bootstrap(original, SegmentLazyLoadFailCallback.NOOP);
    restarted.bootstrap(upgraded, SegmentLazyLoadFailCallback.NOOP);

    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(1, cacheDirectories().size());
    Assertions.assertEquals(10L, restarted.getLocations().get(0).currentSizeBytes(), "the shared entry is counted once");
    try (Segment first = acquireCached(restarted, original); Segment second = acquireCached(restarted, upgraded)) {
      Assertions.assertEquals(original.getId(), first.getId());
      Assertions.assertEquals(upgraded.getId(), second.getId());
    }

    restarted.drop(original);
    Assertions.assertEquals(1, cacheDirectories().size());
    restarted.drop(upgraded);
    Assertions.assertEquals(Set.of(), cacheDirectories());
  }

  @Test
  void testLazyLoadFailureIsReportedForEverySegmentOfTheEntry() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, false);
    manager.load(original);
    manager.storeInfoFile(original);
    manager.load(upgraded);
    manager.storeInfoFile(upgraded);
    mountWithCallbackCapturingFactory(manager, original);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(true, true);
    restarted.getCachedSegments();
    final AtomicInteger originalFailures = new AtomicInteger();
    final AtomicInteger upgradedFailures = new AtomicInteger();
    restarted.bootstrap(original, originalFailures::incrementAndGet);
    restarted.bootstrap(upgraded, upgradedFailures::incrementAndGet);

    // the second segment arrived after the entry was mounted, and has to hear about a failure all the same
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(1, originalFailures.get());
    Assertions.assertEquals(1, upgradedFailures.get());

    // a segment that was dropped does not
    restarted.drop(upgraded);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(2, originalFailures.get());
    Assertions.assertEquals(1, upgradedFailures.get());
  }

  @Test
  void testLoadingBootstrappedSegmentAgainKeepsItsLazyLoadCallback() throws Exception
  {
    checkLoadingBootstrappedSegmentAgainKeepsItsLazyLoadCallback(false);
  }

  @Test
  void testLoadingBootstrappedSegmentAgainKeepsItsLazyLoadCallbackWhenEntriesAreShared() throws Exception
  {
    checkLoadingBootstrappedSegmentAgainKeepsItsLazyLoadCallback(true);
  }

  private void checkLoadingBootstrappedSegmentAgainKeepsItsLazyLoadCallback(boolean deepStoragePathCacheEntries)
      throws Exception
  {
    final DataSegment segment = segment("v1", "shared");
    final SegmentLocalCacheManager manager = makeManager(deepStoragePathCacheEntries, false);
    manager.load(segment);
    manager.storeInfoFile(segment);
    mountWithCallbackCapturingFactory(manager, segment);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(deepStoragePathCacheEntries, true);
    restarted.getCachedSegments();
    final AtomicInteger failures = new AtomicInteger();
    restarted.bootstrap(segment, failures::incrementAndGet);
    Assertions.assertEquals(Boolean.TRUE, CallbackCapturingSegmentizerFactory.LAZY);

    // SegmentManager passes every load request on, including one for a segment that it is already serving
    restarted.load(segment);

    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(1, failures.get());

    restarted.drop(segment);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(1, failures.get());
  }

  @Test
  void testSegmentLoadedOntoLazilyLoadedEntryIsToldWhenItFailsToLoad() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, false);
    manager.load(original);
    manager.storeInfoFile(original);
    mountWithCallbackCapturingFactory(manager, original);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(true, true);
    restarted.getCachedSegments();
    final List<SegmentId> failed = new ArrayList<>();
    restarted.bootstrap(original, new RecordingCallback(original, failed));

    // a load while the node is running loads nothing lazily and so comes without a callback, and this one ends up
    // being served by a segment that was loaded lazily all the same
    restarted.load(upgraded);
    restarted.storeInfoFile(upgraded);

    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(2, failed.size());
    Assertions.assertEquals(Set.of(original.getId(), upgraded.getId()), Set.copyOf(failed));

    // loading it again does not get it told twice
    failed.clear();
    restarted.load(upgraded);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(2, failed.size());

    failed.clear();
    restarted.removeInfoFile(original);
    restarted.drop(original);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(List.of(upgraded.getId()), failed);

    failed.clear();
    restarted.removeInfoFile(upgraded);
    restarted.drop(upgraded);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(List.of(), failed);
  }

  @Test
  void testLazyLoadCallbackThatIsNotForASegmentIsNotPassedOn() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, false);
    manager.load(original);
    manager.storeInfoFile(original);
    mountWithCallbackCapturingFactory(manager, original);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(true, true);
    restarted.getCachedSegments();
    final AtomicInteger failures = new AtomicInteger();
    restarted.bootstrap(original, failures::incrementAndGet);
    restarted.load(upgraded);

    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(1, failures.get());
  }

  @Test
  void testVirtualStorageSegmentLoadedOntoLazilyLoadedEntryIsToldWhenItFailsToLoad() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, true);
    manager.load(original);
    manager.storeInfoFile(original);
    acquire(manager, original).close();
    mountWithCallbackCapturingFactory(manager, original);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(true, true, true);
    restarted.getCachedSegments();
    final List<SegmentId> failed = new ArrayList<>();
    restarted.bootstrap(original, new RecordingCallback(original, failed));
    Assertions.assertEquals(Boolean.TRUE, CallbackCapturingSegmentizerFactory.LAZY);

    restarted.load(upgraded);
    restarted.storeInfoFile(upgraded);

    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(2, failed.size());
    Assertions.assertEquals(Set.of(original.getId(), upgraded.getId()), Set.copyOf(failed));

    // Dropping both leaves the files in the cache to be evicted, along with the segment that was loaded lazily out
    // of them. A segment that turns up after that is served by it too, with no other segment left to say who to tell.
    failed.clear();
    for (DataSegment segment : List.of(original, upgraded)) {
      restarted.removeInfoFile(segment);
      restarted.drop(segment);
    }
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(List.of(), failed);

    final DataSegment later = segment("v3", "shared");
    restarted.load(later);
    restarted.storeInfoFile(later);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(List.of(later.getId()), failed);
    try (Segment acquired = acquireCached(restarted, later)) {
      Assertions.assertEquals(later.getId(), acquired.getId());
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
  }

  @Test
  void testVirtualStorageSegmentLoadedAgainAfterItWasDroppedIsToldWhenItFailsToLoad() throws Exception
  {
    // does not take segments sharing an entry: the files of a dropped segment stay in the cache either way
    final DataSegment segment = segment("v1", "shared");
    final SegmentLocalCacheManager manager = makeManager(false, true);
    manager.load(segment);
    manager.storeInfoFile(segment);
    acquire(manager, segment).close();
    mountWithCallbackCapturingFactory(manager, segment);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(false, true, true);
    restarted.getCachedSegments();
    final List<SegmentId> failed = new ArrayList<>();
    restarted.bootstrap(segment, new RecordingCallback(segment, failed));
    Assertions.assertEquals(Boolean.TRUE, CallbackCapturingSegmentizerFactory.LAZY);

    restarted.removeInfoFile(segment);
    restarted.drop(segment);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(List.of(), failed);

    restarted.load(segment);
    restarted.storeInfoFile(segment);
    CallbackCapturingSegmentizerFactory.CALLBACK.execute();
    Assertions.assertEquals(List.of(segment.getId()), failed);
  }

  @Test
  void testNoLazyLoadCallbackIsKeptWhenSegmentsAreNotLoadedLazily() throws Exception
  {
    final DataSegment segment = segment("v1", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, false);
    manager.load(segment);
    manager.storeInfoFile(segment);
    mountWithCallbackCapturingFactory(manager, segment);

    final SegmentLocalCacheManager restarted = makeManagerForRestart(true, false);
    restarted.getCachedSegments();
    final AtomicInteger failures = new AtomicInteger();
    restarted.bootstrap(segment, failures::incrementAndGet);

    // nothing would ever run the callback of a segment that is loaded in full, so the entry does not hold on to it
    Assertions.assertEquals(Boolean.FALSE, CallbackCapturingSegmentizerFactory.LAZY);
    Assertions.assertSame(SegmentLazyLoadFailCallback.NOOP, CallbackCapturingSegmentizerFactory.CALLBACK);
    try (Segment acquired = acquireCached(restarted, segment)) {
      Assertions.assertEquals(segment.getId(), acquired.getId());
    }
    Assertions.assertEquals(0, failures.get());
  }

  @Test
  void testEnablingTheConfigRenamesDirectoriesNamedAfterSegmentIds() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final DataSegment unrelated = segment("v3", "unrelated");
    final SegmentLocalCacheManager bySegmentId = makeManager(false, false);
    for (DataSegment segment : List.of(original, upgraded, unrelated)) {
      bySegmentId.load(segment);
      bySegmentId.storeInfoFile(segment);
    }
    Assertions.assertEquals(3, cacheDirectories().size());
    Assertions.assertEquals(3, CountingLoadSpec.LOADS.get());

    final SegmentLocalCacheManager byLoadSpec = makeManager(true, false);
    Assertions.assertEquals(Set.of(original, upgraded, unrelated), Set.copyOf(byLoadSpec.getCachedSegments()));

    // one of the two copies of the shared files was kept, under the name both segments now use
    Assertions.assertEquals(
        Set.of(byLoadSpec.identifierFor(original).toString(), byLoadSpec.identifierFor(unrelated).toString()),
        cacheDirectories()
    );
    for (DataSegment segment : List.of(original, upgraded, unrelated)) {
      byLoadSpec.bootstrap(segment, SegmentLazyLoadFailCallback.NOOP);
      try (Segment acquired = acquireCached(byLoadSpec, segment)) {
        Assertions.assertEquals(segment.getId(), acquired.getId());
      }
    }
    Assertions.assertEquals(3, CountingLoadSpec.LOADS.get(), "nothing had to be downloaded again");
  }

  @Test
  void testDisablingTheConfigRenamesSharedDirectoryAfterOneOfItsSegments() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager byLoadSpec = makeManager(true, false);
    for (DataSegment segment : List.of(original, upgraded)) {
      byLoadSpec.load(segment);
      byLoadSpec.storeInfoFile(segment);
    }
    Assertions.assertEquals(1, cacheDirectories().size());

    final SegmentLocalCacheManager bySegmentId = makeManager(false, false);
    final List<DataSegment> cached = bySegmentId.getCachedSegments();

    // whichever of the two got there first has the files, the other is no longer cached and has to be loaded again
    Assertions.assertEquals(1, cached.size());
    final DataSegment kept = cached.get(0);
    final DataSegment reloaded = kept.equals(original) ? upgraded : original;
    Assertions.assertEquals(Set.of(kept.getId().toString()), cacheDirectories());
    Assertions.assertTrue(infoFile(kept).exists());
    Assertions.assertFalse(infoFile(reloaded).exists());

    bySegmentId.bootstrap(kept, SegmentLazyLoadFailCallback.NOOP);
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    bySegmentId.load(reloaded);
    Assertions.assertEquals(2, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(Set.of(original.getId().toString(), upgraded.getId().toString()), cacheDirectories());
  }

  @Test
  void testDisablingTheConfigDeletesSharedDirectoryThatCannotBeRenamed() throws Exception
  {
    final DataSegment segment = segment("v1", "shared");
    final SegmentLocalCacheManager byLoadSpec = makeManager(true, false);
    byLoadSpec.load(segment);
    byLoadSpec.storeInfoFile(segment);
    Assertions.assertEquals(Set.of(byLoadSpec.identifierFor(segment).toString()), cacheDirectories());

    // A link to nowhere under the name the directory is about to be given: nothing exists there as far as the cache
    // can tell, and a directory cannot be renamed onto it.
    final Path inTheWay = new File(cacheRoot, segment.getId().toString()).toPath();
    Files.createSymbolicLink(inTheWay, Path.of("nowhere"));

    final SegmentLocalCacheManager bySegmentId = makeManager(false, false);
    Assertions.assertEquals(List.of(), bySegmentId.getCachedSegments());

    // The segment is no longer cached, so nothing would ever look for the shared directory again or delete it.
    Assertions.assertFalse(infoFile(segment).exists());
    Assertions.assertEquals(Set.of(), cacheDirectories());

    // It is loaded again like any segment that is not cached.
    Files.delete(inTheWay);
    bySegmentId.load(segment);
    Assertions.assertEquals(2, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(Set.of(segment.getId().toString()), cacheDirectories());
  }

  @Test
  void testEnablingTheConfigKeepsOneCopyOfFilesThatAreCachedInTwoLocations() throws Exception
  {
    final File otherRoot = new File(tempDir, "other_segment_cache");
    FileUtils.mkdirp(otherRoot);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager bySegmentId = makeManager(false, false, cacheRoot, otherRoot);
    for (DataSegment segment : List.of(original, upgraded)) {
      bySegmentId.load(segment);
      bySegmentId.storeInfoFile(segment);
    }
    // each segment has its copy of the shared files in a location of its own
    Assertions.assertEquals(1, cacheDirectories(cacheRoot).size());
    Assertions.assertEquals(1, cacheDirectories(otherRoot).size());

    final SegmentLocalCacheManager byLoadSpec = makeManager(true, false, cacheRoot, otherRoot);
    final List<DataSegment> cached = byLoadSpec.getCachedSegments();
    Assertions.assertEquals(2, cached.size());
    Assertions.assertEquals(Set.of(original, upgraded), Set.copyOf(cached));

    // one of the copies is kept where it was, under the name both segments now use, and the other one is deleted
    // rather than renamed to the same name in its own location, where nothing would use it or clean it up
    final List<String> directories = new ArrayList<>(cacheDirectories(cacheRoot));
    directories.addAll(cacheDirectories(otherRoot));
    Assertions.assertEquals(List.of(byLoadSpec.identifierFor(original).toString()), directories);

    for (DataSegment segment : List.of(original, upgraded)) {
      byLoadSpec.bootstrap(segment, SegmentLazyLoadFailCallback.NOOP);
      try (Segment acquired = acquireCached(byLoadSpec, segment)) {
        Assertions.assertEquals(segment.getId(), acquired.getId());
      }
    }
    Assertions.assertEquals(2, CountingLoadSpec.LOADS.get(), "nothing had to be downloaded again");
    Assertions.assertEquals(
        10L,
        byLoadSpec.getLocations().stream().mapToLong(StorageLocation::currentSizeBytes).sum(),
        "the shared entry is counted once"
    );

    byLoadSpec.drop(original);
    byLoadSpec.drop(upgraded);
    Assertions.assertEquals(Set.of(), cacheDirectories(cacheRoot));
    Assertions.assertEquals(Set.of(), cacheDirectories(otherRoot));
  }

  @Test
  void testDisablingTheConfigGivesASegmentOneDirectoryWhenSharedDirectoryIsInTwoLocations() throws Exception
  {
    final File otherRoot = new File(tempDir, "other_segment_cache");
    FileUtils.mkdirp(otherRoot);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager byLoadSpec = makeManager(true, false, cacheRoot, otherRoot);
    for (DataSegment segment : List.of(original, upgraded)) {
      byLoadSpec.load(segment);
      byLoadSpec.storeInfoFile(segment);
    }
    // The cache keeps the shared directory in one location. Put a second copy of it in the other one, as files that
    // were left there by something else would be.
    final String shared = byLoadSpec.identifierFor(original).toString();
    final boolean inFirst = new File(cacheRoot, shared).isDirectory();
    final File sharedDir = new File(inFirst ? cacheRoot : otherRoot, shared);
    final File copyDir = new File(inFirst ? otherRoot : cacheRoot, shared);
    Assertions.assertTrue(sharedDir.isDirectory());
    Assertions.assertFalse(copyDir.exists());
    FileUtils.mkdirp(copyDir);
    for (File file : sharedDir.listFiles()) {
      Files.copy(file.toPath(), new File(copyDir, file.getName()).toPath());
    }

    final SegmentLocalCacheManager bySegmentId = makeManager(false, false, cacheRoot, otherRoot);
    final List<DataSegment> cached = bySegmentId.getCachedSegments();

    // a segment only takes one of the copies, which leaves the other one for the other segment
    Assertions.assertEquals(2, cached.size());
    Assertions.assertEquals(Set.of(original, upgraded), Set.copyOf(cached));
    Assertions.assertEquals(1, cacheDirectories(cacheRoot).size());
    Assertions.assertEquals(1, cacheDirectories(otherRoot).size());
    final Set<String> directories = new HashSet<>(cacheDirectories(cacheRoot));
    directories.addAll(cacheDirectories(otherRoot));
    Assertions.assertEquals(Set.of(original.getId().toString(), upgraded.getId().toString()), directories);

    for (DataSegment segment : List.of(original, upgraded)) {
      bySegmentId.bootstrap(segment, SegmentLazyLoadFailCallback.NOOP);
      try (Segment acquired = acquireCached(bySegmentId, segment)) {
        Assertions.assertEquals(segment.getId(), acquired.getId());
      }
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get(), "nothing had to be downloaded again");
  }

  @Test
  void testIdentifierIsDerivedFromWhatTheLoadSpecPointsAt()
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment segment = segment("v1", "shared");
    final CacheEntryIdentifier identifier = manager.identifierFor(segment);

    Assertions.assertInstanceOf(DeepStoragePathCacheEntryIdentifier.class, identifier);
    Assertions.assertTrue(identifier.toString().startsWith("wiki_"), identifier.toString());

    // the order of the entries of a load spec is not significant
    final Map<String, Object> reordered = new LinkedHashMap<>();
    reordered.put("location", "shared");
    reordered.put("type", "counting");
    Assertions.assertEquals(
        identifier,
        manager.identifierFor(DataSegment.builder(segment).version("v2").loadSpec(reordered).build())
    );

    // a partial-load rule wraps the load spec, and may itself be wrapped. None of that changes where the files are
    final Map<String, Object> wrapped = Map.of(
        PartialLoadSpec.TYPE_FIELD, PartialLoadSpec.TYPE_PREFIX + "Projection",
        PartialLoadSpec.FINGERPRINT_FIELD, "v1:some-rule",
        PartialLoadSpec.DELEGATE_FIELD, segment.getLoadSpec()
    );
    final Map<String, Object> wrappedTwice = Map.of(
        PartialLoadSpec.TYPE_FIELD, PartialLoadSpec.TYPE_PREFIX + "Composite",
        PartialLoadSpec.FINGERPRINT_FIELD, "v1:some-other-rule",
        PartialLoadSpec.DELEGATE_FIELD, wrapped
    );
    Assertions.assertEquals(identifier, manager.identifierFor(DataSegment.builder(segment).loadSpec(wrapped).build()));
    Assertions.assertEquals(
        identifier,
        manager.identifierFor(DataSegment.builder(segment).loadSpec(wrappedTwice).build())
    );

    // the files of another datasource, or other files, are not the same files
    Assertions.assertNotEquals(identifier, manager.identifierFor(segment("v1", "other")));
    Assertions.assertNotEquals(
        identifier,
        manager.identifierFor(DataSegment.builder(segment).dataSource("other").build())
    );
  }

  @Test
  void testSegmentsWithoutFilesInDeepStorageKeepIdentifiersMadeFromTheirIds()
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);

    // every tombstone that Druid writes has the same load spec, and each is a different segment
    final DataSegment tombstone = tombstone("2024/2025", "v1");
    final DataSegment otherTombstone = tombstone("2024/2025", "v2");
    Assertions.assertEquals(new SegmentCacheEntryIdentifier(tombstone.getId()), manager.identifierFor(tombstone));
    Assertions.assertEquals(
        new SegmentCacheEntryIdentifier(otherTombstone.getId()),
        manager.identifierFor(otherTombstone)
    );

    final DataSegment segment = segment("v1", "shared");
    for (Map<String, Object> loadSpec : Arrays.<Map<String, Object>>asList(null, Map.of(), Map.of("type", "test"))) {
      Assertions.assertEquals(
          new SegmentCacheEntryIdentifier(segment.getId()),
          manager.identifierFor(DataSegment.builder(segment).loadSpec(loadSpec).build())
      );
    }
  }

  @Test
  void testTombstonesAreEachLoadedIntoAnEntryOfTheirOwn() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final DataSegment tombstone = tombstone("2024/2025", "v1");
    final DataSegment otherTombstone = tombstone("2025/2026", "v1");
    Assertions.assertEquals(tombstone.getLoadSpec(), otherTombstone.getLoadSpec());

    for (DataSegment segment : List.of(tombstone, otherTombstone)) {
      manager.load(segment);
      manager.storeInfoFile(segment);
    }

    Assertions.assertEquals(
        Set.of(tombstone.getId().toString(), otherTombstone.getId().toString()),
        cacheDirectories()
    );
    // the interval comes from the segment that is mounted, so this would not hold if the two were sharing one
    try (Segment first = acquireCached(manager, tombstone); Segment second = acquireCached(manager, otherTombstone)) {
      Assertions.assertEquals(tombstone.getInterval(), first.getDataInterval());
      Assertions.assertEquals(otherTombstone.getInterval(), second.getDataInterval());
    }

    manager.removeInfoFile(tombstone);
    manager.drop(tombstone);
    Assertions.assertEquals(Set.of(otherTombstone.getId().toString()), cacheDirectories());
    Assertions.assertEquals(Set.of(otherTombstone.getId().toString()), infoFiles());
    try (Segment second = acquireCached(manager, otherTombstone)) {
      Assertions.assertEquals(otherTombstone.getInterval(), second.getDataInterval());
    }

    // and a restart finds it under the same name
    final SegmentLocalCacheManager restarted = makeManager(true, false);
    Assertions.assertEquals(List.of(otherTombstone), restarted.getCachedSegments());
    restarted.bootstrap(otherTombstone, SegmentLazyLoadFailCallback.NOOP);
    Assertions.assertEquals(Set.of(otherTombstone.getId().toString()), cacheDirectories());
    try (Segment second = acquireCached(restarted, otherTombstone)) {
      Assertions.assertEquals(otherTombstone.getInterval(), second.getDataInterval());
    }
  }

  @Test
  void testEphemeralCacheDoesNotShareEntries()
  {
    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
                                                          .locations(
                                                              new StorageLocationConfig(cacheRoot, 10_000_000_000L, null)
                                                          )
                                                          .deepStoragePathCacheEntries(true)
                                                          .build();
    Assertions.assertTrue(config.isDeepStoragePathCacheEntries());
    Assertions.assertFalse(config.toEphemeralVirtualStorage().isDeepStoragePathCacheEntries());

    // nor if a config asks for both
    final SegmentLocalCacheManager manager = makeManager(
        config.toEphemeralVirtualStorage().toBuilder().deepStoragePathCacheEntries(true).build()
    );
    final DataSegment segment = segment("v1", "shared");
    Assertions.assertEquals(new SegmentCacheEntryIdentifier(segment.getId()), manager.identifierFor(segment));
  }

  @Test
  void testVirtualStorageServesNewSegmentOutOfEntryLeftBehindByDroppedSegment() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, true);
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");

    // nothing is downloaded until the segment is used
    manager.load(original);
    manager.storeInfoFile(original);
    Assertions.assertEquals(0, CountingLoadSpec.LOADS.get());
    Assertions.assertTrue(manager.acquireCachedSegment(original.getId(), AcquireMode.FULL).isEmpty());
    try (Segment first = acquire(manager, original)) {
      Assertions.assertEquals(original.getId(), first.getId());
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());

    // dropping the segment leaves its files to be evicted, and its info file as the record of them
    manager.removeInfoFile(original);
    manager.drop(original);
    Assertions.assertEquals(1, cacheDirectories().size());
    Assertions.assertTrue(infoFile(original).exists());
    Assertions.assertTrue(manager.acquireCachedSegment(original.getId(), AcquireMode.FULL).isEmpty());

    // until a segment that has the same files shows up
    manager.load(upgraded);
    manager.storeInfoFile(upgraded);
    Assertions.assertFalse(infoFile(original).exists());
    Assertions.assertTrue(infoFile(upgraded).exists());
    try (Segment second = acquireCached(manager, upgraded)) {
      Assertions.assertEquals(upgraded.getId(), second.getId());
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(1, cacheDirectories().size());
  }

  @Test
  void testVirtualStorageAcquireOfSegmentThatIsNotLoadedFindsSharedEntry() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, true);
    final DataSegment original = segment("v1", "shared");
    final DataSegment notLoaded = segment("v2", "shared");
    manager.load(original);
    manager.storeInfoFile(original);
    try (Segment first = acquire(manager, original)) {
      Assertions.assertEquals(original.getId(), first.getId());
    }

    // an id that this node was never told to serve says nothing about where its segment might be cached
    Assertions.assertTrue(manager.acquireCachedSegment(notLoaded.getId(), AcquireMode.FULL).isEmpty());
    // the load spec does
    try (Segment second = acquire(manager, notLoaded)) {
      Assertions.assertEquals(notLoaded.getId(), second.getId());
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(1, cacheDirectories().size());
  }

  @Test
  void testVirtualStorageBootstrapRestoresSegmentsOntoOneEntry() throws Exception
  {
    final DataSegment original = segment("v1", "shared");
    final DataSegment upgraded = segment("v2", "shared");
    final SegmentLocalCacheManager manager = makeManager(true, true);
    for (DataSegment segment : List.of(original, upgraded)) {
      manager.load(segment);
      manager.storeInfoFile(segment);
    }
    acquire(manager, original).close();
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());

    final SegmentLocalCacheManager restarted = makeManager(true, true);
    Assertions.assertEquals(Set.of(original, upgraded), Set.copyOf(restarted.getCachedSegments()));
    restarted.bootstrap(original, SegmentLazyLoadFailCallback.NOOP);
    restarted.bootstrap(upgraded, SegmentLazyLoadFailCallback.NOOP);

    try (Segment first = acquireCached(restarted, original); Segment second = acquireCached(restarted, upgraded)) {
      Assertions.assertEquals(original.getId(), first.getId());
      Assertions.assertEquals(upgraded.getId(), second.getId());
    }
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    Assertions.assertEquals(10L, restarted.getLocations().get(0).currentSizeBytes(), "the shared entry is counted once");
  }

  @Test
  void testSegmentIsDroppedWhileItsUpgradedCopyIsLoaded() throws Exception
  {
    checkSegmentIsDroppedWhileItsUpgradedCopyIsLoaded(false);
  }

  @Test
  void testVirtualStorageSegmentIsDroppedWhileItsUpgradedCopyIsLoaded() throws Exception
  {
    checkSegmentIsDroppedWhileItsUpgradedCopyIsLoaded(true);
    Assertions.assertEquals(1, CountingLoadSpec.LOADS.get(), "the files stay cached from one segment to the next");
  }

  /**
   * Hands the files of a segment over to an upgraded copy of it again and again, with the drop of the one and the
   * load of the other on different threads, the way a data node runs them.
   */
  private void checkSegmentIsDroppedWhileItsUpgradedCopyIsLoaded(boolean virtualStorage) throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, virtualStorage);
    final ExecutorService exec = Execs.multiThreaded(2, "sharing-test-%d");
    try {
      DataSegment served = segment("v0", "shared");
      manager.load(served);
      manager.storeInfoFile(served);
      if (virtualStorage) {
        acquire(manager, served).close();
      }
      for (int i = 1; i <= 100; i++) {
        final DataSegment dropped = served;
        final DataSegment loaded = segment("v" + i, "shared");
        runTogether(
            exec,
            () -> {
              manager.removeInfoFile(dropped);
              manager.drop(dropped);
              return null;
            },
            () -> {
              manager.load(loaded);
              manager.storeInfoFile(loaded);
              return null;
            }
        );

        // whichever way the two were interleaved: the files are there for the segment that is served now, and its
        // info file is the one record of them
        Assertions.assertEquals(Set.of(loaded.getId().toString()), infoFiles(), "round " + i);
        Assertions.assertEquals(Set.of(manager.identifierFor(loaded).toString()), cacheDirectories(), "round " + i);
        Assertions.assertTrue(manager.acquireCachedSegment(dropped.getId(), AcquireMode.FULL).isEmpty());
        try (Segment segment = acquireCached(manager, loaded)) {
          Assertions.assertEquals(loaded.getId(), segment.getId());
        }
        served = loaded;
      }
    }
    finally {
      exec.shutdownNow();
    }
  }

  @Test
  void testSegmentsSharingAnEntryAreDroppedAtTheSameTime() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, false);
    final ExecutorService exec = Execs.multiThreaded(2, "sharing-test-%d");
    try {
      for (int i = 0; i < 100; i++) {
        final DataSegment original = segment("v" + i, "shared");
        final DataSegment upgraded = segment("v" + i + "-upgraded", "shared");
        for (DataSegment segment : List.of(original, upgraded)) {
          manager.load(segment);
          manager.storeInfoFile(segment);
        }
        Assertions.assertEquals(1, cacheDirectories().size());

        runTogether(
            exec,
            () -> {
              manager.removeInfoFile(original);
              manager.drop(original);
              return null;
            },
            () -> {
              manager.removeInfoFile(upgraded);
              manager.drop(upgraded);
              return null;
            }
        );

        Assertions.assertEquals(Set.of(), cacheDirectories(), "round " + i);
        Assertions.assertEquals(Set.of(), infoFiles(), "round " + i);
        Assertions.assertTrue(manager.acquireCachedSegment(original.getId(), AcquireMode.FULL).isEmpty());
        Assertions.assertTrue(manager.acquireCachedSegment(upgraded.getId(), AcquireMode.FULL).isEmpty());
      }
      Assertions.assertEquals(100, CountingLoadSpec.LOADS.get());
    }
    finally {
      exec.shutdownNow();
    }
  }

  @Test
  void testVirtualStorageSegmentsSharingAnEntryAreDroppedAtTheSameTime() throws Exception
  {
    final SegmentLocalCacheManager manager = makeManager(true, true);
    final ExecutorService exec = Execs.multiThreaded(2, "sharing-test-%d");
    try {
      for (int i = 0; i < 100; i++) {
        final DataSegment original = segment("v" + i, "shared");
        final DataSegment upgraded = segment("v" + i + "-upgraded", "shared");
        for (DataSegment segment : List.of(original, upgraded)) {
          manager.load(segment);
          manager.storeInfoFile(segment);
        }
        acquire(manager, original).close();
        // the info file that the round before left behind is gone, now that these two account for the files
        Assertions.assertEquals(Set.of(original.getId().toString(), upgraded.getId().toString()), infoFiles());

        runTogether(
            exec,
            () -> {
              manager.removeInfoFile(original);
              manager.drop(original);
              return null;
            },
            () -> {
              manager.removeInfoFile(upgraded);
              manager.drop(upgraded);
              return null;
            }
        );

        // the files stay behind to be evicted, with the info file of one of the two segments as the record of them
        Assertions.assertEquals(Set.of(manager.identifierFor(original).toString()), cacheDirectories(), "round " + i);
        final Set<String> infoFiles = infoFiles();
        Assertions.assertEquals(1, infoFiles.size(), "round " + i + " left " + infoFiles);
        Assertions.assertTrue(
            Set.of(original.getId().toString(), upgraded.getId().toString()).containsAll(infoFiles),
            "round " + i + " left " + infoFiles
        );
      }
      Assertions.assertEquals(1, CountingLoadSpec.LOADS.get());
    }
    finally {
      exec.shutdownNow();
    }
  }

  /**
   * Runs {@code tasks} on {@code exec}, started together, and waits for all of them.
   */
  @SafeVarargs
  private static void runTogether(ExecutorService exec, Callable<Void>... tasks) throws Exception
  {
    final CyclicBarrier start = new CyclicBarrier(tasks.length);
    final List<Future<Void>> futures = new ArrayList<>();
    for (Callable<Void> task : tasks) {
      futures.add(
          exec.submit(() -> {
            start.await(30, TimeUnit.SECONDS);
            return task.call();
          })
      );
    }
    for (Future<Void> future : futures) {
      future.get(30, TimeUnit.SECONDS);
    }
  }

  /**
   * Rewrites the files that {@code manager} has cached for {@code segment} so that the next manager to mount them
   * does it with a {@link CallbackCapturingSegmentizerFactory}.
   */
  private void mountWithCallbackCapturingFactory(SegmentLocalCacheManager manager, DataSegment segment)
      throws IOException
  {
    Files.write(
        new File(new File(cacheRoot, manager.identifierFor(segment).toString()), "factory.json").toPath(),
        "{\"type\":\"callbackCapturingSegmentFactory\"}".getBytes(StandardCharsets.UTF_8)
    );
  }

  private SegmentLocalCacheManager makeManagerForRestart(boolean deepStoragePathCacheEntries, boolean lazyLoadOnStart)
  {
    return makeManagerForRestart(deepStoragePathCacheEntries, lazyLoadOnStart, false);
  }

  private SegmentLocalCacheManager makeManagerForRestart(
      boolean deepStoragePathCacheEntries,
      boolean lazyLoadOnStart,
      boolean virtualStorage
  )
  {
    return makeManager(
        SegmentLoaderConfig.builder()
                           .locations(new StorageLocationConfig(cacheRoot, 10_000_000_000L, null))
                           .deepStoragePathCacheEntries(deepStoragePathCacheEntries)
                           .lazyLoadOnStart(lazyLoadOnStart)
                           .virtualStorage(virtualStorage)
                           .build()
    );
  }

  private static Segment acquireCached(SegmentLocalCacheManager manager, DataSegment segment)
  {
    final Optional<Segment> acquired = manager.acquireCachedSegment(segment.getId(), AcquireMode.FULL);
    Assertions.assertTrue(acquired.isPresent(), "segment[" + segment.getId() + "] should be cached");
    return acquired.get();
  }

  /**
   * Acquires {@code segment} the way a query does under virtual storage, downloading it if needed.
   */
  private static Segment acquire(SegmentLocalCacheManager manager, DataSegment segment) throws Exception
  {
    try (AcquireSegmentAction action = manager.acquireSegment(segment, AcquireMode.FULL)) {
      action.await();
      return action.release().getSegment().orElseThrow();
    }
  }

  private File infoFile(DataSegment segment)
  {
    return new File(new File(cacheRoot, "info_dir"), segment.getId().toString());
  }

  /**
   * Names of the info files, which is to say the ids of the segments that the cache has a record of.
   */
  private Set<String> infoFiles()
  {
    final File[] files = new File(cacheRoot, "info_dir").listFiles();
    return files == null ? Set.of() : Arrays.stream(files).map(File::getName).collect(Collectors.toSet());
  }

  private Set<String> cacheDirectories()
  {
    return cacheDirectories(cacheRoot);
  }

  private static Set<String> cacheDirectories(File root)
  {
    final File[] files = root.listFiles(
        f -> f.isDirectory() && !"info_dir".equals(f.getName()) && !"__drop".equals(f.getName())
    );
    return files == null ? Set.of() : Arrays.stream(files).map(File::getName).collect(Collectors.toSet());
  }

  /**
   * A segment of datasource {@code wiki} whose load spec points at {@code location}, which stands in for a path in deep
   * storage: segments made with the same {@code location} have the same load spec, as a segment and the copies that
   * Druid makes of it under new versions do.
   */
  private static DataSegment segment(String version, String location)
  {
    return DataSegment.builder(SegmentId.of("wiki", Intervals.of("2024/2025"), version, 0))
                      .loadSpec(Map.of("type", "counting", "location", location))
                      .dimensions(List.of())
                      .metrics(List.of())
                      .shardSpec(NoneShardSpec.instance())
                      .binaryVersion(9)
                      .size(10L)
                      .build();
  }

  /**
   * A tombstone of datasource {@code wiki}, with the load spec that every tombstone has.
   */
  private static DataSegment tombstone(String interval, String version)
  {
    final Map<String, Object> loadSpec = new HashMap<>();
    loadSpec.put("type", "tombstone");
    loadSpec.put("path", null);
    return DataSegment.builder(SegmentId.of("wiki", Intervals.of(interval), version, 0))
                      .loadSpec(loadSpec)
                      .dimensions(List.of())
                      .metrics(List.of())
                      .shardSpec(TombstoneShardSpec.INSTANCE)
                      .binaryVersion(9)
                      .size(1L)
                      .build();
  }

  private SegmentLocalCacheManager makeManager(boolean deepStoragePathCacheEntries, boolean virtualStorage)
  {
    return makeManager(deepStoragePathCacheEntries, virtualStorage, cacheRoot);
  }

  private SegmentLocalCacheManager makeManager(
      boolean deepStoragePathCacheEntries,
      boolean virtualStorage,
      File... roots
  )
  {
    return makeManager(
        SegmentLoaderConfig.builder()
                           .locations(
                               Arrays.stream(roots)
                                     .map(root -> new StorageLocationConfig(root, 10_000_000_000L, null))
                                     .collect(Collectors.toList())
                           )
                           .deepStoragePathCacheEntries(deepStoragePathCacheEntries)
                           .virtualStorage(virtualStorage)
                           .build()
    );
  }

  private SegmentLocalCacheManager makeManager(SegmentLoaderConfig loaderConfig)
  {
    final List<StorageLocation> locations = loaderConfig.toStorageLocations();
    return new SegmentLocalCacheManager(
        locations,
        loaderConfig,
        StorageLoadingThreadPool.createFromConfig(loaderConfig),
        new LeastBytesUsedStorageLocationSelectorStrategy(locations),
        TestHelper.getTestIndexIO(jsonMapper, ColumnConfig.DEFAULT),
        jsonMapper
    );
  }

  /**
   * A minimal {@link LoadSpec} that counts how many times it is asked to download, and writes the files of a
   * {@link TestSegmentUtils.TestSegmentizerFactory} segment when it is.
   */
  @JsonTypeName("counting")
  public static class CountingLoadSpec implements LoadSpec
  {
    static final AtomicInteger LOADS = new AtomicInteger(0);

    private final String location;

    @JsonCreator
    public CountingLoadSpec(@JsonProperty("location") String location)
    {
      this.location = location;
    }

    @JsonProperty
    public String getLocation()
    {
      return location;
    }

    @Override
    public LoadSpecResult loadSegment(File destDir) throws SegmentLoadingException
    {
      LOADS.incrementAndGet();
      try {
        FileUtils.mkdirp(destDir);
        Files.write(
            new File(destDir, "factory.json").toPath(),
            "{\"type\":\"testSegmentFactory\"}".getBytes(StandardCharsets.UTF_8)
        );
        Files.write(new File(destDir, "segment").toPath(), new byte[10]);
      }
      catch (IOException e) {
        throw new SegmentLoadingException(e, "Failed to write test segment to [%s]", destDir);
      }
      return new LoadSpecResult(10);
    }
  }

  /**
   * A callback for one segment that can be made into a callback for another one, as the callback that a data node
   * bootstraps its segments with can. Records the ids of the segments it is run for.
   */
  private static class RecordingCallback implements SegmentLazyLoadFailCallback
  {
    private final DataSegment segment;
    private final List<SegmentId> failed;

    private RecordingCallback(DataSegment segment, List<SegmentId> failed)
    {
      this.segment = segment;
      this.failed = failed;
    }

    @Override
    public void execute()
    {
      failed.add(segment.getId());
    }

    @Override
    public SegmentLazyLoadFailCallback forSegment(DataSegment other)
    {
      return new RecordingCallback(other, failed);
    }
  }

  /**
   * A {@link TestSegmentUtils.TestSegmentizerFactory} that keeps hold of what it is given to mount a segment with:
   * whether to load it lazily, and the callback the segment is supposed to run when that fails, so that a test can
   * run it.
   */
  @JsonTypeName("callbackCapturingSegmentFactory")
  public static class CallbackCapturingSegmentizerFactory extends TestSegmentUtils.TestSegmentizerFactory
  {
    static volatile SegmentLazyLoadFailCallback CALLBACK;
    static volatile Boolean LAZY;

    @Override
    public Segment factorize(
        DataSegment segment,
        File parentDir,
        boolean lazy,
        SegmentLazyLoadFailCallback loadFailed
    )
    {
      LAZY = lazy;
      CALLBACK = loadFailed;
      return super.factorize(segment, parentDir, lazy, loadFailed);
    }
  }
}
