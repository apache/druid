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
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import org.apache.commons.io.IOUtils;
import org.apache.commons.io.output.NullOutputStream;
import org.apache.druid.client.DataSegmentAndLoadProfile;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Stopwatch;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentLazyLoadFailCallback;
import org.apache.druid.segment.file.PartialSegmentFileMapperV10;
import org.apache.druid.server.coordination.startup.HistoricalStartupCacheLoadStrategy;
import org.apache.druid.server.coordinator.loading.PartialLoadProfile;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 *
 */
public class SegmentLocalCacheManager implements SegmentCacheManager
{
  private static final String DROP_PATH = "__drop";

  @VisibleForTesting
  static final String DOWNLOAD_START_MARKER_FILE_NAME = "downloadStartMarker";

  private static final EmittingLogger log = new EmittingLogger(SegmentLocalCacheManager.class);

  private final SegmentLoaderConfig config;
  private final ObjectMapper jsonMapper;

  /**
   * Whether cache entries are named after the deep storage location of a segment rather than after its
   * {@link SegmentId}, see {@link #identifierFor(DataSegment)}. This is
   * {@link SegmentLoaderConfig#isDeepStoragePathCacheEntries()}, except that an ephemeral cache never does it.
   */
  private final boolean deepStoragePathCacheEntries;

  /**
   * The segments this node has been told to serve, and the cache entry each of them is served out of. Only populated
   * when {@link #deepStoragePathCacheEntries} is set, which is the only time a segment's entry cannot be worked out
   * from its {@link SegmentId} alone, and the only time an entry can serve more than one segment.
   * <p>
   * A segment is added by {@link #load} and {@link #bootstrap}, whether or not any of it is on disk yet, and removed
   * by {@link #drop}. Both maps are only changed while holding the {@link #lock(CacheEntryIdentifier)} of the entry.
   * <p>
   * This is kept for every segment the node serves, which under virtual storage is far more than it has on disk, so
   * it is kept small: the sets are immutable and replaced when they change, since nearly all of them only ever hold
   * one segment, and a segment that has its entry to itself uses the same identifier instance in both maps.
   */
  private final ConcurrentHashMap<SegmentId, CacheEntryIdentifier> referentIdentifiers = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<CacheEntryIdentifier, Set<SegmentId>> referents = new ConcurrentHashMap<>();

  private final List<StorageLocation> locations;

  /**
   * A map between the identifier of a segment's cache entry (see {@link #identifierFor(DataSegment)}) and
   * referenceCountingLocks.
   * <p>
   * These locks should be acquired whenever assigning a segment to a location. If different threads try to load
   * segments simultaneously, one of them creates a lock first using {@link #lock(CacheEntryIdentifier)}. And then, all
   * threads compete with each other to get the lock. Finally, the lock should be released using
   * {@link #unlock(CacheEntryIdentifier, ReferenceCountingLock)}. A lock must be acquired any time a
   * {@link SegmentCacheEntry} (either {@link CompleteSegmentCacheEntry} or {@link PartialSegmentMetadataCacheEntry})
   * needs to be assigned to a {@link StorageLocation}.
   * <p>
   * An example usage is:
   * <p>
   * final CacheEntryIdentifier id = identifierFor(dataSegment);
   * final ReferenceCountingLock lock = lock(id);
   * synchronized (lock) {
   *   try {
   *     // assign location
   *     ...
   *   }
   *   finally {
   *     unlock(id, lock);
   *   }
   * }
   */

  private final ConcurrentHashMap<CacheEntryIdentifier, ReferenceCountingLock> segmentLocks = new ConcurrentHashMap<>();

  private final StorageLocationSelectorStrategy strategy;

  private final IndexIO indexIO;

  private final StorageLoadingThreadPool virtualStorageLoadingThreadPool;

  /**
   * Decides per segment whether {@link #bootstrap} loads its columns lazily.
   * Only consulted for {@link CompleteSegmentCacheEntry}; partial-segment entries already defer building their index
   * until first use.
   */
  private final HistoricalStartupCacheLoadStrategy startupCacheLoadStrategy;
  private ExecutorService loadOnBootstrapExec = null;
  private ExecutorService loadOnDownloadExec = null;

  @Inject
  public SegmentLocalCacheManager(
      List<StorageLocation> locations,
      SegmentLoaderConfig config,
      StorageLoadingThreadPool virtualStorageLoadingThreadPool,
      @Nonnull StorageLocationSelectorStrategy strategy,
      IndexIO indexIO,
      @Json ObjectMapper mapper
  )
  {
    this.locations = locations;
    this.config = config;
    this.virtualStorageLoadingThreadPool = virtualStorageLoadingThreadPool;
    this.strategy = strategy;
    this.indexIO = indexIO;
    this.jsonMapper = mapper;
    this.deepStoragePathCacheEntries = config.isDeepStoragePathCacheEntries() && !config.isVirtualStorageEphemeral();

    this.startupCacheLoadStrategy = config.getStartupCacheLoadStrategy();

    log.info("Using storage location strategy[%s].", this.strategy.getClass().getSimpleName());
    log.info("Using startup cache load strategy[%s].", startupCacheLoadStrategy);
    if (config.isLazyLoadOnStart() != null) {
      log.warn(
          "druid.segmentCache.lazyLoadOnStart[%s] is deprecated, use druid.segmentCache.startupLoadStrategy.type "
          + "instead. Using startup cache load strategy[%s].",
          config.isLazyLoadOnStart(),
          startupCacheLoadStrategy
      );
    }

    if (config.isVirtualStorage()) {
      if (config.getNumThreadsToLoadSegmentsIntoPageCacheOnDownload() > 0) {
        throw DruidException.defensive(
            "Invalid configuration: virtualStorage is incompatible with numThreadsToLoadSegmentsIntoPageCacheOnDownload");
      }
      if (config.getNumThreadsToLoadSegmentsIntoPageCacheOnBootstrap() > 0) {
        throw DruidException.defensive(
            "Invalid configuration: virtualStorage is incompatible with numThreadsToLoadSegmentsIntoPageCacheOnBootstrap");
      }
    } else {
      log.info(
          "Number of threads to load segments into page cache - on bootstrap: [%d], on download: [%d].",
          config.getNumThreadsToLoadSegmentsIntoPageCacheOnBootstrap(),
          config.getNumThreadsToLoadSegmentsIntoPageCacheOnDownload()
      );

      if (config.getNumThreadsToLoadSegmentsIntoPageCacheOnBootstrap() > 0) {
        loadOnBootstrapExec = Execs.multiThreaded(
            config.getNumThreadsToLoadSegmentsIntoPageCacheOnBootstrap(),
            "Load-SegmentsIntoPageCacheOnBootstrap-%s"
        );
      }

      if (config.getNumThreadsToLoadSegmentsIntoPageCacheOnDownload() > 0) {
        loadOnDownloadExec = Executors.newFixedThreadPool(
            config.getNumThreadsToLoadSegmentsIntoPageCacheOnDownload(),
            Execs.makeThreadFactory("LoadSegmentsIntoPageCacheOnDownload-%s")
        );
      }
    }
  }

  @Override
  public boolean canHandleSegments()
  {
    final boolean isLocationsValid = !(locations == null || locations.isEmpty());
    final boolean isLocationsConfigValid = !(config.getLocations() == null || config.getLocations().isEmpty());
    return isLocationsValid || isLocationsConfigValid;
  }

  @Override
  public boolean canLoadSegmentsOnDemand()
  {
    return config.isVirtualStorage();
  }

  @Override
  public boolean canLoadSegmentOnDemand(DataSegment dataSegment)
  {
    return config.isVirtualStorage();
  }

  @Override
  public List<DataSegment> getCachedSegments() throws IOException
  {
    if (!canHandleSegments()) {
      throw DruidException.defensive(
          "canHandleSegments() is false. getCachedSegments() must be invoked only when canHandleSegments() returns true."
      );
    }

    // clean up any dropping files
    for (StorageLocation location : locations) {
      File dropFiles = new File(location.getPath(), DROP_PATH);
      if (dropFiles.exists()) {
        final File[] dropping = dropFiles.listFiles();
        if (dropping != null) {
          log.debug("cleaning up[%s] segments in[%s]", dropping.length, dropFiles);
          for (File droppedFile : dropping) {
            try {
              FileUtils.deleteDirectory(droppedFile);
            }
            catch (Exception e) {
              log.warn(e, "Unable to remove dropped segment directory[%s]", droppedFile);
            }
          }
        }
      }
    }

    final ConcurrentLinkedQueue<DataSegment> cachedSegments = new ConcurrentLinkedQueue<>();
    final File[] segmentsToLoad = retrieveSegmentMetadataFiles();
    final CountDownLatch latch = new CountDownLatch(segmentsToLoad.length);

    // If there is no dedicated bootstrap executor, perform the loading sequentially on the current thread.
    final boolean isLoadingSegmentsSequentially = loadOnBootstrapExec == null;
    final ExecutorService executorService = isLoadingSegmentsSequentially
                                            ? MoreExecutors.newDirectExecutorService()
                                            : loadOnBootstrapExec;

    AtomicInteger ignoredFilesCounter = new AtomicInteger(0);

    Stopwatch stopwatch = Stopwatch.createStarted();
    log.info("Loading [%d] segments from disk to cache.", segmentsToLoad.length);

    for (File file : segmentsToLoad) {
      executorService.submit(() -> {
        try {
          addFilesToCachedSegments(file, ignoredFilesCounter, cachedSegments);
        }
        catch (Exception e) {
          log.makeAlert(e, "Failed to load segment from segment cache file.")
             .addData("file", file)
             .emit();
        }
        finally {
          latch.countDown();
        }
      });
    }

    try {
      latch.await();
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.noStackTrace().error(e, "Interrupted when trying to retrieve cached segment metadata files");
    }

    stopwatch.stop();
    log.info("Loaded [%d/%d] cached segments in [%d]ms.", cachedSegments.size(), segmentsToLoad.length, stopwatch.millisElapsed());

    if (isLoadingSegmentsSequentially) {
      // Shutdown the direct executor service we created previously in this method.
      executorService.shutdown();
    }

    if (ignoredFilesCounter.get() > 0) {
      log.makeAlert("Ignored misnamed segment cache files on startup.")
         .addData("numIgnored", ignoredFilesCounter.get())
         .emit();
    }

    return List.copyOf(cachedSegments);
  }

  private void addFilesToCachedSegments(
      File file,
      AtomicInteger ignored,
      ConcurrentLinkedQueue<DataSegment> cachedSegments
  ) throws IOException
  {
    final DataSegment segment = jsonMapper.readValue(file, DataSegment.class);
    if (!segment.getId().toString().equals(file.getName())) {
      log.warn("Ignoring cache file[%s] for segment[%s].", file.getPath(), segment.getId());
      ignored.incrementAndGet();
      return;
    }

    // Under the lock of the entry: with deepStoragePathCacheEntries the segments being scanned alongside this one may
    // share its entry, and its directory.
    final CacheEntryIdentifier id = identifierFor(segment);
    final ReferenceCountingLock lock = lock(id);
    synchronized (lock) {
      try {
        addFilesToCachedSegments(segment, id, cachedSegments);
      }
      finally {
        unlock(id, lock);
      }
    }
  }

  private void addFilesToCachedSegments(
      DataSegment segment,
      CacheEntryIdentifier id,
      ConcurrentLinkedQueue<DataSegment> cachedSegments
  ) throws IOException
  {
    renameCacheDirectoryOfOtherNamingScheme(segment, id);

    boolean removeInfo = true;

    final CompleteSegmentCacheEntry cacheEntry = new CompleteSegmentCacheEntry(segment, id);
    for (StorageLocation location : locations) {
      // check for migrate from old nested local storage path format
      final File legacyPath = new File(location.getPath(), DataSegmentPusher.getDefaultStorageDir(segment, false));
      if (legacyPath.exists()) {
        final File destination = cacheEntry.toPotentialLocation(location.getPath());
        FileUtils.mkdirp(destination);
        final File[] oldFiles = legacyPath.listFiles();
        final File[] newFiles = destination.listFiles();
        // make sure old files exist and new files do not exist
        if (oldFiles != null && oldFiles.length > 0 && newFiles != null && newFiles.length == 0) {
          Files.move(legacyPath.toPath(), destination.toPath(), StandardCopyOption.ATOMIC_MOVE);
        }
        cleanupLegacyCacheLocation(location.getPath(), legacyPath);
      }

      // Partial-segment layout is signaled by a {targetFilename}.header file in the segment dir
      final File partialDir = cacheEntry.toPotentialLocation(location.getPath());
      if (partialDir.exists()
          && PartialSegmentFileMapperV10.isPartialSegmentLayout(partialDir, IndexIO.V10_FILE_NAME)) {
        if (!config.isVirtualStoragePartialDownloadsEnabled()) {
          // Partial downloads are disabled but a partial-load layout (header + sparse containers) is on disk, e.g. the
          // operator toggled druid.segmentCache.virtualStoragePartialDownloadsEnabled off. The eager path can't serve
          // this layout, so reclaim it now and let the segment be re-downloaded in full on next load, rather than
          // reserving it and failing when a query later tries to acquire it (see acquireExistingSegment). Leave
          // removeInfo true so the segment is treated as uncached and re-loaded. Use the same move-then-delete as the
          // other cache-dir removals; nothing concurrently mounts or drops this entry, since bootstrap runs before
          // the node serves and this runs under the lock of the entry.
          log.info(
              "Deleting on-disk partial-load layout for segment[%s] in [%s] because partial downloads are disabled; "
              + "it will be re-loaded via full download on next access.",
              segment.getId(),
              partialDir
          );
          atomicMoveAndDeleteCacheEntryDirectory(partialDir);
          continue;
        }
        // Nothing is reserved here: partial entries are reserved (and immediately mounted, which is what sizes them)
        // one at a time in bootstrap().
        removeInfo = false;
        cachedSegments.add(segment);
        // do not fall through to 'complete' path since this was a partial
        continue;
      }

      if (cacheEntry.checkExists(location.getPath())) {
        removeInfo = false;
        // Under virtual storage nothing is reserved here: as with the partial layout above, bootstrap() reserves this
        // segment and mounts it under the resulting hold. The legacy path reserves it statically, up front, unless
        // another segment that shares the entry already has.
        if (!config.isVirtualStorage() && !location.isReserved(id) && !location.reserve(cacheEntry)) {
          log.makeAlert(
              "storage[%s:%,d] has more segments than it is allowed. Currently loading Segment[%s:%,d]. Please increase druid.segmentCache.locations maxSize param",
              location.getPath(),
              location.availableSizeBytes(),
              segment.getId(),
              segment.getSize()
          ).emit();
        }
        cachedSegments.add(segment);
      }
    }

    if (removeInfo) {
      final SegmentId segmentId = segment.getId();
      log.warn("Unable to find cache file for segment[%s]. Deleting lookup entry.", segmentId);
      removeInfoFile(segment);
    }
  }

  /**
   * Renames a cache directory that {@code segment} was given under the other naming scheme, so that changing
   * {@link SegmentLoaderConfig#isDeepStoragePathCacheEntries()} does not throw away what is already on disk. Nothing
   * inside a cache directory depends on what the directory is called, so this works the same for a complete segment
   * and for a partial-load layout.
   * <p>
   * Turning the config on moves the directory of each segment to the name shared by every segment with the same load
   * spec. The first one there keeps its copy and the copies of the others are deleted, whichever location they are
   * in. Turning it off hands a shared directory to the first of its segments to ask for it, and the others have
   * nothing on disk and get loaded again.
   * <p>
   * A directory that cannot be renamed is deleted, whichever way the config changed, and its segment is loaded again.
   *
   * @param id the identifier that {@code segment} has under the naming scheme in use, see {@link #identifierFor}
   */
  private void renameCacheDirectoryOfOtherNamingScheme(final DataSegment segment, final CacheEntryIdentifier id)
  {
    final CacheEntryIdentifier bySegmentId = new SegmentCacheEntryIdentifier(segment.getId());
    // with the config on, id is already the name that comes from the load spec, and hashing it again is not needed
    final CacheEntryIdentifier byLoadSpec = deepStoragePathCacheEntries ? id : deriveIdentifier(segment);
    if (byLoadSpec.equals(bySegmentId)) {
      // named after its id under either scheme
      return;
    }
    final CacheEntryIdentifier from = deepStoragePathCacheEntries ? bySegmentId : byLoadSpec;
    final CacheEntryIdentifier to = deepStoragePathCacheEntries ? byLoadSpec : bySegmentId;
    // under the lock of the shared name whichever way this is going, since that is the directory the segments that
    // are being scanned at the same time as this one are competing for
    final ReferenceCountingLock lock = lock(byLoadSpec);
    synchronized (lock) {
      try {
        // A segment ends up with one directory out of this, however many locations have one under its other name:
        // an entry is only ever mounted in one location, and a second directory would never be used or cleaned up.
        // Whether it already has one is only worth finding out once there is something to rename.
        Boolean hasDirectory = null;
        for (StorageLocation location : locations) {
          final File fromDir = new File(location.getPath(), from.toString());
          if (!fromDir.isDirectory()) {
            continue;
          }
          if (hasDirectory == null) {
            hasDirectory = existsInAnyLocation(to);
          }
          if (hasDirectory) {
            if (deepStoragePathCacheEntries) {
              log.info(
                  "Deleting cache directory[%s] of segment[%s], its files are already cached as [%s].",
                  fromDir,
                  segment.getId(),
                  to
              );
              atomicMoveAndDeleteCacheEntryDirectory(fromDir);
            }
            // otherwise this segment has a directory of its own and no use for the shared one, which is left for
            // another segment to claim
            continue;
          }
          final File toDir = new File(location.getPath(), to.toString());
          try {
            Files.move(fromDir.toPath(), toDir.toPath(), StandardCopyOption.ATOMIC_MOVE);
            hasDirectory = true;
            log.info("Renamed cache directory[%s] of segment[%s] to [%s].", fromDir, segment.getId(), toDir);
          }
          catch (IOException e) {
            log.warn(e, "Unable to rename cache directory[%s] of segment[%s] to [%s].", fromDir, segment.getId(), toDir);
            // Do not leave it behind under a name that is no longer in use. This segment is loaded again under the
            // name that is, and from then on has a directory of its own, so nothing would ever delete this one.
            atomicMoveAndDeleteCacheEntryDirectory(fromDir);
          }
        }
      }
      finally {
        unlock(byLoadSpec, lock);
      }
    }
  }

  /**
   * Whether any location has a file or directory named after {@code id}.
   */
  private boolean existsInAnyLocation(final CacheEntryIdentifier id)
  {
    for (StorageLocation location : locations) {
      if (new File(location.getPath(), id.toString()).exists()) {
        return true;
      }
    }
    return false;
  }

  private File[] retrieveSegmentMetadataFiles() throws IOException
  {
    final File infoDir = getEffectiveInfoDir();
    FileUtils.mkdirp(infoDir);
    File[] files = infoDir.listFiles();
    return files == null ? new File[0] : files;
  }

  /**
   * The identifier of the cache entry that holds {@code dataSegment}, which is also the name of the entry's directory
   * in a {@link StorageLocation}. Everything that locates, locks or creates a {@link SegmentCacheEntry} gets its
   * identifier here, or from {@link #identifierForLoaded(SegmentId)} when all it has is the id, so this is the one
   * place that decides how segments map to cache entries.
   * <p>
   * Normally that is one entry per {@link SegmentId}. With {@link #deepStoragePathCacheEntries} it is one entry per
   * deep storage location instead, see {@link #deriveIdentifier}. A segment that this node is already serving keeps
   * the identifier it was loaded with, so that it is always found where it was put, even if it is handed in again
   * later with a load spec that has changed in the meantime.
   */
  @VisibleForTesting
  CacheEntryIdentifier identifierFor(final DataSegment dataSegment)
  {
    if (!deepStoragePathCacheEntries) {
      return new SegmentCacheEntryIdentifier(dataSegment.getId());
    }
    final CacheEntryIdentifier loadedWith = referentIdentifiers.get(dataSegment.getId());
    return loadedWith != null ? loadedWith : deriveIdentifier(dataSegment);
  }

  /**
   * As {@link #identifierFor(DataSegment)}, for callers that only have a {@link SegmentId}. With
   * {@link #deepStoragePathCacheEntries} an id says nothing about where its segment is cached, so this only knows the
   * answer for segments this node is serving and returns {@code null} for any other. Callers treat that as a cache
   * miss, and go on to {@link #acquireSegment} with the whole {@link DataSegment} if they have one.
   */
  @Nullable
  private CacheEntryIdentifier identifierForLoaded(final SegmentId segmentId)
  {
    if (!deepStoragePathCacheEntries) {
      return new SegmentCacheEntryIdentifier(segmentId);
    }
    return referentIdentifiers.get(segmentId);
  }

  /**
   * Names a cache entry after the deep storage location of {@code dataSegment}, see
   * {@link DeepStoragePathCacheEntryIdentifier#forSegment(DataSegment, ObjectMapper)}. A segment that has no such
   * name, or whose load spec cannot be written out to make one, keeps an identifier made from its {@link SegmentId}
   * and shares its entry with no other segment.
   */
  private CacheEntryIdentifier deriveIdentifier(final DataSegment dataSegment)
  {
    try {
      final CacheEntryIdentifier byLoadSpec = DeepStoragePathCacheEntryIdentifier.forSegment(dataSegment, jsonMapper);
      return byLoadSpec != null ? byLoadSpec : new SegmentCacheEntryIdentifier(dataSegment.getId());
    }
    catch (Exception e) {
      log.warn(
          e,
          "Could not derive a cache entry identifier from the load spec of segment[%s], it will not share its cache "
          + "entry with other segments.",
          dataSegment.getId()
      );
      return new SegmentCacheEntryIdentifier(dataSegment.getId());
    }
  }

  /**
   * Records that this node now serves {@code segmentId} out of the cache entry {@code identifier}. Does nothing unless
   * {@link #deepStoragePathCacheEntries} is set. Callers must hold the {@link #lock(CacheEntryIdentifier)} of
   * {@code identifier}.
   */
  private void addReferent(final SegmentId segmentId, final CacheEntryIdentifier identifier)
  {
    if (!deepStoragePathCacheEntries) {
      return;
    }
    referents.compute(
        identifier,
        (ignored, segmentIds) -> {
          if (segmentIds == null) {
            return Set.of(segmentId);
          } else if (segmentIds.contains(segmentId)) {
            return segmentIds;
          }
          final Set<SegmentId> added = new HashSet<>(segmentIds);
          added.add(segmentId);
          return Set.copyOf(added);
        }
    );
    referentIdentifiers.put(segmentId, identifier);
  }

  /**
   * Undoes {@link #addReferent}, and reports whether the cache entry {@code identifier} is left with no segment that
   * this node serves out of it. That is always the case unless {@link #deepStoragePathCacheEntries} is set, since an
   * entry is otherwise only ever for one segment. Callers must hold the {@link #lock(CacheEntryIdentifier)} of
   * {@code identifier}.
   */
  private boolean removeReferent(final SegmentId segmentId, final CacheEntryIdentifier identifier)
  {
    if (!deepStoragePathCacheEntries) {
      return true;
    }
    referentIdentifiers.remove(segmentId, identifier);
    final Set<SegmentId> remaining = referents.computeIfPresent(
        identifier,
        (ignored, segmentIds) -> {
          if (!segmentIds.contains(segmentId)) {
            return segmentIds;
          } else if (segmentIds.size() == 1) {
            return null;
          }
          final Set<SegmentId> removed = new HashSet<>(segmentIds);
          removed.remove(segmentId);
          return Set.copyOf(removed);
        }
    );
    return remaining == null;
  }

  private File getSegmentInfoFile(final DataSegment segment)
  {
    return getSegmentInfoFile(segment.getId());
  }

  private File getSegmentInfoFile(final SegmentId segmentId)
  {
    return FileUtils.resolveFileWithinDirectory(getEffectiveInfoDir(), segmentId.toString());
  }

  @Override
  public void storeInfoFile(final DataSegment segment) throws IOException
  {
    if (!deepStoragePathCacheEntries) {
      writeInfoFile(segment, false);
      return;
    }
    final CacheEntryIdentifier id = identifierFor(segment);
    final ReferenceCountingLock lock = lock(id);
    synchronized (lock) {
      try {
        writeInfoFile(segment, false);
        // this info file may be the one that segments dropped from the same cache entry were waiting for
        deleteInfoFilesOfDroppedSegments(id);
      }
      finally {
        unlock(id, lock);
      }
    }
  }

  /**
   * Deletes the info files that segments dropped from the cache entry {@code id} left behind, if the entry no longer
   * needs them.
   */
  private void deleteInfoFilesOfDroppedSegments(final CacheEntryIdentifier id)
  {
    final Set<SegmentId> served = referents.get(id);
    if (served == null) {
      return;
    }
    boolean hasInfoFile = false;
    for (SegmentId segmentId : served) {
      try {
        if (getSegmentInfoFile(segmentId).exists()) {
          hasInfoFile = true;
          break;
        }
      }
      catch (IAE e) {
        // not a usable file name, so this segment has no info file
      }
    }
    if (!hasInfoFile) {
      return;
    }
    for (StorageLocation location : locations) {
      final CacheEntry entry = location.getCacheEntry(id);
      if (entry instanceof SegmentCacheEntry segmentEntry) {
        segmentEntry.runOnUnmountHooksEarly(segmentId -> !served.contains(segmentId));
      }
    }
  }

  /**
   * Internal info file writer, where {@code overwrite} can be set to force writing the file to disk unconditionally.
   *
   * @return whether this call wrote the file
   */
  private boolean writeInfoFile(final DataSegment segment, final boolean overwrite) throws IOException
  {
    final File segmentInfoCacheFile = getSegmentInfoFile(segment);
    if (!overwrite && segmentInfoCacheFile.exists()) {
      return false;
    }
    FileUtils.mkdirp(getEffectiveInfoDir());
    FileUtils.writeAtomically(
        segmentInfoCacheFile,
        out -> {
          jsonMapper.writeValue(out, segment);
          return null;
        }
    );
    return true;
  }

  @Override
  public void removeInfoFile(final DataSegment segment)
  {
    final CacheEntryIdentifier entryId = identifierFor(segment);
    // under the entry's lock so that this cannot interleave with deleteInfoFilesOfDroppedSegments, which decides
    // from the info files on disk and the hooks set here whether an info file is still needed
    final ReferenceCountingLock lock = lock(entryId);
    synchronized (lock) {
      try {
        boolean isCached = false;
        // defer deleting until the unmount operation of the cache entry, if possible, so that if the process stops
        // before the segment files are deleted, they can be properly managed on startup (since the info entry still
        // exists)
        for (StorageLocation location : locations) {
          final SegmentCacheEntry entry = location.getCacheEntry(entryId);
          // gate isCached on isMounted() because an unmounted but reserved entry has no on-disk state worth deferring
          // for; we want isCached = true exactly when there is real cached state that the unmount hook should clean
          // up.
          if (entry != null && entry.isMounted()) {
            entry.setOnUnmount(segment.getId(), () -> deleteSegmentInfoFile(segment));
            isCached = true;
          }
        }

        // otherwise we are probably deleting for cleanup reasons, so try it anyway if it wasn't present in any
        // location
        if (!isCached) {
          deleteSegmentInfoFile(segment);
        }
      }
      finally {
        unlock(entryId, lock);
      }
    }
  }

  private void deleteSegmentInfoFile(final DataSegment segment)
  {
    final File segmentInfoCacheFile;
    try {
      segmentInfoCacheFile = getSegmentInfoFile(segment);
    }
    catch (IAE e) {
      log.warn(e, "Refusing to delete info file with invalid path for segment[%s].", segment.getId());
      return;
    }
    if (!segmentInfoCacheFile.delete()) {
      log.warn("Unable to delete cache file[%s] for segment[%s].", segmentInfoCacheFile, segment.getId());
    }
  }

  /**
   * Write the info file for a segment, overwriting any existing content atomically. Distinct from
   * {@link #storeInfoFile}, which skips the write when the file already exists: a partial-load transition must reach
   * disk unconditionally, whether it is a rule swap (new {@code fingerprint}/{@code delegate} inside the wrapped load
   * spec) or a return to a regular full load (no wrapper at all). Otherwise bootstrap after a restart would restore
   * the segment using the prior wrapper and re-announce the old rule until the coordinator resyncs.
   */
  private void rewriteInfoFile(DataSegment segment) throws IOException
  {
    writeInfoFile(segment, true);
  }

  @Override
  public Optional<Segment> acquireCachedSegment(final SegmentId segmentId, final AcquireMode acquireMode)
  {
    return acquireCachedInternal(segmentId, acquireMode);
  }

  @Override
  public AcquireSegmentAction acquireSegment(final DataSegment dataSegment, final AcquireMode acquireMode)
  {
    if (acquireMode == AcquireMode.PARTIAL_RULE_HELD) {
      // Only an existing partial entry can have a rule applied, so never reserve, mount, or download anything here.
      // Anything else gets an empty placeholder that serves no rows.
      final Segment segment = acquireCachedInternal(dataSegment.getId(), acquireMode).orElseGet(
          () -> new VirtualPlaceholderSegment(dataSegment)
      );
      return AcquireSegmentAction.completed(AcquireSegmentResult.of(Optional.of(segment)));
    }
    // Partial-eligible segments route through the partial machinery: PARTIAL mounts lazily (header only, bundles load
    // on demand), FULL force-downloads everything up front. Partial-ineligible segments fall through to the eager path
    // below for both modes.
    final SegmentRangeReader rangeReader = tryOpenRangeReader(dataSegment);
    if (rangeReader != null) {
      return acquirePartialInternal(dataSegment, rangeReader, acquireMode == AcquireMode.FULL);
    }

    final CacheEntryIdentifier identifier = identifierFor(dataSegment);
    final AcquireSegmentAction acquireExisting = acquireExistingSegment(dataSegment.getId(), identifier);
    if (acquireExisting != null) {
      return acquireExisting;
    }

    if (!config.isVirtualStorage()) {
      return AcquireSegmentAction.missingSegment();
    }

    final ReferenceCountingLock lock = lock(identifier);
    synchronized (lock) {
      try {
        final AcquireSegmentAction retryAcquireExisting = acquireExistingSegment(dataSegment.getId(), identifier);
        if (retryAcquireExisting != null) {
          return retryAcquireExisting;
        }

        final Iterator<StorageLocation> iterator = strategy.getLocations();
        while (iterator.hasNext()) {
          final StorageLocation location = iterator.next();
          final StorageLocation.ReservationHold<CompleteSegmentCacheEntry> hold = location.addWeakReservationHold(
              identifier,
              () -> new CompleteSegmentCacheEntry(dataSegment, identifier)
          );
          try {
            if (hold != null) {
              // write the segment info file if it doesn't exist. this can happen if we are loading after a drop
              if (writeInfoFile(dataSegment, false)) {
                // if we wrote it, set the hook to clean it up too
                hold.getEntry().setOnUnmount(dataSegment.getId(), () -> deleteSegmentInfoFile(dataSegment));
              }

              return submitAcquireTask(
                  dataSegment.getId(),
                  hold,
                  (taskHolds, waitNanos, continueLoading) ->
                      loadCompleteEntry(dataSegment.getId(), hold.getEntry(), location, taskHolds, waitNanos)
              );
            }
          }
          catch (Throwable t) {
            throw CloseableUtils.closeAndWrapInCatch(t, hold);
          }
        }
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.CAPACITY_EXCEEDED)
                            .build(
                                "Unable to load segment[%s] on demand, ensure enough disk space has been allocated to load all segments involved in the query",
                                dataSegment.getId()
                            );
      }
      finally {
        unlock(identifier, lock);
      }
    }
  }

  /**
   * Shared implementation for {@link #acquireCachedSegment}. Walks the storage locations checking for existing entries.
   * <p>
   * {@link AcquireMode#FULL} (and {@link AcquireMode#PARTIAL} when partial downloads are disabled) requires the entry to
   * also report {@link SegmentCacheEntry#isFullyDownloaded()}, which never hands back an entry that isn't behaviorally
   * fully-materialized. Otherwise a mounted entry is sufficient ({@link AcquireMode#PARTIAL}'s lazy-mount contract),
   * even if some bundles are still not yet on disk. In either case
   * {@link SegmentCacheEntry#acquireReference(SegmentId, Closeable)} composes the weak-entry hold into the returned
   * segment's close lifecycle.
   * <p>
   * {@link AcquireMode#PARTIAL_RULE_HELD} only accepts a mounted {@link PartialSegmentMetadataCacheEntry}, since no
   * other entry can have a partial-load rule applied, and returns empty for anything else.
   */
  private Optional<Segment> acquireCachedInternal(SegmentId segmentId, AcquireMode acquireMode)
  {
    final boolean ruleHeldOnly = acquireMode == AcquireMode.PARTIAL_RULE_HELD;
    final boolean requireFullyDownloaded =
        acquireMode == AcquireMode.FULL || !config.isVirtualStoragePartialDownloadsEnabled();
    final CacheEntryIdentifier id = identifierForLoaded(segmentId);
    if (id == null) {
      return Optional.empty();
    }
    for (StorageLocation location : locations) {
      final SegmentCacheEntry staticEntry = location.getStaticCacheEntry(id);
      if (staticEntry != null) {
        if (!ruleHeldOnly && staticEntry.isMounted() && (!requireFullyDownloaded || staticEntry.isFullyDownloaded())) {
          return staticEntry.acquireReference(segmentId);
        }
        return Optional.empty();
      }
      if (!config.isVirtualStorage()) {
        continue;
      }
      final StorageLocation.ReservationHold<SegmentCacheEntry> hold = location.addWeakReservationHoldIfExists(id);
      if (hold != null) {
        final SegmentCacheEntry entry = hold.getEntry();
        if (ruleHeldOnly) {
          if (entry instanceof PartialSegmentMetadataCacheEntry partial && partial.isMounted()) {
            return partial.acquireRuleHeldReference(segmentId, hold);
          }
          hold.close();
          return Optional.empty();
        }
        if (entry.isMounted() && (!requireFullyDownloaded || entry.isFullyDownloaded())) {
          if (requireFullyDownloaded && entry instanceof PartialSegmentMetadataCacheEntry partial) {
            // A FULL reference on a partial segment must pin every bundle for the segment's lifetime (the sync cursor
            // factory requires isFullyDownloaded(), which a metadata-only hold can't guarantee under SIEVE eviction).
            // acquireFullReference folds `hold` into the segment close on success, or closes it and returns empty when
            // a bundle is no longer resident — in which case we fall through to the downloading acquireSegment path.
            return partial.acquireFullReference(segmentId, hold);
          }
          return entry.acquireReference(segmentId, hold);
        }
        hold.close();
        return Optional.empty();
      }
    }
    return Optional.empty();
  }

  /**
   * Shared scaffolding for the partial-eligible branch of {@link #acquireSegment}. {@code fullDownload=false} powers
   * {@link AcquireMode#PARTIAL} (lazy mount, header bytes only; bundles mount on demand at query time);
   * {@code fullDownload=true} powers {@link AcquireMode#FULL} (mount +
   * {@link PartialSegmentFileMapperV10#ensureAllDownloaded} so the returned segment is fully-materialized).
   * <p>
   * Fast path: {@link #findExistingPartialWithHold} locates an existing entry across locations under a hold. If the
   * entry is already usable (mounted, and fully-downloaded when required), return a completed action whose segment
   * has the hold folded into its close.
   * <p>
   * Slow path: under the per-segment lock, {@link #findOrReservePartial} reuses an existing not-yet-usable entry or
   * reserves a fresh weak one, and {@link #submitAcquireTask} runs mount (+ optional ensureAllDownloaded) on
   * {@link #virtualStorageLoadingThreadPool} so callers can be set up to wait on the action and not block a processing
   * thread on deep-storage I/O.
   */
  private AcquireSegmentAction acquirePartialInternal(
      DataSegment dataSegment,
      SegmentRangeReader rangeReader,
      boolean fullDownload
  )
  {
    final CacheEntryIdentifier identifier = identifierFor(dataSegment);
    final ReservedPartial existing = findExistingPartialWithHold(identifier);
    if (existing != null) {
      final PartialSegmentMetadataCacheEntry partial = existing.metadata;
      if (!fullDownload && partial.isMounted()) {
        // for partial mode, hand back a metadata-anchored segment: bundles mount on demand at query time via the
        // async cursor factory, so a metadata-only hold (folded into the segment's close by acquireReference) is
        // correct here.
        return AcquireSegmentAction.completed(
            AcquireSegmentResult.of(partial.acquireReference(dataSegment.getId(), existing.hold))
        );
      }
      // Entry exists but isn't usable on the fast path (not mounted, or a full download is required). Release the
      // fast-path hold and let the slow path re-find with a fresh hold and drive mount on the executor.
      CloseableUtils.closeAndSuppressExceptions(existing.hold, ignored -> {});
    }

    final ReferenceCountingLock lock = lock(identifier);
    synchronized (lock) {
      try {
        // Find an existing entry (in any state: mounted, not-yet-mounted, partially-downloaded) under a cache hold,
        // or reserve a fresh weak entry with a hold if none exists.
        final ReservedPartial reserved = findOrReservePartial(dataSegment, rangeReader);
        // The metadata reservation hold seeds the task holds; the full-download path registers a hold for every
        // bundle it mounts. All of them fold into the delivered segment's close. The task owns every hold until the
        // fold (or the failure unwind), so a caller closing the action while the task runs cannot release them
        // mid-mount or mid-download: the entry stays pinned for the task's whole duration.
        return submitAcquireTask(dataSegment.getId(), reserved.hold, (taskHolds, waitNanos, continueLoading) -> {
          final long taskStartNanos = System.nanoTime();
          final boolean wasMounted = reserved.metadata.isMounted();
          // mount() is idempotent (and cheap if already mounted)
          try {
            reserved.metadata.mount(reserved.location);
          }
          catch (IOException e) {
            // wrap for the mount-specific message; other failure types are classified by submitAcquireTask
            throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                                .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                                .build(
                                    e,
                                    "Failed to mount partial metadata for segment[%s]",
                                    dataSegment.getId()
                                );
          }
          // Pin the metadata across the rest of the task
          final Closeable taskMetadataRef;
          try {
            taskMetadataRef = reserved.metadata.acquireMetadataReference();
          }
          catch (DruidException raceLost) {
            // The reservation hold in taskHolds keeps the entry resident for the task's duration, so an eviction
            // between mounting and pinning means that guarantee has been broken.
            throw DruidException.defensive(
                raceLost,
                "Partial metadata for segment[%s] was dropped before the [%s] task could complete",
                dataSegment.getId(),
                fullDownload ? "full-download" : "lazy mount"
            );
          }
          try {
            final PartialSegmentFileMapperV10 mapper = reserved.metadata.getFileMapper();
            final long loadSizeBytes;
            if (fullDownload) {
              // Delta of internal-file bytes downloaded by this task
              final long downloadedBefore = mapper.getDownloadedBytes();
              // Mount every bundle so the containers it owns are reserved on the location
              for (String bundleName : PartialSegmentBundleCacheEntry.bundleNames(mapper)) {
                taskHolds.register(reserved.metadata.getBundleAcquirer().acquire(bundleName));
              }
              // when the action is closed mid-download, stop between container fetches rather than finish a download
              // nobody wants (freeing its load permits); the throw unwinds every registered hold and the failure is
              // absorbed by the closed action. Containers fetched before the stop stay resident for a later acquire
              // to build on.
              if (!mapper.ensureAllDownloaded(continueLoading)) {
                throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                                    .ofCategory(DruidException.Category.CANCELED)
                                    .build(
                                        "Abandoned full download of segment[%s] because its acquire was closed",
                                        dataSegment.getId()
                                    );
              }
              loadSizeBytes = mapper.getDownloadedBytes() - downloadedBefore;
            } else {
              // Lazy mount: the header bytes when this task caused the mount; 0 when the entry was already
              // mounted (a concurrent acquirer or earlier query did the load).
              loadSizeBytes = wasMounted ? 0L : mapper.getOnDiskHeaderSize();
            }
            final long loadNanos = System.nanoTime() - taskStartNanos;
            // metadata reservation hold + every bundle hold ride the segment's close
            return new AcquireSegmentResult(
                reserved.metadata.acquireReference(dataSegment.getId(), taskHolds),
                loadSizeBytes,
                waitNanos,
                loadNanos
            );
          }
          finally {
            CloseableUtils.closeAndSuppressExceptions(taskMetadataRef, ignored -> {});
          }
        });
      }
      finally {
        unlock(identifier, lock);
      }
    }
  }

  /**
   * Locate an existing partial metadata entry across storage locations and attach an eviction-protective hold to it.
   * Returns {@code null} when no entry exists at any location. Caller must arrange for the returned hold to be closed.
   */
  @Nullable
  private ReservedPartial findExistingPartialWithHold(CacheEntryIdentifier id)
  {
    for (StorageLocation location : locations) {
      final StorageLocation.ReservationHold<SegmentCacheEntry> hold = location.addWeakReservationHoldIfExists(id);
      if (hold == null) {
        continue;
      }
      try {
        if (hold.getEntry() instanceof PartialSegmentMetadataCacheEntry partial) {
          return new ReservedPartial(partial, location, hold);
        }
        throw DruidException.defensive(
            "Unexpected non-partial cache entry[%s] at id[%s] on location[%s]",
            hold.getEntry().getClass().getSimpleName(),
            id,
            location.getPath()
        );
      }
      catch (Throwable t) {
        throw CloseableUtils.closeAndWrapInCatch(t, hold);
      }
    }
    return null;
  }

  /**
   * If any storage location has a non-{@link PartialSegmentMetadataCacheEntry} cache entry at the identifier of
   * {@code dataSegment}, attempt to evict it via {@link StorageLocation#removeUnheldWeakEntry}, since a partial-load
   * rule cannot reserve a partial entry at an identifier that has one. This handles the config-flip scenario where
   * the files were previously downloaded in full while {@code virtualStoragePartialDownloadsEnabled=false}
   * ({@link #acquireSegment} created a {@link CompleteSegmentCacheEntry} at this id).
   * <p>
   * The entry is not necessarily left over from {@code dataSegment} itself: with
   * {@link SegmentLoaderConfig#isDeepStoragePathCacheEntries()} it can be what another segment with the same load
   * spec is served out of. Evicting it does not take anything away from that segment other than its local copy, as
   * any eviction of an unheld weak entry does: it is served out of the partial entry that takes this one's place.
   * <p>
   * {@link StorageLocation#removeUnheldWeakEntry} is a no-op when the entry is held (in-flight query), so we
   * detect via {@link StorageLocation#getCacheEntry} whether eviction actually happened. If not, throw a retryable
   * {@link SegmentLoadingException}: the coordinator's load queue retries on the next sync, and by then the query
   * should have released the hold and eviction will succeed.
   */
  private void evictNonPartialWeakEntry(DataSegment dataSegment) throws SegmentLoadingException
  {
    final CacheEntryIdentifier id = identifierFor(dataSegment);
    for (StorageLocation location : locations) {
      final CacheEntry entry = location.getCacheEntry(id);
      if (entry == null || entry instanceof PartialSegmentMetadataCacheEntry) {
        continue;
      }
      location.removeUnheldWeakEntry(id);
      final CacheEntry stillThere = location.getCacheEntry(id);
      if (stillThere != null) {
        throw new SegmentLoadingException(
            "Non-partial cache entry[%s] at id[%s] on location[%s] blocks partial-load reservation for segment[%s] "
            + "and is currently held; the coordinator's load queue will retry",
            stillThere.getClass().getSimpleName(),
            id,
            location.getPath(),
            dataSegment.getId()
        );
      }
      log.info(
          "Evicted non-partial cache entry[%s] at id[%s] on location[%s] to make room for partial-load rule on "
          + "segment[%s]",
          entry.getClass().getSimpleName(),
          id,
          location.getPath(),
          dataSegment.getId()
      );
    }
  }

  /**
   * Try to open a range reader for the given segment's {@link LoadSpec}; returns {@code null} when the backend
   * doesn't support range reads (e.g. zipped storage), or when partial downloads are disabled via
   * {@link SegmentLoaderConfig#isVirtualStoragePartialDownloadsEnabled}. Used to gate the partial-eligible branch of
   * {@link #acquireSegment}; a null result causes that call site to fall through to the eager extraction path.
   */
  @Nullable
  private SegmentRangeReader tryOpenRangeReader(DataSegment dataSegment)
  {
    if (!config.isVirtualStoragePartialDownloadsEnabled()) {
      return null;
    }
    try {
      final LoadSpec loadSpec = jsonMapper.convertValue(dataSegment.getLoadSpec(), LoadSpec.class);
      final SegmentRangeReader rangeReader = loadSpec.openRangeReader();
      if (rangeReader == null) {
        return null;
      }
      // Bound concurrent deep-storage reads at the actual range-read (see PermitLimitedSegmentRangeReader).
      return new PermitLimitedSegmentRangeReader(rangeReader, virtualStorageLoadingThreadPool);
    }
    catch (IOException e) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(e, "Failed to open range reader for segment[%s]", dataSegment.getId());
    }
  }

  /**
   * Synchronously reserve a partial metadata cache entry as a weak entry on the first storage location with capacity,
   * placing a eviction-protective hold so it can't be evicted before the caller's {@link AcquireSegmentAction} is
   * closed. Writes the segment info file so bootstrap can see this segment on restart.
   * <p>
   * Uses {@link StorageLocation#addWeakReservationHold} which is atomic: it returns an existing entry's hold if one
   * raced in (rare since callers hold the per-segment lock), or installs the freshly-built entry and returns its
   * hold. On info-file write failure, releases the hold (which removes the never-mounted weak entry) and propagates.
   * Throws CAPACITY_EXCEEDED if no location accepts the reservation.
   */
  private ReservedPartial reservePartial(DataSegment dataSegment, SegmentRangeReader rangeReader)
  {
    final Iterator<StorageLocation> iterator = strategy.getLocations();
    while (iterator.hasNext()) {
      final ReservedPartial reserved = tryReservePartialAt(dataSegment, rangeReader, iterator.next(), true);
      if (reserved != null) {
        return reserved;
      }
    }
    throw DruidException.forPersona(DruidException.Persona.USER)
                        .ofCategory(DruidException.Category.CAPACITY_EXCEEDED)
                        .build(
                            "Unable to reserve partial metadata for segment[%s]; ensure enough disk space has been allocated",
                            dataSegment.getId()
                        );
  }

  /**
   * Reserve a partial metadata entry for {@code dataSegment} on one specific location, returning {@code null} if that
   * location can't take it (unwritable, or no capacity) so a caller walking locations can try the next one.
   *
   * @param writeInfoFile write the segment info file now. False for bootstrap restores, where it already exists and is
   *                      what told us about this segment in the first place
   */
  @Nullable
  private ReservedPartial tryReservePartialAt(
      DataSegment dataSegment,
      SegmentRangeReader rangeReader,
      StorageLocation location,
      boolean writeInfoFile
  )
  {
    final CacheEntryIdentifier id = identifierFor(dataSegment);
    final File partialDir = new File(location.getPath(), id.toString());
    // A pre-existing directory (e.g. bootstrap) will restore in place
    final boolean createdPartialDir = !partialDir.exists();
    try {
      FileUtils.mkdirp(partialDir);
    }
    catch (IOException e) {
      // Location is unwritable, let the caller fall through to the next location rather than failing the reservation
      log.warn(
          e,
          "Failed to create partial cache dir on location[%s] for segment[%s]",
          location.getPath(),
          dataSegment.getId()
      );
      return null;
    }
    final StorageLocation.ReservationHold<SegmentCacheEntry> hold = location.addWeakReservationHold(
        id,
        () -> new PartialSegmentMetadataCacheEntry(
            id,
            dataSegment.getId(),
            partialDir,
            IndexIO.V10_FILE_NAME,
            List.of(),
            rangeReader,
            jsonMapper,
            virtualStorageLoadingThreadPool,
            config.getVirtualStorageMetadataReservationEstimate(),
            config.getVirtualStorageCoalesceGapBytes(),
            config.getVirtualStorageMaxFetchRunBytes()
        )
    );
    if (hold == null) {
      if (createdPartialDir) {
        atomicMoveAndDeleteCacheEntryDirectory(partialDir);
      } else {
        // A layout is already on disk here but the location has no room for its metadata entry and nothing
        // reclaimable, which most likely means the location's configured maxSize shrank since the layout was written.
        // Worth saying out loud either way: bootstrap fails the segment on this, and an on-demand acquire moves on to
        // another location, leaving the files here with no entry behind them.
        log.warn(
            "Location[%s] with available bytes[%,d] cannot reserve metadata estimate[%,d] bytes for segment[%s], "
            + "which already has partial cache state on disk there; check druid.segmentCache.locations maxSize.",
            location.getPath(),
            location.availableSizeBytes(),
            config.getVirtualStorageMetadataReservationEstimate(),
            dataSegment.getId()
        );
      }
      return null;
    }
    try {
      if (!(hold.getEntry() instanceof PartialSegmentMetadataCacheEntry partial)) {
        throw DruidException.defensive(
            "Unexpected non-partial cache entry[%s] at id[%s] on location[%s]",
            hold.getEntry().getClass().getSimpleName(),
            id,
            location.getPath()
        );
      }
      if (writeInfoFile) {
        rewriteInfoFile(dataSegment);
      }
      partial.setOnUnmount(dataSegment.getId(), () -> deleteSegmentInfoFile(dataSegment));
      return new ReservedPartial(partial, location, hold);
    }
    catch (Throwable t) {
      // Close the hold (removing the never-mounted weak entry), then nuke the dir if we created it.
      try {
        throw CloseableUtils.closeAndWrapInCatch(t, hold);
      }
      finally {
        if (createdPartialDir) {
          atomicMoveAndDeleteCacheEntryDirectory(partialDir);
        }
      }
    }
  }

  /**
   * Return a handle to a partial metadata entry for the given segment, paired with a eviction-protective hold: either
   * an existing entry (in any mount state, located by {@link #findExistingPartialWithHold}), or a fresh weak
   * reservation from {@link #reservePartial}. The caller is expected to drive
   * {@link PartialSegmentMetadataCacheEntry#mount} on the returned handle inside a {@link #submitAcquireTask} task;
   * mount is idempotent via its mount-future dedup, so an already-mounted entry's mount call is cheap. The hold seeds
   * the task holds and is folded into the delivered segment's close (or released on failure/cancel).
   */
  private ReservedPartial findOrReservePartial(DataSegment dataSegment, SegmentRangeReader rangeReader)
  {
    final ReservedPartial existing = findExistingPartialWithHold(identifierFor(dataSegment));
    if (existing != null) {
      if (!existing.metadata().isMounted()) {
        // Restore the info file if it is missing
        try {
          if (writeInfoFile(dataSegment, false)) {
            existing.metadata().setOnUnmount(dataSegment.getId(), () -> deleteSegmentInfoFile(dataSegment));
          }
        }
        catch (IOException e) {
          log.warn(e, "Failed to restore info file for cached segment[%s]", dataSegment.getId());
        }
      }
      return existing;
    }
    return reservePartial(dataSegment, rangeReader);
  }

  /**
   * Pairing of a partial metadata entry (either pre-existing, discovered via {@link #findExistingPartialWithHold}, or
   * freshly reserved by {@link #reservePartial}) with the storage location it lives on plus a eviction-protective
   * hold. The hold protects the entry from eviction across the acquire, and ends up folded into the delivered
   * segment's close (or released on miss/failure/cancel).
   */
  private record ReservedPartial(
      PartialSegmentMetadataCacheEntry metadata,
      StorageLocation location,
      StorageLocation.ReservationHold<SegmentCacheEntry> hold
  )
  {
  }

  /**
   * Apply (or reconcile) a partial-load rule for a segment coming through {@link #load}. The rule state lives on the
   * {@link PartialSegmentMetadataCacheEntry} itself; this method just drives it:
   * <ol>
   *   <li>Materialize the wrapper's {@link PartialLoadSpec} and open a range reader over the backend. If the backend
   *       can't do range reads, clear any prior rule on the segment and return; the segment falls back to the
   *       weak-full-load path at query time.</li>
   *   <li>Acquire (or reserve) the metadata entry via the shared on-demand path ({@link #findOrReservePartial}),
   *       take a transient eviction-protective hold across the rest of the flow.</li>
   *   <li>Mount the metadata entry (idempotent).</li>
   *   <li>Compute the rule's selected bundle names from the wrapper + parsed segment metadata, and call
   *       {@link PartialSegmentMetadataCacheEntry#applyRule} which installs the metadata self-hold and takes
   *       holds on any already-registered selected bundles.</li>
   *   <li>Kick off async eager downloads on the loading pool for any selected bundle not yet linked. Each async task
   *       drives {@link PartialSegmentMetadataCacheEntry#ensureBundleResidentForRule}: its bundle mount will call
   *       {@link PartialSegmentMetadataCacheEntry#registerBundle}, which acquires the rule-hold on that bundle.</li>
   *   <li>Release the transient hold; the metadata's self-hold keeps the entry resident under the applied rule.</li>
   * </ol>
   */
  private DataSegment loadPartial(DataSegment dataSegment) throws SegmentLoadingException
  {
    final PartialLoadSpec wrapper = materializePartialLoadSpec(dataSegment);
    final SegmentRangeReader rangeReader = openPartialRangeReader(dataSegment, wrapper);
    final SegmentId segmentId = dataSegment.getId();
    final CacheEntryIdentifier identifier = identifierFor(dataSegment);
    final ReferenceCountingLock lock = lock(identifier);
    synchronized (lock) {
      try {
        if (rangeReader == null) {
          // Backend doesn't support range reads (e.g. zipped deep storage). The rule can't be honored as a partial
          // load; clear any prior rule so the segment falls through to the ordinary weak-full-load path at query
          // time. A non-partial entry carries no rule, so there is nothing to release for one.
          final ReservedPartial existing = hasNonPartialEntry(identifier)
                                           ? null
                                           : findExistingPartialWithHold(identifier);
          if (existing != null) {
            try {
              // Snapshot the prior realized footprint before clearRule releases the rule's bundle holds so the log
              // can surface the coordinator-visible curr_size transition
              final long priorRealizedBytes = existing.metadata().getRealizedBytes(segmentId);
              existing.metadata().clearRule(segmentId);
              log.warn(
                  "Backend for segment[%s] does not support range reads; released rule[fingerprint=%s]. Segment "
                  + "will fall back to weak full-load at query time, and the next announcement will report "
                  + "loadedBytes=segment.getSize()=%d (up from realized=%d).",
                  dataSegment.getId(),
                  wrapper.getFingerprint(),
                  dataSegment.getSize(),
                  priorRealizedBytes
              );
            }
            finally {
              CloseableUtils.closeAndSuppressExceptions(
                  existing.hold(),
                  t -> log.warn(t, "Failed to release transient hold on partial metadata for segment[%s]",
                                dataSegment.getId())
              );
            }
          } else {
            // No prior entry AND range-reader is null on this fresh load: the coordinator asked for a partial rule
            // this historical can't honor. Log so operators can debug "why isn't my rule applied on historical X".
            log.warn(
                "Backend for segment[%s] does not support range reads and no prior partial entry exists; rule"
                + "[fingerprint=%s] cannot be applied on this historical",
                dataSegment.getId(),
                wrapper.getFingerprint()
            );
          }
          // Rule couldn't be applied, nothing partial materialized, so hand back the plain segment; the
          // announcement layer will fall back to segment.getSize() for loadedBytes.
          addReferent(segmentId, identifier);
          return dataSegment;
        }

        // Committed to attempting the rule now. If a non-partial cache entry sits at this segment's identifier
        // (a complete created by a prior acquireSegment while virtualStoragePartialDownloadsEnabled=false, for
        // example), evict it before any partial-entry lookup or reservation.
        evictNonPartialWeakEntry(dataSegment);

        final ReservedPartial reserved = findOrReservePartial(dataSegment, rangeReader);
        try {
          final PartialSegmentMetadataCacheEntry metadata = reserved.metadata();
          try {
            metadata.mount(reserved.location());
          }
          catch (IOException e) {
            throw new SegmentLoadingException(
                e,
                "Failed to mount partial metadata for segment[%s]",
                dataSegment.getId()
            );
          }
          final PartialSegmentFileMapperV10 mapper = metadata.getFileMapper();
          if (mapper == null) {
            throw DruidException.defensive(
                "Partial metadata for segment[%s] mounted without a file mapper",
                dataSegment.getId()
            );
          }
          // Register the info-file cleanup hook BEFORE anything that could throw. Any throw between mount and
          // awaitEagerDownloadsOrClearRule leaves the metadata entry weak-reserved with the hook attached; when
          // cache eventually reclaims, the info file gets deleted along with the entry.
          metadata.setOnUnmount(segmentId, () -> deleteSegmentInfoFile(dataSegment));
          // Resolve the selection to the bundles that physically hold it (they differ on legacy root-only segments), so
          // rule holds, eager downloads, and AcquireMode.PARTIAL_RULE_HELD all work with real bundle names.
          final Set<String> selected = PartialSegmentBundleCacheEntry.resolveBundleNames(
              mapper,
              wrapper.getSelectedBundleNames(dataSegment, mapper.getSegmentFileMetadata())
          );
          // Snapshot the rule this call is about to replace, then pin the UNION of it and the new selection for the
          // duration of the attempt.
          final String priorFingerprint = metadata.getRuleFingerprint(segmentId);
          final Set<String> priorSelection = metadata.getRuleSelectedBundleNames(segmentId);
          final Set<String> attemptSelection = new HashSet<>(priorSelection);
          attemptSelection.addAll(selected);
          metadata.applyRule(segmentId, wrapper.getFingerprint(), attemptSelection);
          if (priorFingerprint != null && !priorFingerprint.equals(wrapper.getFingerprint())) {
            log.info(
                "Reconciled partial-load rule for segment[%s]: fingerprint transitioned [%s] → [%s]",
                dataSegment.getId(),
                priorFingerprint,
                wrapper.getFingerprint()
            );
          }
          // Block until every eager download completes, then narrow the union pinned above down to the new rule. Any
          // failure rolls the rule state back to the prior rule and propagates as a load failure so the coordinator's
          // load queue can retry on its next sync.
          realizeRuleOrRestorePrior(
              dataSegment,
              metadata,
              wrapper.getFingerprint(),
              selected,
              priorFingerprint,
              priorSelection
          );
          addReferent(segmentId, identifier);
          // Wrap the announcement with a DataSegmentAndLoadProfile carrying the historical's realized footprint AFTER
          // eager downloads finished. forAnnouncement reads the profile back via profileOf() and stamps its
          // loadedBytes + fingerprint.
          return new DataSegmentAndLoadProfile(
              dataSegment,
              PartialLoadProfile.forLoaded(
                  dataSegment.getLoadSpec(),
                  wrapper.getFingerprint(),
                  metadata.getRealizedBytes(segmentId)
              )
          );
        }
        finally {
          CloseableUtils.closeAndSuppressExceptions(
              reserved.hold(),
              t -> log.warn(t, "Failed to release transient hold on partial metadata for segment[%s]",
                            dataSegment.getId())
          );
        }
      }
      finally {
        unlock(identifier, lock);
      }
    }
  }

  /**
   * Completes the second half of a rule swap. The caller has pinned the union of the prior and new selections; this
   * submits eager-download tasks to the loading pool for every bundle of the new selection that is not resident yet,
   * blocks until they all finish, then commits by persisting the new wrapper to the segment's info file and narrowing
   * the pin down to {@code selected}. On any failure it puts {@code priorFingerprint} / {@code priorSelection} back
   * and throws {@link SegmentLoadingException} so the caller treats the load as failed and retries.
   */
  private void realizeRuleOrRestorePrior(
      DataSegment dataSegment,
      PartialSegmentMetadataCacheEntry metadata,
      String fingerprint,
      Set<String> selected,
      @Nullable String priorFingerprint,
      Set<String> priorSelection
  ) throws SegmentLoadingException
  {
    final List<Future<?>> pending = new ArrayList<>();
    Throwable firstFailure = null;
    try {
      for (String bundleName : metadata.bundlesInMountOrder(selected)) {
        // Skip only when the bundle is BOTH rule-held AND fully downloaded (every container's files present on disk).
        if (metadata.isBundleRuleHeld(bundleName) && metadata.isBundleFullyDownloaded(bundleName)) {
          continue;
        }
        pending.add(virtualStorageLoadingThreadPool.getExecutorService().submit(() -> {
          metadata.ensureBundleResidentForRule(bundleName);
          return null;
        }));
      }
    }
    catch (RejectedExecutionException e) {
      // Pool shutting down or queue saturated. Any already-submitted futures may still run; track the rejection as
      // firstFailure and fall through to the await/cancel + clearRule path so state is always cleaned up before we
      // throw.
      firstFailure = e;
    }

    for (Future<?> f : pending) {
      if (firstFailure != null) {
        // Cancel remaining futures on any failure so we don't wait for tasks whose result we no longer intend to
        // commit. cancel(false) because interrupting a running download would also fail any concurrent query awaiting
        // the same download (load futures are deduped). Not-yet-started tasks are marked CANCELLED; running
        // tasks continue on their own timeline, observe ruleSelectedBundleNames == {} after clearRule, and release
        // their transient bundleAcquirer holds without acquiring rule-holds.
        f.cancel(false);
        // Still drain the future so an ExecutionException from a task that completed-with-failure BEFORE we
        // canceled is logged instead of silently swallowed.
        try {
          f.get();
        }
        catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        catch (ExecutionException e) {
          final Throwable cause = e.getCause() != null ? e.getCause() : e;
          log.warn(
              cause,
              "Eager download of a rule-selected bundle for segment[%s] failed after the primary failure",
              dataSegment.getId()
          );
        }
        catch (CancellationException e) {
          // task never started; expected on the cancel path
        }
        continue;
      }
      try {
        f.get();
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        firstFailure = e;
        // Signal cancel WITHOUT interrupt (see the cancel(false) comment above).
        f.cancel(false);
      }
      catch (ExecutionException e) {
        firstFailure = e.getCause() != null ? e.getCause() : e;
      }
      catch (CancellationException e) {
        // Defensive: shouldn't reach here on the first-failure branch (we only cancel after firstFailure is set),
        // but if it does, treat it uniformly.
        firstFailure = e;
      }
    }

    if (firstFailure == null) {
      try {
        rewriteInfoFile(dataSegment);
        // every bundle the new rule wants is resident and pinned, so the prior rule's extras can go. Pure
        // release, since the target selection is a subset of what is held.
        metadata.applyRule(dataSegment.getId(), fingerprint, selected);
        return;
      }
      catch (Throwable t) {
        firstFailure = t;
      }
    }

    restorePriorRule(dataSegment, metadata, priorFingerprint, priorSelection);
    throw new SegmentLoadingException(
        firstFailure,
        "Failed to realize partial-load rule[fingerprint=%s] for segment[%s]; %s",
        fingerprint,
        dataSegment.getId(),
        priorFingerprint == null
        ? "cleared partial-load rule"
        : StringUtils.format("restored prior partial-load rule[fingerprint=%s]", priorFingerprint)
    );
  }

  /**
   * Puts {@code metadata} back on the rule it held before a failed {@link #loadPartial} attempt, by releasing the
   * holds that attempt acquired.
   * <p>
   * This restores the prior rule <em>exactly</em>, because the attempt never released a prior hold: the caller pinned
   * the union of the two selections up front, so every bundle the prior rule wants is still held and
   * {@link PartialSegmentMetadataCacheEntry#applyRule} has nothing to re-acquire here..
   * <p>
   * Failure to restore must not mask the download failure that got us here, so it is logged and swallowed. It is not
   * expected: releasing a hold does not fail.
   */
  private void restorePriorRule(
      DataSegment dataSegment,
      PartialSegmentMetadataCacheEntry metadata,
      @Nullable String priorFingerprint,
      Set<String> priorSelection
  )
  {
    try {
      if (priorFingerprint == null) {
        metadata.clearRule(dataSegment.getId());
      } else {
        metadata.applyRule(dataSegment.getId(), priorFingerprint, priorSelection);
      }
    }
    catch (Throwable t) {
      log.warn(
          t,
          "Failed to restore prior partial-load rule[fingerprint=%s] on segment[%s] after a failed reload",
          priorFingerprint,
          dataSegment.getId()
      );
    }
  }

  /**
   * Materialize the segment's wrapped load spec to a {@link PartialLoadSpec}.
   */
  private PartialLoadSpec materializePartialLoadSpec(DataSegment dataSegment) throws SegmentLoadingException
  {
    final LoadSpec materializedLoadSpec;
    try {
      materializedLoadSpec = jsonMapper.convertValue(dataSegment.getLoadSpec(), LoadSpec.class);
    }
    catch (Exception e) {
      throw new SegmentLoadingException(
          e,
          "Failed to materialize partial load spec for segment[%s]",
          dataSegment.getId()
      );
    }
    if (!(materializedLoadSpec instanceof PartialLoadSpec wrapper)) {
      throw DruidException.defensive(
          "Segment[%s] load spec was detected as partial but materialized to non-partial type[%s]",
          dataSegment.getId(),
          materializedLoadSpec.getClass().getSimpleName()
      );
    }
    return wrapper;
  }

  /**
   * Open a range reader for the segment's deep storage via the wrapper's {@link PartialLoadSpec#openRangeReader}
   * (which delegates to the inner load spec), wrapping any {@link IOException} as a {@link SegmentLoadingException}.
   * Returns {@code null} if the backend doesn't support range reads.
   */
  @Nullable
  private SegmentRangeReader openPartialRangeReader(DataSegment dataSegment, PartialLoadSpec wrapper)
      throws SegmentLoadingException
  {
    try {
      final SegmentRangeReader rangeReader = wrapper.openRangeReader();
      if (rangeReader == null) {
        return null;
      }
      // Bound concurrent deep-storage reads at the actual range-read (see PermitLimitedSegmentRangeReader).
      return new PermitLimitedSegmentRangeReader(rangeReader, virtualStorageLoadingThreadPool);
    }
    catch (IOException e) {
      throw new SegmentLoadingException(e, "Failed to open range reader for segment[%s]", dataSegment.getId());
    }
  }

  /**
   * The fingerprint of the currently-applied partial-load rule for {@code segmentId}, or {@code null} if no rule is
   * currently applied (or the segment has no partial metadata entry (e.g. it was eager-loaded as a complete cache
   * entry). Test-only. Delegates to {@link PartialSegmentMetadataCacheEntry#getRuleFingerprint} on the segment's
   * cache entry.
   */
  @VisibleForTesting
  @Nullable
  String getRuleFingerprintForSegment(SegmentId segmentId)
  {
    final CacheEntryIdentifier id = identifierForLoaded(segmentId);
    if (id == null) {
      return null;
    }
    for (StorageLocation location : locations) {
      final CacheEntry entry = location.getCacheEntry(id);
      if (entry instanceof PartialSegmentMetadataCacheEntry partial) {
        return partial.getRuleFingerprint(segmentId);
      }
    }
    return null;
  }

  /**
   * Acquire {@code requestedId} from an existing {@link CompleteSegmentCacheEntry} registered under
   * {@code identifier}, mounting it first on the loading pool if it is not mounted yet. Returns {@code null} when no
   * location has an entry under {@code identifier}.
   */
  @Nullable
  private AcquireSegmentAction acquireExistingSegment(SegmentId requestedId, CacheEntryIdentifier identifier)
  {
    for (StorageLocation location : locations) {
      final StorageLocation.ReservationHold<SegmentCacheEntry> hold =
          location.addWeakReservationHoldIfExists(identifier);
      if (hold == null) {
        continue;
      }
      final CompleteSegmentCacheEntry complete;
      try {
        if (!(hold.getEntry() instanceof CompleteSegmentCacheEntry completeEntry)) {
          // found a non-complete entry under this id, which is unexpected
          throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                              .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                              .build(
                                  "Segment[%s] has partial-load cache state on disk but partial downloads are "
                                  + "disabled; clear the segment cache directory or re-enable "
                                  + "druid.segmentCache.virtualStoragePartialDownloadsEnabled",
                                  identifier
                              );
        }
        complete = completeEntry;
      }
      catch (Throwable t) {
        throw CloseableUtils.closeAndWrapInCatch(t, hold);
      }
      if (complete.isMounted()) {
        return AcquireSegmentAction.completed(AcquireSegmentResult.of(complete.acquireReference(requestedId, hold)));
      }
      return submitAcquireTask(
          requestedId,
          hold,
          (taskHolds, waitNanos, continueLoading) ->
              loadCompleteEntry(requestedId, complete, location, taskHolds, waitNanos)
      );
    }
    return null;
  }

  @Override
  public DataSegment load(final DataSegment dataSegment) throws SegmentLoadingException
  {
    if (config.isVirtualStorage()) {
      if (config.isVirtualStorageEphemeral()) {
        throw DruidException.defensive(
            "load() should not be called when virtualStorageIsEphemeral is true"
        );
      }
      // Partial-load-rule routing: a wrapped load spec carrying a fingerprint + per-spec selection (cluster groups,
      // projections, ...) means the coordinator wants this segment loaded with rule holds pinning the selected
      // bundles + metadata. Install the holds via loadPartial; other segments (no wrapper, or partials disabled)
      // take the existing weak/no-op path below.
      if (config.isVirtualStoragePartialDownloadsEnabled()
          && PartialLoadSpec.detectPartialLoadSpec(dataSegment.getLoadSpec())) {
        return loadPartial(dataSegment);
      }
      // virtual storage doesn't do anything with loading immediately, but check to see if the segment is already cached
      // and if so, clear out the onUnmount action. Reaching here with a rule applied means the coordinator asked for
      // the whole segment again: a rule is only ever applied on the loadPartial path above, so the request that got
      // here carries no partial-load wrapper for this segment. Release the rule.
      final CacheEntryIdentifier cacheEntryIdentifier = identifierFor(dataSegment);
      final ReferenceCountingLock lock = lock(cacheEntryIdentifier);
      synchronized (lock) {
        try {
          for (StorageLocation location : locations) {
            final SegmentCacheEntry cacheEntry = location.getCacheEntry(cacheEntryIdentifier);
            if (cacheEntry == null) {
              continue;
            }
            cacheEntry.setOnUnmount(dataSegment.getId(), null);
            if (cacheEntry instanceof PartialSegmentMetadataCacheEntry partial
                && partial.isRuleHeld(dataSegment.getId())) {
              releaseRuleForFullLoad(dataSegment, partial);
            } else if (cacheEntry instanceof CompleteSegmentCacheEntry complete) {
              complete.passLazyLoadCallbackOnTo(dataSegment);
            }
          }
          addReferent(dataSegment.getId(), cacheEntryIdentifier);
        }
        finally {
          unlock(cacheEntryIdentifier, lock);
        }
      }
      return dataSegment;
    }
    final CacheEntryIdentifier identifier = identifierFor(dataSegment);
    final CompleteSegmentCacheEntry cacheEntry = new CompleteSegmentCacheEntry(dataSegment, identifier);
    final ReferenceCountingLock lock = lock(identifier);
    synchronized (lock) {
      try {
        final CompleteSegmentCacheEntry entry = assignLocationAndMount(cacheEntry, SegmentLazyLoadFailCallback.NOOP);
        entry.passLazyLoadCallbackOnTo(dataSegment);
        addReferent(dataSegment.getId(), identifier);
        if (loadOnDownloadExec != null) {
          loadOnDownloadExec.submit(entry::loadIntoPageCache);
        }
      }
      finally {
        unlock(identifier, lock);
      }
    }
    return dataSegment;
  }

  @Override
  public DataSegment bootstrap(
      final DataSegment dataSegment,
      final SegmentLazyLoadFailCallback loadFailed
  ) throws SegmentLoadingException
  {
    if (config.isVirtualStorage()) {
      if (config.isVirtualStorageEphemeral()) {
        throw DruidException.defensive(
            "bootstrap() should not be called when virtualStorageIsEphemeral is true"
        );
      }
      // During bootstrap, reserve whatever this segment left on disk and mount it. getCachedSegments only recognizes
      // the layout; the reservation is made here, one segment at a time, so that a partial's pessimistic metadata
      // estimate is only outstanding until its mount shrinks it, and so that every mount runs under a hold. That hold
      // matters: reclaim passes over held entries only, so an unheld entry can be evicted by a parallel bootstrap
      // thread's reservation while this one is still mounting it.
      final CacheEntryIdentifier id = identifierFor(dataSegment);
      // Assemble the loaded-profile inside the segment lock (null = no partial materialized)
      PartialLoadProfile loadedProfile = null;
      final ReferenceCountingLock lock = lock(id);
      synchronized (lock) {
        StorageLocation.ReservationHold<SegmentCacheEntry> bootstrapHold = null;
        try {
          // A segment has either a partial layout or a complete one, so at most one of these reserves anything
          bootstrapHold = reservePartialForBootstrap(dataSegment, id);
          if (bootstrapHold == null) {
            bootstrapHold = reserveCompleteForBootstrap(dataSegment, id);
          }
          if (bootstrapHold == null) {
            // Neither of those reserves anything when the entry is already there, which is what a segment finds when
            // another segment that shares its entry was restored first. Everything below still has to happen under a
            // hold.
            bootstrapHold = holdExistingEntry(id);
          }
          for (StorageLocation location : locations) {
            final CacheEntry entry = location.getCacheEntry(id);
            if (entry == null) {
              continue;
            }
            if (entry instanceof CompleteSegmentCacheEntry complete) {
              complete.addLazyLoadCallback(dataSegment.getId(), loadFailed);
              complete.setOnUnmount(dataSegment.getId(), null);
              complete.mount(location);
            } else if (entry instanceof PartialSegmentMetadataCacheEntry partial) {
              try {
                partial.mount(location);
              }
              catch (IOException e) {
                throw new SegmentLoadingException(
                    e,
                    "Failed to mount partial metadata for segment[%s]",
                    dataSegment.getId()
                );
              }
              // The entry takes the info file of this segment with it when it goes. Reserving the entry sets this up
              // for the segment that the entry is reserved for, any other segment restored onto it needs the same.
              partial.setOnUnmount(dataSegment.getId(), () -> deleteSegmentInfoFile(dataSegment));
              // If the persisted DataSegment's loadSpec is a partial-load-rule wrapper, reapply the rule so the
              // segment continues to be protected from eviction across the restart AND build the announcement profile.
              // Otherwise (partial downloads disabled at restart, or persisted loadSpec no longer partial), don't
              // advertise a rule footprint.
              //
              // Strict failure handling: reapplyRuleFromInfoFile throws on eager-download failure (and clears the
              // rule state before throwing). The exception propagates up through SegmentManager.loadSegmentOnBootstrap,
              // which calls cacheManager.drop and rethrows, so SegmentCacheBootstrapper marks the segment as failed
              // and skips its announcement.
              if (config.isVirtualStoragePartialDownloadsEnabled()
                  && PartialLoadSpec.detectPartialLoadSpec(dataSegment.getLoadSpec())) {
                reapplyRuleFromInfoFile(dataSegment, partial);
                loadedProfile = PartialLoadProfile.forLoaded(
                    dataSegment.getLoadSpec(),
                    (String) dataSegment.getLoadSpec().get(PartialLoadSpec.FINGERPRINT_FIELD),
                    partial.getRealizedBytes(dataSegment.getId())
                );
              }
            } else {
              throw DruidException.defensive(
                  "Unexpected cache entry type[%s] for segment[%s] during bootstrap",
                  entry.getClass().getSimpleName(),
                  dataSegment.getId()
              );
            }
            // A given segment id lives in exactly one location: getCachedSegments assigns each cached segment to a
            // single StorageLocation and getCacheEntry is location-local, so hitting one location has fully handled
            // the segment
            break;
          }
          addReferent(dataSegment.getId(), id);
        }
        finally {
          if (bootstrapHold != null) {
            CloseableUtils.closeAndSuppressExceptions(
                bootstrapHold,
                t -> log.warn(t, "Failed to release bootstrap reservation hold for segment[%s]", dataSegment.getId())
            );
          }
          unlock(id, lock);
        }
      }
      return loadedProfile == null ? dataSegment : new DataSegmentAndLoadProfile(dataSegment, loadedProfile);
    }
    final CacheEntryIdentifier identifier = identifierFor(dataSegment);
    final ReferenceCountingLock lock = lock(identifier);
    synchronized (lock) {
      try {
        final CompleteSegmentCacheEntry entry = assignLocationAndMount(
            new CompleteSegmentCacheEntry(dataSegment, identifier),
            loadFailed
        );
        addReferent(dataSegment.getId(), identifier);
        if (loadOnBootstrapExec != null) {
          loadOnBootstrapExec.submit(entry::loadIntoPageCache);
        }
      }
      finally {
        unlock(identifier, lock);
      }
    }
    return dataSegment;
  }

  @Nullable
  @Override
  public File getSegmentFiles(final DataSegment segment)
  {
    final CacheEntryIdentifier id = identifierFor(segment);
    final ReferenceCountingLock lock = lock(id);
    synchronized (lock) {
      try {
        for (StorageLocation location : locations) {
          final CacheEntry entry = location.getCacheEntry(id);
          if (entry == null) {
            continue;
          }
          if (entry instanceof CompleteSegmentCacheEntry complete) {
            return complete.storageDir;
          }
          // The only caller of SegmentCacheManager#getSegmentFiles is DruidSegmentInputEntity (native batch ingest),
          // which constructs its cache manager with virtualStorage=false, so a partial entry showing up here is a
          // programming error, not a runtime configuration issue. Fail loudly rather than silently returning null,
          // which would lead to a confusing "missing segment file" error downstream.
          throw DruidException.defensive(
              "getSegmentFiles[%s] called on a partial-segment cache entry (type[%s]); this API is only supported "
              + "for complete cache entries (callers should not enable virtual storage on their cache manager)",
              segment.getId(),
              entry.getClass().getSimpleName()
          );
        }
      }
      finally {
        unlock(id, lock);
      }
    }
    return null;
  }

  @Override
  public void drop(final DataSegment segment)
  {
    final CacheEntryIdentifier id = identifierFor(segment);
    final ReferenceCountingLock lock = lock(id);
    synchronized (lock) {
      try {
        // With deepStoragePathCacheEntries the entry may still be serving other segments, in which case this segment
        // lets go of it and the entry stays. That is also what makes this safe to call to clean up after a load that
        // failed: a segment that never got as far as being served takes nothing away from the ones that are.
        final boolean unreferenced = removeReferent(segment.getId(), id);
        for (StorageLocation location : locations) {
          final CacheEntry entry = location.getCacheEntry(id);
          if (entry == null) {
            continue;
          }
          if (entry instanceof PartialSegmentMetadataCacheEntry partial) {
            // if the segment's cache entry is a partial metadata entry with a rule applied for this segment, clear
            // it. Reclaim of on-disk state is left to eviction.
            partial.clearRule(segment.getId());
          } else if (entry instanceof CompleteSegmentCacheEntry complete) {
            complete.removeLazyLoadCallback(segment.getId());
          }
          // Static entries are removed from both cache and disk immediately (no-op for weak held entries). An entry
          // that is not mounted goes even if other segments refer to it: nothing is being served out of it, it is
          // what a failed mount leaves reserved, and all mounting of static entries happens under the lock held here.
          if (unreferenced || !entry.isMounted()) {
            location.release(entry);
          }
        }
        if (!unreferenced) {
          deleteInfoFilesOfDroppedSegments(id);
        }
      }
      finally {
        unlock(id, lock);
      }
    }
  }

  /**
   * Places a hold on the cache entry {@code id} at whichever location has it, or returns {@code null} if none does.
   */
  @Nullable
  private StorageLocation.ReservationHold<SegmentCacheEntry> holdExistingEntry(CacheEntryIdentifier id)
  {
    for (StorageLocation location : locations) {
      final StorageLocation.ReservationHold<SegmentCacheEntry> hold = location.addWeakReservationHoldIfExists(id);
      if (hold != null) {
        return hold;
      }
    }
    return null;
  }

  /**
   * Releases the partial-load rule applied to {@code dataSegment} in response to an unwrapped load request: the
   * coordinator has stopped asking for parts of the segment, so the metadata entry and the rule's bundles are unpinned.
   * That is what a full load means under virtual storage — nothing is pinned, each part is fetched on demand — and
   * reclaim of the partial state on disk is left to eviction, as it is for {@link #drop}.
   * <p>
   * The info file is rewritten before the rule is cleared, and a failed rewrite fails the load. Nothing is left half
   * converted, because a failed rewrite converts nothing at all: {@link #writeInfoFile} is atomic, so the info file
   * still has the partial wrapper, and {@link PartialSegmentMetadataCacheEntry#clearRule} has not run, so the
   * rule and every hold it owns are still in place.
   * <p>
   * Callers must hold the {@link #lock(CacheEntryIdentifier)} of this segment's cache entry, which is the external
   * lock that {@link PartialSegmentMetadataCacheEntry#clearRule} requires to be serialized against
   * {@link PartialSegmentMetadataCacheEntry#applyRule}.
   */
  private void releaseRuleForFullLoad(DataSegment dataSegment, PartialSegmentMetadataCacheEntry partial)
      throws SegmentLoadingException
  {
    // Snapshot both before clearRule zeroes out the rule state so the log can describe what was released.
    final String priorFingerprint = partial.getRuleFingerprint(dataSegment.getId());
    final long priorRealizedBytes = partial.getRealizedBytes(dataSegment.getId());
    try {
      rewriteInfoFile(dataSegment);
    }
    catch (IOException e) {
      throw new SegmentLoadingException(
          e,
          "Failed to rewrite info file for segment[%s] while releasing partial-load rule[fingerprint=%s]",
          dataSegment.getId(),
          priorFingerprint
      );
    }
    partial.clearRule(dataSegment.getId());
    log.info(
        "Released partial-load rule[fingerprint=%s, realizedBytes=%d] for segment[%s]; it is a regular full load now.",
        priorFingerprint,
        priorRealizedBytes,
        dataSegment.getId()
    );
  }

  /**
   * Whether any location holds a cache entry for {@code id} that is <em>not</em> a
   * {@link PartialSegmentMetadataCacheEntry}. Such an entry never carries a partial-load rule, and it is what
   * {@link #evictNonPartialWeakEntry} has to clear out of the way before a partial entry can be reserved at the
   * same id. Callers that are not going to reserve one use this to skip the partial-entry lookup, whose defensive
   * type-check would otherwise throw on it.
   */
  private boolean hasNonPartialEntry(CacheEntryIdentifier id)
  {
    for (StorageLocation location : locations) {
      final CacheEntry entry = location.getCacheEntry(id);
      if (entry != null && !(entry instanceof PartialSegmentMetadataCacheEntry)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether any location already has a cache entry for {@code id}
   */
  private boolean isRegisteredAtAnyLocation(CacheEntryIdentifier id)
  {
    for (StorageLocation location : locations) {
      if (location.getCacheEntry(id) != null) {
        return true;
      }
    }
    return false;
  }

  /**
   * Reserve a metadata entry for a partial-load layout that survived on disk, so {@link #bootstrap} has something to
   * mount, and hand back the hold it was reserved under. Returns {@code null} when this segment has no on-disk partial
   * layout, or already has an entry, in which case bootstrap proceeds as it does for complete segments.
   * <p>
   * Restoring reads the local layout rather than deep storage: the mount parses the on-disk header and picks up
   * whichever bundles still have all their container files (see
   * {@link PartialSegmentMetadataCacheEntry#mount}). The exception is a header that turns out to be damaged, which is
   * deleted and re-fetched, leaving the entry mounted with nothing marked as downloaded.
   *
   * @throws SegmentLoadingException if the layout exists but cannot be restored, so the segment is marked failed and
   *                                 the coordinator re-issues a load for it rather than it being announced with
   *                                 nothing behind it
   */
  @Nullable
  private StorageLocation.ReservationHold<SegmentCacheEntry> reservePartialForBootstrap(
      DataSegment dataSegment,
      CacheEntryIdentifier id
  ) throws SegmentLoadingException
  {
    if (isRegisteredAtAnyLocation(id)) {
      return null;
    }
    for (StorageLocation location : locations) {
      final File partialDir = new File(location.getPath(), id.toString());
      if (!PartialSegmentFileMapperV10.isPartialSegmentLayout(partialDir, IndexIO.V10_FILE_NAME)) {
        continue;
      }
      SegmentRangeReader rangeReader;
      try {
        rangeReader = tryOpenRangeReader(dataSegment);
      }
      catch (Exception e) {
        log.warn(e, "Failed to open a range reader for partial segment[%s] during bootstrap", dataSegment.getId());
        rangeReader = null;
      }
      if (rangeReader == null) {
        // Anomalous: a layout on disk means range reads worked when it was written, so this should not happen (the
        // loadSpec is now non-range-capable, or no longer converts to a known type). Reclaim the layout so the next
        // load fetches it fresh rather than reserving an entry that could never fetch anything. The info file goes
        // with it: it asserts that this segment has local cache state, which stops being true here, and nothing else
        // will remove it (no entry was reserved, so there is no unmount hook to fire).
        log.warn(
            "On-disk partial-load layout for segment[%s] in [%s] has no usable range reader (this should not "
            + "happen); deleting it so the segment can be re-loaded.",
            dataSegment.getId(),
            partialDir
        );
        atomicMoveAndDeleteCacheEntryDirectory(partialDir);
        deleteSegmentInfoFile(dataSegment);
        throw new SegmentLoadingException(
            "No usable range reader for partial segment[%s]; its local layout has been reclaimed",
            dataSegment.getId()
        );
      }
      final ReservedPartial reserved = tryReservePartialAt(dataSegment, rangeReader, location, false);
      if (reserved == null) {
        throw new SegmentLoadingException(
            "Failed to reserve partial metadata for segment[%s] on location[%s] during bootstrap",
            dataSegment.getId(),
            location.getPath()
        );
      }
      return reserved.hold;
    }
    return null;
  }

  /**
   * Reserve a {@link CompleteSegmentCacheEntry} for an eagerly-downloaded segment whose files are on disk, so
   * {@link #bootstrap} has something to mount, and hand back the hold it was reserved under. Returns {@code null} when
   * this segment has no complete layout on disk, or already has an entry. Virtual storage only: the legacy path
   * reserves these statically in {@link #getCachedSegments} and never evicts them.
   * <p>
   * Reserving under a hold is what makes the mount safe: reclaim skips held entries only, so an unheld entry can be
   * selected as a victim while a parallel bootstrap thread is still mounting it. Releasing the hold once mounted
   * leaves the entry as evictable as any other weak entry.
   *
   * @throws SegmentLoadingException if the location cannot accept the reservation, which used to be an alert followed
   *                                 by mounting the segment unreserved, leaving the location under-counting the disk
   *                                 it was actually using
   */
  @Nullable
  private StorageLocation.ReservationHold<SegmentCacheEntry> reserveCompleteForBootstrap(
      DataSegment dataSegment,
      CacheEntryIdentifier id
  ) throws SegmentLoadingException
  {
    if (isRegisteredAtAnyLocation(id)) {
      return null;
    }
    for (StorageLocation location : locations) {
      final CacheEntry cacheEntry = new CompleteSegmentCacheEntry(dataSegment, id);
      if (!((CompleteSegmentCacheEntry) cacheEntry).checkExists(location.getPath())) {
        continue;
      }
      final StorageLocation.ReservationHold<SegmentCacheEntry> hold = location.addWeakReservationHold(
          id,
          () -> new CompleteSegmentCacheEntry(dataSegment, id)
      );
      if (hold == null) {
        throw new SegmentLoadingException(
            "Location[%s] with available bytes[%,d] cannot reserve segment[%s] of size[%,d] during bootstrap; check "
            + "druid.segmentCache.locations maxSize",
            location.getPath(),
            location.availableSizeBytes(),
            dataSegment.getId(),
            dataSegment.getSize()
        );
      }
      return hold;
    }
    return null;
  }

  /**
   * Reapply the persisted partial-load rule to a bootstrap-restored metadata entry. Reads the wrapper from the
   * segment's info-file {@code loadSpec}, resolves the selected bundle names against the just-parsed on-disk
   * metadata header, calls {@link PartialSegmentMetadataCacheEntry#applyRule}, then drives eager downloads for any
   * selected bundle that wasn't restored from disk (via {@link #realizeRuleOrRestorePrior}). On failure the
   * exception marks the segment as failed → doesn't announce it → the coordinator's next sync re-issues load.
   * <p>
   * A bootstrap-restored entry starts with no rule applied, so the union pinned here is just the new selection and
   * the rollback degenerates to clearing the rule, which is the right starting state for a first application that
   * failed. The prior state is read back rather than assumed so this stays correct if bootstrap ever restores a rule
   * along with the entry.
   */
  private void reapplyRuleFromInfoFile(DataSegment dataSegment, PartialSegmentMetadataCacheEntry partial)
      throws SegmentLoadingException
  {
    // evict any non-partial cache entry at this segment's identifier before touching the partial state.
    // Bootstrap ordering today produces a partial entry for the passed-in `partial`, so this is expected
    // to be a no-op except during a config switch.
    evictNonPartialWeakEntry(dataSegment);

    final PartialLoadSpec wrapper = materializePartialLoadSpec(dataSegment);
    final PartialSegmentFileMapperV10 mapper = partial.getFileMapper();
    if (mapper == null) {
      throw DruidException.defensive(
          "Bootstrap-restored partial metadata for segment[%s] has no file mapper", dataSegment.getId()
      );
    }
    // resolved to physical bundles, as in loadPartial
    final Set<String> selected = PartialSegmentBundleCacheEntry.resolveBundleNames(
        mapper,
        wrapper.getSelectedBundleNames(dataSegment, mapper.getSegmentFileMetadata())
    );
    final String priorFingerprint = partial.getRuleFingerprint(dataSegment.getId());
    final Set<String> priorSelection = partial.getRuleSelectedBundleNames(dataSegment.getId());
    final Set<String> attemptSelection = new HashSet<>(priorSelection);
    attemptSelection.addAll(selected);
    partial.applyRule(dataSegment.getId(), wrapper.getFingerprint(), attemptSelection);
    realizeRuleOrRestorePrior(
        dataSegment,
        partial,
        wrapper.getFingerprint(),
        selected,
        priorFingerprint,
        priorSelection
    );
  }

  @Override
  public void shutdownBootstrap()
  {
    if (loadOnBootstrapExec == null) {
      return;
    }
    loadOnBootstrapExec.shutdown();
  }

  @Override
  public void shutdown()
  {
    if (loadOnDownloadExec != null) {
      loadOnDownloadExec.shutdown();
    }
  }

  @VisibleForTesting
  public ConcurrentHashMap<CacheEntryIdentifier, ReferenceCountingLock> getSegmentLocks()
  {
    return segmentLocks;
  }

  @Override
  public List<StorageLocation> getLocations()
  {
    return locations;
  }

  @Override
  public StorageLoadingThreadPool getLoadingThreadPool()
  {
    return virtualStorageLoadingThreadPool;
  }

  @VisibleForTesting
  public SegmentLoaderConfig getConfig()
  {
    return config;
  }

  /**
   * Checks whether a segment is already cached. This method does not confirm if the segment is actually mounted in
   * the location, or even that the segment files in some location are valid, just that some files exist in the
   * specified location
   */
  @VisibleForTesting
  boolean isSegmentCached(final DataSegment segment)
  {
    final CompleteSegmentCacheEntry cacheEntry = new CompleteSegmentCacheEntry(segment, identifierFor(segment));
    for (StorageLocation location : locations) {
      if (cacheEntry.checkExists(location.getPath())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Testing use only please, any callers that want to do stuff with segments should use
   * {@link #acquireCachedSegment(SegmentId, AcquireMode)} or {@link #acquireSegment(DataSegment, AcquireMode)} instead.
   * Does not hold locks and so is not really safe to use while the cache manager is active
   */
  @VisibleForTesting
  @Nullable
  public ReferenceCountedSegmentProvider getSegmentReferenceProvider(DataSegment segment)
  {
    final CacheEntryIdentifier id = identifierFor(segment);
    for (StorageLocation location : locations) {
      final CompleteSegmentCacheEntry entry = checkComplete(location.getCacheEntry(id), id);
      if (entry != null) {
        return entry.referenceProvider;
      }
    }
    return null;
  }

  /**
   * Returns the segment info directory: {@link SegmentLoaderConfig#getEffectiveInfoDir()} if the config determines
   * one, otherwise {@code info_dir} under the first injected {@link StorageLocation}. The fallback covers processes
   * whose storage locations are not in the config, such as peons, which use task-local broadcast storage.
   *
   * @throws DruidException if neither the config nor the injected storage locations determine the info directory.
   */
  private File getEffectiveInfoDir()
  {
    final File configInfoDir = config.getEffectiveInfoDir();
    if (configInfoDir != null) {
      return configInfoDir;
    } else if (!locations.isEmpty()) {
      return new File(locations.get(0).getPath(), "info_dir");
    } else {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.NOT_FOUND)
                          .build("Could not determine infoDir. Make sure 'druid.segmentCache.infoDir' "
                                 + "or 'druid.segmentCache.locations' is set correctly.");
    }
  }

  /**
   * Shared scaffolding for on-demand acquires: runs {@code taskBody} on {@link #virtualStorageLoadingThreadPool},
   * delivering its result to the returned {@link AcquireSegmentAction}. Closing the action before delivery cancels a
   * still-queued task (it never runs); a task already running is deliberately NOT interrupted (see the
   * {@code cancel(false)} rationale in the canceler below) and runs to completion, loses the delivery race, and
   * closes its own orphaned result.
   * <p>
   * Takes ownership of {@code preplacedHold} in all cases:
   * <ul>
   *   <li>task delivers: the hold is folded into the delivered segment's close (or closed by the fold on a miss)</li>
   *   <li>task delivers but the action was closed first: the orphaned result is closed here, releasing the folded
   *   holds along with the segment reference</li>
   *   <li>task throws: the task closes all accumulated holds and the failure is delivered (or silently absorbed if
   *   the action was closed first)</li>
   *   <li>action closed before the task ever runs (canceled while queued): the canceler claims and closes the
   *   hold</li>
   *   <li>action closed while the task runs: the body may observe abandonment at a safe checkpoint (see
   *   {@link AcquireTaskBody#load}) and abort by throwing, which unwinds as the "task throws" case above</li>
   *   <li>submitting the task fails synchronously: the hold is closed here and the failure propagates to the
   *   {@link #acquireSegment} caller</li>
   * </ul>
   * Task failures are classified here, where the segment is known: a {@link DruidException} thrown by the task is
   * delivered as-is, anything else is delivered as an operator-facing runtime failure naming the segment. Consumers
   * of {@link AcquireSegmentAction#release()} therefore always see a properly categorized {@link DruidException}
   * rather than {@code AsyncResource.get()}'s generic wrapper around a checked exception.
   */
  private AcquireSegmentAction submitAcquireTask(
      final SegmentId segmentId,
      final Closeable preplacedHold,
      final AcquireTaskBody taskBody
  )
  {
    final AcquireSegmentAction action = new AcquireSegmentAction();
    final AtomicBoolean holdClaimed = new AtomicBoolean(false);
    final AtomicBoolean abandoned = new AtomicBoolean(false);
    final long submitNanos = System.nanoTime();
    final ListenableFuture<?> taskFuture;
    try {
      taskFuture = virtualStorageLoadingThreadPool.getExecutorService().submit(() -> {
        if (!holdClaimed.compareAndSet(false, true)) {
          // the canceler won the claim and closed the pre-placed hold, nothing to do
          return null;
        }
        final Closer taskHolds = Closer.create();
        taskHolds.register(preplacedHold);
        try {
          // waitNanos is only the executor scheduling delay until the task body starts; it no longer reflects
          // load-slot contention when using virtual threads. Load permits are acquired inside the deep-storage
          // reads now, so that wait is folded into loadTime instead, and the query-time bundle/column fetches
          // (separate permit-bounded tasks) are not reflected here at all. A meaningful load-wait metric would
          // have to time the permit acquire at the read sites and aggregate it across those fetches.
          final AcquireSegmentResult result =
              taskBody.load(taskHolds, System.nanoTime() - submitNanos, () -> !abandoned.get());
          if (!action.set(result)) {
            // the action was closed while the task was completing; close the orphaned result
            result.close();
          }
        }
        catch (Throwable t) {
          CloseableUtils.closeAndSuppressExceptions(taskHolds, t::addSuppressed);
          final DruidException failure =
              t instanceof DruidException druidException
              ? druidException
              : DruidException.forPersona(DruidException.Persona.OPERATOR)
                              .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                              .build(t, "Failed to load segment[%s] on demand", segmentId);
          // silently absorbed if the action was closed first
          action.setException(failure);
        }
        return null;
      });
    }
    catch (Throwable t) {
      throw CloseableUtils.closeAndWrapInCatch(t, preplacedHold);
    }
    action.setCanceler(() -> {
      // cancel(false), NOT cancel(true): a still-queued task is prevented from running (the canceler then wins the
      // claim CAS below and releases the pre-placed hold); a task already running is left to finish rather than
      // interrupted, because interrupting a running mount would also fail any concurrent query awaiting the same
      // mount (mounts are deduped). Instead, the abandoned flag lets a running body stop at its own safe
      // checkpoints (between container fetches, never inside shared work). A running task that finishes after close
      // loses the set() race and closes its own orphaned result, releasing the holds then.
      abandoned.set(true);
      taskFuture.cancel(false);
      if (holdClaimed.compareAndSet(false, true)) {
        CloseableUtils.closeAndSuppressExceptions(
            preplacedHold,
            e -> log.warn(e, "Failed to release reservation hold while canceling a segment acquire")
        );
      }
    });
    return action;
  }

  /**
   * {@link AcquireTaskBody} for a {@link CompleteSegmentCacheEntry}: mount (idempotent, done under the entry lock)
   * then acquire a reference as {@code requestedId} with the task holds folded into the segment's close.
   */
  private AcquireSegmentResult loadCompleteEntry(
      final SegmentId requestedId,
      final CompleteSegmentCacheEntry entry,
      final StorageLocation location,
      final Closer taskHolds,
      final long waitNanos
  ) throws SegmentLoadingException
  {
    final long loadStartNanos = System.nanoTime();
    entry.mount(location);
    final long loadSizeBytes = entry.dataSegment.getSize();
    // Fold as the final act: the reservation hold rides the segment's close (or is closed by the fold on a miss)
    final Optional<Segment> segment = entry.acquireReference(requestedId, taskHolds);
    return new AcquireSegmentResult(segment, loadSizeBytes, waitNanos, System.nanoTime() - loadStartNanos);
  }

  private ReferenceCountingLock lock(final CacheEntryIdentifier identifier)
  {
    return segmentLocks.compute(
        identifier,
        (id, lock) -> {
          final ReferenceCountingLock nonNullLock;
          if (lock == null) {
            nonNullLock = new ReferenceCountingLock();
          } else {
            nonNullLock = lock;
          }
          nonNullLock.increment();
          return nonNullLock;
        }
    );
  }

  private void unlock(final CacheEntryIdentifier identifier, final ReferenceCountingLock lock)
  {
    segmentLocks.compute(
        identifier,
        (id, existingLock) -> {
          if (existingLock == null) {
            throw new ISE("Lock has already been removed");
          } else if (existingLock != lock) {
            throw new ISE("Different lock instance");
          } else {
            if (existingLock.numReferences == 1) {
              return null;
            } else {
              existingLock.decrement();
              return existingLock;
            }
          }
        }
    );
  }

  private CompleteSegmentCacheEntry assignLocationAndMount(
      final CompleteSegmentCacheEntry cacheEntry,
      final SegmentLazyLoadFailCallback segmentLoadFailCallback
  ) throws SegmentLoadingException
  {
    try {
      for (StorageLocation location : locations) {
        if (cacheEntry.checkExists(location.getPath())) {
          if (location.isReserved(cacheEntry.id) || location.reserve(cacheEntry)) {
            final CompleteSegmentCacheEntry entry = checkComplete(location.getCacheEntry(cacheEntry.id), cacheEntry.id);
            if (entry != null) {
              entry.addLazyLoadCallback(cacheEntry.dataSegment.getId(), segmentLoadFailCallback);
              entry.setOnUnmount(cacheEntry.dataSegment.getId(), null);
              entry.mount(location);
              return entry;
            }
          } else {
            // entry is not reserved, clean it up
            atomicMoveAndDeleteCacheEntryDirectory(cacheEntry.toPotentialLocation(location.getPath()));
          }
        }
      }
    }
    catch (SegmentLoadingException e) {
      log.warn(e, "Failed to load segment[%s] in existing location, trying new location", cacheEntry.id);
    }
    final Iterator<StorageLocation> locationsIterator = strategy.getLocations();
    while (locationsIterator.hasNext()) {
      final StorageLocation location = locationsIterator.next();
      if (location.reserve(cacheEntry)) {
        try {
          final CompleteSegmentCacheEntry entry = checkComplete(location.getCacheEntry(cacheEntry.id), cacheEntry.id);
          if (entry != null) {
            entry.addLazyLoadCallback(cacheEntry.dataSegment.getId(), segmentLoadFailCallback);
            entry.setOnUnmount(cacheEntry.dataSegment.getId(), null);
            entry.mount(location);
            return entry;
          }
        }
        catch (SegmentLoadingException e) {
          log.warn(e, "Failed to load segment[%s] in location[%s], trying next location", cacheEntry.id, location.getPath());
        }
      }
    }
    throw new SegmentLoadingException("Failed to load segment[%s] in all locations.", cacheEntry.id);
  }

  /**
   * Narrow a {@link CacheEntry} to {@link CompleteSegmentCacheEntry} with a defensive check. Returns null when the
   * entry is missing. Throws when a non-complete entry (e.g. {@link PartialSegmentMetadataCacheEntry}) is registered
   * under the same identifier. Callers of {@link #assignLocationAndMount} only operate on the non-virtual-storage
   * eager path, so encountering a partial entry here is a programming error.
   */
  @Nullable
  private static CompleteSegmentCacheEntry checkComplete(@Nullable CacheEntry entry, CacheEntryIdentifier id)
  {
    if (entry == null) {
      return null;
    }
    if (entry instanceof CompleteSegmentCacheEntry complete) {
      return complete;
    }
    throw DruidException.defensive(
        "Expected a complete cache entry for [%s], got [%s].",
        id,
        entry.getClass().getSimpleName()
    );
  }

  /**
   * Performs an atomic move to a sibling {@link #DROP_PATH} directory, and then deletes the directory and logs about
   * it. This method should only be called under the lock of a {@link #segmentLocks}.
   */
  private static void atomicMoveAndDeleteCacheEntryDirectory(final File path)
  {
    final File parent = path.getParentFile();
    final File tempLocation = new File(parent, DROP_PATH);
    try {
      if (!tempLocation.exists()) {
        FileUtils.mkdirp(tempLocation);
      }
      final File tempPath = new File(tempLocation, path.getName());
      log.debug("moving[%s] to temp location[%s]", path, tempLocation);
      Files.move(path.toPath(), tempPath.toPath(), StandardCopyOption.ATOMIC_MOVE);
      log.info("Deleting directory[%s]", path);
      FileUtils.deleteDirectory(tempPath);
    }
    catch (Exception e) {
      log.error(e, "Unable to remove directory[%s]", path);
    }
  }

  /**
   * Calls {@link FileUtils#deleteDirectory(File)} and then checks parent path if it is empty, and recursively
   * continues until a non-empty directory or the base path is reached. This method is not thread-safe, and should only
   * be used by a single caller.
   */
  private static void cleanupLegacyCacheLocation(final File baseFile, final File cacheFile)
  {
    try {
      log.info("Deleting migrated segment directory[%s]", cacheFile);
      FileUtils.deleteDirectoryAndEmptyAncestors(cacheFile, baseFile);
    }
    catch (Exception e) {
      log.warn(e, "Unable to remove directory[%s]", cacheFile);
    }
  }

  /**
   * check if segment data is possibly corrupted.
   * @param dir segments cache dir
   * @return true means segment files may be damaged.
   */
  private static boolean isPossiblyCorrupted(final File dir)
  {
    return hasStartMarker(dir);
  }

  /**
   * If {@link #DOWNLOAD_START_MARKER_FILE_NAME} exists in the path, the segment files might be damaged because this
   * file is typically deleted after the segment is pulled from deep storage.
   */
  private static boolean hasStartMarker(final File localStorageDir)
  {
    final File downloadStartMarker = new File(localStorageDir.getPath(), DOWNLOAD_START_MARKER_FILE_NAME);
    return downloadStartMarker.exists();
  }

  /**
   * Body of an on-demand acquire task submitted via {@link #submitAcquireTask}. Runs on the loading pool.
   */
  @FunctionalInterface
  private interface AcquireTaskBody
  {
    /**
     * Perform the load and deliver the result. {@code taskHolds} is pre-seeded with the reservation hold placed at
     * {@link #acquireSegment} time; the body may register additional holds (e.g. per-bundle holds) as it acquires
     * them. The body MUST make the hold-fold ({@code entry.acquireReference(taskHolds)} or a variant) its final
     * act: after the fold, ownership of every registered hold lives inside the returned result's segment (or was
     * closed by the fold on a miss), and nothing that can throw may run between the fold and returning. On any
     * throw before the fold, {@link #submitAcquireTask} closes {@code taskHolds}.
     * <p>
     * {@code continueLoading} reports whether anyone still wants this acquire (false once the action has been
     * closed). Long-running bodies should consult it at safe abandonment points and abort by throwing rather than
     * finishing work nobody wants: the throw unwinds the holds as above and the failure is silently absorbed by the
     * closed action. A safe abandonment point is one where no shared work is in progress; between deep-storage
     * container fetches is safe (concurrent downloaders of the same files self-serve), inside a deduped mount is
     * not (concurrent acquires await the driver's outcome).
     */
    AcquireSegmentResult load(Closer taskHolds, long waitNanos, BooleanSupplier continueLoading) throws Exception;
  }

  private static final class ReferenceCountingLock
  {
    private int numReferences;

    private void increment()
    {
      ++numReferences;
    }

    private void decrement()
    {
      --numReferences;
    }
  }

  private final class CompleteSegmentCacheEntry implements SegmentCacheEntry
  {
    private final CacheEntryIdentifier id;
    // the segment this entry was created for: what gets downloaded and mounted, and what names the entry in logs
    private final DataSegment dataSegment;
    private final String relativePathString;
    // Who to tell when a lazily loaded part of the mounted segment turns out to be unreadable: one callback per
    // segment id, all of which are served by the same mounted segment. Only ever has anything in it when the startup
    // load strategy loads the segment of this entry lazily. Immutable, and replaced while holding entryLock.
    private volatile Map<SegmentId, SegmentLazyLoadFailCallback> lazyLoadCallbacks = Map.of();
    // One of the callbacks that the mounted segment was loaded lazily with, null if it was not loaded lazily. Kept
    // for as long as that segment is mounted, which can be longer than the callback stays in lazyLoadCallbacks, to
    // make callbacks out of for segments that start being served by this entry later.
    @Nullable
    private volatile SegmentLazyLoadFailCallback lazyLoadCallbackToPassOn = null;
    private StorageLocation location;
    private File storageDir;
    // volatile so isMounted() can read it without blocking behind a concurrent mount()/unmount() holding entryLock.
    private volatile ReferenceCountedSegmentProvider referenceProvider;
    // switched from synchronized to use a ReentrantLock to avoid pinning virtual threads to platform threads until
    // https://openjdk.org/jeps/491, we could consider switching back after java 24+ is the minimum version
    private final ReentrantLock entryLock = new ReentrantLock();
    // hooks to run once the entry is unmounted and its files are gone, one per segment id
    @GuardedBy("entryLock")
    private final Map<SegmentId, Runnable> onUnmountHooks = new HashMap<>();

    /**
     * @param dataSegment the segment this entry is being created for
     * @param id          the identifier this entry is registered under in its {@link StorageLocation}, which also
     *                    names its directory there, see {@link #identifierFor(DataSegment)}
     */
    private CompleteSegmentCacheEntry(final DataSegment dataSegment, final CacheEntryIdentifier id)
    {
      this.dataSegment = dataSegment;
      this.id = id;
      this.relativePathString = id.toString();
    }

    @Override
    public CacheEntryIdentifier getId()
    {
      return id;
    }

    @Override
    public long getSize()
    {
      return dataSegment.getSize();
    }

    @Override
    public boolean isMounted()
    {
      return referenceProvider != null;
    }

    @Override
    public void mount(StorageLocation mountLocation) throws SegmentLoadingException
    {
      // check to see if we should still be mounting by making sure we are still reserved in the location
      // this is not done under a lock of the location, and that is ok.. we will check again at the end to prevent any
      // orphaned files
      if (!mountLocation.isReserved(this.id) && !mountLocation.isWeakReserved(this.id)) {
        log.debug(
            "aborting mount in location[%s] since entry[%s] is no longer reserved",
            mountLocation.getPath(),
            this.id
        );
        return;
      }

      // Hold this entry against reclaim for the duration of the mount, including the post-mount reservation check
      // below. reclaim passes over held entries only, and evicting one mid-mount unmounts a storage directory this
      // mount is filling, or when the directory was already resident, one it is about to serve.
      final StorageLocation.ReservationHold<SegmentCacheEntry> selfHold =
          mountLocation.addInternalWeakReservationHoldIfExists(this.id);
      try {
        entryLock.lock();
        try {
          if (location != null) {
            log.debug(
                "already mounted [%s] in location[%s], but asked to load in [%s], unmounting old location",
                id,
                location.getPath(),
                mountLocation.getPath()
            );
            if (!location.equals(mountLocation)) {
              throw DruidException.defensive(
                  "already mounted[%s] in location[%s] which is different from requested[%s]",
                  id,
                  location.getPath(),
                  mountLocation.getPath()
              );
            } else if (referenceProvider != null) {
              log.debug("already mounted [%s] in location[%s]", id, mountLocation.getPath());
              return;
            }
          }
          location = mountLocation;
          storageDir = new File(location.getPath(), relativePathString);
          boolean needsLoad = true;
          if (storageDir.exists()) {
            if (isPossiblyCorrupted(storageDir)) {
              log.warn(
                  "[%s] may be damaged. Delete all the segment files and pull from DeepStorage again.",
                  storageDir.getAbsolutePath()
              );
              atomicMoveAndDeleteCacheEntryDirectory(storageDir);
            } else {
              needsLoad = false;
            }
          }
          if (needsLoad) {
            // Hold a load permit only around the actual deep-storage read, not the surrounding entryLock or the
            // factorize/deserialize below. Acquired after entryLock, so a permit is never held while blocking on it.
            try (StorageLoadingThreadPool.LoadPermit ignored = virtualStorageLoadingThreadPool.acquireLoadPermit()) {
              loadInLocationWithStartMarker(dataSegment, storageDir);
            }
          }
          final SegmentizerFactory factory = getSegmentFactory(storageDir);

          // The mounted segment is handed one callback that passes a failure on to whichever callbacks are set at
          // the time, so that a segment id which starts sharing this entry after it was mounted hears about it too.
          // Only bootstrap() adds a callback before the segment is mounted, so the startup load strategy applies only
          // to segments loaded on startup.
          final boolean lazy = !lazyLoadCallbacks.isEmpty() && startupCacheLoadStrategy.shouldLoadLazily(dataSegment);
          if (lazy) {
            log.debug("Loading segment[%s] lazily on bootstrap.", dataSegment.getId());
          }
          final Segment segment = factory.factorize(
              dataSegment,
              storageDir,
              lazy,
              lazy ? this::onLazyLoadFailed : SegmentLazyLoadFailCallback.NOOP
          );
          lazyLoadCallbackToPassOn = lazy ? lazyLoadCallbacks.values().iterator().next() : null;
          referenceProvider = ReferenceCountedSegmentProvider.of(segment);
        }
        finally {
          entryLock.unlock();
        }

        // since we do not hold a lock on the location while mounting, make sure that we actually are reserved and
        // should have mounted, otherwise unmount so we don't leave any orphaned files. These checks acquire the
        // location lock, so they must run with entryLock released to avoid deadlocking.
        final boolean isWeak = mountLocation.isWeakReserved(this.id);
        final boolean isStatic = !isWeak && mountLocation.isReserved(this.id);
        if (!isWeak && !isStatic) {
          log.debug(
              "aborting mount in location[%s] since entry[%s] is no longer reserved",
              mountLocation.getPath(),
              this.id
          );
          unmount();
        } else if (isWeak) {
          mountLocation.trackWeakLoad(dataSegment.getSize());
        } else {
          mountLocation.trackStaticLoad(dataSegment.getSize());
        }

        if (config.isVirtualStorageEphemeral()) {
          setOnUnmount(dataSegment.getId(), () -> deleteSegmentInfoFile(dataSegment));
        }
      }
      catch (SegmentLoadingException e) {
        try {
          log.makeAlert(
              e,
              "Failed to load segment in current location [%s], try next location if any",
              mountLocation.getPath().getAbsolutePath()
          ).addData("location", mountLocation.getPath().getAbsolutePath()).emit();

          throw new SegmentLoadingException(
              "Failed to load segment[%s] in reserved location[%s]",
              dataSegment.getId(),
              mountLocation.getPath().getAbsolutePath()
          );
        }
        finally {
          unmount();
        }
      }
      catch (Throwable t) {
        unmount();
        throw t;
      }
      finally {
        CloseableUtils.closeAndSuppressExceptions(selfHold, e -> log.warn(e, "Failed to release mount hold[%s]", id));
      }
    }

    @Override
    public void unmount()
    {
      final Lock locationLock;
      entryLock.lock();
      try {
        if (location == null) {
          return;
        }
        locationLock = location.getLock().readLock();
      }
      finally {
        entryLock.unlock();
      }
      locationLock.lock();
      try {
        entryLock.lock();
        try {
          if (referenceProvider != null) {
            ReferenceCountedSegmentProvider provider = referenceProvider;
            referenceProvider = null;
            provider.close();
          }
          // these were for the segment that was just closed
          lazyLoadCallbacks = Map.of();
          lazyLoadCallbackToPassOn = null;
          if (!config.isDeleteOnRemove()) {
            return;
          }
          if (storageDir != null) {
            if (storageDir.exists()) {
              atomicMoveAndDeleteCacheEntryDirectory(storageDir);
            }
            storageDir = null;
            location = null;
          }

          runOnUnmountHooksEarly(segmentId -> true);
        }
        finally {
          entryLock.unlock();
        }
      }
      finally {
        locationLock.unlock();
      }
    }

    @Override
    public SegmentId getSegmentId()
    {
      return dataSegment.getId();
    }

    @Override
    public Optional<Segment> acquireReference(SegmentId requestedId)
    {
      entryLock.lock();
      try {
        if (referenceProvider == null) {
          return Optional.empty();
        }
        // the mounted segment reports the id of the segment this entry was created for
        return referenceProvider.acquireReferenceAs(requestedId);
      }
      finally {
        entryLock.unlock();
      }
    }

    @Override
    public void setOnUnmount(SegmentId segmentId, @Nullable Runnable hook)
    {
      entryLock.lock();
      try {
        if (hook == null) {
          onUnmountHooks.remove(segmentId);
        } else {
          onUnmountHooks.put(segmentId, hook);
        }
      }
      finally {
        entryLock.unlock();
      }
    }

    @Override
    public void runOnUnmountHooksEarly(Predicate<SegmentId> segmentIds)
    {
      entryLock.lock();
      try {
        // each hook runs once: take them all out before running any, and don't let one that fails stop the rest
        final Map<SegmentId, Runnable> hooks = new HashMap<>();
        onUnmountHooks.forEach((segmentId, hook) -> {
          if (segmentIds.test(segmentId)) {
            hooks.put(segmentId, hook);
          }
        });
        onUnmountHooks.keySet().removeAll(hooks.keySet());
        hooks.forEach((segmentId, hook) -> {
          try {
            hook.run();
          }
          catch (Throwable t) {
            log.warn(t, "onUnmount hook of segment[%s] failed for cache entry[%s]", segmentId, id);
          }
        });
      }
      finally {
        entryLock.unlock();
      }
    }

    /**
     * Adds a callback to run on behalf of {@code segmentId} if the mounted segment fails to load lazily. It stays
     * until the segment is dropped or the entry is unmounted.
     * <p>
     * Does nothing for {@link SegmentLazyLoadFailCallback#NOOP}, which is what a load that is not part of bootstrap
     * passes. In particular it does not take away a callback that is already there: a segment that was bootstrapped
     * can be handed to {@link #load} again, and still has to hear about a failure of the segment that is mounted.
     * Does nothing either when the startup load strategy does not load the segment of this entry lazily, since
     * nothing would ever run the callback.
     *
     * @see #passLazyLoadCallbackOnTo(DataSegment)
     */
    @SuppressWarnings("ObjectEquality")
    private void addLazyLoadCallback(SegmentId segmentId, SegmentLazyLoadFailCallback callback)
    {
      if (callback == SegmentLazyLoadFailCallback.NOOP || !startupCacheLoadStrategy.shouldLoadLazily(dataSegment)) {
        return;
      }
      entryLock.lock();
      try {
        final Map<SegmentId, SegmentLazyLoadFailCallback> added = new HashMap<>(lazyLoadCallbacks);
        added.put(segmentId, callback);
        lazyLoadCallbacks = Map.copyOf(added);
      }
      finally {
        entryLock.unlock();
      }
    }

    /**
     * Gives {@code segment} a callback of its own if the mounted segment was loaded lazily and it does not have one,
     * made out of a callback that the mounted segment was loaded with, see
     * {@link SegmentLazyLoadFailCallback#forSegment(DataSegment)}. This is for a segment that starts being served by
     * this entry without having been bootstrapped: nothing is loaded lazily on its account, and it fails all the same
     * when the segment that is mounted does.
     */
    private void passLazyLoadCallbackOnTo(DataSegment segment)
    {
      entryLock.lock();
      try {
        final SegmentLazyLoadFailCallback callback = lazyLoadCallbackToPassOn;
        if (callback != null && !lazyLoadCallbacks.containsKey(segment.getId())) {
          addLazyLoadCallback(segment.getId(), callback.forSegment(segment));
        }
      }
      finally {
        entryLock.unlock();
      }
    }

    private void removeLazyLoadCallback(SegmentId segmentId)
    {
      if (!lazyLoadCallbacks.containsKey(segmentId)) {
        return;
      }
      entryLock.lock();
      try {
        final Map<SegmentId, SegmentLazyLoadFailCallback> removed = new HashMap<>(lazyLoadCallbacks);
        removed.remove(segmentId);
        lazyLoadCallbacks = Map.copyOf(removed);
      }
      finally {
        entryLock.unlock();
      }
    }

    /**
     * What the mounted segment calls when it fails to load lazily: runs every callback that is set, and only then
     * rethrows whatever they threw.
     */
    private void onLazyLoadFailed()
    {
      Throwable failure = null;
      for (SegmentLazyLoadFailCallback callback : lazyLoadCallbacks.values()) {
        try {
          callback.execute();
        }
        catch (Throwable t) {
          if (failure == null) {
            failure = t;
          } else {
            failure.addSuppressed(t);
          }
        }
      }
      if (failure != null) {
        Throwables.throwIfUnchecked(failure);
        throw new RuntimeException(failure);
      }
    }

    @Override
    public boolean isFullyDownloaded()
    {
      // Complete entries extract every byte at mount time, so by definition a mounted entry is fully downloaded.
      return isMounted();
    }

    public void loadIntoPageCache()
    {
      if (!isMounted()) {
        return;
      }
      entryLock.lock();
      try {
        final File[] children = storageDir.listFiles();
        if (children != null) {
          for (File child : children) {
            try (InputStream in = Files.newInputStream(child.toPath())) {
              IOUtils.copy(in, NullOutputStream.NULL_OUTPUT_STREAM);
              log.info("Loaded [%s] into page cache.", child.getAbsolutePath());
            }
            catch (Exception e) {
              log.error(e, "Failed to load [%s] into page cache", child.getAbsolutePath());
            }
          }
        }
      }
      finally {
        entryLock.unlock();
      }
    }

    public boolean checkExists(final File location)
    {
      return toPotentialLocation(location).exists();
    }

    public File toPotentialLocation(final File location)
    {
      return new File(location, relativePathString);
    }

    @GuardedBy("entryLock")
    private void loadInLocationWithStartMarker(final DataSegment segment, final File storageDir)
        throws SegmentLoadingException
    {
      // We use a marker to prevent the case where a segment is downloaded, but before the download completes,
      // the parent directories of the segment are removed
      final File downloadStartMarker = new File(storageDir, DOWNLOAD_START_MARKER_FILE_NAME);
      try {
        FileUtils.mkdirp(storageDir);

        if (!downloadStartMarker.createNewFile()) {
          throw new SegmentLoadingException("Was not able to create new download marker for [%s]", storageDir);
        }
        loadInLocation(segment, storageDir);

        if (!downloadStartMarker.delete()) {
          throw new SegmentLoadingException("Unable to remove marker file for [%s]", storageDir);
        }
      }
      catch (IOException e) {
        throw new SegmentLoadingException(e, "Unable to create marker file for [%s]", storageDir);
      }
    }

    @GuardedBy("entryLock")
    private void loadInLocation(final DataSegment segment, final File storageDir)
        throws SegmentLoadingException
    {
      // LoadSpec isn't materialized until here so that any system can interpret Segment without having to have all the
      // LoadSpec dependencies.
      final LoadSpec loadSpec = jsonMapper.convertValue(segment.getLoadSpec(), LoadSpec.class);
      final LoadSpec.LoadSpecResult result = loadSpec.loadSegment(storageDir);
      if (result.getSize() != segment.getSize()) {
        log.warn(
            "Segment [%s] is different than expected size. Expected [%d] found [%d]",
            segment.getId(),
            segment.getSize(),
            result.getSize()
        );
      }
    }

    @GuardedBy("entryLock")
    private SegmentizerFactory getSegmentFactory(final File segmentFiles) throws SegmentLoadingException
    {
      final File factoryJson = new File(segmentFiles, "factory.json");
      final SegmentizerFactory factory;

      if (factoryJson.exists()) {
        try {
          factory = jsonMapper.readValue(factoryJson, SegmentizerFactory.class);
        }
        catch (IOException e) {
          throw new SegmentLoadingException(e, "Failed to get segment factory for %s", e.getMessage());
        }
      } else {
        factory = new MMappedQueryableSegmentizerFactory(indexIO);
      }
      return factory;
    }

    @Override
    public boolean equals(Object o)
    {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      CompleteSegmentCacheEntry that = (CompleteSegmentCacheEntry) o;
      return Objects.equals(dataSegment, that.dataSegment);
    }

    @Override
    public int hashCode()
    {
      return Objects.hashCode(dataSegment);
    }
  }

}
