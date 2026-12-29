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

import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentLazyLoadFailCallback;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * A class to fetch segment files from deep storage to local disk and manage the local cache. Implementations must be
 * thread-safe.
 */
public interface SegmentCacheManager
{
  /**
   * Return whether the cache manager can handle segments or not.
   */
  boolean canHandleSegments();

  boolean canLoadSegmentsOnDemand();

  boolean canLoadSegmentOnDemand(DataSegment segment);

  /**
   * Return a list of cached segments from local disk, if any. This should be called only when
   * {@link #canHandleSegments()} is true.
   */
  List<DataSegment> getCachedSegments() throws IOException;

  /**
   * Store a segment info file for the supplied segment on disk. This operation is idempotent when called multiple
   * times for a given segment.
   */
  void storeInfoFile(DataSegment segment) throws IOException;

  /**
   * Remove the segment info file for the supplied segment from disk. If the file cannot be deleted, do nothing.
   *
   * @see SegmentCacheManager#drop(DataSegment)
   */
  void removeInfoFile(DataSegment segment);


  /**
   * Given a {@link DataSegment}, which contains the instructions for where and how to fetch a {@link Segment} from
   * deep storage, this method tries to load and subsequently serve it to callers via
   * {@link #acquireCachedSegment(SegmentId, AcquireMode)} or {@link #acquireSegment(DataSegment, AcquireMode)}. If the segment
   * cannot be loaded either due to error or insufficient storage space, this method throws a
   * {@link SegmentLoadingException}.
   *
   * @param segment Segment to get on each download (after service bootstrap)
   * @return the input {@code segment}, or a
   *         {@link org.apache.druid.client.DataSegmentAndLoadProfile} wrapping it when the historical
   *         actually materialized a partial-load footprint; the announcement path uses the wrapper's
   *         {@code realizedBytes} to stamp accurate {@code loadedBytes} on the wire form.
   * @throws SegmentLoadingException If there is an error in loading the segment or insufficient storage space
   * @see SegmentCacheManager#bootstrap(DataSegment, SegmentLazyLoadFailCallback)
   */
  DataSegment load(DataSegment segment) throws SegmentLoadingException;

  /**
   * Similar to {@link #load(DataSegment)}, this method loads segments during startup on data nodes. Implementations of
   * this method may be configured to use a larger than normal work pool that only exists during startup and is shutdown
   * after startup by calling {@link #shutdownBootstrap()}
   *
   * @param segment    Segment to retrieve during service bootstrap
   * @param loadFailed Callback to execute when segment lazy load failed. This applies only to segments that
   *                   {@code druid.segmentCache.startupLoadStrategy} loads lazily
   * @return same as {@link #load(DataSegment)}: the input {@code segment} or a
   *         {@link org.apache.druid.client.DataSegmentAndLoadProfile} wrapping it.
   * @throws SegmentLoadingException - If there is an error in loading the segment or insufficient storage space
   * @see SegmentCacheManager#load(DataSegment)
   * @see SegmentCacheManager#shutdownBootstrap()
   */
  DataSegment bootstrap(DataSegment segment, SegmentLazyLoadFailCallback loadFailed) throws SegmentLoadingException;

  /**
   * Cleanup the segment files cache space used by the segment, releasing the {@link StorageLocation} reservation
   *
   * @see SegmentCacheManager#removeInfoFile(DataSegment)
   */
  void drop(DataSegment segment);

  /**
   * Returns a {@link Segment} if it is available in the cache. If not present in any storage location, this method will
   * not attempt to download the {@link DataSegment} from deep storage. The {@link Segment} returned by this method is
   * considered an open reference, cache implementations must not allow it to be dropped until it has been closed. As
   * such, the returned {@link Segment} must be closed when the caller is finished doing segment things.
   * <p>
   * The {@code acquireMode} controls whether a partially-loaded cached entry is acceptable. With
   * {@link AcquireMode#FULL} a cached entry is returned only if it is behaviorally fully-materialized. With
   * {@link AcquireMode#PARTIAL} a mounted (but possibly not-yet-fully-downloaded) entry is sufficient, and callers
   * acknowledge that synchronous methods may refuse if the segment is not fully downloaded; they must use asynchronous
   * methods like {@link CursorFactory#makeCursorHolderAsync} instead. {@link AcquireMode#PARTIAL_RULE_HELD} is like
   * {@link AcquireMode#PARTIAL}, but only returns an entry that a partial-load rule could apply to, and the returned
   * segment only serves the rule-selected bundles. See {@link AcquireMode} for details.
   */
  Optional<Segment> acquireCachedSegment(SegmentId segmentId, AcquireMode acquireMode);

  /**
   * Returns an {@link AcquireSegmentAction} for a given {@link DataSegment}: an async handle delivering an
   * {@link AcquireSegmentResult} whose acquired {@link Segment} reference is served from the cache if already present,
   * or fetched from deep storage and mapped if not (the load, if any, starts immediately). The delivered
   * {@link Segment} is an open reference: cache implementations must not allow the segment to be dropped until it
   * has been closed, and its close releases everything associated with the acquisition (the reference plus any
   * eviction-protective cache holds). Callers own the action: release the result and close the segment when done, or
   * close the action without releasing to cancel an in-flight load / discard a delivered result. See
   * {@link AcquireSegmentAction} for the consumer protocol.
   * <p>
   * The {@code acquireMode} controls how much of the segment is downloaded before the action becomes ready. With
   * {@link AcquireMode#FULL} the segment is fully materialized up front. With {@link AcquireMode#PARTIAL}, when the
   * segment's {@link LoadSpec} supports range reads, only a minimal amount of metadata is downloaded and additional
   * loading is deferred to the async methods callers use to interact with the returned segment; partial-ineligible
   * segments fall back to {@link AcquireMode#FULL} behavior. With {@link AcquireMode#PARTIAL_RULE_HELD} nothing is
   * loaded up front: the segment serves only the bundles selected by its partial-load rule, and if there is no rule it
   * serves no rows. See {@link AcquireMode} for details.
   */
  AcquireSegmentAction acquireSegment(DataSegment dataSegment, AcquireMode acquireMode);

  /**
   * Alternative to {@link #acquireCachedSegment(SegmentId, AcquireMode)}, to return the {@link File} location of the
   * segment files stored in the cache, instead of a {@link Optional<Segment>}. Unlike
   * {@link #acquireCachedSegment(SegmentId, AcquireMode)} and {@link #acquireSegment(DataSegment, AcquireMode)}, this
   * method does not provide any protections for callers, and should only be used by callers that are in control of
   * when {@link #drop(DataSegment)} is called. This method will not download the segment files from deep storage if
   * they do not already exist in the cache, callers should use {@link #load(DataSegment)} before calling this method.
   */
  @Nullable
  File getSegmentFiles(DataSegment segment) throws SegmentLoadingException;

  /**
   * Shutdown any previously set-up bootstrap executor to save resources. This should be called after loading bootstrap
   * segments.
   */
  void shutdownBootstrap();

  void shutdown();

  /**
   * Returns the storage locations backing this cache manager.
   */
  List<StorageLocation> getLocations();

  /**
   * Returns the loading thread pool backing this cache manager.
   */
  StorageLoadingThreadPool getLoadingThreadPool();
}
