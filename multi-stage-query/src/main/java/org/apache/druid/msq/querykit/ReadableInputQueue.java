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

package org.apache.druid.msq.querykit;

import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import it.unimi.dsi.fastutil.ints.IntList;
import org.apache.druid.common.asyncresource.AsyncResourceCanceledException;
import org.apache.druid.error.DruidException;
import org.apache.druid.frame.channel.ReadableFrameChannel;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.exec.DataServerQueryHandler;
import org.apache.druid.msq.exec.std.StandardPartitionReader;
import org.apache.druid.msq.input.LoadableSegment;
import org.apache.druid.msq.input.PhysicalInputSlice;
import org.apache.druid.msq.input.stage.ReadablePartition;
import org.apache.druid.msq.input.stage.StageInputSlice;
import org.apache.druid.query.Order;
import org.apache.druid.segment.CursorPrefetch;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentReference;
import org.apache.druid.segment.loading.AcquireMode;
import org.apache.druid.segment.loading.AcquireSegmentAction;
import org.apache.druid.segment.loading.AcquireSegmentResult;
import org.apache.druid.segment.loading.SegmentCacheManager;
import org.apache.druid.segment.loading.external.VirtualStorageManager;
import org.apache.druid.utils.CloseableUtils;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Queue for returning {@link ReadableInput} from a list of {@link PhysicalInputSlice}.
 *
 * When closed, this object cancels all pending segment loads and releases all segments that have not yet been
 * acquired by callers through {@link SegmentReferenceHolder#getSegmentReferenceOnce()}. Callers that have acquired
 * segment references are responsible for closing those references, they will not be closed by this class.
 *
 * Load-ahead (see {@link #loadahead}) is speculative, so a full segment cache alone does not make it fail a query. When
 * a load-ahead acquisition finds no room in the segment cache before it has been handed out, the segment goes back into
 * {@link #loadableSegments} and load-ahead backs off for a while (see {@link #deferLoadahead}). Other failures do fail
 * the query, such as a load-ahead that runs out of room after it was handed out (a caller is waiting on it), a
 * load-ahead that fails for any other reason, and a segment acquired on demand by {@link #nextSegmentInput()}, which
 * is needed to make progress right now.
 * <p>
 * A deferred segment keeps its place in time order as far as that is possible without stalling or failing the stage.
 * It is retried before any later input is handed out once load-ahead stops backing off, and once ready it is handed out
 * ahead of every input still pending. While it is not ready, later ready inputs are handed out so the stage keeps
 * making progress: waiting for it could deadlock against the processors holding the room it needs, and handing it out
 * unready would make a further capacity failure fatal. Time order is thus best-effort under cache pressure, which can
 * only cost pruning, not correctness: {@link InputPruner#canSkip} is answered by what has been written so far, never by
 * what the queue was expected to hand out next.
 * <p>
 * When using partial loading and a {@link SegmentPrefetcher} is available for {@link #start(SegmentPrefetcher)}, as
 * long as nobody is waiting for that segment, the prefetcher starts loading what the processor will read. The segment
 * then counts as ready to hand out only once the prefetch is done, and it gets the prefetch folded into the segment it
 * is handed (see {@link SegmentReferenceHolder#attachPrefetch}), so closing the segment releases what the prefetch
 * pinned. Segments that were cached when the queue started are prefetched too, as they come within load-ahead reach
 * (the first {@link #loadahead} inputs to be handed out) and within the {@link #loadahead} budget. A prefetch that
 * finds no room in the segment cache backs load-ahead off, and its processor then loads what it needs on demand. Among
 * the inputs that are ready to hand out, one whose prefetch succeeded goes before one that was not prefetched.
 */
public class ReadableInputQueue implements Closeable
{
  private static final Logger log = new Logger(ReadableInputQueue.class);

  /**
   * Largest value of {@link #loadaheadCooldown}, i.e. the longest load-ahead backs off for when the segment cache
   * stays full.
   */
  private static final int MAX_LOADAHEAD_COOLDOWN = 64;

  /**
   * Hand-out ranks of ready pending inputs; see {@link #handOutRank}. Higher goes first.
   */
  private static final int RANK_PLAIN = 0;
  private static final int RANK_PREFETCHED = 1;
  private static final int RANK_FAILED = 2;

  /**
   * Partitions to be read.
   */
  @GuardedBy("this")
  private final Queue<NumberedItem<ReadablePartition>> readablePartitions = new ArrayDeque<>();

  /**
   * Segments to be loaded, in the order they are handed out, i.e. sorted by {@link QueuedSegment#position()}. Segments
   * are taken from the front when they are acquired, and a segment whose load-ahead acquisition could not be
   * accommodated by the segment cache is put back in its place by {@link #deferLoadahead}.
   */
  @GuardedBy("this")
  private final Deque<QueuedSegment> loadableSegments = new ArrayDeque<>();

  /**
   * Realtime servers to be queried.
   */
  @GuardedBy("this")
  private final Queue<NumberedItem<DataServerQueryHandler>> queryableServers = new ArrayDeque<>();

  /**
   * Segments currently being loaded.
   */
  @GuardedBy("this")
  private final LinkedHashMap<AcquireSegmentAction, LoadingSegment> loadingSegments = new LinkedHashMap<>();

  /**
   * Segments that have been loaded. These are tracked here so we can close them if needed.
   */
  @GuardedBy("this")
  private final Set<SegmentReferenceHolder> loadedSegments = new LinkedHashSet<>();

  /**
   * Futures waiting to be handed out by a call to {@link #nextInput()}, some still loading, mapped to the input each
   * one delivers, in the order their acquisition started.
   */
  @GuardedBy("this")
  private final LinkedHashMap<ListenableFuture<NumberedReadableInput>, PendingInput> pendingNextInputs =
      new LinkedHashMap<>();

  /**
   * Number of entries in {@link #pendingNextInputs} that count toward {@link #loadahead}, i.e. those started by
   * load-ahead, and those that were {@link PendingInput#cached} once a prefetch has been started for them. Load-ahead
   * keeps this topped up to {@link #loadahead}.
   */
  @GuardedBy("this")
  private int pendingLoadaheadCount;

  /**
   * Inputs in {@link #pendingNextInputs} that rank above {@link #RANK_PLAIN} once they are ready to hand out,
   * consisting of those whose load failed and those whose prefetch succeeded (see {@link #handOutRank}).
   */
  @GuardedBy("this")
  private final Set<PendingInput> rankedPendingInputs = Sets.newIdentityHashSet();

  /**
   * Number of upcoming load-ahead opportunities to skip, because the segment cache had no room for a recent
   * load-ahead acquisition or prefetch. Counts down one per input handed out by {@link #nextSegmentInput()}, which
   * paces it by the progress of the stage.
   */
  @GuardedBy("this")
  private int loadaheadCooldown;

  /**
   * Length of the latest {@link #loadaheadCooldown}. Doubles (up to {@link #MAX_LOADAHEAD_COOLDOWN}) each time a
   * load-ahead acquisition is deferred, or a prefetch finds no room, while no cooldown is running, and resets to zero
   * once one succeeds, so a cache that stays full does not turn load-ahead into a stream of doomed acquisitions, yet
   * load-ahead resumes at full speed once space frees up. A failure during a cooldown does not double it again, since
   * it comes from an acquisition or prefetch that was already in flight when the cooldown started: several failing
   * together count as one failed round.
   */
  @GuardedBy("this")
  private int loadaheadBackoff;

  /**
   * Whether we have logged about deferring load-ahead. Used to log the first deferral for this queue at INFO and the
   * rest at DEBUG, since a full segment cache typically defers load-ahead over and over.
   */
  @GuardedBy("this")
  private boolean loggedLoadaheadDeferral;

  /**
   * Like {@link #loggedLoadaheadDeferral}, for prefetches that find no room in the segment cache.
   */
  @GuardedBy("this")
  private boolean loggedPrefetchDeferral;

  /**
   * Whether we have logged about a prefetch failing for a reason other than a full segment cache. The first such
   * failure is logged at WARN and the rest at DEBUG.
   */
  @GuardedBy("this")
  private boolean loggedPrefetchFailure;

  /**
   * Interval of the last group probed by {@link #acquireCachedInNextGroup()}. Intervals in the same group compare equal
   * under {@link #intervalOrder}.
   */
  @GuardedBy("this")
  @Nullable
  private Interval probedGroupInterval;

  /**
   * Futures whose delivery is mid-flight and have been removed from {@link #loadingSegments} by {@link #onSegmentReady}
   * but not yet completed ({@link #close()} fails these too).
   */
  @GuardedBy("this")
  private final Set<SettableFuture<NumberedReadableInput>> inFlightDeliveries = Sets.newIdentityHashSet();

  /**
   * Set by {@link #close()}; checked by {@link #onSegmentReady} just before completing a delivery successfully.
   */
  @GuardedBy("this")
  private boolean closed = false;

  /**
   * Prefetcher from {@link #start(SegmentPrefetcher)}, or null if segments loaded ahead are not prefetched. Set once,
   * before any segment is acquired; volatile so that {@link #startPrefetch}, which runs outside the queue monitor,
   * sees it.
   */
  @Nullable
  private volatile SegmentPrefetcher prefetcher;

  private final StandardPartitionReader partitionReader;
  private final int loadahead;

  /**
   * How segments in this queue are acquired (fully up front, or partially with on-demand column loading at query
   * time). Threaded through to {@link LoadableSegment#acquire(AcquireMode)} and
   * {@link LoadableSegment#acquireIfCached(AcquireMode)}.
   */
  private final AcquireMode acquireMode;

  /**
   * Decides which inputs can be skipped as well as which order (if any) they should be processed in.
   */
  private final InputPruner inputPruner;

  /**
   * Time order in which segments are handed out, from {@link InputPruner#getTimeOrder()}.
   */
  private final Order timeOrder;

  /**
   * Orders segment intervals by {@link #timeOrder}. Intervals that can hold the best rows come first.
   */
  private final Comparator<Interval> intervalOrder;
  private final AtomicBoolean started = new AtomicBoolean(false);

  /**
   * Creates a new queue.
   *
   * @param partitionReader Reader for {@link StageInputSlice}
   * @param inputNumbers array of input numbers, one per input
   * @param slices array of slices, one per input (same length as inputNumbers)
   * @param loadahead number of items to load ahead of the queue
   * @param acquireMode acquire mode for {@link SegmentCacheManager}
   * @param inputPruner decides which inputs can be skipped; see {@link #inputPruner}
   */
  public ReadableInputQueue(
      final StandardPartitionReader partitionReader,
      final IntList inputNumbers,
      final List<PhysicalInputSlice> slices,
      final int loadahead,
      final AcquireMode acquireMode,
      final InputPruner inputPruner
  )
  {
    this.partitionReader = partitionReader;
    this.loadahead = loadahead;
    this.acquireMode = acquireMode;
    this.inputPruner = inputPruner;
    this.timeOrder = inputPruner.getTimeOrder();
    this.intervalOrder = makeIntervalOrder(timeOrder);

    if (inputNumbers.size() != slices.size()) {
      throw DruidException.defensive("Got input numbers[%s] for slices[%s]", inputNumbers, slices);
    }

    final List<NumberedItem<LoadableSegment>> segments = new ArrayList<>();
    for (int i = 0; i < slices.size(); i++) {
      final int inputNumber = inputNumbers.getInt(i);
      final PhysicalInputSlice slice = slices.get(i);

      for (final LoadableSegment segment : slice.getLoadableSegments()) {
        segments.add(new NumberedItem<>(inputNumber, segment));
      }

      for (final DataServerQueryHandler server : slice.getQueryableServers()) {
        queryableServers.add(new NumberedItem<>(inputNumber, server));
      }

      for (final ReadablePartition partition : slice.getReadablePartitions()) {
        readablePartitions.add(new NumberedItem<>(inputNumber, partition));
      }
    }

    if (timeOrder != Order.NONE) {
      segments.sort(Comparator.comparing(item -> item.item().descriptor().getInterval(), intervalOrder));
    }
    for (int i = 0; i < segments.size(); i++) {
      final NumberedItem<LoadableSegment> segment = segments.get(i);
      loadableSegments.add(new QueuedSegment(i, segment.inputNumber(), segment.item(), false));
    }
  }

  /**
   * Same as {@link #start(SegmentPrefetcher)} without a prefetcher (partial segments loaded ahead are not prefetched
   * beyond the metadata header).
   */
  public void start()
  {
    start(null);
  }

  /**
   * If this method has not yet been called, then:
   * (1) acquire the locally-cached segments of the first interval group, see {@link #acquireCachedInNextGroup()}. When
   * {@link #timeOrder} is {@link Order#NONE}, that is all locally-cached segments.
   * (2) start loading up to {@link #loadahead} additional segments for future calls to {@link #nextInput()}, and
   * prefetching them with {@code prefetcher} as they become ready (see {@link SegmentPrefetcher}), if one is given.
   * If this method has previously been called, subsequent calls do nothing.
   * This is separated from the constructor because we don't want to acquire resources immediately on construction.
   */
  public void start(@Nullable final SegmentPrefetcher prefetcher)
  {
    if (started.compareAndSet(false, true)) {
      // (1) acquire the locally-cached segments of the first interval group
      synchronized (this) {
        this.prefetcher = prefetcher;
        acquireCachedInNextGroup();
      }

      // (2) start loading up to "loadahead" additional segments. Stops short if the segment cache cannot accommodate
      // them all; the rest are acquired later, either by a subsequent load-ahead or on demand.
      topUpLoadahead();
    }
  }

  /**
   * Returns an upper bound on the number of remaining inputs that can be returned by calls to {@link #nextInput()}.
   * Inputs that {@link #inputPruner} will rule out are counted until they are reached.
   */
  public int remaining()
  {
    synchronized (this) {
      return readablePartitions.size() + loadableSegments.size() + queryableServers.size() + pendingNextInputs.size();
    }
  }

  /**
   * Returns the next {@link NumberedReadableInput}. The future resolves when the input is ready to read.
   */
  @Nullable
  public ListenableFuture<NumberedReadableInput> nextInput()
  {
    if (!started.get()) {
      throw DruidException.defensive("Not started, must call start() first");
    }

    if (canSkipRemaining()) {
      final List<PendingInput> skippedInputs;
      synchronized (this) {
        skippedInputs = clearPendingInputs();

        // Drop the segments not yet acquired too, counting them as skipped.
        QueuedSegment queuedSegment;
        while ((queuedSegment = loadableSegments.poll()) != null) {
          queuedSegment.segment().fileCounter().skip();
        }
      }
      releaseSkippedInputs(skippedInputs);
      return null;
    }

    ListenableFuture<NumberedReadableInput> future;

    future = nextServerInput();
    if (future != null) {
      return future;
    }

    future = nextChannelInput();
    if (future != null) {
      return future;
    }

    future = nextSegmentInput();
    if (future != null) {
      return future;
    }

    return null;
  }

  /**
   * Returns the next input from {@link #queryableServers}, if any. Returns null if none remain.
   */
  @Nullable
  private ListenableFuture<NumberedReadableInput> nextServerInput()
  {
    final NumberedItem<DataServerQueryHandler> handler;
    synchronized (this) {
      handler = queryableServers.poll();
    }

    if (handler == null) {
      return null;
    }

    return Futures.immediateFuture(
        new NumberedReadableInput(handler.inputNumber(), ReadableInput.dataServerQuery(handler.item()))
    );
  }

  /**
   * Returns the next input from {@link #readablePartitions}, if any. Returns null if none remain.
   */
  @Nullable
  private ListenableFuture<NumberedReadableInput> nextChannelInput()
  {
    final NumberedItem<ReadablePartition> nextItem;
    synchronized (this) {
      nextItem = readablePartitions.poll();
    }

    if (nextItem == null) {
      return null;
    }

    final ReadablePartition readablePartition = nextItem.item();
    ReadableFrameChannel channel = null;
    try {
      channel = partitionReader.openChannel(readablePartition);
      return Futures.immediateFuture(
          new NumberedReadableInput(
              nextItem.inputNumber(),
              ReadableInput.channel(
                  channel,
                  partitionReader.frameReader(readablePartition.getStageNumber()),
                  readablePartition.getStageNumber(),
                  readablePartition.getPartitionNumber()
              )
          )
      );
    }
    catch (IOException e) {
      throw CloseableUtils.closeAndWrapInCatch(e, channel);
    }
  }

  /**
   * Returns the next input from {@link #loadableSegments}, if any: a pending input if there is one, else a segment
   * acquired on demand. Returns null if none remain.
   */
  @Nullable
  private ListenableFuture<NumberedReadableInput> nextSegmentInput()
  {
    if (deferredSegmentIsNextUp()) {
      // A deferred segment comes before everything pending, so give it another try before handing anything out. When
      // load-ahead is not backing off, this keeps time order whenever the retry is ready right away (a cache hit), and
      // otherwise gets the retry under way as early as possible.
      topUpLoadahead();
    }

    final List<PendingInput> skippedInputs = new ArrayList<>();
    ListenableFuture<NumberedReadableInput> unskippedFuture = null;

    synchronized (this) {
      acquireCachedInNextGroup();
      while (unskippedFuture == null && !pendingNextInputs.isEmpty()) {
        final PendingInput selectedInput = selectPendingInput();
        removePendingInput(selectedInput.future);
        // The selected segment may have been pruned since its load was started, check if it can be skipped once more
        // before handing it out.
        if (canSkipSegment(selectedInput.segment())) {
          skippedInputs.add(selectedInput);
          // Skipping may have moved the next input to a new interval group.
          acquireCachedInNextGroup();
        } else {
          unskippedFuture = selectedInput.handOutFuture();
        }
      }
    }

    releaseSkippedInputs(skippedInputs);

    final ListenableFuture<NumberedReadableInput> future;
    if (unskippedFuture != null) {
      future = unskippedFuture;
    } else {
      // Nothing unpruned is pending (loadahead is 0, load-ahead is backing off, or every pending input was skipped), so
      // acquire on demand. The caller has nothing else to work on, which makes this segment part of what the stage
      // needs in order to make progress so running out of room in the segment cache is fatal here.
      final Acquisition acquisition;
      synchronized (this) {
        final QueuedSegment nextSegment = pollUnprunedSegment();
        if (nextSegment == null) {
          return null;
        }
        acquisition = acquireSegment(nextSegment, false);
      }
      registerReadyCallback(acquisition);
      future = acquisition.future();
    }

    afterHandOut();
    return future;
  }

  /**
   * Called once per input handed out by {@link #nextSegmentInput()}, which is what paces load-ahead. Burns off one
   * unit of {@link #loadaheadCooldown} if load-ahead is backing off, else tops load-ahead back up, which replaces the
   * input just handed out if it was itself a load-ahead.
   */
  private void afterHandOut()
  {
    synchronized (this) {
      if (loadaheadCooldown > 0) {
        loadaheadCooldown--;
        return;
      }
    }
    topUpLoadahead();
  }

  /**
   * Starts prefetches for cached inputs within load-ahead reach that have none (see {@link #nextPrefetchCandidate}),
   * and load-ahead acquisitions until {@link #pendingLoadaheadCount} reaches {@link #loadahead}. Stops early when the
   * queue is closed, a {@link #loadaheadCooldown} is running, {@link #inputPruner} rules out every remaining input, no
   * segments remain to be acquired, or an acquisition is deferred for lack of room in the segment cache (which starts a
   * cooldown).
   * <p>
   * Acquires one segment at a time, registering its ready callback before acquiring the next: the callback fires
   * inline for an already-ready acquisition, so a no-room failure that is known right away starts the cooldown. A
   * load-ahead that is a cache hit is delivered already, so its prefetch is decided here, before the next segment is
   * acquired.
   */
  private void topUpLoadahead()
  {
    while (true) {
      PendingInput toPrefetch;
      Acquisition acquisition = null;
      synchronized (this) {
        if (closed || loadaheadCooldown > 0) {
          return;
        }
        toPrefetch = nextPrefetchCandidate();
        if (toPrefetch == null) {
          if (pendingLoadaheadCount >= loadahead) {
            return;
          }
          acquisition = addLoadaheadFuture();
          if (acquisition == null) {
            return;
          }
          if (acquisition.action() == null) {
            final PendingInput cacheHit = pendingNextInputs.get(acquisition.future());
            toPrefetch = decidePrefetch(Objects.requireNonNull(cacheHit, "cacheHit"));
          }
        }
        if (toPrefetch != null) {
          // The input was delivered already; it is handed out through a future that completes once the prefetch is
          // done, which close() fails like any delivery in flight.
          toPrefetch.prefetchState = PrefetchState.STARTING;
          toPrefetch.handOut = SettableFuture.create();
          inFlightDeliveries.add(toPrefetch.handOut);
        }
      }
      if (toPrefetch != null) {
        startPrefetch(toPrefetch);
      } else {
        registerReadyCallback(acquisition);
      }
    }
  }

  /**
   * Picks the pending input to hand out next. Never null and only called when {@link #pendingNextInputs} is nonempty.
   * <p>
   * The head of {@link #pendingNextInputs} is the pending input that comes first in hand-out order (see
   * {@link #putPendingInput}). It is handed out if it is ready (see {@link PendingInput#isReadyToHandOut}), or if
   * nothing it could yield to is ready, except that among the ready inputs that are level with it in hand-out order,
   * the one that ranks highest by {@link #handOutRank} goes first; ties go to the earlier input. The inputs that can
   * outrank a ready one are in {@link #rankedPendingInputs}, so a ready head is picked without walking everything
   * pending.
   */
  @GuardedBy("this")
  private PendingInput selectPendingInput()
  {
    final PendingInput head = pendingNextInputs.values().iterator().next();
    final boolean headIsReady = head.isReadyToHandOut();

    // Inputs level with the head in hand-out order may go before it: ones with matching intervals for ordered inputs,
    // any ready input for unordered inputs. A retried deferral that is not ready yields to any ready input.
    final boolean anyIntervalMayGo = !headIsReady && head.queued.deferred();
    PendingInput best = headIsReady ? head : null;
    int bestRank = headIsReady ? handOutRank(head) : -1;
    for (final PendingInput input : rankedPendingInputs) {
      if (bestRank == RANK_FAILED) {
        break;
      }
      if (input == head || !input.isReadyToHandOut() || !isLevelWithHead(head, input, anyIntervalMayGo)) {
        continue;
      }
      final int rank = handOutRank(input);
      if (rank > bestRank) {
        best = input;
        bestRank = rank;
      } else if (rank == bestRank && best != null && input.queued.position() < best.queued.position()) {
        best = input;
      }
    }
    if (best != null) {
      return best;
    }

    // The head is not ready and nothing outranks a plain ready input: the first ready input level with the head goes,
    // and if there is none, the head, so the caller waits for it. Pending inputs are in hand-out order, so the walk
    // ends at the first input that is not level with the head.
    for (final PendingInput input : pendingNextInputs.values()) {
      if (!isLevelWithHead(head, input, anyIntervalMayGo)) {
        break;
      }
      if (input.isReadyToHandOut()) {
        return input;
      }
    }
    return head;
  }

  /**
   * Whether {@code input} may be handed out in place of {@code head}, the pending input that comes first in hand-out
   * order: their intervals compare equal under {@link #intervalOrder}, or any input may go (see
   * {@link #selectPendingInput}).
   */
  private boolean isLevelWithHead(final PendingInput head, final PendingInput input, final boolean anyIntervalMayGo)
  {
    return anyIntervalMayGo || intervalOrder.compare(head.interval(), input.interval()) == 0;
  }

  /**
   * Rank of a ready pending input for {@link #selectPendingInput}. Orders a failed load first, so the failure surfaces
   * at once rather than after more work; then an input whose prefetch succeeded, which its processor can get right
   * into; then an input that has no prefetch, or whose prefetch failed.
   */
  @GuardedBy("this")
  private int handOutRank(final PendingInput input)
  {
    if (input.loadFailed) {
      return RANK_FAILED;
    }
    return input.prefetched ? RANK_PREFETCHED : RANK_PLAIN;
  }

  /**
   * @return true if the front of {@link #loadableSegments} comes before every pending input in hand-out order per
   * {@link #intervalOrder}, false otherwise. This only occurs for a segment put back by {@link #requeue}.
   */
  private synchronized boolean deferredSegmentIsNextUp()
  {
    if (pendingNextInputs.isEmpty() || loadableSegments.isEmpty()) {
      return false;
    }
    final Interval frontInterval = loadableSegments.peekFirst().segment().descriptor().getInterval();
    return intervalOrder.compare(frontInterval, pendingNextInputs.firstEntry().getValue().interval()) < 0;
  }

  /**
   * Acquires the locally-cached segments of the next interval group to be handed out and adds them to
   * {@link #pendingNextInputs}, once per group.
   * <p>
   * A group is the leading run of {@link #loadableSegments} whose intervals compare equal under {@link #intervalOrder};
   * with {@link Order#NONE}, that is every segment. Segments that {@link #inputPruner} rules out are dropped.
   */
  @GuardedBy("this")
  private void acquireCachedInNextGroup()
  {
    final Interval nextInterval;
    if (!pendingNextInputs.isEmpty() && !deferredSegmentIsNextUp()) {
      nextInterval = pendingNextInputs.firstEntry().getValue().interval();
    } else if (!loadableSegments.isEmpty()) {
      nextInterval = loadableSegments.peek().segment().descriptor().getInterval();
    } else {
      return;
    }

    if (probedGroupInterval != null && intervalOrder.compare(probedGroupInterval, nextInterval) == 0) {
      return;
    }
    probedGroupInterval = nextInterval;

    final List<QueuedSegment> notCached = new ArrayList<>();
    try {
      QueuedSegment nextSegment;
      while ((nextSegment = loadableSegments.peek()) != null
             && intervalOrder.compare(nextInterval, nextSegment.segment().descriptor().getInterval()) == 0) {
        loadableSegments.poll();
        if (canSkipSegment(nextSegment.segment())) {
          nextSegment.segment().fileCounter().skip();
          continue;
        }
        final SegmentReferenceHolder cachedHolder;
        try {
          cachedHolder = acquireIfCached(nextSegment);
        }
        catch (Throwable t) {
          // acquireIfCached leaves the segment unacquired when it throws, so it goes back with the others.
          notCached.add(nextSegment);
          throw t;
        }
        if (cachedHolder != null) {
          putPendingInput(
              new PendingInput(
                  nextSegment,
                  Futures.immediateFuture(inputOf(nextSegment.inputNumber(), cachedHolder)),
                  true,
                  cachedHolder
              )
          );
        } else {
          notCached.add(nextSegment);
        }
      }
    }
    finally {
      // Put non-cached segments back at the front of loadableSegments, which keeps it sorted: they were polled from the
      // front, in order.
      for (int i = notCached.size() - 1; i >= 0; i--) {
        loadableSegments.addFirst(notCached.get(i));
      }
    }
  }

  /**
   * Removes and returns the next segment from {@link #loadableSegments} that {@link #inputPruner} does not rule out,
   * or null if none remain. Segments ruled out along the way are dropped, and counted as skipped.
   */
  @GuardedBy("this")
  @Nullable
  private QueuedSegment pollUnprunedSegment()
  {
    QueuedSegment nextSegment;
    while ((nextSegment = loadableSegments.poll()) != null && canSkipSegment(nextSegment.segment())) {
      nextSegment.segment().fileCounter().skip();
    }
    return nextSegment;
  }

  /**
   * Returns whether processing the given segment can be safely skipped.
   */
  private boolean canSkipSegment(final LoadableSegment segment)
  {
    return inputPruner.canSkip(segment.descriptor().getInterval());
  }

  /**
   * Acquires {@code nextSegment}: immediately if it is cached, otherwise by starting to load it. The caller must pass
   * the returned acquisition to {@link #registerReadyCallback} once outside the queue monitor.
   *
   * @param loadahead whether this is a load-ahead acquisition rather than an on-demand one
   */
  @GuardedBy("this")
  private Acquisition acquireSegment(final QueuedSegment nextSegment, final boolean loadahead)
  {
    final SegmentReferenceHolder cachedHolder = acquireIfCached(nextSegment);
    if (cachedHolder != null) {
      return new Acquisition(
          nextSegment,
          Futures.immediateFuture(inputOf(nextSegment.inputNumber(), cachedHolder)),
          null,
          loadahead,
          cachedHolder
      );
    }
    return loadSegment(nextSegment, loadahead);
  }

  /**
   * Acquires {@code nextSegment} if it is cached, returning the holder of the acquired segment, tracked in
   * {@link #loadedSegments}, or null if it is not cached.
   */
  @GuardedBy("this")
  @Nullable
  private SegmentReferenceHolder acquireIfCached(final QueuedSegment nextSegment)
  {
    final LoadableSegment loadableSegment = nextSegment.segment();
    final Optional<Segment> cachedSegment;
    try {
      cachedSegment = loadableSegment.acquireIfCached(acquireMode);
    }
    catch (Throwable e) {
      if (VirtualStorageManager.isInsufficientStorage(e)) {
        // A locally-cached segment can still need room in the segment cache, e.g. to re-reserve parts of it that were
        // evicted since it was loaded. Treat it as not cached: loading it is subject to the usual rules, so a
        // load-ahead that finds no room is deferred and an on-demand one fails.
        log.debug(
            e,
            "No room in the segment cache to acquire cached segment[%s]; loading it instead.",
            loadableSegment.description()
        );
        return null;
      }
      throw e;
    }
    if (cachedSegment.isEmpty()) {
      return null;
    }
    return addLoadedSegment(loadableSegment, cachedSegment);
  }

  /**
   * Starts loading {@code nextSegment}. The returned acquisition's future is completed by {@link #onSegmentReady}, once
   * {@link #registerReadyCallback} has registered it.
   */
  @GuardedBy("this")
  private Acquisition loadSegment(final QueuedSegment nextSegment, final boolean loadahead)
  {
    final SettableFuture<NumberedReadableInput> future = SettableFuture.create();
    final AcquireSegmentAction acquireSegmentAction = nextSegment.segment().acquire(acquireMode);
    loadingSegments.put(acquireSegmentAction, new LoadingSegment(future, nextSegment.segment()));
    if (!acquireSegmentAction.isReady()) {
      // Count the file as active while it is fetched. An action that is ready already had nothing to fetch, so like a
      // cache hit, it stays pending until it is processed.
      nextSegment.segment().fileCounter().start();
    }
    return new Acquisition(nextSegment, future, acquireSegmentAction, loadahead, null);
  }

  /**
   * Wraps a segment acquired for {@code loadableSegment} in a {@link SegmentReferenceHolder}, tracked in
   * {@link #loadedSegments} so {@link #close()} releases it if it is never handed out, and returns the holder. Both
   * ways a segment becomes ready go through here: a cache hit in {@link #acquireIfCached} and a delivered load in
   * {@link #onSegmentReady}.
   */
  @GuardedBy("this")
  private SegmentReferenceHolder addLoadedSegment(
      final LoadableSegment loadableSegment,
      final Optional<Segment> segment
  )
  {
    final SegmentReferenceHolder holder = new SegmentReferenceHolder(
        new SegmentReference(loadableSegment.descriptor(), segment),
        loadableSegment.description(),
        loadableSegment.fileCounter()
    );
    loadedSegments.add(holder);
    return holder;
  }

  /**
   * The input to hand out for a loaded segment.
   */
  private static NumberedReadableInput inputOf(final int inputNumber, final SegmentReferenceHolder holder)
  {
    return new NumberedReadableInput(inputNumber, ReadableInput.segment(holder));
  }

  /**
   * Registers {@link #onSegmentReady} on the action of an acquisition that is a load. Must be called outside the queue
   * monitor as the callback fires inline for an already-ready action, and delivery must not run while holding the lock.
   */
  private void registerReadyCallback(final Acquisition acquisition)
  {
    final AcquireSegmentAction action = acquisition.action();
    if (action == null) {
      // A cache hit, which is ready already.
      return;
    }
    // addReadyCallback runs the callback inline for an action that is ready already, and lets anything it throws
    // escape. Track whether it started, so that is not mistaken for a failure to register: onSegmentReady claims the
    // action from loadingSegments before it can throw, which would look just like a load claimed elsewhere.
    final AtomicBoolean callbackStarted = new AtomicBoolean(false);
    try {
      action.addReadyCallback(
          () -> {
            callbackStarted.set(true);
            onSegmentReady(acquisition);
          }
      );
    }
    catch (Throwable e) {
      if (callbackStarted.get()) {
        throw e;
      }
      final boolean claimedElsewhere;
      synchronized (this) {
        // close() clears loadingSegments too, so this covers a load that close() claimed.
        claimedElsewhere = !loadingSegments.containsKey(action);
      }
      if (claimedElsewhere) {
        // close() or releaseSkippedInputs() claimed the action and closed it before we registered, and has failed its
        // future; nothing left to deliver.
        log.debug(e, "Load of segment[%s] was closed before it could be awaited.", acquisition.segment().description());
        return;
      }
      throw e;
    }
  }

  /**
   * Whether no remaining input can contribute, whatever its interval.
   */
  private boolean canSkipRemaining()
  {
    // If all of time can be skipped then no remaining input can contribute, whatever its interval.
    return inputPruner.canSkip(Intervals.ETERNITY);
  }

  /**
   * Delivery path for {@link #loadSegment} which transfers ownership of the acquired segment out of the handle and
   * into a {@link SegmentReferenceHolder}, then completes the future handed to the frame processor. The future is
   * completed OUTSIDE the queue monitor so downstream listeners never run while holding the queue lock; deliveries
   * racing {@link #close()} are arbitrated by a closed re-check plus {@link SettableFuture}'s behavior where the first
   * write wins (close() also fails in-flight futures but the losing write is a harmless no-op).
   * <p>
   * A load-ahead that is still pending when it is delivered is prefetched first (see {@link #startPrefetch}), and its
   * future completes once the prefetch is done (see {@link #deliverWhenPrefetchDone}), so that whoever gets it, a
   * caller that claimed it in the meantime included, finds the prefetch folded into the segment and done.
   * <p>
   * A load-ahead that fails for lack of room in the segment cache before it is handed out is deferred instead of
   * failed; see {@link #deferFailedLoadahead}.
   */
  private void onSegmentReady(final Acquisition acquisition)
  {
    final LoadableSegment loadableSegment = acquisition.segment();
    final AcquireSegmentAction acquireSegmentAction = acquisition.action();
    NumberedReadableInput input = null;
    PendingInput inputToPrefetch = null;
    Throwable failure = null;
    final SettableFuture<NumberedReadableInput> future;

    synchronized (this) {
      final LoadingSegment loadingSegment = loadingSegments.remove(acquireSegmentAction);
      future = loadingSegment == null ? null : loadingSegment.future();
      if (future == null) {
        // close() already processed this handle, closing it (and any delivered result) and failed the future; nothing
        // left to do.
        return;
      }
      // visible to close() as a mid-delivery future it must also fail
      inFlightDeliveries.add(future);
      // tracks the released result until ownership transfers to a SegmentReferenceHolder in loadedSegments. If a step
      // after release() throws while this is still non-null, we own the orphaned result and must close it (close on
      // the released action is a no-op, so closing the action alone would leak the segment and its folded holds).
      AcquireSegmentResult releasedResult = null;
      try {
        // Ownership transfer; the delivered segment's close releases everything the acquire placed, and release()
        // runs the producer's delivery-accounting hook.
        releasedResult = acquireSegmentAction.release();
        final SegmentReferenceHolder holder = addLoadedSegment(loadableSegment, releasedResult.getSegment());
        input = inputOf(acquisition.queued().inputNumber(), holder);
        // ownership is now with loadedSegments; close() will close the holder if it is never handed out
        releasedResult = null;
        if (acquisition.loadahead()) {
          // Load-ahead is working; stop backing off.
          loadaheadBackoff = 0;
        }
        final PendingInput pending = pendingNextInputs.get(future);
        if (pending != null) {
          // Not handed out yet (on-demand acquisitions never are pending).
          pending.holder = holder;
          inputToPrefetch = decidePrefetch(pending);
        }
      }
      catch (Throwable t) {
        failure = t;
        if (releasedResult != null) {
          // release() succeeded but a later step threw before ownership transferred; close the orphaned result so its
          // segment reference and folded cache holds are released rather than leaked.
          CloseableUtils.closeAndSuppressExceptions(
              releasedResult,
              e -> log.warn(e, "Failed to close acquired segment for segment[%s]", loadableSegment.description())
          );
        } else {
          // release() itself surfaced the producer's load failure; close the handle so it reaches a terminal state
          // (a no-op close of the null result for a failed load).
          CloseableUtils.closeAndSuppressExceptions(
              acquireSegmentAction,
              e -> log.warn(e, "Failed to close acquire action for segment[%s]", loadableSegment.description())
          );
          boolean deferred;
          try {
            deferred = deferFailedLoadahead(future, acquisition, t);
          }
          catch (Throwable deferralFailure) {
            // Could not defer, so the failure stands and fails the future below like any other failed load. This must
            // not escape else the future would never complete.
            if (deferralFailure != t) {
              t.addSuppressed(deferralFailure);
            }
            deferred = false;
          }
          if (deferred) {
            // The segment is back in loadableSegments; the future was never handed out, so it is simply dropped.
            inFlightDeliveries.remove(future);
            return;
          }
        }
        // The failure stands, so the segment will never be processed.
        loadableSegment.fileCounter().abandonIfActive();
      }
      if (failure != null) {
        final PendingInput pending = pendingNextInputs.get(future);
        if (pending != null) {
          // Not handed out yet: once its future fails below, it ranks first among the ready inputs.
          pending.loadFailed = true;
          pending.prefetchState = PrefetchState.NONE;
          rankedPendingInputs.add(pending);
        }
      }
    }

    if (failure != null) {
      future.setException(failure);
      synchronized (this) {
        inFlightDeliveries.remove(future);
      }
      return;
    }

    // Before the future completes, so that whoever gets the input finds the prefetch folded in and done. If close()
    // got there first, the holder has been drained and there is nothing to attach the prefetch to.
    final ListenableFuture<?> prefetchReady = inputToPrefetch == null ? null : startPrefetch(inputToPrefetch);
    deliverWhenPrefetchDone(future, input, prefetchReady);
  }

  /**
   * Completes {@code future} with {@code input} once {@code prefetchReady} is done, or right away if there is no
   * prefetch. The future stays in {@link #inFlightDeliveries} until then, so {@link #close()} fails it if the queue
   * closes first.
   */
  private void deliverWhenPrefetchDone(
      final SettableFuture<NumberedReadableInput> future,
      final NumberedReadableInput input,
      @Nullable final ListenableFuture<?> prefetchReady
  )
  {
    if (prefetchReady == null) {
      deliver(future, input);
    } else {
      // Runs inline if the prefetch is done already.
      prefetchReady.addListener(() -> deliver(future, input), MoreExecutors.directExecutor());
    }
  }

  /**
   * Completes {@code future} with {@code input}, or fails it if the queue has closed. The closed re-check only narrows
   * the race with {@link #close()}, which drains the holder; what is left of it is settled by
   * {@link SegmentReferenceHolder#getSegmentReferenceOnce()}: whichever of the consumer or close() takes the reference
   * first owns closing it, so the segment is never closed twice or leaked. Called outside the queue monitor, since
   * completing the future runs its listeners.
   */
  private void deliver(final SettableFuture<NumberedReadableInput> future, final NumberedReadableInput input)
  {
    final boolean queueClosed;
    synchronized (this) {
      queueClosed = closed;
    }
    if (queueClosed) {
      future.setException(DruidException.defensive("Input queue closed while segment load was in flight"));
    } else {
      future.set(input);
    }
    synchronized (this) {
      inFlightDeliveries.remove(future);
    }
  }

  /**
   * Whether a prefetch may be started for a load-ahead whose segment is delivered: there is a prefetcher, the input
   * is loaded and no prefetch has been decided for it, load-ahead is not backing off, and nothing is ruling the input
   * out. A load-ahead counts toward {@link #loadahead} already, so the budget does not come into it.
   */
  @GuardedBy("this")
  private boolean canStartPrefetch(final PendingInput input)
  {
    return prefetcher != null
           && !closed
           && loadaheadCooldown == 0
           && input.prefetchState == PrefetchState.NOT_STARTED
           && input.holder != null
           && !canSkipSegment(input.segment());
  }

  /**
   * Decides the prefetch of a load-ahead whose segment is delivered: marks it {@link PrefetchState#STARTING} and
   * returns it if {@link #canStartPrefetch} holds, else marks it {@link PrefetchState#NONE} and returns null. A
   * load-ahead that cannot be prefetched as it arrives is handed out without a prefetch, and is not reconsidered later,
   * which keeps {@link #nextPrefetchCandidate} to cached inputs.
   */
  @GuardedBy("this")
  @Nullable
  private PendingInput decidePrefetch(final PendingInput input)
  {
    if (canStartPrefetch(input)) {
      input.prefetchState = PrefetchState.STARTING;
      return input;
    }
    input.prefetchState = PrefetchState.NONE;
    return null;
  }

  /**
   * The next cached input to prefetch. This is the first pending input in hand-out order that was a cache hit at
   * {@link #acquireCachedInNextGroup()} and whose prefetch has not been decided yet, or null if there is none within
   * load-ahead reach, or the {@link #loadahead} budget is full. Load-aheads never show up here: their prefetch is
   * decided when they are delivered (see {@link #decidePrefetch}).
   * <p>
   * Only the first {@link #loadahead} pending inputs are within reach. That keeps prefetching to the inputs about to
   * be handed out, and keeps this walk short however many cached inputs are pending. Inputs that {@link #inputPruner}
   * rules out are marked so they are not considered again. Called with the queue open and load-ahead not backing off.
   */
  @GuardedBy("this")
  @Nullable
  private PendingInput nextPrefetchCandidate()
  {
    if (prefetcher == null || pendingLoadaheadCount >= loadahead) {
      return null;
    }
    int withinReach = loadahead;
    for (final PendingInput input : pendingNextInputs.values()) {
      if (withinReach-- == 0) {
        return null;
      }
      if (!input.cached || input.prefetchState != PrefetchState.NOT_STARTED) {
        continue;
      }
      if (canSkipSegment(input.segment())) {
        input.prefetchState = PrefetchState.NONE;
        continue;
      }
      return input;
    }
    return null;
  }

  /**
   * Starts the prefetch of a pending input marked {@link PrefetchState#STARTING} and folds it into the input's
   * segment, through {@link SegmentReferenceHolder#attachPrefetch}. Returns the future that completes once the
   * prefetch is done, or null if none was started. The input is then handed out without a prefetch, and its processor
   * loads what it reads on demand. An input whose delivery was complete already (see {@link PendingInput#handOut}) is
   * delivered again once the prefetch is done.
   * <p>
   * Called outside the queue monitor: starting a prefetch plans what to load from the segment's metadata, and
   * reserves room for it in the segment cache, which may evict.
   */
  @Nullable
  private ListenableFuture<?> startPrefetch(final PendingInput input)
  {
    final SegmentReferenceHolder holder = Objects.requireNonNull(input.holder, "holder");
    final SegmentPrefetcher segmentPrefetcher = Objects.requireNonNull(prefetcher, "prefetcher");
    ListenableFuture<?> prefetchReady = null;
    try {
      final SegmentReferenceHolder.PrefetchAttachment attachment = holder.attachPrefetch(
          segment -> {
            final CursorPrefetch prefetch =
                segmentPrefetcher.prefetch(input.queued.inputNumber(), segment, holder.getDescriptor());
            if (prefetch != null) {
              // Registered before anything else can see the prefetch, so it cannot have been closed yet. Fires inline
              // if the prefetch is done already, so lock order is: holder, then queue.
              prefetch.addReadyCallback(() -> onPrefetchReady(input, prefetch));
            }
            return prefetch;
          }
      );
      if (attachment == SegmentReferenceHolder.PrefetchAttachment.ATTACHED) {
        prefetchReady = holder.prefetchReadyFuture();
      }
    }
    catch (Throwable t) {
      synchronized (this) {
        onPrefetchFailure(input, t);
      }
    }

    final SettableFuture<NumberedReadableInput> handOut;
    synchronized (this) {
      finishPrefetchStart(input, prefetchReady);
      handOut = input.handOut;
    }
    if (handOut != null) {
      deliverWhenPrefetchDone(handOut, inputOf(input.queued.inputNumber(), holder), prefetchReady);
    }
    return prefetchReady;
  }

  /**
   * Records the outcome of {@link #startPrefetch} for an input. A cached segment counts toward {@link #loadahead} from
   * the moment its prefetch has started: counted here rather than when the start was decided, so that a start that
   * comes to nothing leaves the budget alone, which is safe because nothing else starts prefetches of cached segments
   * in between. A prefetch is a fetch, so it also counts the file as active, as {@link #loadSegment} does for a load.
   */
  @GuardedBy("this")
  private void finishPrefetchStart(final PendingInput input, @Nullable final ListenableFuture<?> prefetchReady)
  {
    if (prefetchReady != null) {
      input.prefetchState = PrefetchState.STARTED;
      input.segment().fileCounter().start();
      if (!input.counted && pendingNextInputs.get(input.future) == input) {
        input.counted = true;
        pendingLoadaheadCount++;
      }
    } else {
      input.prefetchState = PrefetchState.NONE;
    }
  }

  /**
   * Accounting for a prefetch that is done: a success means the segment cache has room, so load-ahead stops backing
   * off, and a failure for lack of room backs it off. Delivers nothing itself: the input is delivered by the listener
   * {@link #deliverWhenPrefetchDone} registered on {@link SegmentReferenceHolder#prefetchReadyFuture()}, which the
   * prefetch completes right after this callback.
   */
  private void onPrefetchReady(final PendingInput input, final CursorPrefetch prefetch)
  {
    Throwable failure = null;
    try {
      prefetch.get();
    }
    catch (AsyncResourceCanceledException e) {
      // Closed before it was done, by whoever closed the segment: it is no longer wanted.
      return;
    }
    catch (Throwable t) {
      failure = t;
    }
    synchronized (this) {
      if (failure == null) {
        input.prefetched = true;
        if (pendingNextInputs.get(input.future) == input) {
          rankedPendingInputs.add(input);
        }
        loadaheadBackoff = 0;
      } else {
        onPrefetchFailure(input, failure);
      }
    }
  }

  /**
   * Backs load-ahead off if a prefetch failed for lack of room in the segment cache, and logs the failure either way.
   * A failed prefetch is not fatal: the input is handed out without it, and its processor loads what it reads on
   * demand.
   */
  @GuardedBy("this")
  private void onPrefetchFailure(final PendingInput input, final Throwable failure)
  {
    final String description = input.segment().description();
    if (VirtualStorageManager.isInsufficientStorage(failure)) {
      backOffLoadahead();
      if (loggedPrefetchDeferral) {
        log.debug(
            failure,
            "No room in the segment cache to prefetch segment[%s]; backing off load-ahead for [%d] input(s).",
            description,
            loadaheadCooldown
        );
      } else {
        loggedPrefetchDeferral = true;
        log.noStackTrace().info(
            failure,
            "No room in the segment cache to prefetch segment[%s]; backing off load-ahead for [%d] input(s). "
            + "The segment is still processed, loading what it needs on demand, so this only means load-ahead is "
            + "backing off.",
            description,
            loadaheadCooldown
        );
      }
    } else if (loggedPrefetchFailure) {
      log.debug(failure, "Failed to prefetch segment[%s]; it is processed loading what it needs on demand.", description);
    } else {
      loggedPrefetchFailure = true;
      log.warn(
          failure,
          "Failed to prefetch segment[%s]; it is processed loading what it needs on demand. Further prefetch failures "
          + "are logged at debug level.",
          description
      );
    }
  }

  /**
   * Defers a load-ahead acquisition whose action failed for lack of room in the segment cache, provided it has not
   * been handed out yet (its future is still in {@link #pendingNextInputs}), so nobody is waiting on it: the
   * acquisition is abandoned, and the segment goes back to be tried again later. Returns whether it was deferred; if
   * not, the failure stands. The caller must have closed the failed action.
   * <p>
   * A load-ahead that was handed out before it failed is needed to make progress, so its failure is never deferred.
   * <p>
   * Throws if the deferral fails, e.g. if {@link LoadableSegment#abandonFailedAcquisition()} does. The future is still
   * in {@link #pendingNextInputs} then, so the caller fails it like any other failed load.
   */
  @GuardedBy("this")
  private boolean deferFailedLoadahead(
      final ListenableFuture<NumberedReadableInput> future,
      final Acquisition acquisition,
      final Throwable failure
  )
  {
    // There is no need to check for close(): the caller claimed this load from loadingSegments in the same monitor
    // hold, and close() clears both loadingSegments and pendingNextInputs.
    if (!acquisition.loadahead()
        || !pendingNextInputs.containsKey(future)
        || !VirtualStorageManager.isInsufficientStorage(failure)) {
      return false;
    }

    // The failed action handed out no segment, so the segment can be made acquirable again.
    acquisition.segment().abandonFailedAcquisition();
    acquisition.segment().fileCounter().defer();

    // Remove the future last, so that it is still pending if anything before this throws.
    deferLoadahead(acquisition.queued(), failure);
    removePendingInput(future);
    return true;
  }

  /**
   * Puts the segment of a load-ahead acquisition that found no room in the segment cache back into
   * {@link #loadableSegments}, and backs off load-ahead for a while unless a {@link #loadaheadCooldown} is running
   * already (see {@link #loadaheadBackoff}).
   * <p>
   * Load-ahead is speculative, so a full cache must not fail the query. The segment is tried again on a later
   * load-ahead opportunity, or acquired on demand by {@link #nextSegmentInput()} once nothing is pending. It goes back
   * to its own place in hand-out order (see {@link #requeue}) rather than onto the front: several load-aheads can be in
   * flight when the cache fills up, and their failures can arrive in any order. It is marked as deferred, which
   * {@link #selectPendingInput} takes into account once it is pending again. The count reported by {@link #remaining()}
   * is unaffected, since the segment merely moves back to where it came from.
   */
  @GuardedBy("this")
  private void deferLoadahead(final QueuedSegment segment, final Throwable e)
  {
    requeue(segment.asDeferred());
    backOffLoadahead();

    if (loggedLoadaheadDeferral) {
      log.debug(
          e,
          "No room in the segment cache to load segment[%s] ahead; backing off load-ahead for [%d] input(s).",
          segment.segment().description(),
          loadaheadCooldown
      );
    } else {
      loggedLoadaheadDeferral = true;
      log.noStackTrace().info(
          e,
          "No room in the segment cache to load segment[%s] ahead; backing off load-ahead for [%d] input(s). "
          + "Segments are still loaded on demand as they are needed, so this only means load-ahead is backing off.",
          segment.segment().description(),
          loadaheadCooldown
      );
    }
  }

  /**
   * Starts a {@link #loadaheadCooldown} of the next {@link #loadaheadBackoff} length, unless one is running already.
   */
  @GuardedBy("this")
  private void backOffLoadahead()
  {
    if (loadaheadCooldown == 0) {
      loadaheadBackoff = Math.min(MAX_LOADAHEAD_COOLDOWN, loadaheadBackoff == 0 ? 1 : loadaheadBackoff * 2);
      loadaheadCooldown = loadaheadBackoff;
    }
  }

  /**
   * Puts a segment that was taken from {@link #loadableSegments} back in its place, keeping the queue sorted by
   * {@link QueuedSegment#position()}. Segments are always taken from the front, so only segments deferred earlier can
   * come before it, and there are few of those: load-ahead keeps at most {@link #loadahead} acquisitions in flight.
   */
  @GuardedBy("this")
  private void requeue(final QueuedSegment segment)
  {
    final List<QueuedSegment> before = new ArrayList<>();
    while (!loadableSegments.isEmpty() && loadableSegments.peekFirst().position() < segment.position()) {
      before.add(loadableSegments.pollFirst());
    }
    loadableSegments.addFirst(segment);
    for (int i = before.size() - 1; i >= 0; i--) {
      loadableSegments.addFirst(before.get(i));
    }
  }

  /**
   * Acquires the next segment that {@link #inputPruner} does not rule out and adds its future to
   * {@link #pendingNextInputs}. Returns the acquisition, for the caller to pass to {@link #registerReadyCallback} once
   * outside the queue monitor, or null if no segment was acquired: either none remain, or the segment cache had no
   * room for the acquisition, in which case {@link #deferLoadahead} has put the segment back.
   */
  @GuardedBy("this")
  @Nullable
  private Acquisition addLoadaheadFuture()
  {
    if (canSkipRemaining()) {
      return null;
    }

    final QueuedSegment nextSegment = pollUnprunedSegment();
    if (nextSegment == null) {
      return null;
    }

    final Acquisition acquisition;
    try {
      acquisition = acquireSegment(nextSegment, true);
    }
    catch (Throwable e) {
      if (VirtualStorageManager.isInsufficientStorage(e)) {
        // acquire() leaves the segment unacquired when it throws, so it can go straight back into the queue.
        deferLoadahead(nextSegment, e);
        return null;
      }
      throw e;
    }
    putPendingInput(new PendingInput(nextSegment, acquisition.future(), false, acquisition.holder()));
    pendingLoadaheadCount++;
    return acquisition;
  }

  /**
   * Adds an input to {@link #pendingNextInputs}, keeping the map in hand-out order (see
   * {@link QueuedSegment#position()}) so that its head is the pending input to hand out first. Segments are acquired
   * from the front of {@link #loadableSegments}, so the new input normally comes after everything pending and goes at
   * the end. A deferred segment being retried comes before inputs acquired since it was deferred and goes in among
   * them.
   */
  @GuardedBy("this")
  private void putPendingInput(final PendingInput input)
  {
    final Map.Entry<ListenableFuture<NumberedReadableInput>, PendingInput> last = pendingNextInputs.lastEntry();
    if (last == null || last.getValue().queued.position() < input.queued.position()) {
      pendingNextInputs.put(input.future, input);
      return;
    }

    final List<PendingInput> inputs = new ArrayList<>(pendingNextInputs.values());
    pendingNextInputs.clear();
    boolean added = false;
    for (final PendingInput pending : inputs) {
      if (!added && input.queued.position() < pending.queued.position()) {
        pendingNextInputs.put(input.future, input);
        added = true;
      }
      pendingNextInputs.put(pending.future, pending);
    }
    if (!added) {
      pendingNextInputs.put(input.future, input);
    }
  }

  /**
   * Removes a future from {@link #pendingNextInputs}, keeping {@link #pendingLoadaheadCount} in step, and returns the
   * input it delivers.
   */
  @GuardedBy("this")
  private PendingInput removePendingInput(final ListenableFuture<NumberedReadableInput> future)
  {
    final PendingInput input = pendingNextInputs.remove(future);
    rankedPendingInputs.remove(input);
    if (input.counted) {
      pendingLoadaheadCount--;
    }
    return input;
  }

  /**
   * Drops every pending input, along with everything tracked about them ({@link #rankedPendingInputs},
   * {@link #pendingLoadaheadCount}), and returns them in hand-out order. Used when nothing more will be handed out:
   * the caller releases the returned inputs (see {@link #releaseSkippedInputs}), or on {@link #close()}, leaves
   * them to the loads and holders it releases itself.
   */
  @GuardedBy("this")
  private List<PendingInput> clearPendingInputs()
  {
    final List<PendingInput> inputs = new ArrayList<>(pendingNextInputs.values());
    pendingNextInputs.clear();
    rankedPendingInputs.clear();
    pendingLoadaheadCount = 0;
    return inputs;
  }

  /**
   * Releases pending inputs that will never be handed out for processing. Loads still in progress are canceled, and
   * loaded inputs are released, which cancels a prefetch under way for them. An input that is mid-delivery (claimed
   * from {@link #loadingSegments} by {@link #onSegmentReady} but not yet loaded) is left for {@link #close()}; this is
   * a conscious decision to avoid complexity for what is a sliver of a race.
   * <p>
   * Called outside the queue monitor, because canceling a load can run its canceler and releasing a segment can take
   * cache locks.
   */
  private void releaseSkippedInputs(final List<PendingInput> skippedInputs)
  {
    if (skippedInputs.isEmpty()) {
      return;
    }

    final Set<ListenableFuture<NumberedReadableInput>> pendingSkips = Sets.newIdentityHashSet();
    final List<SegmentReferenceHolder> holdersToRelease = new ArrayList<>();
    for (final PendingInput input : skippedInputs) {
      // Never processed, whether its load is done, in flight, or failed.
      input.segment().fileCounter().skip();
      if (input.holder != null) {
        // Loaded, whether or not its delivery has completed (it has not while a prefetch is under way). Nobody else
        // has the holder: the input was never handed out.
        holdersToRelease.add(input.holder);
      } else {
        pendingSkips.add(input.future);
      }
    }
    final Map<AcquireSegmentAction, SettableFuture<NumberedReadableInput>> loadsToCancel = new LinkedHashMap<>();

    synchronized (this) {
      final Iterator<Map.Entry<AcquireSegmentAction, LoadingSegment>> iterator = loadingSegments.entrySet().iterator();
      while (iterator.hasNext()) {
        final Map.Entry<AcquireSegmentAction, LoadingSegment> entry = iterator.next();
        if (pendingSkips.remove(entry.getValue().future())) {
          loadsToCancel.put(entry.getKey(), entry.getValue().future());
          iterator.remove();
        }
      }
    }

    // Cancel all pending segment loads in segments that have been skipped.
    for (final Map.Entry<AcquireSegmentAction, SettableFuture<NumberedReadableInput>> entry : loadsToCancel.entrySet()) {
      closeLoadingSegment(entry.getKey());
      entry.getValue().setException(DruidException.defensive("Segment load canceled because its input was skipped"));
    }

    // Lastly, release the loaded segments that were skipped. A failed load has no holder and closed its handle in
    // onSegmentReady already, so there is nothing to release for it.
    for (final SegmentReferenceHolder holder : holdersToRelease) {
      releaseLoadedSegment(holder);
    }
  }

  /**
   * Removes {@code holder} from {@link #loadedSegments} and closes its segment, unless {@link #close()} claimed it
   * first.
   */
  private void releaseLoadedSegment(final SegmentReferenceHolder holder)
  {
    synchronized (this) {
      loadedSegments.remove(holder);
    }
    closeLoadedSegment(holder);
  }

  /**
   * Closes a load that has not been delivered: closing a NEW handle runs its canceler (aborting the load), and closing
   * a ready but unclaimed handle (its ready callback hasn't reached the queue monitor yet) closes the delivered result.
   * The caller must have claimed the handle's entry from {@link #loadingSegments}, and is responsible for failing its
   * future. Called outside the queue monitor.
   */
  private static void closeLoadingSegment(final AcquireSegmentAction acquireSegmentAction)
  {
    CloseableUtils.closeAndSuppressExceptions(
        acquireSegmentAction,
        // AcquireSegmentAction currently doesn't have a meaningful toString method, so if this message
        // ever actually gets logged, it won't mention the specific segment that had a problem. Perhaps
        // one day this will change.
        e -> log.warn(e, "Failed to close loadingSegment[%s]", acquireSegmentAction)
    );
  }

  /**
   * Claims the segment reference from {@code holder} and closes it, which also closes a prefetch folded into it. Does
   * nothing if the reference was already claimed, by a caller it was handed out to or by another release path, so the
   * segment is closed exactly once. Called outside the queue monitor.
   */
  private static void closeLoadedSegment(final SegmentReferenceHolder holder)
  {
    final SegmentReference ref = holder.getSegmentReferenceOnce();
    if (ref != null) {
      holder.fileCounter().abandonIfActive();
      CloseableUtils.closeAndSuppressExceptions(
          ref,
          e -> log.warn(e, "Failed to close loadedSegment[%s]", ref.getSegmentDescriptor())
      );
    }
  }

  /**
   * Returns the comparator that sorts intervals into {@code timeOrder}, so intervals that can hold the best rows come
   * first. Intervals compare equal when they bound their best possible row at the same time. With {@link Order#NONE},
   * every pair compares equal, so {@link #selectPendingInput()} may hand out any loaded input first.
   */
  private static Comparator<Interval> makeIntervalOrder(final Order timeOrder)
  {
    return switch (timeOrder) {
      case ASCENDING -> Comparator.comparingLong(Interval::getStartMillis);
      case DESCENDING -> Comparator.comparingLong(Interval::getEndMillis).reversed();
      case NONE -> (_, _) -> 0;
    };
  }

  @Override
  public void close()
  {
    final List<AcquireSegmentAction> handlesToClose;
    final List<SegmentReferenceHolder> holdersToDrain;
    final List<SettableFuture<NumberedReadableInput>> futuresToFail;

    // Snapshot and clear everything under the monitor, but do the actual closing OUTSIDE it: closing a handle can
    // synchronously run its canceler (a deferred acquire's canceler takes its own stage lock and may complete the
    // handle), and holding the queue monitor across that work would stall every concurrent delivery and nextInput()
    // call behind it. Clearing the loading map first means a late-arriving onSegmentReady finds no entry
    // (future == null) and returns without touching queue state.
    synchronized (this) {
      closed = true;
      readablePartitions.clear();
      queryableServers.clear();
      loadableSegments.clear();

      handlesToClose = new ArrayList<>(loadingSegments.size());
      futuresToFail = new ArrayList<>(loadingSegments.size());
      for (Map.Entry<AcquireSegmentAction, LoadingSegment> entry : loadingSegments.entrySet()) {
        handlesToClose.add(entry.getKey());
        futuresToFail.add(entry.getValue().future());
        entry.getValue().segment().fileCounter().abandonIfActive();
      }
      loadingSegments.clear();

      // Also fail deliveries that are mid-completion (removed from loadingSegments but not yet completed)
      futuresToFail.addAll(inFlightDeliveries);

      holdersToDrain = new ArrayList<>(loadedSegments);
      loadedSegments.clear();

      // Drop loadahead futures that were never handed out: their loads are covered by the closing/failing here, and
      // handing them out after close would deliver holders this close() is draining. Also keeps remaining()
      // reporting 0 after close.
      clearPendingInputs();
    }

    // Cancel all pending segment loads.
    for (final AcquireSegmentAction acquireSegmentAction : handlesToClose) {
      closeLoadingSegment(acquireSegmentAction);
    }

    // Close all segments that have been loaded and not yet transferred to callers. (Segments transferred to
    // callers must be closed by the callers.) Draining a holder waits for a prefetch that is being attached to it,
    // then closes the prefetch along with the segment.
    for (final SegmentReferenceHolder referenceHolder : holdersToDrain) {
      closeLoadedSegment(referenceHolder);
    }

    // Explicitly fail the futures of the loads we just canceled. Closing a handle fires its pending ready callback,
    // but that callback finds its entry already claimed from loadingSegments above and returns without completing the
    // future, so without this the frame processors awaiting these futures would hang forever.
    for (final SettableFuture<NumberedReadableInput> future : futuresToFail) {
      future.setException(DruidException.defensive("Input queue closed while segment load was in flight"));
    }
  }

  /**
   * A {@link ReadableInput} along with the input number it came from.
   */
  public record NumberedReadableInput(int inputNumber, ReadableInput input)
  {
  }

  /**
   * Where a pending input stands with respect to prefetching; see {@link PendingInput#prefetchState}.
   */
  private enum PrefetchState
  {
    /**
     * No prefetch has been decided for the input: a cached input not yet within load-ahead reach (see
     * {@link #nextPrefetchCandidate}), or a load-ahead whose segment is not delivered yet (see {@link #decidePrefetch}).
     */
    NOT_STARTED,

    /**
     * {@link #startPrefetch} is under way for the input, outside the queue monitor.
     */
    STARTING,

    /**
     * A prefetch is folded into the input's segment, and the input is handed out once it is done.
     */
    STARTED,

    /**
     * The input will not be prefetched: there was nothing to prefetch, the prefetch could not be started, its load
     * failed, or it is ruled out by {@link #inputPruner}.
     */
    NONE
  }

  /**
   * A segment in {@link #pendingNextInputs}, keyed there by {@link #future}. All fields are guarded by the queue
   * monitor.
   * <p>
   * Cached segments come from {@link #acquireCachedInNextGroup()} and are marked accordingly so consumers are aware
   * of how the segment was acquired. The others were acquired by load-ahead, and count toward {@link #loadahead}; a
   * cached segment counts too once a prefetch has been started for it (see {@link #finishPrefetchStart}).
   */
  private static final class PendingInput
  {
    /**
     * The segment, as it was taken from {@link #loadableSegments}.
     */
    final QueuedSegment queued;

    /**
     * Future of the segment's acquisition, which keys the input in {@link #pendingNextInputs}, and is handed out for
     * the segment unless {@link #handOut} is set.
     */
    final ListenableFuture<NumberedReadableInput> future;

    /**
     * Future handed out for the segment instead of {@link #future} when a prefetch was started for it after
     * {@link #future} completed, as happens for a cached segment: completes once the prefetch is done. (A load that is
     * prefetched as it is delivered needs none, since {@link #future} itself completes once the prefetch is done.)
     */
    @Nullable
    SettableFuture<NumberedReadableInput> handOut;

    /**
     * Whether the segment was acquired as a cache hit by {@link #acquireCachedInNextGroup()}.
     */
    final boolean cached;

    /**
     * Whether the input counts toward {@link #loadahead}; see {@link #pendingLoadaheadCount}.
     */
    boolean counted;

    /**
     * Holder of the loaded segment, once it is loaded: set at creation for a cache hit, by {@link #onSegmentReady}
     * for a load. Null while loading, and for a failed load.
     */
    @Nullable
    SegmentReferenceHolder holder;

    /**
     * Whether the load failed before the input was handed out, other than for lack of room (which defers the segment
     * instead): the input is handed out as a failed future, and ranks first among the ready inputs (see
     * {@link #handOutRank}).
     */
    boolean loadFailed;

    PrefetchState prefetchState = PrefetchState.NOT_STARTED;

    /**
     * Whether the prefetch succeeded. Set before the input is handed out; see {@link #handOutRank}.
     */
    boolean prefetched;

    PendingInput(
        final QueuedSegment queued,
        final ListenableFuture<NumberedReadableInput> future,
        final boolean cached,
        @Nullable final SegmentReferenceHolder holder
    )
    {
      this.queued = queued;
      this.future = future;
      this.cached = cached;
      this.counted = !cached;
      this.holder = holder;
    }

    LoadableSegment segment()
    {
      return queued.segment();
    }

    Interval interval()
    {
      return segment().descriptor().getInterval();
    }

    /**
     * The future to hand out for the segment; see {@link #handOut}.
     */
    ListenableFuture<NumberedReadableInput> handOutFuture()
    {
      return handOut != null ? handOut : future;
    }

    /**
     * Whether the input can be handed out without making the caller wait: it is loaded, or its load failed, and any
     * prefetch started for it is done.
     */
    boolean isReadyToHandOut()
    {
      return handOutFuture().isDone();
    }
  }

  /**
   * A segment acquisition started under the queue monitor by {@link #acquireSegment}. Unless it was a cache hit, it has
   * an {@link #action} whose ready callback {@link #registerReadyCallback} registers once outside the monitor.
   *
   * @param queued    the segment, as it was taken from {@link #loadableSegments}
   * @param future    future to hand out for the segment
   * @param action    the load, or null for a cache hit
   * @param loadahead whether this is a load-ahead acquisition rather than an on-demand one
   * @param holder    holder of the acquired segment for a cache hit, or null for a load, whose holder
   *                  {@link #onSegmentReady} creates once the load is delivered
   */
  private record Acquisition(
      QueuedSegment queued,
      ListenableFuture<NumberedReadableInput> future,
      @Nullable AcquireSegmentAction action,
      boolean loadahead,
      @Nullable SegmentReferenceHolder holder
  )
  {
    LoadableSegment segment()
    {
      return queued.segment();
    }
  }

  /**
   * A segment in {@link #loadingSegments}.
   *
   * @param future  future that the load's delivery (or failure) completes
   * @param segment the segment being loaded
   */
  private record LoadingSegment(SettableFuture<NumberedReadableInput> future, LoadableSegment segment)
  {
  }

  /**
   * An item that is yet to be turned into a {@link ReadableInput}, along with the input number it came from.
   */
  private record NumberedItem<T>(int inputNumber, T item)
  {
  }

  /**
   * A segment in {@link #loadableSegments}, along with the input number it came from.
   *
   * @param position position of the segment in hand-out order: its index in {@link #loadableSegments} as built by the
   *                 constructor. Lets {@link #requeue} and {@link #putPendingInput} put a segment back in its place.
   * @param deferred whether a load-ahead acquisition of the segment was deferred for lack of room in the segment
   *                 cache (see {@link #deferLoadahead}), in which case it is acquired again later, as a retry.
   */
  private record QueuedSegment(int position, int inputNumber, LoadableSegment segment, boolean deferred)
  {
    QueuedSegment asDeferred()
    {
      return new QueuedSegment(position, inputNumber, segment, true);
    }
  }
}
