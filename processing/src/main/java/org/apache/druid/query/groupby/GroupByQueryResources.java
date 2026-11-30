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

package org.apache.druid.query.groupby;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.collect.Utils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.segment.Segment;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * This class contains resources required for a groupBy query execution.
 * Currently, it contains only merge buffers, but any additional resources can be added in the future.
 *
 * It contains merge buffers for the execution of
 * a) {@link GroupByQueryQueryToolChest#mergeResults(QueryRunner)} - Required for merging the results of the subqueries
 *    and the subtotals.
 * b) {@link org.apache.druid.query.groupby.epinephelinae.GroupByMergingQueryRunner} - Required for merging the results
 *    of the individual runners created by {@link GroupByQueryRunnerFactory#createRunner(Segment)}
 *
 * The resources should be acquired once throughout the execution of the query (with caveats such as union being treated
 * as separate queries on the data servers) or it should release all the resources before re-acquiring them (if needed),
 * to prevent deadlocks.
 */
public class GroupByQueryResources implements Closeable
{
  private static final Logger log = new Logger(GroupByQueryResources.class);

  private static final int MAX_MERGE_BUFFER_NUM_WITHOUT_SUBTOTAL = 2;

  private static int countRequiredMergeBufferNumWithoutSubtotal(Query query, int foundNum)
  {
    // Note: A broker requires merge buffers for processing the groupBy layers beyond the inner-most one.
    // For example, the number of required merge buffers for a nested groupBy (groupBy -> groupBy -> table) is 1.
    // If the broker processes an outer groupBy which reads input from an inner groupBy,
    // it requires two merge buffers for inner and outer groupBys to keep the intermediate result of inner groupBy
    // until the outer groupBy processing completes.
    // This is same for subsequent groupBy layers, and thus the maximum number of required merge buffers becomes 2.

    final DataSource dataSource = query.getDataSource();
    if (foundNum == MAX_MERGE_BUFFER_NUM_WITHOUT_SUBTOTAL + 1 || !(dataSource instanceof QueryDataSource)) {
      return foundNum - 1;
    } else {
      return countRequiredMergeBufferNumWithoutSubtotal(((QueryDataSource) dataSource).getQuery(), foundNum + 1);
    }
  }

  private static int numMergeBuffersNeededForSubtotalsSpec(GroupByQuery query)
  {
    List<List<String>> subtotalSpecs = query.getSubtotalsSpec();
    final DataSource dataSource = query.getDataSource();
    int numMergeBuffersNeededForSubQuerySubtotal = 0;
    if (dataSource instanceof QueryDataSource) {
      Query<?> subQuery = ((QueryDataSource) dataSource).getQuery();
      if (subQuery instanceof GroupByQuery) {
        numMergeBuffersNeededForSubQuerySubtotal = numMergeBuffersNeededForSubtotalsSpec((GroupByQuery) subQuery);
      }

    }
    if (subtotalSpecs == null || subtotalSpecs.size() == 0) {
      return numMergeBuffersNeededForSubQuerySubtotal;
    }

    List<String> queryDimOutputNames = query.getDimensions().stream().map(DimensionSpec::getOutputName).collect(
        Collectors.toList());
    for (List<String> subtotalSpec : subtotalSpecs) {
      if (!Utils.isPrefix(subtotalSpec, queryDimOutputNames)) {
        return 2;
      }
    }

    return Math.max(1, numMergeBuffersNeededForSubQuerySubtotal);
  }

  /**
   * Counts the number of merge buffers required for {@link GroupByQueryQueryToolChest#mergeResults}. For a given query,
   * it is dependent on the structure of the group by query.
   */
  @VisibleForTesting
  public static int countRequiredMergeBufferNumForToolchestMerge(GroupByQuery query)
  {
    return countRequiredMergeBufferNumWithoutSubtotal(query, 1) + numMergeBuffersNeededForSubtotalsSpec(query);
  }

  /**
   * Count the number of merge buffers required for {@link org.apache.druid.query.groupby.epinephelinae.GroupByMergingQueryRunner}
   * It can be either 1 or 2, depending on the query's config
   */
  public static int countRequiredMergeBufferNumForMergingQueryRunner(GroupByQueryConfig config, GroupByQuery query)
  {
    GroupByQueryConfig querySpecificConfig = config.withOverrides(query);
    return querySpecificConfig.getNumParallelCombineThreads() > 1 ? 2 : 1;
  }

  private final Object lock = new Object();

  @GuardedBy("lock")
  private final Deque<ReferenceCountingResourceHolder<ByteBuffer>> toolchestMergeBuffers = new ArrayDeque<>();

  @GuardedBy("lock")
  private final Deque<ReferenceCountingResourceHolder<ByteBuffer>> mergingQueryRunnerMergeBuffers = new ArrayDeque<>();

  private final List<ReferenceCountingResourceHolder<ByteBuffer>> toolchestGlobalHolders = new ArrayList<>();

  private final int numMergingQueryRunnerMergeBuffers;

  // written under the lock, read without it by the per-row check of running tasks
  private volatile boolean closed = false;

  // returns to the global pool still outstanding after close(): one per buffer in use, plus one for close() itself.
  // The release actions run when it reaches zero.
  @GuardedBy("lock")
  private int numNotInPool = 0;

  // closed, and every buffer is back in the global pool
  @GuardedBy("lock")
  private boolean released = false;

  @GuardedBy("lock")
  private final List<Runnable> releaseActions = new ArrayList<>();

  public GroupByQueryResources(
      @Nullable List<ReferenceCountingResourceHolder<ByteBuffer>> toolchestMergeBuffersHolders,
      @Nullable List<ReferenceCountingResourceHolder<ByteBuffer>> mergingQueryRunnerMergeBuffersHolders
  )
  {
    if (toolchestMergeBuffersHolders != null) {
      toolchestMergeBuffers.addAll(toolchestMergeBuffersHolders);
      toolchestGlobalHolders.addAll(toolchestMergeBuffersHolders);
    }
    if (mergingQueryRunnerMergeBuffersHolders != null) {
      mergingQueryRunnerMergeBuffers.addAll(mergingQueryRunnerMergeBuffersHolders);
    }
    this.numMergingQueryRunnerMergeBuffers = mergingQueryRunnerMergeBuffers.size();
  }

  /**
   * Returns a merge buffer associate with the {@link GroupByQueryQueryToolChest#mergeResults}
   */
  @SuppressWarnings("GuardedBy") // final deque; getMergeBuffer() and returnMergeBuffer() use it only under the lock
  public ResourceHolder<ByteBuffer> getToolchestMergeBuffer()
  {
    return getMergeBuffer(toolchestMergeBuffers, false);
  }

  /**
   * Returns a merge buffer associated with the {@link org.apache.druid.query.groupby.epinephelinae.GroupByMergingQueryRunner}
   */
  @SuppressWarnings("GuardedBy") // final deque; getMergeBuffer() and returnMergeBuffer() use it only under the lock
  public ResourceHolder<ByteBuffer> getMergingQueryRunnerMergeBuffer()
  {
    return getMergeBuffer(mergingQueryRunnerMergeBuffers, true);
  }

  /**
   * Returns the number of the currently unused merge buffers reserved for {@link org.apache.druid.query.groupby.epinephelinae.GroupByMergingQueryRunner}
   */
  public int getNumMergingQueryRunnerMergeBuffers()
  {
    synchronized (lock) {
      return mergingQueryRunnerMergeBuffers.size();
    }
  }

  /**
   * Whether {@link #close()} was called. Long-running tasks of the query check this to stop early; it covers tasks that
   * miss the interrupt sent when the query is cancelled.
   */
  public boolean isClosed()
  {
    return closed;
  }

  /**
   * Get a merge buffer from the pre-acquired resources.
   *
   * @param releaseDeferredOnClose whether a buffer still checked out at {@link #close()} stays out of the global pool
   *                               until it is returned. True for buffers that processing tasks write to; false for
   *                               toolchest buffers, which are used only on the query's own thread and are released
   *                               by close() whether returned or not.
   */
  private ResourceHolder<ByteBuffer> getMergeBuffer(
      Deque<ReferenceCountingResourceHolder<ByteBuffer>> acquiredBufferPool,
      boolean releaseDeferredOnClose
  )
  {
    final ReferenceCountingResourceHolder<ByteBuffer> holder;
    final ByteBuffer buffer;
    synchronized (lock) {
      if (closed) {
        throw DruidException.defensive("Query resources are already closed.");
      }
      if (acquiredBufferPool.isEmpty()) {
        throw DruidException.defensive("Insufficient free merge buffers present.");
      }
      holder = acquiredBufferPool.pop();
      buffer = holder.get();
    }
    return new ResourceHolder<>()
    {
      private final AtomicBoolean returned = new AtomicBoolean(false);

      @Override
      public ByteBuffer get()
      {
        return buffer;
      }

      @Override
      public void close()
      {
        // a second close() would return the buffer again, possibly while a later checkout of the same buffer still
        // uses it: to these resources twice, or to the global pool once these resources are closed
        if (!returned.compareAndSet(false, true)) {
          log.warn(new ISE("Merge buffer was already returned"), "Ignoring a second close() of a merge buffer holder");
          return;
        }
        returnMergeBuffer(acquiredBufferPool, holder, releaseDeferredOnClose);
      }
    };
  }

  private void returnMergeBuffer(
      Deque<ReferenceCountingResourceHolder<ByteBuffer>> acquiredBufferPool,
      ReferenceCountingResourceHolder<ByteBuffer> holder,
      boolean releaseDeferredOnClose
  )
  {
    synchronized (lock) {
      if (!closed) {
        acquiredBufferPool.add(holder);
        return;
      }
      if (!releaseDeferredOnClose) {
        // close() already released it to the global pool
        return;
      }
    }
    // the query was closed while this buffer was still referenced, e.g. by a processing task of a cancelled query that
    // had not stopped yet. Nothing references it any more, so it is safe to reuse now.
    log.debug("Releasing merge buffer that was still in use when its query was closed");
    try {
      holder.close();
    }
    finally {
      markBackInPool().forEach(GroupByQueryResources::runReleaseAction);
    }
  }

  /**
   * Counts one buffer as back in the global pool, and returns the release actions to run if it was the last one. A
   * buffer whose release failed counts too, otherwise the actions would never run.
   */
  private List<Runnable> markBackInPool()
  {
    synchronized (lock) {
      if (--numNotInPool > 0) {
        return List.of();
      }
      released = true;
      final List<Runnable> actions = new ArrayList<>(releaseActions);
      releaseActions.clear();
      return actions;
    }
  }

  /**
   * Runs {@code action} once these resources are closed and every merge buffer they handed out has come back: right
   * away if that has already happened, otherwise on the thread that returns the last buffer.
   *
   * Tasks of a cancelled or timed-out query can still be running after {@link #close()}, and they record per-query
   * statistics, for example when their grouper closes, before they give their buffers back. Anything that reads that
   * state, such as folding the statistics into the totals, belongs here rather than next to {@link #close()}.
   */
  public void runWhenReleased(Runnable action)
  {
    synchronized (lock) {
      if (!released) {
        releaseActions.add(action);
        return;
      }
    }
    runReleaseAction(action);
  }

  private static void runReleaseAction(Runnable action)
  {
    // may run on a processing thread as part of returning a buffer; a failure here must not affect that task
    try {
      action.run();
    }
    catch (Throwable t) {
      log.error(t, "Failed to run an action waiting for the release of query resources");
    }
  }

  /**
   * Closes the query resource, releasing the acquired merge buffers back into the global merging pool from where all
   * the merge buffers are acquired.
   *
   * A buffer handed out by {@link #getMergingQueryRunnerMergeBuffer()} and not returned yet is still in use, for
   * example by a processing task of a cancelled or timed-out query that has not stopped yet. Such a buffer is released
   * when its holder is closed, which may happen after this method returns. Releasing it earlier would let the next
   * query receive a buffer that is still being written.
   *
   * Toolchest buffers are released here even if not returned. They are used only on the query's own thread, so nothing
   * writes to them once the query is closed, and a holder that was never closed, for example after a failure on an
   * error path, would otherwise keep its buffer out of the pool for good.
   */
  @Override
  public void close()
  {
    final List<ReferenceCountingResourceHolder<ByteBuffer>> toRelease = new ArrayList<>();
    final int numToolchestNotReturned;
    final int numInUse;
    synchronized (lock) {
      if (closed) {
        log.warn("Query resources are already closed");
        return;
      }
      closed = true;
      numToolchestNotReturned = toolchestGlobalHolders.size() - toolchestMergeBuffers.size();
      toRelease.addAll(toolchestGlobalHolders);
      toolchestMergeBuffers.clear();
      toRelease.addAll(mergingQueryRunnerMergeBuffers);
      numInUse = numMergingQueryRunnerMergeBuffers - mergingQueryRunnerMergeBuffers.size();
      mergingQueryRunnerMergeBuffers.clear();
      // plus one for the idle buffers released below, so the actions cannot run before close() has released them
      numNotInPool = numInUse + 1;
    }

    if (numToolchestNotReturned > 0) {
      log.warn(
          "[%d] toolchest merge buffers were not returned before their query was closed; releasing them",
          numToolchestNotReturned
      );
    }
    if (numInUse > 0) {
      log.info(
          "[%d] merge buffers are still in use after their query was closed; they go back to the pool when released",
          numInUse
      );
    }

    // release every buffer even if one fails, so a single failure does not keep the others out of the pool
    RuntimeException failure = null;
    for (ReferenceCountingResourceHolder<ByteBuffer> holder : toRelease) {
      try {
        holder.close();
      }
      catch (RuntimeException e) {
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    markBackInPool().forEach(GroupByQueryResources::runReleaseAction);
    if (failure != null) {
      throw failure;
    }
  }
}
