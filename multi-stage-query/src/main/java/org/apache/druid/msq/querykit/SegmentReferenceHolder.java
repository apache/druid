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

import com.google.common.base.Preconditions;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.Unit;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.segment.CursorPrefetch;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentReference;

import javax.annotation.Nullable;
import java.util.Optional;
import java.util.function.Function;

/**
 * Holds a {@link SegmentReference} and ensures it is only retrieved one time. Whoever successfully retrieves it
 * from {@link #getSegmentReferenceOnce()} is responsible for closing it.
 * <p>
 * The reference may have a {@link CursorPrefetch} folded into it by {@link #attachPrefetch}, which loads the parts of
 * a partially loaded segment that its processor will read, ahead of it. {@link ReadableInputQueue} hands the segment
 * out once {@link #prefetchReadyFuture()} completes, so the processor builds its cursor over a segment whose prefetch
 * is done, and closing the reference closes the prefetch along with the segment.
 */
public class SegmentReferenceHolder
{
  /**
   * Outcome of {@link #attachPrefetch}.
   */
  public enum PrefetchAttachment
  {
    /**
     * A prefetch was started and folded into the held reference: closing the segment now closes the prefetch too, and
     * {@link #prefetchReadyFuture()} reports when the prefetch is done.
     */
    ATTACHED,

    /**
     * No prefetch was started, because the prefetch function returned null for the held segment, or because the held
     * reference has no segment (a missing segment). The reference is unchanged.
     */
    NONE,

    /**
     * No prefetch was started, because {@link #getSegmentReferenceOnce()} had already handed the reference out, so
     * this holder no longer holds a segment to fold a prefetch into. The prefetch function was not called.
     */
    NOT_HELD
  }

  @GuardedBy("this")
  @Nullable
  private SegmentReference segmentReference;

  /**
   * Set once, by {@link #attachPrefetch} under the monitor; volatile so that {@link #prefetchReadyFuture()} can read
   * it without the monitor, which {@link ReadableInputQueue} does while holding its own, in the reverse of the order
   * in which {@link #attachPrefetch} takes the two (a prefetch that is done right away reports to the queue from
   * inside the prefetch function).
   */
  @Nullable
  private volatile SettableFuture<Unit> prefetchReady;

  @Nullable
  private final String description;
  private final SegmentDescriptor descriptor;

  public SegmentReferenceHolder(
      SegmentReference segmentReference,
      @Nullable String description
  )
  {
    this.segmentReference = Preconditions.checkNotNull(segmentReference, "segmentReference");
    this.descriptor = segmentReference.getSegmentDescriptor();
    this.description = description;
  }

  /**
   * Called by the caller to return the {@link SegmentReference}. Works only one time. Subsequent calls return null.
   * If this method returns nonnull, the caller is responsible for closing the returned {@link SegmentReference}.
   */
  @Nullable
  public synchronized SegmentReference getSegmentReferenceOnce()
  {
    final SegmentReference reference = segmentReference;
    segmentReference = null;
    return reference;
  }

  /**
   * Starts a prefetch for the held segment and folds it into the reference: the segment from
   * {@link #getSegmentReferenceOnce()} then closes the prefetch along with itself, and {@link #prefetchReadyFuture()}
   * completes once the prefetch is done, whether it succeeded, failed, or was canceled by closing the segment early.
   * <p>
   * The prefetch function is called with the held segment, under this holder's monitor: the reference cannot be
   * retrieved, and the segment cannot be closed by whoever would retrieve it, until it returns. It should therefore
   * not block, and must not retrieve the reference itself. If it throws, nothing changes and the throwable propagates.
   * May be called at most once per holder.
   *
   * @return what happened; see {@link PrefetchAttachment}
   */
  public synchronized PrefetchAttachment attachPrefetch(final Function<Segment, CursorPrefetch> prefetchFn)
  {
    if (prefetchReady != null) {
      throw DruidException.defensive("Segment[%s] has a prefetch attached already", descriptor);
    }
    if (segmentReference == null) {
      return PrefetchAttachment.NOT_HELD;
    }
    final Optional<Segment> segment = segmentReference.getSegmentReference();
    if (segment.isEmpty()) {
      return PrefetchAttachment.NONE;
    }
    final CursorPrefetch prefetch = prefetchFn.apply(segment.get());
    if (prefetch == null) {
      return PrefetchAttachment.NONE;
    }
    final SettableFuture<Unit> ready = SettableFuture.create();
    // The prefetch was created by the function just now, so it is open and the callback can be registered. It fires
    // inline if the prefetch is done already.
    prefetch.addReadyCallback(() -> ready.set(Unit.instance()));
    segmentReference = new SegmentReference(descriptor, Optional.of(new PrefetchedSegment(segment.get(), prefetch)));
    prefetchReady = ready;
    return PrefetchAttachment.ATTACHED;
  }

  /**
   * Future that completes once the prefetch attached by {@link #attachPrefetch} is done, whatever its outcome, or null
   * if none is attached. {@link ReadableInputQueue} awaits it before handing the segment out, so the processor's
   * cursor build finds what the prefetch loaded resident; the processor builds its cursor all the same if the prefetch
   * failed, loading on demand.
   */
  @Nullable
  public ListenableFuture<Unit> prefetchReadyFuture()
  {
    return prefetchReady;
  }

  /**
   * Same as the descriptor from {@link #getSegmentReferenceOnce()}, except this method returns nonnull even if
   * {@link #getSegmentReferenceOnce()} returns null.
   */
  public SegmentDescriptor getDescriptor()
  {
    return descriptor;
  }

  /**
   * User-oriented description, suitable for inclusion in error messages.
   */
  @Nullable
  public String description()
  {
    return description;
  }
}
