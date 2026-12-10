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

package org.apache.druid.segment.realtime.appenderator;

import com.google.common.collect.Sets;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import org.apache.druid.segment.realtime.FireHydrant;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Limits how many groups of in-memory indexes handed over to persists may stay open, including the indexes that
 * queries keep open after the persist swapped them out. A group holds one slot until every index of it is closed.
 */
public class SwappedIndexReleaseGate
{
  public static final SwappedIndexReleaseGate UNLIMITED = new SwappedIndexReleaseGate(Integer.MAX_VALUE);

  /**
   * How {@link #awaitWithinLimit} ended.
   */
  public enum WaitResult
  {
    WITHIN_LIMIT,
    /**
     * The cancel check turned true while more groups than the limit allows were open.
     */
    CANCELLED,
    /**
     * The timeout elapsed while more groups than the limit allows were open.
     */
    TIMED_OUT
  }

  private final int maxOpenGroups;
  @GuardedBy("this")
  private final Set<Group> openGroups = Sets.newIdentityHashSet();

  public SwappedIndexReleaseGate(int maxOpenGroups)
  {
    this.maxOpenGroups = maxOpenGroups;
  }

  /**
   * Counts the in-memory indexes of the hydrants as one group against the limit, until all of them are closed.
   */
  public void trackGroup(Collection<FireHydrant> hydrants)
  {
    if (hydrants.isEmpty()) {
      return;
    }
    final Group group = new Group(hydrants);
    synchronized (this) {
      openGroups.add(group);
    }
    for (FireHydrant hydrant : hydrants) {
      hydrant.addIndexClosedListener(() -> onIndexClosed(group, hydrant));
    }
  }

  /**
   * Returns whether no more tracked groups are open than the limit allows.
   */
  public synchronized boolean isWithinLimit()
  {
    return openGroups.size() <= maxOpenGroups;
  }

  /**
   * Waits until no more tracked groups are open than the limit allows, the timeout elapses or {@code cancelled} turns
   * true.
   * <p>
   * {@code cancelled} is evaluated while the gate is locked: it must not block. Whoever makes it turn true must call
   * {@link #wake()} afterwards.
   */
  public synchronized WaitResult awaitWithinLimit(
      final long timeoutNanos,
      final BooleanSupplier cancelled
  ) throws InterruptedException
  {
    long remainingNanos = timeoutNanos;
    while (openGroups.size() > maxOpenGroups) {
      if (cancelled.getAsBoolean()) {
        return WaitResult.CANCELLED;
      }
      if (remainingNanos <= 0L) {
        return WaitResult.TIMED_OUT;
      }
      final long startNanos = System.nanoTime();
      TimeUnit.NANOSECONDS.timedWait(this, remainingNanos);
      remainingNanos -= System.nanoTime() - startNanos;
    }
    return WaitResult.WITHIN_LIMIT;
  }

  /**
   * Makes a thread that waits in {@link #awaitWithinLimit} evaluate its cancel check again.
   */
  public synchronized void wake()
  {
    notifyAll();
  }

  /**
   * Stops counting the groups tracked so far. Their indexes stay on heap until closed, outside the limit.
   */
  public synchronized void untrackAll()
  {
    openGroups.clear();
    notifyAll();
  }

  private synchronized void onIndexClosed(Group group, FireHydrant hydrant)
  {
    group.remove(hydrant);
    if (group.isEmpty()) {
      openGroups.remove(group);
      notifyAll();
    }
  }

  private static class Group
  {
    @GuardedBy("this")
    private final Set<FireHydrant> hydrants = Sets.newIdentityHashSet();

    Group(Collection<FireHydrant> hydrants)
    {
      this.hydrants.addAll(hydrants);
    }

    synchronized void remove(FireHydrant hydrant)
    {
      hydrants.remove(hydrant);
    }

    synchronized boolean isEmpty()
    {
      return hydrants.isEmpty();
    }
  }
}
