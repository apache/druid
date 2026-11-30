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

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import org.apache.druid.segment.realtime.FireHydrant;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Limits how many in-memory indexes handed over to persists may stay open, including the ones that queries keep open
 * after the persist swapped them out.
 */
public class SwappedIndexReleaseGate
{
  public static final SwappedIndexReleaseGate UNLIMITED = new SwappedIndexReleaseGate(Integer.MAX_VALUE);

  private final int maxOpenIndexes;
  @GuardedBy("this")
  private final Set<FireHydrant> hydrantsWithOpenIndex = new HashSet<>();
  @GuardedBy("this")
  private final List<SettableFuture<Void>> waiters = new ArrayList<>();

  public SwappedIndexReleaseGate(int maxOpenIndexes)
  {
    this.maxOpenIndexes = maxOpenIndexes;
  }

  /**
   * Counts the in-memory index of the hydrant against the limit until the index is closed.
   */
  public void track(FireHydrant hydrant)
  {
    final boolean added;
    synchronized (this) {
      added = hydrantsWithOpenIndex.add(hydrant);
    }
    if (added) {
      hydrant.getIndexClosedFuture().addListener(() -> release(hydrant), MoreExecutors.directExecutor());
    }
  }

  /**
   * Returns a future that completes once no more tracked indexes are open than the limit allows.
   */
  public ListenableFuture<?> whenWithinLimit()
  {
    synchronized (this) {
      if (hydrantsWithOpenIndex.size() > maxOpenIndexes) {
        final SettableFuture<Void> waiter = SettableFuture.create();
        waiters.add(waiter);
        return waiter;
      }
    }
    return Futures.immediateVoidFuture();
  }

  /**
   * Stops counting the indexes tracked so far. They stay on heap until closed, outside the limit.
   */
  public void untrackAll()
  {
    synchronized (this) {
      hydrantsWithOpenIndex.clear();
    }
    completeWaitersIfWithinLimit();
  }

  private void release(FireHydrant hydrant)
  {
    synchronized (this) {
      hydrantsWithOpenIndex.remove(hydrant);
    }
    completeWaitersIfWithinLimit();
  }

  private void completeWaitersIfWithinLimit()
  {
    final List<SettableFuture<Void>> ready;
    synchronized (this) {
      if (hydrantsWithOpenIndex.size() > maxOpenIndexes) {
        return;
      }
      ready = new ArrayList<>(waiters);
      waiters.clear();
    }
    for (SettableFuture<Void> waiter : ready) {
      waiter.set(null);
    }
  }
}
