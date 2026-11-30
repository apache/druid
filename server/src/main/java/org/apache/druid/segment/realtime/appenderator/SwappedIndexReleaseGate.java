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
  private final Set<FireHydrant> hydrantsWithOpenIndex = Sets.newIdentityHashSet();

  public SwappedIndexReleaseGate(int maxOpenIndexes)
  {
    this.maxOpenIndexes = maxOpenIndexes;
  }

  /**
   * Counts the in-memory index of the hydrant against the limit until the index is closed. Hydrants are compared by
   * identity, so tracking the same hydrant again does not count it twice.
   */
  public void track(FireHydrant hydrant)
  {
    synchronized (this) {
      hydrantsWithOpenIndex.add(hydrant);
    }
    hydrant.addIndexClosedListener(() -> release(hydrant));
  }

  /**
   * Returns whether no more tracked indexes are open than the limit allows.
   */
  public synchronized boolean isWithinLimit()
  {
    return hydrantsWithOpenIndex.size() <= maxOpenIndexes;
  }

  /**
   * Stops counting the indexes tracked so far. They stay on heap until closed, outside the limit.
   */
  public synchronized void untrackAll()
  {
    hydrantsWithOpenIndex.clear();
  }

  private synchronized void release(FireHydrant hydrant)
  {
    hydrantsWithOpenIndex.remove(hydrant);
  }
}
