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

package org.apache.druid.msq.input;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import org.apache.druid.msq.counters.ChannelCounters;

import javax.annotation.Nullable;

/**
 * Counts one input file as it moves from pending to active to done.
 */
public class InputFileCounter
{
  private enum State
  {
    /**
     * We're aware of this file, but it hasn't yet started being fetched or processed.
     */
    PENDING,

    /**
     * Currently being fetched or processed.
     */
    ACTIVE,

    /**
     * Done being processed. (Or skipped or abandoned.)
     */
    DONE
  }

  @Nullable
  private final ChannelCounters counters;

  @GuardedBy("this")
  private State state = State.PENDING;

  @GuardedBy("this")
  private long rows;

  @GuardedBy("this")
  private long bytes;

  /**
   * Creates a counter for a pending file.
   *
   * @param counters counters to update, or null to count nothing
   */
  public InputFileCounter(@Nullable final ChannelCounters counters)
  {
    this.counters = counters;
  }

  /**
   * Records the row and byte counts to add when the file finishes. Called when the file's segment is acquired.
   */
  public synchronized void recordAcquired(final long rows, final long bytes)
  {
    this.rows = rows;
    this.bytes = bytes;
  }

  /**
   * Counts the file as active, if it is still pending.
   */
  public synchronized void start()
  {
    if (state == State.PENDING) {
      state = State.ACTIVE;
      if (counters != null) {
        counters.incrementActive();
      }
    }
  }

  /**
   * Counts an active file as done, adding the rows and bytes from {@link #recordAcquired}. Does nothing if the file is
   * not active.
   */
  public synchronized void finishIfActive()
  {
    if (state == State.ACTIVE) {
      state = State.DONE;
      if (counters != null) {
        counters.decrementActive();
        counters.add(ChannelCounters.NO_PARTITION, rows, bytes, 0, 1);
      }
    }
  }

  /**
   * Counts the file as done without adding rows or bytes, because none of it was read. Works whether the file is
   * pending or active; does nothing if it is already done.
   */
  public synchronized void skip()
  {
    final State priorState = state;
    state = State.DONE;
    if (counters != null) {
      if (priorState == State.PENDING) {
        counters.skipFile();
      } else if (priorState == State.ACTIVE) {
        counters.decrementActive();
        counters.skipFile();
      }
    }
  }

  /**
   * Stops counting an active file as active, without counting it as done, because its fetching or processing did not
   * complete. Does nothing if the file is not active.
   */
  public synchronized void abandonIfActive()
  {
    if (state == State.ACTIVE) {
      state = State.DONE;
      if (counters != null) {
        counters.decrementActive();
      }
    }
  }

  /**
   * Returns an active file to pending, because its fetch was abandoned to be retried later. Does nothing if the file
   * is not active.
   */
  public synchronized void defer()
  {
    if (state == State.ACTIVE) {
      state = State.PENDING;
      if (counters != null) {
        counters.decrementActive();
      }
    }
  }
}
