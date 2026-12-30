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

package org.apache.druid.query.aggregation.exact.count;

import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;

import java.nio.ByteBuffer;
import java.util.IdentityHashMap;
import java.util.function.Supplier;

/**
 * Per-position counter state shared by the vectorized exact count aggregators.
 * The aggregation buffer cannot hold a bitmap, so the counter of every position lives on the heap and is looked up by
 * buffer and position.
 * <p>
 * A one-entry cache of the last looked up counter skips the two hash lookups for consecutive hits on the same group.
 * This is the common case when a vector holds many rows of one group.
 * <p>
 * Like the non vectorized build aggregators, a position that was never initialized gets an empty counter on first use
 * instead of failing.
 * <p>
 * Not thread-safe, like the aggregators that own it.
 *
 * @param <T> the counter type
 */
public class ExactCountVectorState<T>
{
  private final Supplier<T> counterFactory;
  private final IdentityHashMap<ByteBuffer, Int2ObjectMap<T>> counters = new IdentityHashMap<>();

  private ByteBuffer lastBuffer;
  private int lastPosition;
  private T lastCounter;

  public ExactCountVectorState(final Supplier<T> counterFactory)
  {
    this.counterFactory = counterFactory;
  }

  public void init(final ByteBuffer buf, final int position)
  {
    clearLast();
    put(buf, position, counterFactory.get());
  }

  public T get(final ByteBuffer buf, final int position)
  {
    if (buf == lastBuffer && position == lastPosition) {
      return lastCounter;
    }
    final Int2ObjectMap<T> bufferCounters = counters.get(buf);
    T counter = bufferCounters != null ? bufferCounters.get(position) : null;
    if (counter == null) {
      counter = counterFactory.get();
      put(buf, position, counter);
    }
    lastBuffer = buf;
    lastPosition = position;
    lastCounter = counter;
    return counter;
  }

  public void relocate(
      final int oldPosition,
      final int newPosition,
      final ByteBuffer oldBuffer,
      final ByteBuffer newBuffer
  )
  {
    clearLast();
    final Int2ObjectMap<T> oldCounters = counters.get(oldBuffer);
    final T counter = oldCounters != null ? oldCounters.remove(oldPosition) : null;
    put(newBuffer, newPosition, counter != null ? counter : counterFactory.get());
    if (oldCounters != null && oldCounters.isEmpty()) {
      counters.remove(oldBuffer);
    }
  }

  public void close()
  {
    clearLast();
    counters.clear();
  }

  private void put(final ByteBuffer buf, final int position, final T counter)
  {
    counters.computeIfAbsent(buf, b -> new Int2ObjectOpenHashMap<>()).put(position, counter);
  }

  private void clearLast()
  {
    lastBuffer = null;
    lastCounter = null;
  }
}
