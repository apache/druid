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

package org.apache.druid.query.aggregation.exact.count.bitmap32;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.java.util.common.IAE;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * A set of 32 bit values backed by roaring bitmaps.
 * The serialized form is the portable serialization of a roaring bitmap.
 * <p>
 * A counter read from a segment is a view over the segment buffer.
 * A counter that only has one folded bitmap keeps it as it is, so that reading or serializing it does not copy it.
 * Anything else is held in one bitmap that the counter owns,
 * and a few larger folded bitmaps can wait to be OR-ed into it.
 * A counter that is a view over a buffer is only valid while that buffer stays valid and unmodified,
 * which includes counters it was folded into while it is their only bitmap or waits to be OR-ed into them.
 */
public class RoaringBitmap32Counter implements Bitmap32
{
  /**
   * A folded bitmap with at most this many values is added value by value.
   * <p>
   * Adding a value searches for its container, and inserts the value there, or inserts a new container.
   * An OR walks all containers of the owned bitmap, and rebuilds every container it changes,
   * which usually costs more for a few values.
   */
  static final int MAX_VALUES_ADDED_ONE_BY_ONE = 32;
  /**
   * A folded bitmap is also added value by value when its number of values, times this factor,
   * is at most the number of containers of the owned bitmap.
   * The walk of an OR over a bitmap with that many containers usually costs more.
   * Values that need new containers make adding them slower, so neither way is always the faster one.
   * <p>
   * The factor leaves a margin for that, since one added value costs more than one step of the walk:
   * a binary search over the containers, and often a shift of the container array to insert a new container.
   * 16 is not tuned to a sharp optimum.
   * Folding sparse, clustered and dense bitmaps into 1 and 100 groups took about the same time with 4, 16 and 64,
   * so the choice barely matters, and 16 sits between the values that were measured.
   */
  static final int ADD_VALUES_FACTOR = 16;
  /**
   * Larger folded bitmaps are collected up to this many, and then OR-ed into the owned bitmap one after the other.
   * <p>
   * In a query with many groups, the bitmaps folded into one group mostly arrive between those of other groups.
   * OR-ing each one right away reads the owned bitmap of its group from memory every time,
   * while OR-ing several in a row reads it once and keeps it in the CPU cache for the others.
   * <p>
   * Folding bitmaps of 200 values into 500 groups took 25% longer without the batch, and also with 4 pending bitmaps,
   * while 8 and 16 were as fast as OR-ing all bitmaps of a group at the end.
   * 8 keeps fewer folded bitmaps alive.
   */
  static final int MAX_PENDING_BITMAPS = 8;

  // the only folded bitmap, when nothing else was added, it is never modified
  @Nullable
  private ImmutableRoaringBitmap view;
  // all values otherwise, owned and modified by this counter only
  @Nullable
  private MutableRoaringBitmap merged;
  // larger folded bitmaps that are not yet OR-ed into merged
  @Nullable
  private ImmutableRoaringBitmap[] pending;
  private int numPending;

  public RoaringBitmap32Counter()
  {
  }

  private RoaringBitmap32Counter(final ImmutableRoaringBitmap bitmap)
  {
    this.view = bitmap;
  }

  /**
   * Reads a counter from the remaining bytes of the buffer.
   *
   * @param validate true for bytes that can come from outside Druid, false for bytes written by Druid,
   *                 such as segment values
   */
  public static RoaringBitmap32Counter fromByteBuffer(final ByteBuffer buffer, final boolean validate)
  {
    final int numBytes = buffer.remaining();
    final ImmutableRoaringBitmap bitmap;
    try {
      if (validate) {
        final MutableRoaringBitmap copy = new MutableRoaringBitmap();
        copy.deserialize(buffer.duplicate());
        bitmap = copy;
      } else {
        bitmap = new ImmutableRoaringBitmap(buffer.duplicate());
      }
    }
    catch (IOException | RuntimeException e) {
      throw new IAE(
          e,
          "Cannot read a Bitmap32 exact count value of [%d] bytes, they are not a serialized 32 bit roaring bitmap",
          numBytes
      );
    }

    if (validate && !bitmap.validate()) {
      throw new IAE(
          "Cannot read a Bitmap32 exact count value of [%d] bytes, its containers are repeated, out of order,"
          + " or have invalid values",
          numBytes
      );
    }

    // held as the folded bitmap that is never modified, so that folding it into an empty counter does not copy it
    return new RoaringBitmap32Counter(bitmap);
  }

  /**
   * Converts a value of a long column to the 32 bit value this counter stores.
   *
   * @throws IAE if the value does not fit in 32 bits
   */
  public static int toInt(final long value)
  {
    if (value != (int) value) {
      throw new IAE("Value [%s] does not fit in 32 bits, which is what bitmap32 exact count supports", value);
    }
    return (int) value;
  }

  @Override
  public synchronized void add(final int value)
  {
    target().add(value);
  }

  @Override
  public synchronized long getCardinality()
  {
    return bitmap().getLongCardinality();
  }

  @Override
  public Bitmap32 fold(@Nullable final Bitmap32 rhs)
  {
    if (rhs == null || rhs == this) {
      return this;
    }
    // take the snapshot under the lock of the other counter, then add it under the lock of this one, so that the locks
    // are never held together
    final Snapshot snapshot = ((RoaringBitmap32Counter) rhs).snapshot();
    if (snapshot == null) {
      return this;
    }
    synchronized (this) {
      if (view == null && merged == null) {
        // a copy is owned by this counter from now on, a view is kept as it is
        if (snapshot.copy != null) {
          merged = snapshot.copy;
        } else {
          view = snapshot.view;
        }
        return this;
      }
      final ImmutableRoaringBitmap other = snapshot.bitmap();
      final MutableRoaringBitmap bitmap = target();
      final long values = other.getLongCardinality();
      if (values <= MAX_VALUES_ADDED_ONE_BY_ONE || values * ADD_VALUES_FACTOR <= bitmap.getContainerCount()) {
        final IntIterator iterator = other.getIntIterator();
        while (iterator.hasNext()) {
          bitmap.add(iterator.next());
        }
      } else {
        if (pending == null) {
          pending = new ImmutableRoaringBitmap[MAX_PENDING_BITMAPS];
        }
        pending[numPending++] = other;
        if (numPending == MAX_PENDING_BITMAPS) {
          orPending();
        }
      }
    }
    return this;
  }

  /**
   * Whether this counter holds a folded bitmap as it is, without a copy.
   */
  @VisibleForTesting
  synchronized boolean isView()
  {
    return view != null;
  }

  /**
   * The content of this counter, or null if it is empty. The bitmap it owns can still change, so that one is copied,
   * and the result does not change when this counter is modified afterwards.
   */
  @Nullable
  private synchronized Snapshot snapshot()
  {
    if (merged != null) {
      orPending();
      return merged.isEmpty() ? null : new Snapshot(null, merged.clone());
    }
    if (view != null && !view.isEmpty()) {
      return new Snapshot(view, null);
    }
    return null;
  }

  @Override
  public synchronized ByteBuffer toByteBuffer()
  {
    // optimizing changes containers of the owned bitmap to run containers where that is smaller, which keeps the values
    // and makes the serialized form smaller
    if (merged != null) {
      owned().runOptimize();
    }
    final ImmutableRoaringBitmap bitmap = bitmap();
    final ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    bitmap.serialize(buffer);
    buffer.rewind();
    return buffer;
  }

  /**
   * All values of this counter, without a copy.
   */
  private ImmutableRoaringBitmap bitmap()
  {
    return view != null ? view : owned();
  }

  /**
   * The bitmap this counter owns, with all values of this counter.
   */
  private MutableRoaringBitmap owned()
  {
    final MutableRoaringBitmap bitmap = target();
    orPending();
    return bitmap;
  }

  /**
   * The bitmap this counter owns, which is created on first use, as a copy of the folded bitmap if there is one.
   * It does not include the pending bitmaps.
   */
  private MutableRoaringBitmap target()
  {
    if (merged == null) {
      merged = view == null ? new MutableRoaringBitmap() : view.toMutableRoaringBitmap();
      view = null;
    }
    return merged;
  }

  private void orPending()
  {
    for (int i = 0; i < numPending; i++) {
      merged.or(pending[i]);
      pending[i] = null;
    }
    numPending = 0;
  }

  /**
   * The content of a counter: either the folded bitmap it holds as it is, or a copy of the bitmap it owns.
   */
  private record Snapshot(@Nullable ImmutableRoaringBitmap view, @Nullable MutableRoaringBitmap copy)
  {
    ImmutableRoaringBitmap bitmap()
    {
      return copy != null ? copy : view;
    }
  }
}
