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
 * A counter read from a segment is a view over the segment buffer,
 * and is only valid while that buffer stays valid and unmodified.
 * Any other counter holds its values in one bitmap that it owns.
 * Folding a view copies its values, so that the result of an aggregation never refers to the segment buffer,
 * which can be unmapped before the result is serialized, for example by a background cache population.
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

  private static final String NOT_A_BITMAP_MESSAGE =
      "Cannot read a Bitmap32 exact count value of [%d] bytes, they are not a serialized 32 bit roaring bitmap";

  // the bitmap this counter was read as, it is never modified
  @Nullable
  private ImmutableRoaringBitmap view;
  // all values otherwise, owned and modified by this counter only
  @Nullable
  private MutableRoaringBitmap merged;

  public RoaringBitmap32Counter()
  {
  }

  private RoaringBitmap32Counter(final ImmutableRoaringBitmap bitmap)
  {
    this.view = bitmap;
  }

  /**
   * Reads the remaining bytes of the buffer, which were written by Druid, such as a segment value.
   * They are not validated and not copied, so the buffer has to stay valid and unmodified while the counter is used.
   */
  public static RoaringBitmap32Counter fromStoredBytes(final ByteBuffer buffer)
  {
    if (!buffer.hasRemaining()) {
      // null and empty counters are stored as no bytes
      return new RoaringBitmap32Counter();
    }

    try {
      return new RoaringBitmap32Counter(new ImmutableRoaringBitmap(buffer.duplicate()));
    }
    catch (RuntimeException e) {
      throw new IAE(e, NOT_A_BITMAP_MESSAGE, buffer.remaining());
    }
  }

  /**
   * Reads the remaining bytes of the buffer, which can come from outside Druid.
   * They are copied and validated: they must be one valid bitmap, and nothing else.
   *
   * @throws IAE if the bytes are not valid
   */
  public static RoaringBitmap32Counter fromExternalBytes(final ByteBuffer buffer)
  {
    final int numBytes = buffer.remaining();

    // reading the bitmap in this order moves the position to its end
    final ByteBuffer bytes = buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN);
    final MutableRoaringBitmap bitmap = new MutableRoaringBitmap();
    try {
      bitmap.deserialize(bytes);
    }
    catch (IOException | RuntimeException e) {
      throw new IAE(e, NOT_A_BITMAP_MESSAGE, numBytes);
    }

    if (bytes.hasRemaining()) {
      throw new IAE(
          "Cannot read a Bitmap32 exact count value of [%d] bytes, the bitmap is followed by [%d] other bytes",
          numBytes,
          bytes.remaining()
      );
    }

    if (!bitmap.validate()) {
      throw new IAE(
          "Cannot read a Bitmap32 exact count value of [%d] bytes, its containers are repeated, out of order,"
          + " or have invalid values",
          numBytes
      );
    }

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
    owned().add(value);
  }

  /**
   * Adds {@code count} values of {@code values}, starting at {@code offset}.
   * Unlike calling {@link #add} for each value, this takes the lock once,
   * and adds consecutive values that fall in the same container without searching for the container again.
   */
  public synchronized void addAll(final int[] values, final int offset, final int count)
  {
    if (count > 0) {
      owned().addN(values, offset, count);
    }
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
        // a copy is owned by this counter from now on, so that it never reads from the buffer of another counter
        merged = snapshot.copy != null ? snapshot.copy : snapshot.view.toMutableRoaringBitmap();
        return this;
      }
      final ImmutableRoaringBitmap other = snapshot.bitmap();
      final MutableRoaringBitmap bitmap = owned();
      final long values = other.getLongCardinality();
      if (values <= MAX_VALUES_ADDED_ONE_BY_ONE || values * ADD_VALUES_FACTOR <= bitmap.getContainerCount()) {
        final IntIterator iterator = other.getIntIterator();
        while (iterator.hasNext()) {
          bitmap.add(iterator.next());
        }
      } else {
        // OR copies the containers it takes from the other bitmap
        bitmap.or(other);
      }
    }
    return this;
  }

  /**
   * Whether this counter is a view over the bitmap it was read as, without a copy.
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
      merged.runOptimize();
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
   * The bitmap this counter owns, which is created on first use, as a copy of the bitmap it was read as if there is one.
   */
  private MutableRoaringBitmap owned()
  {
    if (merged == null) {
      merged = view == null ? new MutableRoaringBitmap() : view.toMutableRoaringBitmap();
      view = null;
    }
    return merged;
  }

  /**
   * The content of a counter: either the bitmap it was read as, or a copy of the bitmap it owns.
   */
  private record Snapshot(@Nullable ImmutableRoaringBitmap view, @Nullable MutableRoaringBitmap copy)
  {
    ImmutableRoaringBitmap bitmap()
    {
      return copy != null ? copy : view;
    }
  }
}
