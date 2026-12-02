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
import org.roaringbitmap.buffer.BufferFastAggregation;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * A set of 32 bit values backed by roaring bitmaps.
 * The serialized form is the portable serialization of a roaring bitmap.
 * <p>
 * A counter read from a segment is a view over the segment buffer.
 * Folding counters first only collects their bitmaps, so that a single one is never copied.
 * The collected bitmaps are OR-ed, one after the other, into one bitmap owned by the counter when the result is needed,
 * or once {@link #MAX_PENDING_BITMAPS} of them, or more than {@link #MAX_PENDING_BYTES}, are waiting.
 * Their references are then dropped.
 * That limits what a counter holds besides its own bitmap, however many counters are folded into it.
 * A counter that is a view over a buffer is only valid while that buffer stays valid and unmodified, which includes
 * counters it was folded into.
 */
public class RoaringBitmap32Counter implements Bitmap32
{
  /**
   * Maximum number of folded bitmaps that wait to be merged.
   */
  static final int MAX_PENDING_BITMAPS = 16;
  /**
   * Maximum serialized size of folded bitmaps that wait to be merged, unless only one is waiting.
   * Waiting bitmaps can hold the same values many times, so they can be much larger than their union.
   */
  static final int MAX_PENDING_BYTES = 4096;
  /**
   * Number of bitmaps that must have been merged before sparse bitmaps are merged key by key.
   * A merged bitmap with fewer containers is cheap to insert into, so merging one after the other is faster.
   */
  static final int MIN_MERGED_FOR_KEY_BY_KEY_MERGE = 64;

  // folded bitmaps that are not merged yet, these are never modified
  private final List<ImmutableRoaringBitmap> pending = new ArrayList<>(1);
  private long pendingBytes;
  // number of bitmaps that were merged into the merged bitmap, a measure of how large it is
  private int mergedCount;
  // added values and merged bitmaps, owned and modified by this counter only
  @Nullable
  private MutableRoaringBitmap merged;

  public RoaringBitmap32Counter()
  {
  }

  private RoaringBitmap32Counter(final ImmutableRoaringBitmap bitmap)
  {
    addPending(bitmap);
  }

  /**
   * Reads a counter from its serialized form, which is copied. Throws for empty or corrupt data.
   */
  public static RoaringBitmap32Counter fromBytes(final byte[] bytes)
  {
    // the counter keeps reading from its bytes, so copy them to be independent of what the caller does with the array
    return fromByteBuffer(ByteBuffer.wrap(bytes.clone()));
  }

  /**
   * Reads a counter from the remaining bytes of the buffer, without copying them. The returned counter reads from the
   * buffer for as long as it is in use, so the buffer must stay valid and unmodified until then. Does not modify the
   * position, limit or order of the buffer.
   */
  public static RoaringBitmap32Counter fromByteBuffer(final ByteBuffer buffer)
  {
    try {
      return new RoaringBitmap32Counter(new ImmutableRoaringBitmap(buffer.duplicate()));
    }
    catch (RuntimeException e) {
      throw new RuntimeException("Failed to deserialize RoaringBitmap32Counter", e);
    }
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
    if (merged == null) {
      merged = new MutableRoaringBitmap();
    }
    merged.add(value);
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
    synchronized (this) {
      if (snapshot.mergedCopy != null) {
        if (merged == null) {
          merged = snapshot.mergedCopy;
        } else {
          merged.or(snapshot.mergedCopy);
        }
        // the size of a copied bitmap is not known, assume it is large
        mergedCount = Math.max(mergedCount, MIN_MERGED_FOR_KEY_BY_KEY_MERGE);
      }
      for (ImmutableRoaringBitmap bitmap : snapshot.pending) {
        addPending(bitmap);
      }
      // a single bitmap is left as it is, so that it is not copied
      if (pending.size() >= MAX_PENDING_BITMAPS || (pending.size() > 1 && pendingBytes > MAX_PENDING_BYTES)) {
        mergePending();
      }
    }
    return this;
  }

  @VisibleForTesting
  synchronized int getPendingBitmapCount()
  {
    return pending.size();
  }

  /**
   * The content of this counter. The bitmap it owns can still change, so that one is copied, and the result does not
   * change when this counter is modified afterwards.
   */
  private synchronized Snapshot snapshot()
  {
    return new Snapshot(new ArrayList<>(pending), merged == null ? null : merged.clone());
  }

  @Override
  public synchronized ByteBuffer toByteBuffer()
  {
    final ImmutableRoaringBitmap bitmap = bitmap();
    if (merged != null) {
      merged.runOptimize();
    }
    final ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    bitmap.serialize(buffer);
    buffer.rewind();
    return buffer;
  }

  /**
   * The bitmap with all values of this counter. A counter that only has one folded bitmap returns that one as is.
   */
  private ImmutableRoaringBitmap bitmap()
  {
    if (merged == null && pending.size() == 1) {
      return pending.get(0);
    }
    return mergePending();
  }

  private MutableRoaringBitmap mergePending()
  {
    if (mergedCount >= MIN_MERGED_FOR_KEY_BY_KEY_MERGE && isPendingSparse()) {
      // OR-ing tiny bitmaps into a large one, one after the other, inserts every new container in the middle of a
      // sorted array, which takes quadratic time. Merging the waiting bitmaps first, key by key, avoids most of that.
      final MutableRoaringBitmap union = BufferFastAggregation.horizontal_or(
          pending.toArray(new ImmutableRoaringBitmap[0])
      );
      if (merged == null) {
        merged = union;
      } else {
        merged.or(union);
      }
    } else {
      if (merged == null) {
        merged = new MutableRoaringBitmap();
      }
      for (ImmutableRoaringBitmap bitmap : pending) {
        merged.or(bitmap);
      }
    }
    mergedCount = (int) Math.min(Integer.MAX_VALUE, (long) mergedCount + pending.size());
    pending.clear();
    pendingBytes = 0;
    return merged;
  }

  /**
   * Whether the waiting bitmaps are sparse: tiny, with almost every value in a container of its own.
   * Merging them key by key is much faster than one after the other then, but slower when the bitmaps have many values
   * in a container, which is why it is not always used.
   * Bitmaps use more than 8 bytes per value when they are this sparse.
   * The check only counts the values of bitmaps that are small, so it stays cheap.
   */
  private boolean isPendingSparse()
  {
    if (pending.size() < 2 || pendingBytes > MAX_PENDING_BYTES) {
      return false;
    }
    long values = 0;
    for (ImmutableRoaringBitmap bitmap : pending) {
      values += bitmap.getLongCardinality();
    }
    return values * 8 < pendingBytes;
  }

  private void addPending(final ImmutableRoaringBitmap bitmap)
  {
    pending.add(bitmap);
    pendingBytes += bitmap.serializedSizeInBytes();
  }

  private record Snapshot(List<ImmutableRoaringBitmap> pending, @Nullable MutableRoaringBitmap mergedCopy) {
  }
}
