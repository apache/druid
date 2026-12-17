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

package org.apache.druid.query.aggregation.exact.count.bitmap64;

import com.fasterxml.jackson.databind.util.ByteBufferBackedInputStream;
import org.apache.druid.java.util.common.IAE;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class RoaringBitmap64Counter implements Bitmap64
{
  private static final String NOT_A_BITMAP_MESSAGE =
      "Cannot read a Bitmap64 exact count value of [%d] bytes, they are not a 64 bit roaring bitmap in the legacy format"
      + " of Roaring64NavigableMap. The portable format is not supported.";

  private final Roaring64NavigableMap bitmap;

  public RoaringBitmap64Counter()
  {
    this.bitmap = new Roaring64NavigableMap();
  }

  private RoaringBitmap64Counter(Roaring64NavigableMap bitmap)
  {
    this.bitmap = bitmap;
  }

  /**
   * Reads the remaining bytes of the buffer, which were written by Druid, such as a segment value.
   * They are not validated, and can be followed by zeros, which older versions of Druid stored after the bitmap.
   */
  public static RoaringBitmap64Counter fromStoredBytes(final ByteBuffer buffer)
  {
    if (!buffer.hasRemaining()) {
      // null counters are stored as no bytes
      return new RoaringBitmap64Counter();
    }

    final Roaring64NavigableMap bitmap = new Roaring64NavigableMap();
    try (DataInputStream in = new DataInputStream(new ByteBufferBackedInputStream(buffer.duplicate()))) {
      bitmap.deserializeLegacy(in);
    }
    catch (IOException | RuntimeException e) {
      throw new IAE(e, NOT_A_BITMAP_MESSAGE, buffer.remaining());
    }

    return new RoaringBitmap64Counter(bitmap);
  }

  /**
   * Reads the remaining bytes of the buffer, which can come from outside Druid.
   * They are copied and validated: they must be one valid bitmap, and nothing else.
   * <p>
   * The bytes must have the format that Druid stores, which is the legacy format of {@link Roaring64NavigableMap}.
   * Bytes in the portable format of 64 bit roaring bitmaps usually look like an empty bitmap in the legacy format that
   * is followed by other bytes.
   * <p>
   * Two buckets with the same key are not detected, only the last one is kept. No writer produces them.
   *
   * @throws IAE if the bytes are not valid
   */
  public static RoaringBitmap64Counter fromExternalBytes(final ByteBuffer buffer)
  {
    final int numBytes = buffer.remaining();

    // reading the bitmap moves the position to its end
    final ByteBuffer bytes = buffer.duplicate();
    final Roaring64NavigableMap bitmap = new Roaring64NavigableMap();
    try (DataInputStream in = new DataInputStream(new ByteBufferBackedInputStream(bytes))) {
      bitmap.deserializeLegacy(in);
    }
    catch (IOException | RuntimeException e) {
      throw new IAE(e, NOT_A_BITMAP_MESSAGE, numBytes);
    }

    if (bytes.hasRemaining()) {
      throw new IAE(
          "Cannot read a Bitmap64 exact count value of [%d] bytes, the bitmap is followed by [%d] other bytes."
          + " The portable format of 64 bit roaring bitmaps is not supported.",
          numBytes,
          bytes.remaining()
      );
    }

    if (!bitmap.validate()) {
      throw new IAE(
          "Cannot read a Bitmap64 exact count value of [%d] bytes, its containers are repeated, out of order,"
          + " or have invalid values",
          numBytes
      );
    }

    return new RoaringBitmap64Counter(bitmap);
  }

  @Override
  public void add(long value)
  {
    bitmap.addLong(value);
  }

  @Override
  public long getCardinality()
  {
    return bitmap.getLongCardinality();
  }

  @Override
  public Bitmap64 fold(Bitmap64 rhs)
  {
    if (rhs != null) {
      bitmap.or(((RoaringBitmap64Counter) rhs).bitmap);
    }

    return this;
  }

  @Override
  public ByteBuffer toByteBuffer()
  {
    bitmap.runOptimize();
    try {
      // the exact size, so that the array of the returned buffer has no unused bytes after the bitmap
      final ExposedByteArrayOutputStream out =
          new ExposedByteArrayOutputStream(Math.toIntExact(bitmap.serializedSizeInBytes()));
      bitmap.serialize(new DataOutputStream(out));
      return out.getBuffer();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Gives access to the array that was written to, without copying it.
   */
  private static class ExposedByteArrayOutputStream extends ByteArrayOutputStream
  {
    private ExposedByteArrayOutputStream(final int size)
    {
      super(size);
    }

    private ByteBuffer getBuffer()
    {
      return ByteBuffer.wrap(buf, 0, count);
    }
  }
}
