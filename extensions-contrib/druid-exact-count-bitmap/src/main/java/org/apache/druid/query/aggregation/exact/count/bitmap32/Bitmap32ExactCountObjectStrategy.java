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

import org.apache.druid.java.util.common.IAE;
import org.apache.druid.segment.data.ObjectStrategy;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

public class Bitmap32ExactCountObjectStrategy implements ObjectStrategy<Bitmap32>
{
  static final Bitmap32ExactCountObjectStrategy STRATEGY = new Bitmap32ExactCountObjectStrategy();

  @Override
  public Class<? extends Bitmap32> getClazz()
  {
    return RoaringBitmap32Counter.class;
  }

  /**
   * Reads bytes written by Druid, such as the values of a segment, without copying them.
   * The counter reads from the buffer, so it is only valid while the buffer stays valid and unmodified.
   */
  @Nullable
  @Override
  public Bitmap32 fromByteBuffer(ByteBuffer buffer, int numBytes)
  {
    return fromByteBuffer(buffer, numBytes, false);
  }

  /**
   * Reads bytes that can come from outside Druid, such as the input of {@code complex_decode_base64}.
   * Unlike {@link #fromByteBuffer(ByteBuffer, int)}, the bytes are copied and validated.
   */
  @Nullable
  @Override
  public Bitmap32 fromByteBufferSafe(ByteBuffer buffer, int numBytes)
  {
    return fromByteBuffer(buffer, numBytes, true);
  }

  /**
   * Reads the next numBytes bytes of the buffer,
   * as {@link RoaringBitmap32Counter#fromByteBuffer(ByteBuffer, boolean)} does.
   * Does not modify the position, limit or order of the buffer.
   */
  private static Bitmap32 fromByteBuffer(
      final ByteBuffer buffer,
      final int numBytes,
      final boolean validate
  )
  {
    if (buffer.remaining() < numBytes) {
      throw new IAE(
          "Cannot read a Bitmap32 exact count value of [%d] bytes, only [%d] bytes remain",
          numBytes,
          buffer.remaining()
      );
    }

    if (numBytes == 0) {
      // null and empty counters are stored as no bytes
      return new RoaringBitmap32Counter();
    }

    final ByteBuffer bytes = buffer.asReadOnlyBuffer();
    bytes.limit(bytes.position() + numBytes);
    return RoaringBitmap32Counter.fromByteBuffer(bytes, validate);
  }

  @Nullable
  @Override
  public byte[] toBytes(@Nullable Bitmap32 val)
  {
    if (val == null || val.getCardinality() == 0) {
      return new byte[0];
    }
    return val.toByteBuffer().array();
  }

  @Override
  public int compare(Bitmap32 o1, Bitmap32 o2)
  {
    return Bitmap32ExactCountAggregatorFactory.COMPARATOR.compare(o1, o2);
  }
}
