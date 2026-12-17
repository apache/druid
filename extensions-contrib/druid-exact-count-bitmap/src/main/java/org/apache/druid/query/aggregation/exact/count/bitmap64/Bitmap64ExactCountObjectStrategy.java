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

import org.apache.druid.java.util.common.IAE;
import org.apache.druid.segment.data.ObjectStrategy;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

public class Bitmap64ExactCountObjectStrategy implements ObjectStrategy<Bitmap64>
{
  static final Bitmap64ExactCountObjectStrategy STRATEGY = new Bitmap64ExactCountObjectStrategy();

  @Override
  public Class<? extends Bitmap64> getClazz()
  {
    return RoaringBitmap64Counter.class;
  }

  /**
   * Reads bytes written by Druid, such as the values of a segment, without validating them.
   */
  @Nullable
  @Override
  public Bitmap64 fromByteBuffer(ByteBuffer buffer, int numBytes)
  {
    return RoaringBitmap64Counter.fromStoredBytes(readOnlyView(buffer, numBytes));
  }

  /**
   * Reads bytes that can come from outside Druid, such as the input of {@code complex_decode_base64}.
   * Unlike {@link #fromByteBuffer(ByteBuffer, int)}, the bytes are validated.
   */
  @Nullable
  @Override
  public Bitmap64 fromByteBufferSafe(ByteBuffer buffer, int numBytes)
  {
    return RoaringBitmap64Counter.fromExternalBytes(readOnlyView(buffer, numBytes));
  }

  /**
   * A read-only view of the next numBytes bytes of the buffer. Does not modify the position, limit or order of the buffer.
   */
  private static ByteBuffer readOnlyView(final ByteBuffer buffer, final int numBytes)
  {
    if (buffer.remaining() < numBytes) {
      throw new IAE(
          "Cannot read a Bitmap64 exact count value of [%d] bytes, only [%d] bytes remain",
          numBytes,
          buffer.remaining()
      );
    }

    final ByteBuffer bytes = buffer.asReadOnlyBuffer();
    bytes.limit(bytes.position() + numBytes);
    return bytes;
  }

  @Nullable
  @Override
  public byte[] toBytes(@Nullable Bitmap64 val)
  {
    if (val == null) {
      return new byte[0];
    }

    // toByteBuffer returns a new copy of the bitmap in an array of its exact size, so it does not have to be copied again
    return val.toByteBuffer().array();
  }

  @Override
  public int compare(Bitmap64 o1, Bitmap64 o2)
  {
    return Bitmap64ExactCountAggregatorFactory.COMPARATOR.compare(o1, o2);
  }
}
