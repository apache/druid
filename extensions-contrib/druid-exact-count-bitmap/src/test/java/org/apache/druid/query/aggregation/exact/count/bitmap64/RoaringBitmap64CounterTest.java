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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.math.expr.Parser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * Covers reading serialized bitmaps that can come from outside Druid.
 */
public class RoaringBitmap64CounterTest
{
  private static final List<long[]> VALUES = List.of(
      new long[]{},
      new long[]{0},
      new long[]{1, 2},
      new long[]{-1, 0, Long.MIN_VALUE, Long.MAX_VALUE},
      new long[]{1, 10_000_000_000L, 20_000_000_000L}
  );

  @Test
  public void testReadsTheStoredFormat() throws IOException
  {
    for (long[] values : VALUES) {
      final byte[] bytes = legacy(values);
      assertRead(values, RoaringBitmap64Counter.fromExternalBytes(ByteBuffer.wrap(bytes)));
      assertRead(values, safe(bytes));
      assertRead(values, (Bitmap64) deserialize(bytes));
      assertRead(values, (Bitmap64) deserialize(StringUtils.encodeBase64String(bytes)));
    }
  }

  /**
   * Druid stores only the bitmap. Older versions stored zeros after it, which have to stay readable.
   */
  @Test
  public void testStoredBitmaps() throws IOException
  {
    for (long[] values : VALUES) {
      final RoaringBitmap64Counter counter = new RoaringBitmap64Counter();
      for (long value : values) {
        counter.add(value);
      }

      final byte[] stored = Bitmap64ExactCountObjectStrategy.STRATEGY.toBytes(counter);
      Assertions.assertArrayEquals(legacy(values), stored);
      for (byte[] bytes : List.of(stored, Arrays.copyOf(stored, stored.length + 27))) {
        assertRead(values, Bitmap64ExactCountObjectStrategy.STRATEGY.fromByteBuffer(ByteBuffer.wrap(bytes), bytes.length));
      }
    }
  }

  /**
   * Values written by a version of Druid that did not validate bitmaps yet, from a direct buffer as segments are read.
   */
  @Test
  public void testReadsValuesOfOlderVersions()
  {
    final long[] values = {-1, 0, 5};
    final String bitmap = "AAAAAAIAAAAAOjAAAAEAAAAAAAEAEAAAAAAABQD/////OjAAAAEAAAD//wAAEAAAAP//";
    assertRead(values, (Bitmap64) deserialize(bitmap));

    // older versions stored zeros after the bitmap
    final byte[] stored = Arrays.copyOf(StringUtils.decodeBase64String(bitmap), 64);
    final ByteBuffer column = ByteBuffer.allocateDirect(stored.length + 7).order(ByteOrder.LITTLE_ENDIAN);
    column.position(3);
    column.duplicate().put(stored);
    assertRead(values, Bitmap64ExactCountObjectStrategy.STRATEGY.fromByteBuffer(column, stored.length));
    Assertions.assertEquals(3, column.position());
    Assertions.assertEquals(ByteOrder.LITTLE_ENDIAN, column.order());
  }

  @Test
  public void testComplexDecodeBase64() throws IOException
  {
    Bitmap64ExactCountModule.registerSerde();
    assertRead(new long[]{1, 2}, (Bitmap64) decodeBase64(legacy(1, 2)));
    for (byte[] invalid : List.of(portable(1, 2), new byte[0], new byte[]{1, 2, 3})) {
      Assertions.assertThrows(Exception.class, () -> decodeBase64(invalid));
    }
  }

  /**
   * Nodes send each other bitmaps as JSON, which never had the zeros that older versions stored.
   */
  @Test
  public void testReadsJsonOfOtherNodes() throws IOException
  {
    final ObjectMapper mapper = new ObjectMapper().registerModule(
        new SimpleModule().addSerializer(RoaringBitmap64Counter.class, new RoaringBitmap64CounterJsonSerializer())
    );
    for (long[] values : VALUES) {
      final RoaringBitmap64Counter counter = new RoaringBitmap64Counter();
      for (long value : values) {
        counter.add(value);
      }

      assertRead(values, (Bitmap64) deserialize(mapper.readValue(mapper.writeValueAsString(counter), String.class)));
    }
  }

  /**
   * Nothing can follow a bitmap from outside Druid, not even zeros, as for 32 bit bitmaps.
   */
  @Test
  public void testBytesFromOutsideFollowedByOtherBytesThrow() throws IOException
  {
    for (long[] values : VALUES) {
      final byte[] bytes = legacy(values);
      final byte[] padded = Arrays.copyOf(bytes, bytes.length + 5);
      assertInvalid(padded);
      final IAE e = Assertions.assertThrows(
          IAE.class,
          () -> RoaringBitmap64Counter.fromExternalBytes(ByteBuffer.wrap(padded))
      );
      Assertions.assertTrue(e.getMessage().contains("followed by [5] other bytes"), e.getMessage());
    }
  }

  /**
   * Reading the portable format as the stored format finds an empty bitmap, followed by other bytes.
   */
  @Test
  public void testPortableFormatThrows() throws IOException
  {
    for (long[] values : VALUES) {
      if (values.length > 0) {
        assertInvalid(portable(values));
      }
    }

    // more than 255 buckets, so that the first byte of the number of buckets is 0
    final long[] manyBuckets = new long[256];
    for (int i = 0; i < manyBuckets.length; i++) {
      manyBuckets[i] = (long) i << 32;
    }

    assertInvalid(portable(manyBuckets));
  }

  @Test
  public void testOtherBytesThrow() throws IOException
  {
    assertInvalid(new byte[0]);
    assertInvalid(new byte[]{1, 2, 3});
    assertInvalid(StringUtils.toUtf8("not a bitmap, but text"));

    final byte[] valid = legacy(1, 10_000_000_000L);
    assertInvalid(Arrays.copyOf(valid, valid.length - 1));
    final byte[] followedByOther = Arrays.copyOf(valid, valid.length + 2);
    followedByOther[valid.length + 1] = 1;
    assertInvalid(followedByOther);

    // another 64 bit bitmap of the same library
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    Roaring64Bitmap.bitmapOf(1, 2, 10_000_000_000L).serialize(new DataOutputStream(out));
    assertInvalid(out.toByteArray());
  }

  /**
   * The bitmap can be read to its end, but its containers are not valid.
   */
  @Test
  public void testDamagedContainersThrow() throws IOException
  {
    // 1 byte for the sign, 4 for the number of buckets, 4 for the key of the bucket, 8 for the header of its bitmap,
    // and then the key and cardinality of each container, which is 2 bytes each
    final int containers = 17;

    final byte[] repeatedKey = legacy(1, 65536 + 1);
    Assertions.assertEquals(1, repeatedKey[containers + 4]);
    repeatedKey[containers + 4] = 0;
    assertInvalid(repeatedKey);

    // the values of the only container follow its key, cardinality and offset
    final byte[] unsortedValues = legacy(1, 3);
    Assertions.assertEquals(1, unsortedValues[containers + 8]);
    Assertions.assertEquals(3, unsortedValues[containers + 10]);
    unsortedValues[containers + 8] = 5;
    assertInvalid(unsortedValues);
  }

  @Test
  public void testNegativeNumberOfContainersThrows() throws IOException
  {
    final byte[] numContainers = Arrays.copyOf(legacy(1), 17);
    ByteBuffer.wrap(numContainers).putInt(13, -1);
    assertInvalid(numContainers);
  }

  /**
   * A counter that was read can be changed and written like any other.
   */
  @Test
  public void testAddAndFoldAfterRead() throws IOException
  {
    final RoaringBitmap64Counter counter = RoaringBitmap64Counter.fromExternalBytes(ByteBuffer.wrap(legacy(1, 2)));
    counter.add(2);
    counter.add(10_000_000_000L);
    counter.fold(RoaringBitmap64Counter.fromExternalBytes(ByteBuffer.wrap(legacy(2, 20_000_000_000L))));
    assertRead(new long[]{1, 2, 10_000_000_000L, 20_000_000_000L}, safe(bytes(counter)));
  }

  /**
   * Nodes also read the results of other nodes with the validation, so it must accept everything that Druid writes.
   */
  @Test
  public void testReadsAllKindsOfBitmapsOfOtherNodes()
  {
    final Random random = new Random(1);
    for (int round = 0; round < 20; round++) {
      final RoaringBitmap64Counter counter = new RoaringBitmap64Counter();
      for (int part = 0; part < 3; part++) {
        final RoaringBitmap64Counter other = new RoaringBitmap64Counter();
        final long start = random.nextLong();
        // array, bitmap and run containers, and full containers
        for (int i = 0; i < 100; i++) {
          other.add(random.nextLong());
        }

        for (int i = 0; i < 20_000; i++) {
          other.add(start + random.nextInt(100_000));
        }

        for (int i = 0; i < 150_000; i++) {
          other.add(start + 10_000_000_000L + i);
        }

        counter.fold(safe(bytes(other)));
      }

      Assertions.assertEquals(counter.getCardinality(), safe(bytes(counter)).getCardinality());
    }
  }

  /**
   * Only the given bytes of the buffer are read, and its position does not change.
   */
  @Test
  public void testReadsPartOfABuffer() throws IOException
  {
    final byte[] bytes = legacy(1, 2);
    final ByteBuffer buffer = ByteBuffer.allocate(bytes.length + 6);
    Arrays.fill(buffer.array(), (byte) 9);
    buffer.position(3);
    buffer.duplicate().put(bytes);

    final Bitmap64 read = Bitmap64ExactCountObjectStrategy.STRATEGY.fromByteBufferSafe(buffer, bytes.length);
    Assertions.assertEquals(3, buffer.position());
    assertRead(new long[]{1, 2}, read);
    Assertions.assertThrows(
        IAE.class,
        () -> Bitmap64ExactCountObjectStrategy.STRATEGY.fromByteBufferSafe(buffer, buffer.remaining() + 1)
    );
  }

  @Test
  public void testObjectStrategyStoresNullAsNoBytes()
  {
    Assertions.assertEquals(0, Bitmap64ExactCountObjectStrategy.STRATEGY.toBytes(null).length);

    final Bitmap64 read = Bitmap64ExactCountObjectStrategy.STRATEGY.fromByteBuffer(ByteBuffer.allocate(0), 0);
    Assertions.assertNotNull(read);
    Assertions.assertEquals(0, read.getCardinality());
  }

  private static void assertInvalid(final byte[] bytes)
  {
    final IAE e = Assertions.assertThrows(IAE.class, () -> RoaringBitmap64Counter.fromExternalBytes(ByteBuffer.wrap(bytes)));
    Assertions.assertTrue(
        e.getMessage().startsWith("Cannot read a Bitmap64 exact count value of [" + bytes.length + "] bytes"),
        e.getMessage()
    );
    Assertions.assertThrows(IAE.class, () -> safe(bytes));
    Assertions.assertThrows(IAE.class, () -> deserialize(bytes));
    Assertions.assertThrows(IAE.class, () -> deserialize(StringUtils.encodeBase64String(bytes)));
  }

  private static void assertRead(final long[] values, final Bitmap64 read)
  {
    Assertions.assertEquals(values.length, read.getCardinality());
    for (long value : values) {
      read.add(value);
    }

    Assertions.assertEquals(values.length, read.getCardinality());
  }

  private static byte[] bytes(final RoaringBitmap64Counter counter)
  {
    final ByteBuffer buffer = counter.toByteBuffer();
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    return bytes;
  }

  private static Bitmap64 safe(final byte[] bytes)
  {
    return Bitmap64ExactCountObjectStrategy.STRATEGY.fromByteBufferSafe(ByteBuffer.wrap(bytes), bytes.length);
  }

  private static Object decodeBase64(final byte[] bytes)
  {
    final String expression = StringUtils.format(
        "complex_decode_base64('%s', '%s')",
        Bitmap64ExactCountModule.TYPE_NAME,
        StringUtils.encodeBase64String(bytes)
    );
    return Parser.parse(expression, ExprMacroTable.nil()).eval(InputBindings.nilBindings()).value();
  }

  private static Object deserialize(final Object value)
  {
    return Bitmap64ExactCountMergeComplexMetricSerde.deserializeRoaringBitmap64Counter(value);
  }

  private static byte[] legacy(final long... values) throws IOException
  {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    // the legacy format is the default
    Roaring64NavigableMap.bitmapOf(values).serialize(new DataOutputStream(out));
    return out.toByteArray();
  }

  private static byte[] portable(final long... values) throws IOException
  {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    Roaring64NavigableMap.bitmapOf(values).serializePortable(new DataOutputStream(out));
    return out.toByteArray();
  }
}
