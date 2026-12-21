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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

class RoaringBitmap32CounterTest
{
  private static Set<Integer> randomValues(final Random random, final int count)
  {
    final Set<Integer> values = new HashSet<>();
    for (int i = 0; i < count; i++) {
      switch (random.nextInt(3)) {
        case 0:
          values.add(random.nextInt(1 << 20)); // dense
          break;
        case 1:
          values.add(random.nextInt()); // anywhere, including negative ints
          break;
        default:
          values.add(-1 - random.nextInt(1000)); // the end of the unsigned range
          break;
      }
    }
    return values;
  }

  private static RoaringBitmap32Counter counterOf(final Set<Integer> values)
  {
    final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
    for (int value : values) {
      counter.add(value);
    }
    return counter;
  }

  /**
   * A view over serialized data, as a value read from a segment is.
   */
  private static RoaringBitmap32Counter view(final byte[] bytes)
  {
    return RoaringBitmap32Counter.fromStoredBytes(ByteBuffer.wrap(bytes));
  }

  /**
   * A copy of serialized data that can come from outside Druid, validated.
   */
  private static RoaringBitmap32Counter validated(final byte[] bytes)
  {
    return RoaringBitmap32Counter.fromExternalBytes(ByteBuffer.wrap(bytes));
  }

  private static byte[] bytes(final RoaringBitmap32Counter counter)
  {
    return counter.toByteBuffer().array();
  }

  private static Set<Integer> contents(final byte[] bytes)
  {
    final RoaringBitmap bitmap = new RoaringBitmap();
    try {
      bitmap.deserialize(new java.io.DataInputStream(new java.io.ByteArrayInputStream(bytes)));
    }
    catch (java.io.IOException e) {
      throw new RuntimeException(e);
    }
    final Set<Integer> values = new HashSet<>();
    bitmap.forEach((org.roaringbitmap.IntConsumer) values::add);
    Assertions.assertEquals(values.size(), bitmap.getLongCardinality());
    return values;
  }

  @Test
  void testSerializedFormIsAPortableRoaringBitmap()
  {
    final Random random = new Random(1);
    for (int count : new int[]{0, 1, 10, 5000}) {
      final Set<Integer> values = randomValues(random, count);
      final byte[] written = bytes(counterOf(values));
      Assertions.assertEquals(values, contents(written));

      // and the same bytes as a plain roaring bitmap of the same values
      final MutableRoaringBitmap expected = new MutableRoaringBitmap();
      values.forEach(expected::add);
      expected.runOptimize();
      final ByteBuffer expectedBuffer = ByteBuffer.allocate(expected.serializedSizeInBytes())
                                                  .order(ByteOrder.LITTLE_ENDIAN);
      expected.serialize(expectedBuffer);
      Assertions.assertArrayEquals(expectedBuffer.array(), written);
    }
  }

  @Test
  void testRoundTrip()
  {
    final Set<Integer> values = randomValues(new Random(2), 20000);
    final RoaringBitmap32Counter copy = validated(bytes(counterOf(values)));
    Assertions.assertEquals(values.size(), copy.getCardinality());
    Assertions.assertEquals(values, contents(bytes(copy)));
  }

  @Test
  void testFoldIsSetUnion()
  {
    final Random random = new Random(3);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    final Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < 50; i++) {
      final Set<Integer> values = randomValues(random, 1 + random.nextInt(300));
      expected.addAll(values);
      // alternate between values that are views over serialized data and values that were built in memory
      union.fold(i % 2 == 0 ? view(bytes(counterOf(values))) : counterOf(values));
      if (i % 7 == 0) {
        // reading in between must not leave a stale result behind
        Assertions.assertEquals(expected.size(), union.getCardinality());
        Assertions.assertEquals(expected, contents(bytes(union)));
      }
    }
    Assertions.assertEquals(expected.size(), union.getCardinality());
    Assertions.assertEquals(expected, contents(bytes(union)));
  }

  @Test
  void testFoldIntoViewAndFoldOfSelfAndNull()
  {
    final Set<Integer> first = randomValues(new Random(4), 100);
    final Set<Integer> second = randomValues(new Random(5), 100);
    final RoaringBitmap32Counter view = view(bytes(counterOf(first)));
    view.fold(counterOf(second));
    view.fold(null);
    view.fold(view);
    final Set<Integer> expected = new HashSet<>(first);
    expected.addAll(second);
    Assertions.assertEquals(expected.size(), view.getCardinality());
    Assertions.assertEquals(expected, contents(bytes(view)));
  }

  @Test
  void testFoldedCounterCanStillBeModified()
  {
    final RoaringBitmap32Counter source = new RoaringBitmap32Counter();
    source.add(1);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    union.fold(source);
    Assertions.assertEquals(1, union.getCardinality());

    // the folded counter is a build counter that is still being written to
    source.add(2);
    source.add(1 << 20);
    Assertions.assertEquals(1, union.getCardinality());
    Assertions.assertEquals(3, source.getCardinality());
  }

  @Test
  void testAddAfterReadingAndFolding()
  {
    final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
    counter.add(1);
    counter.add(1 << 20);
    Assertions.assertEquals(2, counter.getCardinality());
    counter.fold(counterOf(new HashSet<>(Arrays.asList(2, 3, 1 << 20))));
    counter.add(4);
    Assertions.assertEquals(5, counter.getCardinality());
    Assertions.assertEquals(5, contents(bytes(counter)).size());
  }

  @Test
  void testZeroIsAValue()
  {
    final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
    counter.add(0);
    counter.add(0);
    counter.add(7);
    Assertions.assertEquals(2, counter.getCardinality());
  }

  @Test
  void testReadsFromRegionOfLargerBufferWithoutChangingIt()
  {
    final Set<Integer> values = randomValues(new Random(6), 500);
    final byte[] serialized = bytes(counterOf(values));
    final ByteBuffer larger = ByteBuffer.allocateDirect(serialized.length + 20).order(ByteOrder.BIG_ENDIAN);
    larger.position(10);
    larger.put(serialized);
    larger.position(10);
    larger.limit(10 + serialized.length);

    final RoaringBitmap32Counter counter = RoaringBitmap32Counter.fromStoredBytes(larger);
    Assertions.assertEquals(10, larger.position());
    Assertions.assertEquals(10 + serialized.length, larger.limit());
    Assertions.assertEquals(ByteOrder.BIG_ENDIAN, larger.order());
    Assertions.assertEquals(values.size(), counter.getCardinality());
    Assertions.assertEquals(values, contents(bytes(counter)));
  }

  @Test
  void testObjectStrategyReadsWithoutCopyAndWritesTheSameBytes()
  {
    final Bitmap32ExactCountObjectStrategy strategy = new Bitmap32ExactCountObjectStrategy();
    final Set<Integer> values = randomValues(new Random(7), 500);
    final byte[] serialized = strategy.toBytes(counterOf(values));
    final ByteBuffer column = ByteBuffer.allocate(serialized.length + 3);
    column.put(new byte[]{9, 9, 9});
    column.put(serialized);
    column.position(3);

    final Bitmap32 read = strategy.fromByteBuffer(column, serialized.length);
    Assertions.assertEquals(values.size(), read.getCardinality());
    Assertions.assertArrayEquals(serialized, strategy.toBytes(read));
  }

  @Test
  void testObjectStrategyStoresNullAndEmptyAsNoBytes()
  {
    final Bitmap32ExactCountObjectStrategy strategy = new Bitmap32ExactCountObjectStrategy();
    Assertions.assertEquals(0, strategy.toBytes(null).length);
    Assertions.assertEquals(0, strategy.toBytes(new RoaringBitmap32Counter()).length);

    final Bitmap32 read = strategy.fromByteBuffer(ByteBuffer.allocate(0), 0);
    Assertions.assertNotNull(read);
    Assertions.assertEquals(0, read.getCardinality());
  }

  @Test
  void testCorruptDataThrows()
  {
    final byte[] valid = bytes(counterOf(randomValues(new Random(8), 2000)));
    Assertions.assertThrows(IAE.class, () -> validated(new byte[0]));
    Assertions.assertThrows(IAE.class, () -> validated(new byte[]{1, 2, 3, 4, 5}));
    final IAE e = Assertions.assertThrows(IAE.class, () -> validated(Arrays.copyOf(valid, 6)));
    Assertions.assertEquals(
        "Cannot read a Bitmap32 exact count value of [6] bytes, they are not a serialized 32 bit roaring bitmap",
        e.getMessage()
    );

    final Bitmap32ExactCountObjectStrategy strategy = new Bitmap32ExactCountObjectStrategy();
    final IAE underflow = Assertions.assertThrows(
        IAE.class,
        () -> strategy.fromByteBufferSafe(ByteBuffer.wrap(valid, 0, 10), 11)
    );
    Assertions.assertEquals(
        "Cannot read a Bitmap32 exact count value of [11] bytes, only [10] bytes remain",
        underflow.getMessage()
    );
  }

  /**
   * A serialized bitmap without run containers starts with a cookie, the number of containers,
   * then the key and the cardinality minus one of every container as two little endian chars,
   * then the offset of every container as a little endian int.
   * Here the second container gets the key of the first one, which wrapping the bytes does not notice.
   */
  @Test
  void testBytesFromOutsideWithDuplicateKeysThrow()
  {
    final byte[] serialized = bytes(counterOf(Set.of(1, 3, 65536 + 1)));
    Assertions.assertEquals(2, ByteBuffer.wrap(serialized).order(ByteOrder.LITTLE_ENDIAN).getInt(4));
    ByteBuffer.wrap(serialized).order(ByteOrder.LITTLE_ENDIAN).putChar(12, (char) 0);
    Assertions.assertEquals(
        3,
        RoaringBitmap32Counter.fromStoredBytes(ByteBuffer.wrap(serialized)).getCardinality(),
        "wrapping the bytes counts the duplicate key twice"
    );

    final IAE e = Assertions.assertThrows(IAE.class, () -> validated(serialized));
    Assertions.assertTrue(e.getMessage().contains("its containers are repeated, out of order"), e.getMessage());
    Assertions.assertThrows(
        IAE.class,
        () -> new Bitmap32ExactCountObjectStrategy().fromByteBufferSafe(ByteBuffer.wrap(serialized), serialized.length)
    );
  }

  /**
   * Every container header points at the data of the first container, and only that data is there.
   * Wrapping the bytes reads all containers from that one region,
   * so folding it copies that region once per container, which takes far more memory than the bytes.
   * Reading the bytes fully reads them one after the other, and runs out of bytes.
   */
  @Test
  void testBytesFromOutsideWithSharedContainerDataThrow()
  {
    final int numContainers = 16;
    final int valuesPerContainer = 100;
    final Set<Integer> values = new HashSet<>();
    for (int key = 0; key < numContainers; key++) {
      for (int i = 0; i < valuesPerContainer; i++) {
        // not consecutive, so that the containers stay array containers when the bitmap is run optimized
        values.add((key << 16) + 2 * i);
      }
    }
    final ByteBuffer valid = ByteBuffer.wrap(bytes(counterOf(values))).order(ByteOrder.LITTLE_ENDIAN);
    final int firstOffset = 8 + 8 * numContainers;
    Assertions.assertEquals(firstOffset, valid.getInt(8 + 4 * numContainers));
    final ByteBuffer forged = ByteBuffer.allocate(firstOffset + 2 * valuesPerContainer).order(ByteOrder.LITTLE_ENDIAN);
    forged.put(valid.array(), 0, forged.capacity());
    for (int i = 0; i < numContainers; i++) {
      forged.putInt(8 + 4 * numContainers + 4 * i, firstOffset);
    }
    final byte[] bytes = forged.array();
    Assertions.assertEquals(
        numContainers * valuesPerContainer,
        RoaringBitmap32Counter.fromStoredBytes(ByteBuffer.wrap(bytes)).getCardinality(),
        "wrapping the bytes reads every container from the shared region"
    );

    Assertions.assertThrows(IAE.class, () -> validated(bytes));
    Assertions.assertThrows(
        IAE.class,
        () -> new Bitmap32ExactCountObjectStrategy().fromByteBufferSafe(ByteBuffer.wrap(bytes), bytes.length)
    );
  }

  /**
   * Nothing can follow the bitmap, not even zeros, because Druid does not store them after 32 bit bitmaps.
   */
  @Test
  void testBytesFromOutsideFollowedByOtherBytesThrow()
  {
    final Bitmap32ExactCountObjectStrategy strategy = new Bitmap32ExactCountObjectStrategy();
    // array, bitmap and run containers, and an empty bitmap
    final RoaringBitmap32Counter run = new RoaringBitmap32Counter();
    for (int i = 0; i < 10000; i++) {
      run.add(i);
    }

    final Random random = new Random(15);
    final Set<Integer> dense = new HashSet<>();
    for (int i = 0; i < 20000; i++) {
      dense.add(random.nextInt(65536));
    }

    for (RoaringBitmap32Counter counter : List.of(
        counterOf(randomValues(random, 100)),
        counterOf(dense),
        run,
        new RoaringBitmap32Counter()
    )) {
      final byte[] serialized = bytes(counter);
      Assertions.assertEquals(counter.getCardinality(), validated(serialized).getCardinality());

      final byte[] padded = Arrays.copyOf(serialized, serialized.length + 5);
      final IAE e = Assertions.assertThrows(IAE.class, () -> validated(padded));
      Assertions.assertTrue(e.getMessage().contains("followed by [5] other bytes"), e.getMessage());
      Assertions.assertThrows(
          IAE.class,
          () -> strategy.fromByteBufferSafe(ByteBuffer.wrap(padded), padded.length)
      );
      // bytes after the given number of bytes do not matter
      Assertions.assertEquals(
          counter.getCardinality(),
          strategy.fromByteBufferSafe(ByteBuffer.wrap(padded), serialized.length).getCardinality()
      );
    }
  }

  @Test
  void testObjectStrategyReadsBytesFromOutsideWithACopy()
  {
    final Bitmap32ExactCountObjectStrategy strategy = new Bitmap32ExactCountObjectStrategy();
    final Set<Integer> values = randomValues(new Random(14), 500);
    final byte[] serialized = strategy.toBytes(counterOf(values));
    final ByteBuffer column = ByteBuffer.allocate(serialized.length + 3);
    column.put(new byte[]{9, 9, 9});
    column.put(serialized);
    column.position(3);

    final Bitmap32 read = strategy.fromByteBufferSafe(column, serialized.length);
    Assertions.assertEquals(3, column.position());
    Arrays.fill(column.array(), (byte) 0);
    Assertions.assertEquals(values.size(), read.getCardinality());
    Assertions.assertArrayEquals(serialized, strategy.toBytes(read));

    // No bytes are an empty counter in a segment, but not a serialized bitmap
    Assertions.assertThrows(IAE.class, () -> strategy.fromByteBufferSafe(ByteBuffer.allocate(0), 0));
    final byte[] empty = bytes(new RoaringBitmap32Counter());
    Assertions.assertEquals(0, strategy.fromByteBufferSafe(ByteBuffer.wrap(empty), empty.length).getCardinality());
  }

  @Test
  void testToIntChecksTheRange()
  {
    Assertions.assertEquals(0, RoaringBitmap32Counter.toInt(0L));
    Assertions.assertEquals(Integer.MAX_VALUE, RoaringBitmap32Counter.toInt(Integer.MAX_VALUE));
    Assertions.assertEquals(Integer.MIN_VALUE, RoaringBitmap32Counter.toInt(Integer.MIN_VALUE));
    Assertions.assertThrows(IAE.class, () -> RoaringBitmap32Counter.toInt(Integer.MAX_VALUE + 1L));
    Assertions.assertThrows(IAE.class, () -> RoaringBitmap32Counter.toInt(Integer.MIN_VALUE - 1L));
    Assertions.assertThrows(IAE.class, () -> RoaringBitmap32Counter.toInt(1L << 40));
  }

  @Test
  void testValidatedReadDoesNotKeepTheCallersArray()
  {
    final Set<Integer> values = randomValues(new Random(9), 300);
    final byte[] serialized = bytes(counterOf(values));
    final RoaringBitmap32Counter counter = validated(serialized);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    union.fold(counter);

    // the caller reuses its array
    Arrays.fill(serialized, (byte) 0);

    Assertions.assertEquals(values.size(), counter.getCardinality());
    Assertions.assertEquals(values.size(), union.getCardinality());
    Assertions.assertEquals(values, contents(bytes(union)));
  }

  @Test
  void testFoldWhileTheOtherCounterIsBeingWrittenTo() throws Exception
  {
    final RoaringBitmap32Counter source = new RoaringBitmap32Counter();
    final java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean(false);
    final java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    final java.util.concurrent.Future<?> writer = executor.submit(() -> {
      for (int i = 1; i <= 200_000; i++) {
        source.add(i * 3);
      }
      done.set(true);
    });

    try {
      long previous = 0;
      while (!done.get()) {
        // every snapshot is complete and consistent: it can be read, and only grows
        final RoaringBitmap32Counter accumulator = new RoaringBitmap32Counter();
        accumulator.fold(source);
        final long cardinality = accumulator.getCardinality();
        Assertions.assertTrue(cardinality >= previous);
        Assertions.assertEquals(cardinality, contents(bytes(accumulator)).size());
        previous = cardinality;
      }
      writer.get();
    }
    finally {
      executor.shutdownNow();
    }
    Assertions.assertEquals(200_000, source.getCardinality());
  }

  /**
   * Folds many views over serialized data, as a merge of stored values does.
   * The counter copies every one of them, and only refers to the bitmap it owns.
   */
  @Test
  void testFoldingManyCountersOwnsOneBitmap()
  {
    final Random random = new Random(10);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    final Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < 1000; i++) {
      final Set<Integer> values = randomValues(random, 1 + random.nextInt(5));
      expected.addAll(values);
      union.fold(view(bytes(counterOf(values))));
      Assertions.assertFalse(union.isView());
    }
    Assertions.assertEquals(expected.size(), union.getCardinality());
    Assertions.assertEquals(expected, contents(bytes(union)));
  }

  /**
   * An accumulator that has merged its inputs is itself folded into another one, and keeps changing afterwards.
   */
  @Test
  void testFoldOfAMergedAccumulatorDoesNotShareState()
  {
    final RoaringBitmap32Counter source = new RoaringBitmap32Counter();
    source.fold(view(bytes(counterOf(new HashSet<>(Arrays.asList(1, 2))))));
    source.fold(view(bytes(counterOf(new HashSet<>(Arrays.asList(2, 3))))));
    Assertions.assertEquals(3, source.getCardinality());

    final RoaringBitmap32Counter first = new RoaringBitmap32Counter();
    first.fold(source);
    first.add(100);
    source.add(200);

    Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 2, 3, 100)), contents(bytes(first)));
    Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 2, 3, 200)), contents(bytes(source)));
  }

  /**
   * A view folded into an empty counter is copied, and the counter gives the same bytes back.
   * Folding a second bitmap, or adding a value, leaves the folded bitmap as it was.
   */
  @Test
  void testViewFoldedIntoAnEmptyCounterIsCopied()
  {
    final Set<Integer> values = new HashSet<>();
    for (int i = 0; i < 2000; i++) {
      values.add(i * 7);
    }
    final byte[] serialized = bytes(counterOf(values));

    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    union.fold(view(serialized));
    Assertions.assertFalse(union.isView());
    Assertions.assertEquals(values.size(), union.getCardinality());
    Assertions.assertArrayEquals(serialized, bytes(union));

    union.fold(view(bytes(counterOf(new HashSet<>(Arrays.asList(1, 3))))));
    Assertions.assertFalse(union.isView());
    Assertions.assertEquals(values.size() + 2, union.getCardinality());

    final RoaringBitmap32Counter view = view(serialized);
    final RoaringBitmap32Counter other = new RoaringBitmap32Counter();
    other.fold(view);
    other.add(1);
    Assertions.assertEquals(values.size(), view.getCardinality());
    Assertions.assertEquals(values.size() + 1, other.getCardinality());
  }

  /**
   * Sparse and non sparse inputs are merged in different ways, depending on what was merged already.
   * Folds both kinds in turn, many times, so that both ways are used on the same counter, and compares with the values.
   */
  @Test
  void testMergingSparseAndDenseInputsGivesTheUnion()
  {
    final Random random = new Random(11);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    final Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < 600; i++) {
      final Set<Integer> values = new HashSet<>();
      if (i % 50 < 40) {
        // sparse: a few values that are far apart
        for (int j = 0; j < 3; j++) {
          values.add(random.nextInt(Integer.MAX_VALUE));
        }
      } else {
        // clustered: many values in a few containers
        for (int j = 0; j < 300; j++) {
          values.add(random.nextInt(1 << 18));
        }
      }
      expected.addAll(values);
      union.fold(view(bytes(counterOf(values))));
      if (i % 97 == 0) {
        Assertions.assertEquals(expected.size(), union.getCardinality());
      }
    }
    Assertions.assertEquals(expected.size(), union.getCardinality());
    Assertions.assertEquals(expected, contents(bytes(union)));
  }

  /**
   * Small bitmaps, or bitmaps that are small compared to the counter, are added value by value, the others are OR-ed
   * into it.
   * Bitmaps of 1 to 40 values, folded into a counter that grows to a few thousand containers, take both ways.
   * Values at the ends of the range must end up in the union, and the folded bitmaps must stay as they were.
   */
  @Test
  void testSmallAndLargeBitmapsFoldedIntoALargeCounter()
  {
    final Random random = new Random(12);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    final Set<Integer> expected = new HashSet<>();
    final List<byte[]> folded = new ArrayList<>();
    for (int i = 0; i < 2000; i++) {
      final Set<Integer> values = new HashSet<>();
      final int size = 1 + i % 40;
      for (int j = 0; j < size; j++) {
        values.add(random.nextInt());
      }
      values.add(i % 3 == 0 ? 0 : -1);
      expected.addAll(values);
      final byte[] bytes = bytes(counterOf(values));
      folded.add(bytes.clone());
      union.fold(RoaringBitmap32Counter.fromStoredBytes(ByteBuffer.wrap(bytes)));
    }
    Assertions.assertEquals(expected.size(), union.getCardinality());
    Assertions.assertEquals(expected, contents(bytes(union)));

    // a counter that was folded into another one is not changed by it
    final RoaringBitmap32Counter source = view(folded.get(1));
    final Set<Integer> sourceValues = contents(folded.get(1));
    union.fold(source);
    Assertions.assertEquals(sourceValues, contents(bytes(source)));
  }

  /**
   * Large folded bitmaps are OR-ed into the owned bitmap.
   * Every read, and every fold into another counter, must see all values folded so far,
   * and a counter that received them must not change when more bitmaps are folded into the source afterwards.
   */
  @Test
  void testFoldingLargeBitmaps()
  {
    final Random random = new Random(13);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    final Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < 30; i++) {
      final Set<Integer> values = new HashSet<>();
      while (values.size() < 100) {
        values.add(random.nextInt(1 << 20));
      }
      expected.addAll(values);
      union.fold(RoaringBitmap32Counter.fromStoredBytes(ByteBuffer.wrap(bytes(counterOf(values)))));
      if (i % 7 == 0) {
        Assertions.assertEquals(expected.size(), union.getCardinality());
      }
      if (i % 5 == 0) {
        final RoaringBitmap32Counter copy = new RoaringBitmap32Counter();
        copy.fold(union);
        final Set<Integer> expectedCopy = new HashSet<>(expected);
        union.fold(counterOf(Set.of(-1, 1 << 30)));
        expected.add(-1);
        expected.add(1 << 30);
        Assertions.assertEquals(expectedCopy, contents(bytes(copy)));
      }
    }
    Assertions.assertEquals(expected.size(), union.getCardinality());
    Assertions.assertEquals(expected, contents(bytes(union)));
  }

  /**
   * A counter that receives the copy of the bitmap that another counter owns owns that copy.
   * Its serialized form is as small as that of the other counter, because the bitmap it owns is run optimized.
   * It also stays independent of the other counter.
   */
  @Test
  void testFoldingAnOwnedBitmapIntoAnEmptyCounter()
  {
    final RoaringBitmap32Counter source = new RoaringBitmap32Counter();
    for (int i = 0; i < 1_000_000; i++) {
      source.add(i);
    }
    final RoaringBitmap32Counter target = new RoaringBitmap32Counter();
    target.fold(source);
    Assertions.assertFalse(target.isView());
    Assertions.assertEquals(source.toByteBuffer().remaining(), target.toByteBuffer().remaining());

    source.add(-1);
    target.add(-2);
    Assertions.assertEquals(1_000_001, source.getCardinality());
    Assertions.assertEquals(1_000_001, target.getCardinality());
    Assertions.assertFalse(contents(bytes(target)).contains(-1));
    Assertions.assertFalse(contents(bytes(source)).contains(-2));
  }

  /**
   * Empty counters, which is what null and empty stored values are read as, are skipped,
   * and do not change what a counter holds.
   */
  @Test
  void testFoldingEmptyCountersIsSkipped()
  {
    final byte[] serialized = bytes(counterOf(new HashSet<>(Arrays.asList(5, 6, 7))));
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    union.fold(new RoaringBitmap32Counter());
    Assertions.assertFalse(union.isView());
    union.fold(view(serialized));
    union.fold(new RoaringBitmap32Counter());
    final RoaringBitmap32Counter emptyOwned = new RoaringBitmap32Counter();
    Assertions.assertEquals(0, emptyOwned.getCardinality());
    union.fold(emptyOwned);
    Assertions.assertFalse(union.isView());
    Assertions.assertArrayEquals(serialized, bytes(union));
  }

  /**
   * The result of an aggregation can be serialized after the segment it was read from is unmapped,
   * for example by a background cache population.
   * So a counter must not refer to the buffers of the views folded into it, whichever way they were added.
   * Overwrites the buffers after folding, and checks that the counters still hold the folded values.
   */
  @Test
  void testCounterDoesNotReadTheBuffersOfFoldedViews()
  {
    final Random random = new Random(14);
    final List<byte[]> buffers = new ArrayList<>();
    final List<RoaringBitmap32Counter> counters = new ArrayList<>();
    final List<Set<Integer>> expected = new ArrayList<>();
    // folded into an empty counter, added value by value, OR-ed in, for sparse, array, bitmap and run containers
    final int[] sizes = {5, 3, 2000, 70_000};
    for (final int size : sizes) {
      final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
      final Set<Integer> values = new HashSet<>();
      for (int i = 0; i < 3; i++) {
        final Set<Integer> folded = new HashSet<>();
        final int start = random.nextInt(1 << 24);
        for (int j = 0; j < size; j++) {
          folded.add(size == 70_000 ? start + j : random.nextInt(1 << 24));
        }
        values.addAll(folded);
        final byte[] bytes = bytes(counterOf(folded));
        buffers.add(bytes);
        counter.fold(view(bytes));
      }
      counters.add(counter);
      expected.add(values);
    }

    for (final byte[] bytes : buffers) {
      Arrays.fill(bytes, (byte) 0x55);
    }
    for (int i = 0; i < counters.size(); i++) {
      Assertions.assertEquals(expected.get(i).size(), counters.get(i).getCardinality());
      Assertions.assertEquals(expected.get(i), contents(bytes(counters.get(i))));
    }
  }

  /**
   * Stored values are read from read only buffers. Folding views over them, and modifying the counters they were
   * folded into, must work without writing to the buffers.
   */
  @Test
  void testFoldingViewsOverReadOnlyBuffers()
  {
    final Random random = new Random(13);
    final RoaringBitmap32Counter union = new RoaringBitmap32Counter();
    final Set<Integer> expected = new HashSet<>();
    final List<byte[]> originals = new ArrayList<>();
    final List<ByteBuffer> buffers = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      final Set<Integer> values = randomValues(random, 1 + random.nextInt(100));
      expected.addAll(values);
      final byte[] bytes = bytes(counterOf(values));
      originals.add(bytes.clone());
      final ByteBuffer buffer = ByteBuffer.wrap(bytes).asReadOnlyBuffer();
      buffers.add(buffer);
      union.fold(RoaringBitmap32Counter.fromStoredBytes(buffer));
      if (i % 50 == 0) {
        union.add(i);
        expected.add(i);
      }
    }
    Assertions.assertEquals(expected, contents(bytes(union)));
    for (int i = 0; i < buffers.size(); i++) {
      final byte[] read = new byte[buffers.get(i).remaining()];
      buffers.get(i).duplicate().get(read);
      Assertions.assertArrayEquals(originals.get(i), read);
    }
  }

  @Test
  void testAddAll()
  {
    final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
    // only the 3 values from offset 1 are added; 1 and 70000 fall in different containers
    counter.addAll(new int[]{-1, 1, 70000, 1, -2}, 1, 3);
    Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 70000)), contents(bytes(counter)));

    // adding to a view keeps its values and leaves the read buffer unchanged
    final byte[] bytes = bytes(counterOf(new HashSet<>(Arrays.asList(5, 6))));
    final byte[] original = bytes.clone();
    final RoaringBitmap32Counter read = view(bytes);
    read.addAll(new int[]{6, 7}, 0, 2);
    Assertions.assertEquals(new HashSet<>(Arrays.asList(5, 6, 7)), contents(bytes(read)));
    Assertions.assertArrayEquals(original, bytes);

    // adding nothing keeps a view a view
    final RoaringBitmap32Counter unchanged = view(bytes);
    unchanged.addAll(new int[0], 0, 0);
    Assertions.assertTrue(unchanged.isView());
  }
}
