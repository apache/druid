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

package org.apache.druid.collections.bitmap;

import com.google.common.base.Function;
import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.buffer.DruidRoaringBufferAccess;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;

public class RoaringBitmapFactoryTest
{

  // testing https://github.com/metamx/bytebuffer-collections/issues/26
  @Test
  public void testIssue26()
  {
    checkEmptyComplement(new ConciseBitmapFactory());
    checkEmptyComplement(new RoaringBitmapFactory());
  }

  // used by issue 26
  private void checkEmptyComplement(BitmapFactory bitmapFactory)
  {
    int numRow = 5104234;
    ImmutableBitmap bitmap = bitmapFactory.complement(bitmapFactory.makeEmptyImmutableBitmap(), numRow);
    ImmutableBitmap notBitmap = bitmapFactory.complement(bitmap, numRow);
    Assertions.assertTrue(notBitmap.size() == 0);
    Assertions.assertTrue(notBitmap.isEmpty());
    IntIterator intIter = notBitmap.iterator();
    Assertions.assertFalse(intIter.hasNext());
  }

  @Test
  public void testUnwrapWithNull()
  {
    RoaringBitmapFactory factory = new RoaringBitmapFactory();

    ImmutableBitmap bitmap = factory.union(
        Iterables.transform(
            Collections.singletonList(new WrappedRoaringBitmap()),
            new Function<>()
            {
              @Override
              public ImmutableBitmap apply(WrappedRoaringBitmap input)
              {
                return null;
              }
            }
        )
    );

    Assertions.assertEquals(0, bitmap.size());
  }

  @Test
  public void testUnwrapMerge()
  {
    RoaringBitmapFactory factory = new RoaringBitmapFactory();

    WrappedRoaringBitmap set = new WrappedRoaringBitmap();
    set.add(1);
    set.add(3);
    set.add(5);

    ImmutableBitmap bitmap = factory.union(
        Arrays.asList(
            factory.makeImmutableBitmap(set),
            null
        )
    );

    Assertions.assertEquals(3, bitmap.size());
  }

  @Test
  public void testFirstIntersection()
  {
    final Random random = new Random(21268);
    // Exercise array, bitmap, and run containers, both heap-backed and serialized, across container boundaries.
    for (final int stepA : List.of(1, 2, 31, 1024)) {
      for (final int stepB : List.of(1, 3, 37, 2048)) {
        for (final boolean runOptimize : List.of(false, true)) {
          final MutableRoaringBitmap a = new MutableRoaringBitmap();
          final MutableRoaringBitmap b = new MutableRoaringBitmap();
          for (int value = random.nextInt(50); value < 200_000; value += stepA) {
            a.add(value);
          }
          for (int value = random.nextInt(50); value < 200_000; value += stepB) {
            b.add(value);
          }
          if (runOptimize) {
            a.runOptimize();
            b.runOptimize();
          }
          assertFirstIntersection(a, b);
          assertFirstIntersection(serialized(a), serialized(b));
        }
      }
    }
    final MutableRoaringBitmap even = new MutableRoaringBitmap();
    final MutableRoaringBitmap odd = new MutableRoaringBitmap();
    for (int value = 0; value < 200_000; value += 2) {
      even.add(value);
      odd.add(value + 1);
    }
    assertFirstIntersection(even, odd);
    odd.add(196_608);
    assertFirstIntersection(serialized(even), serialized(odd));
    assertFirstIntersection(ImmutableRoaringBitmap.bitmapOf(), ImmutableRoaringBitmap.bitmapOf(1));
    assertFirstIntersection(ImmutableRoaringBitmap.bitmapOf(0, 65_535), ImmutableRoaringBitmap.bitmapOf(65_536));
    assertFirstIntersection(
        ImmutableRoaringBitmap.bitmapOf(1, 65_536, 131_073, Integer.MAX_VALUE),
        ImmutableRoaringBitmap.bitmapOf(2, 65_537, 131_074, Integer.MAX_VALUE)
    );
    // Equal container keys can still be disjoint, and skipped keys may occur on either side.
    assertFirstIntersection(
        ImmutableRoaringBitmap.bitmapOf(0, 65_536, 196_609),
        ImmutableRoaringBitmap.bitmapOf(1, 131_072, 196_609)
    );
  }

  private static ImmutableRoaringBitmap serialized(final ImmutableRoaringBitmap bitmap)
  {
    final ByteBuffer buffer = ByteBuffer.allocateDirect(bitmap.serializedSizeInBytes());
    bitmap.serialize(buffer);
    buffer.flip();
    return new ImmutableRoaringBitmap(buffer.asReadOnlyBuffer());
  }

  private static void assertFirstIntersection(final ImmutableRoaringBitmap a, final ImmutableRoaringBitmap b)
  {
    final MutableRoaringBitmap intersection = ImmutableRoaringBitmap.and(a, b);
    final int expected = intersection.isEmpty() ? -1 : intersection.first();
    Assertions.assertEquals(expected, DruidRoaringBufferAccess.firstIntersection(a, b));
    Assertions.assertEquals(expected, DruidRoaringBufferAccess.firstIntersection(b, a));
  }
}
