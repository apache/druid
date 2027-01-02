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

//CHECKSTYLE.OFF: PackageName - Must be in RoaringBitmap to reach ImmutableRoaringBitmap.highLowContainer

package org.roaringbitmap.buffer;

import java.nio.LongBuffer;

/**
 * Exposes {@link ImmutableRoaringBitmap#highLowContainer}, which is package-private. Every method on
 * {@link PointableRoaringArray} is public; only the field holding it is not.
 */
public final class DruidRoaringBufferAccess
{
  private DruidRoaringBufferAccess()
  {
  }

  public static PointableRoaringArray highLowContainer(final ImmutableRoaringBitmap bitmap)
  {
    return bitmap.highLowContainer;
  }

  /**
   * Returns the first shared nonnegative row number, or -1 if the bitmaps do not intersect.
   */
  public static int firstIntersection(final ImmutableRoaringBitmap left, final ImmutableRoaringBitmap right)
  {
    final PointableRoaringArray a = left.highLowContainer;
    final PointableRoaringArray b = right.highLowContainer;
    int i = 0;
    int j = 0;
    while (i < a.size() && j < b.size()) {
      final char keyA = a.getKeyAtIndex(i);
      final char keyB = b.getKeyAtIndex(j);
      if (keyA < keyB) {
        i = a.advanceUntil(keyB, i);
      } else if (keyA > keyB) {
        j = b.advanceUntil(keyA, j);
      } else {
        final MappeableContainer containerA = a.getContainerAtIndex(i);
        final MappeableContainer containerB = b.getContainerAtIndex(j);
        if (containerA instanceof MappeableBitmapContainer && containerB instanceof MappeableBitmapContainer) {
          final LongBuffer wordsA = ((MappeableBitmapContainer) containerA).bitmap;
          final LongBuffer wordsB = ((MappeableBitmapContainer) containerB).bitmap;
          for (int word = 0; word < wordsA.limit(); word++) {
            final long intersection = wordsA.get(word) & wordsB.get(word);
            if (intersection != 0) {
              return (keyA << 16) | (word << 6) | Long.numberOfTrailingZeros(intersection);
            }
          }
        } else if (containerA.intersects(containerB)) {
          int valueA = containerA.first();
          int valueB = containerB.first();
          while (valueA != valueB) {
            if (valueA < valueB) {
              valueA = containerA.nextValue((char) valueB);
            } else {
              valueB = containerB.nextValue((char) valueA);
            }
          }
          return (keyA << 16) | valueA;
        }
        i++;
        j++;
      }
    }
    return -1;
  }
}
