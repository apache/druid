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

package org.apache.druid.indexing.common.task.batch.parallel.distribution;

import org.apache.datasketches.quantiles.ItemsSketch;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Comparator;

public class ItemsSketchPartitionsTest
{
  @Test
  public void testWithinLimit()
  {
    final ItemsSketch<Integer> sketch = sketchOf(10_000);
    Assertions.assertTrue(sketch.getMaxPartitions() > 4);

    final Integer[] boundaries = ItemsSketchPartitions.getBoundaries(sketch, 4);
    Assertions.assertEquals(5, boundaries.length);
    Assertions.assertEquals(0, boundaries[0]);
    Assertions.assertEquals(9_999, boundaries[4]);
    for (int i = 1; i < 4; i++) {
      Assertions.assertEquals(2_500 * i, boundaries[i], 100);
    }
  }

  @Test
  public void testAtLimit()
  {
    final ItemsSketch<Integer> sketch = sketchOf(10_000);
    final int max = sketch.getMaxPartitions();

    final Integer[] boundaries = ItemsSketchPartitions.getBoundaries(sketch, max);
    Assertions.assertEquals(max + 1, boundaries.length);
    Assertions.assertEquals(0, boundaries[0]);
    Assertions.assertEquals(9_999, boundaries[max]);
  }

  @Test
  public void testBeyondLimit()
  {
    final ItemsSketch<Integer> sketch = sketchOf(10_000);
    final int max = sketch.getMaxPartitions();

    final Integer[] boundaries = ItemsSketchPartitions.getBoundaries(sketch, 10 * max);
    Assertions.assertEquals(max + 1, boundaries.length);
    Assertions.assertEquals(0, boundaries[0]);
    Assertions.assertEquals(9_999, boundaries[max]);
  }

  @Test
  public void testOneItem()
  {
    final ItemsSketch<Integer> sketch = sketchOf(1);
    Assertions.assertEquals(0, sketch.getMaxPartitions());

    Assertions.assertArrayEquals(new Integer[]{0, 0}, ItemsSketchPartitions.getBoundaries(sketch, 1));
    Assertions.assertArrayEquals(new Integer[]{0, 0}, ItemsSketchPartitions.getBoundaries(sketch, 5));
  }

  @Test
  public void testTwoItemsBeyondLimit()
  {
    final ItemsSketch<Integer> sketch = sketchOf(2);
    Assertions.assertEquals(1, sketch.getMaxPartitions());

    Assertions.assertArrayEquals(new Integer[]{0, 1}, ItemsSketchPartitions.getBoundaries(sketch, 2));
  }

  @Test
  public void testNonPositiveCount()
  {
    Assertions.assertThrows(IllegalArgumentException.class, () -> ItemsSketchPartitions.getBoundaries(sketchOf(10), 0));
  }

  private static ItemsSketch<Integer> sketchOf(final int n)
  {
    final ItemsSketch<Integer> sketch = ItemsSketch.getInstance(Integer.class, 128, Comparator.naturalOrder());
    for (int i = 0; i < n; i++) {
      sketch.update(i);
    }
    return sketch;
  }
}
