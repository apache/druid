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

import org.apache.datasketches.common.ArrayOfLongsSerDe;
import org.apache.datasketches.memory.Memory;
import org.apache.datasketches.quantiles.ItemsSketch;
import org.apache.druid.java.util.common.StringUtils;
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
  public void testBeyondSketchLimit()
  {
    final ItemsSketch<Integer> sketch = sketchOf(10_000);
    final int numPartitions = 10 * sketch.getMaxPartitions();

    final Integer[] boundaries = ItemsSketchPartitions.getBoundaries(sketch, numPartitions);
    Assertions.assertEquals(numPartitions + 1, boundaries.length);
    Assertions.assertEquals(0, boundaries[0]);
    Assertions.assertEquals(9_999, boundaries[numPartitions]);
  }

  @Test
  public void testFewerItemsThanPartitions()
  {
    Assertions.assertArrayEquals(new Integer[]{0, 0, 0}, ItemsSketchPartitions.getBoundaries(sketchOf(1), 2));
    Assertions.assertArrayEquals(new Integer[]{0, 1, 2, 2}, ItemsSketchPartitions.getBoundaries(sketchOf(3), 3));
  }

  @Test
  public void testRankRounding()
  {
    // 29 / 50 * 100 is 57.99999999999999 in floating point; the sketch rounds the natural rank before flooring it.
    final Integer[] boundaries = ItemsSketchPartitions.getBoundaries(sketchOf(100), 50);
    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals(2 * i, boundaries[i]);
    }
    Assertions.assertEquals(99, boundaries[50]);
  }

  @Test
  public void testEstimationModeSketchImage()
  {
    // Written by datasketches-java 4.2.0 with k = 4 from (i % 7) * 7 for i < 20, shuffled with new Random(9).
    final ItemsSketch<Long> sketch = ItemsSketch.getInstance(
        Long.class,
        Memory.wrap(StringUtils.decodeBase64String(
            "AgMICAQAAAAUAAAAAAAAAAAAAAAAAAAAKgAAAAAAAAAHAAAAAAAAAA4AAAAAAAAAAAAAAAAAAAAOAAAAAAAAAA4AAAAAAAAA"
            + "FQAAAAAAAAAjAAAAAAAAACoAAAAAAAAA"
        )),
        Comparator.naturalOrder(),
        new ArrayOfLongsSerDe()
    );
    Assertions.assertTrue(sketch.isEstimationMode());
    Assertions.assertTrue(sketch.getMaxPartitions() < 10);
    Assertions.assertArrayEquals(
        new Long[]{0L, 14L, 14L, 14L, 21L, 21L, 35L, 35L, 42L, 42L, 42L},
        ItemsSketchPartitions.getBoundaries(sketch, 10)
    );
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
