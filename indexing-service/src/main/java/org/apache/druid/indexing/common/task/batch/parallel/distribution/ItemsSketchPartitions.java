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

import com.google.common.base.Preconditions;
import org.apache.datasketches.quantiles.ItemsSketch;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;

import java.lang.reflect.Array;

/**
 * Partition boundaries of a {@link ItemsSketch} for any number of partitions.
 */
public class ItemsSketchPartitions
{
  private ItemsSketchPartitions()
  {
  }

  /**
   * Returns the boundaries of at most {@code numPartitions} partitions of about equal size, starting with the min item
   * and ending with the max item. The count is capped at {@link ItemsSketch#getMaxPartitions()}, the most the sketch
   * can resolve, so the result can hold fewer than {@code numPartitions + 1} boundaries.
   */
  public static <T> T[] getBoundaries(final ItemsSketch<T> sketch, final int numPartitions)
  {
    Preconditions.checkArgument(numPartitions > 0, "numPartitions must be positive but is %s", numPartitions);
    final int supported = Math.min(numPartitions, sketch.getMaxPartitions());
    if (supported < 1) {
      // Too few items for the library to partition: one partition from min to max.
      @SuppressWarnings("unchecked")
      final T[] minAndMax = (T[]) Array.newInstance(sketch.getClassOfT(), 2);
      minAndMax[0] = sketch.getMinItem();
      minAndMax[1] = sketch.getMaxItem();
      return minAndMax;
    }
    return sketch.getPartitionBoundariesFromNumParts(supported, QuantileSearchCriteria.EXCLUSIVE).getBoundaries();
  }
}
