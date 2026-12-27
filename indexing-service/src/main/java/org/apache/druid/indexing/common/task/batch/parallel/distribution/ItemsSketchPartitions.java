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

/**
 * Partition boundaries of a {@link ItemsSketch} for any number of partitions.
 */
public class ItemsSketchPartitions
{
  private ItemsSketchPartitions()
  {
  }

  /**
   * Returns the boundaries of {@code numPartitions} partitions of about equal size, starting with the min item and
   * ending with the max item. Unlike {@link ItemsSketch#getPartitionBoundariesFromNumParts}, this does not refuse
   * counts beyond {@link ItemsSketch#getMaxPartitions()}, and uses the same algorithm as datasketches-java 4.2.0.
   */
  public static <T> T[] getBoundaries(final ItemsSketch<T> sketch, final int numPartitions)
  {
    Preconditions.checkArgument(numPartitions > 0, "numPartitions must be positive but is %s", numPartitions);
    final double[] ranks = new double[numPartitions + 1];
    final double delta = 1.0 / numPartitions;
    for (int i = 1; i < numPartitions; i++) {
      ranks[i] = i * delta;
    }
    ranks[numPartitions] = 1.0;
    final T[] boundaries = sketch.getQuantiles(ranks, QuantileSearchCriteria.EXCLUSIVE);
    boundaries[0] = sketch.getMinItem();
    boundaries[numPartitions] = sketch.getMaxItem();
    return boundaries;
  }
}
