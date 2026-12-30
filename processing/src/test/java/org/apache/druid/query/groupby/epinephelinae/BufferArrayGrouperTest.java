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

package org.apache.druid.query.groupby.epinephelinae;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.MapBasedRow;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.aggregation.AggregatorAdapters;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.groupby.epinephelinae.Grouper.Entry;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;

public class BufferArrayGrouperTest
{
  private static final List<AggregatorFactory> AGGREGATOR_FACTORIES = ImmutableList.of(
      new LongSumAggregatorFactory("valueSum", "value"),
      new CountAggregatorFactory("count")
  );

  /**
   * Cardinalities around byte and word boundaries of the used-flag bitmap, which has one more slot than the
   * cardinality, for the missing value.
   */
  private static final int[] CARDINALITIES = {1, 6, 7, 8, 9, 62, 63, 64, 65, 126, 127, 128, 129, 1000};

  @Test
  public void testAggregate()
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final IntGrouper grouper = newGrouper(columnSelectorFactory, 1000);

    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    grouper.aggregate(12);
    grouper.aggregate(6);
    grouper.aggregate(10);
    grouper.aggregate(6);
    grouper.aggregate(12);
    grouper.aggregate(6);

    final List<Entry<IntKey>> expected = ImmutableList.of(
        new ReusableEntry<>(new IntKey(6), new Object[]{30L, 3L}),
        new ReusableEntry<>(new IntKey(10), new Object[]{10L, 1L}),
        new ReusableEntry<>(new IntKey(12), new Object[]{20L, 2L})
    );

    GrouperTestUtil.assertEntriesEquals(
        expected.iterator(),
        grouper.iterator(false)
    );
  }

  @Test
  public void testIteratorEmpty()
  {
    for (final int cardinality : CARDINALITIES) {
      assertIteratorKeys(cardinality, new TreeSet<>());
    }
  }

  @Test
  public void testIteratorFirstAndLastSlots()
  {
    for (final int cardinality : CARDINALITIES) {
      // Key -1 is the missing value, in the first slot; key cardinality - 1 is in the last slot.
      assertIteratorKeys(cardinality, new TreeSet<>(List.of(-1)));
      assertIteratorKeys(cardinality, new TreeSet<>(List.of(cardinality - 1)));
      assertIteratorKeys(cardinality, new TreeSet<>(List.of(-1, cardinality - 1)));
    }
  }

  @Test
  public void testIteratorAcrossWordBoundaries()
  {
    // Slots on either side of 64-bit boundaries, both from the start of the bitmap and from one byte in.
    final SortedSet<Integer> keys = new TreeSet<>();
    for (final int slot : new int[]{63, 64, 71, 72, 127, 128, 135, 136, 191, 192, 199, 200}) {
      keys.add(slot - 1);
    }
    assertIteratorKeys(1000, keys);

    // Used slots separated by many empty words, ending in the partial last word.
    assertIteratorKeys(1000, new TreeSet<>(List.of(2, 500, 995)));
  }

  @Test
  public void testIteratorStrided()
  {
    for (final int cardinality : CARDINALITIES) {
      for (final int stride : new int[]{1, 3, 8, 61, 64, 65}) {
        final SortedSet<Integer> keys = new TreeSet<>();
        for (int key = -1; key < cardinality; key += stride) {
          keys.add(key);
        }
        assertIteratorKeys(cardinality, keys);
      }
    }
  }

  @Test
  public void testIteratorAfterReset()
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final BufferArrayGrouper grouper = newGrouper(columnSelectorFactory, 1000);

    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    grouper.aggregate(5);
    grouper.aggregate(700);
    grouper.reset();
    Assertions.assertEquals(List.of(), iteratorKeys(grouper));

    grouper.aggregate(300);
    Assertions.assertEquals(List.of(300), iteratorKeys(grouper));
  }

  @Test
  public void testRequiredBufferCapacity()
  {
    final int[] cardinalityArray = new int[]{1, 10, Integer.MAX_VALUE - 1, Integer.MAX_VALUE};
    final AggregatorFactory[] aggregatorFactories = new AggregatorFactory[]{
        new LongSumAggregatorFactory("sum", "sum")
    };

    final long[] requiredSizes;

    requiredSizes = new long[]{19, 101, 19595788279L, -1};

    for (int i = 0; i < cardinalityArray.length; i++) {
      Assertions.assertEquals(
          requiredSizes[i],
          BufferArrayGrouper.requiredBufferCapacity(cardinalityArray[i], aggregatorFactories),
          StringUtils.format("cardinality[%d]", cardinalityArray[i])
      );
    }
  }

  /**
   * Creates a grouper whose buffer is exactly {@link BufferArrayGrouper#requiredBufferCapacity} bytes, leaving no slack
   * after the used-flag bitmap or the aggregated values.
   */
  private static BufferArrayGrouper newGrouper(
      final GroupByTestColumnSelectorFactory columnSelectorFactory,
      final int cardinality
  )
  {
    final long bufferSize = BufferArrayGrouper.requiredBufferCapacity(
        cardinality,
        AGGREGATOR_FACTORIES.toArray(new AggregatorFactory[0])
    );
    final ByteBuffer buffer = ByteBuffer.allocate((int) bufferSize);

    final BufferArrayGrouper grouper = new BufferArrayGrouper(
        Suppliers.ofInstance(buffer),
        AggregatorAdapters.factorizeBuffered(columnSelectorFactory, AGGREGATOR_FACTORIES),
        cardinality
    );
    grouper.init();
    return grouper;
  }

  /**
   * Aggregates each of the given keys once into a new grouper, then checks that its iterator returns exactly those
   * keys, in order.
   */
  private static void assertIteratorKeys(final int cardinality, final SortedSet<Integer> keys)
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final BufferArrayGrouper grouper = newGrouper(columnSelectorFactory, cardinality);

    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    for (final int key : keys) {
      grouper.aggregate(key);
    }

    Assertions.assertEquals(
        new ArrayList<>(keys),
        iteratorKeys(grouper),
        StringUtils.format("cardinality[%d]", cardinality)
    );
  }

  private static List<Integer> iteratorKeys(final BufferArrayGrouper grouper)
  {
    final List<Integer> keys = new ArrayList<>();
    try (CloseableIterator<Entry<IntKey>> iterator = grouper.iterator(false)) {
      while (iterator.hasNext()) {
        keys.add(iterator.next().getKey().intValue());
      }
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
    return keys;
  }
}
