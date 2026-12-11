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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.IntStream;

public class BufferArrayGrouperTest
{
  @Test
  public void testAggregate()
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final IntGrouper grouper = newGrouper(columnSelectorFactory, 32768);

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

  @ParameterizedTest
  @ValueSource(ints = {1, 7, 8, 9, 63, 64, 65, 71, 72, 127, 128, 129, 1000})
  public void testIterationAcrossBitmapBoundaries(final int cardinality) throws IOException
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    final int[] sparseKeys = IntStream.of(-1, 0, 6, 7, 8, 62, 63, 64, 126, 127, 128, 511, cardinality - 1)
                                    .filter(key -> key < cardinality)
                                    .distinct()
                                    .sorted()
                                    .toArray();
    try (final BufferArrayGrouper grouper = newGrouper(columnSelectorFactory, 32768, cardinality)) {
      for (final int[] keys : List.of(new int[0], sparseKeys, IntStream.range(-1, cardinality).toArray())) {
        grouper.reset();
        for (final int key : keys) {
          grouper.aggregate(key);
        }
        final List<Entry<IntKey>> expected = Arrays.stream(keys)
            .<Entry<IntKey>>mapToObj(key -> new ReusableEntry<>(new IntKey(key), new Object[]{10L, 1L}))
            .toList();
        // A second iterator must see the same bitmap without consuming or modifying its flags.
        for (int attempt = 0; attempt < 2; attempt++) {
          try (final CloseableIterator<Entry<IntKey>> iterator = grouper.iterator(false)) {
            GrouperTestUtil.assertEntriesEquals(expected.iterator(), iterator);
            Assertions.assertFalse(iterator.hasNext());
            Assertions.assertThrows(NoSuchElementException.class, iterator::next);
          }
        }
      }
      grouper.reset();
      try (final CloseableIterator<Entry<IntKey>> iterator = grouper.iterator(false)) {
        Assertions.assertFalse(iterator.hasNext());
      }
    }
  }

  private BufferArrayGrouper newGrouper(
      GroupByTestColumnSelectorFactory columnSelectorFactory,
      int bufferSize
  )
  {
    return newGrouper(columnSelectorFactory, bufferSize, 1000);
  }

  private BufferArrayGrouper newGrouper(
      final GroupByTestColumnSelectorFactory columnSelectorFactory,
      final int bufferSize,
      final int cardinality
  )
  {
    final ByteBuffer buffer = ByteBuffer.allocate(bufferSize);

    final BufferArrayGrouper grouper = new BufferArrayGrouper(
        Suppliers.ofInstance(buffer),
        AggregatorAdapters.factorizeBuffered(
            columnSelectorFactory,
            ImmutableList.of(
                new LongSumAggregatorFactory("valueSum", "value"),
                new CountAggregatorFactory("count")
            )
        ),
        cardinality
    );
    grouper.init();
    return grouper;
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
}
