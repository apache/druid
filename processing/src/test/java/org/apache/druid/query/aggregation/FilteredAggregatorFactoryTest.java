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

package org.apache.druid.query.aggregation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.PerSegmentQueryOptimizationContext;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.filter.FalseDimFilter;
import org.apache.druid.query.filter.IntervalDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TrueDimFilter;
import org.apache.druid.segment.NilColumnValueSelector;
import org.apache.druid.segment.TestColumnSelectorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

public class FilteredAggregatorFactoryTest extends InitializedNullHandlingTest
{
  @Test
  public void testSimpleNaming()
  {
    Assertions.assertEquals("overrideName", new FilteredAggregatorFactory(
        new CountAggregatorFactory("foo"),
        TrueDimFilter.instance(),
        "overrideName",
        null
    ).getName());
    Assertions.assertEquals("delegateName", new FilteredAggregatorFactory(
        new CountAggregatorFactory("delegateName"),
        TrueDimFilter.instance(),
        "",
        null
    ).getName());
    Assertions.assertEquals("delegateName", new FilteredAggregatorFactory(
        new CountAggregatorFactory("delegateName"),
        TrueDimFilter.instance(),
        null,
        null
    ).getName());
  }

  @Test
  public void testNameOfCombiningFactory()
  {
    Assertions.assertEquals("overrideName", new FilteredAggregatorFactory(
        new CountAggregatorFactory("foo"),
        TrueDimFilter.instance(),
        "overrideName",
        null
    ).getCombiningFactory().getName());
    Assertions.assertEquals("delegateName", new FilteredAggregatorFactory(
        new CountAggregatorFactory("delegateName"),
        TrueDimFilter.instance(),
        "",
        null
    ).getCombiningFactory().getName());
    Assertions.assertEquals("delegateName", new FilteredAggregatorFactory(
        new CountAggregatorFactory("delegateName"),
        TrueDimFilter.instance(),
        null,
        null
    ).getCombiningFactory().getName());
  }

  @Test
  public void testRequiredFields()
  {
    Assertions.assertEquals(
        ImmutableList.of("x", "y"),
        new FilteredAggregatorFactory(
            new LongSumAggregatorFactory("x", "x"),
            new SelectorDimFilter("y", "wat", null)
        ).requiredFields()
    );
  }

  @Test
  public void testOptimizeForSegmentIntervalAllExcludedNoElseValue()
  {
    final FilteredAggregatorFactory factory = new FilteredAggregatorFactory(
        new LongSumAggregatorFactory("a", "a"),
        new IntervalDimFilter(
            ColumnHolder.TIME_COLUMN_NAME,
            ImmutableList.of(Intervals.of("2050/2051")),
            null
        ),
        "a",
        null
    );

    final AggregatorFactory optimized = factory.optimizeForSegment(
        new PerSegmentQueryOptimizationContext(
            new SegmentDescriptor(Intervals.of("2000/2001"), "v", 0)
        )
    );

    Assertions.assertEquals(new SuppressedAggregatorFactory(new LongSumAggregatorFactory("a", "a")), optimized);
  }

  @Test
  public void testOptimizeForSegmentIntervalAllExcludedWithElseValue()
  {
    final FilteredAggregatorFactory factory = new FilteredAggregatorFactory(
        new LongSumAggregatorFactory("a", "a"),
        new IntervalDimFilter(
            ColumnHolder.TIME_COLUMN_NAME,
            ImmutableList.of(Intervals.of("2050/2051")),
            null
        ),
        "a",
        0L
    );

    final AggregatorFactory optimized = factory.optimizeForSegment(
        new PerSegmentQueryOptimizationContext(
            new SegmentDescriptor(Intervals.of("2000/2001"), "v", 0)
        )
    );

    Assertions.assertEquals(
        new FilteredAggregatorFactory(
            new LongSumAggregatorFactory("a", "a"),
            FalseDimFilter.instance(),
            "a",
            0L
        ),
        optimized
    );
  }

  @Test
  public void testElseValueCoercedToDelegateType()
  {
    Assertions.assertEquals(
        0L,
        new FilteredAggregatorFactory(
            new LongSumAggregatorFactory("a", "a"),
            TrueDimFilter.instance(),
            "a",
            0
        ).getElseValue()
    );
    Assertions.assertEquals(
        0d,
        new FilteredAggregatorFactory(
            new DoubleSumAggregatorFactory("a", "a"),
            TrueDimFilter.instance(),
            "a",
            0
        ).getElseValue()
    );
    Assertions.assertEquals(
        0f,
        new FilteredAggregatorFactory(
            new FloatSumAggregatorFactory("a", "a"),
            TrueDimFilter.instance(),
            "a",
            0L
        ).getElseValue()
    );
  }

  @Test
  public void testElseValueIntegerAndLongAreEqual()
  {
    final FilteredAggregatorFactory withInteger = new FilteredAggregatorFactory(
        new LongSumAggregatorFactory("a", "a"),
        new SelectorDimFilter("y", "wat", null),
        "a",
        0
    );
    final FilteredAggregatorFactory withLong = new FilteredAggregatorFactory(
        new LongSumAggregatorFactory("a", "a"),
        new SelectorDimFilter("y", "wat", null),
        "a",
        0L
    );

    Assertions.assertEquals(withLong, withInteger);
    Assertions.assertEquals(withLong.hashCode(), withInteger.hashCode());
    Assertions.assertArrayEquals(withLong.getCacheKey(), withInteger.getCacheKey());
  }

  @Test
  public void testElseValueJsonRoundTripDoubleSum() throws Exception
  {
    final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();
    final AggregatorFactory factory = jsonMapper.readValue(
        "{\"type\": \"filtered\", \"name\": \"a\", "
        + "\"aggregator\": {\"type\": \"doubleSum\", \"name\": \"a\", \"fieldName\": \"x\"}, "
        + "\"filter\": {\"type\": \"false\"}, "
        + "\"elseValue\": 0}",
        AggregatorFactory.class
    );

    Assertions.assertEquals(0d, ((FilteredAggregatorFactory) factory).getElseValue());
    Assertions.assertEquals(
        factory,
        jsonMapper.readValue(jsonMapper.writeValueAsString(factory), AggregatorFactory.class)
    );

    final TestColumnSelectorFactory columnSelectorFactory =
        new TestColumnSelectorFactory().addColumnSelector("x", NilColumnValueSelector.instance())
                                       .addCapabilities("x", null);

    // The filter matches nothing, so after one row each aggregator returns the else value.
    try (final Aggregator aggregator = factory.factorize(columnSelectorFactory)) {
      aggregator.aggregate();
      Assertions.assertEquals(0d, aggregator.get());
    }

    final BufferAggregator bufferAggregator = factory.factorizeBuffered(columnSelectorFactory);
    final ByteBuffer buf = ByteBuffer.allocate(factory.getMaxIntermediateSizeWithNulls());
    bufferAggregator.init(buf, 0);
    bufferAggregator.aggregate(buf, 0);
    Assertions.assertEquals(0d, bufferAggregator.get(buf, 0));
    bufferAggregator.close();
  }
}
