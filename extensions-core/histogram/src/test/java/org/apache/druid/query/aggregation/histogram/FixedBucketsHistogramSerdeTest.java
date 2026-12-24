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

package org.apache.druid.query.aggregation.histogram;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.serde.ComplexMetricExtractor;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public class FixedBucketsHistogramSerdeTest
{
  private static final String METRIC = "latency";
  private static final InputRow NULL_ROW = new MapBasedInputRow(0L, List.of(), Collections.singletonMap(METRIC, null));

  private final ComplexMetricExtractor extractor = new FixedBucketsHistogramSerde().getExtractor();

  @Test
  public void testExtractExistingHistogramWithPassthroughFactory()
  {
    final FixedBucketsHistogram histogram =
        new FixedBucketsHistogram(0, 100, 10, FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW);
    histogram.add(27);
    final InputRow row = new MapBasedInputRow(0L, List.of(), Map.of(METRIC, histogram));

    Assertions.assertSame(histogram, extractor.extractValue(row, METRIC, EasyMock.createMock(AggregatorFactory.class)));
  }

  @Test
  public void testExtractNullWithPassthroughFactory()
  {
    Assertions.assertNull(extractor.extractValue(NULL_ROW, METRIC, EasyMock.createMock(AggregatorFactory.class)));
  }

  @Test
  public void testCountMissingValueWithHistogramFactory()
  {
    final FixedBucketsHistogramAggregatorFactory factory = new FixedBucketsHistogramAggregatorFactory(
        METRIC,
        METRIC,
        10,
        0,
        100,
        FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW,
        false
    );

    final FixedBucketsHistogram histogram = (FixedBucketsHistogram) extractor.extractValue(NULL_ROW, METRIC, factory);
    Assertions.assertEquals(0, histogram.getCount());
    Assertions.assertEquals(1, histogram.getMissingValueCount());
  }
}
