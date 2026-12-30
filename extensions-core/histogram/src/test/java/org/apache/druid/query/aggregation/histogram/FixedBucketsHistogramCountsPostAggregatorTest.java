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

import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;

public class FixedBucketsHistogramCountsPostAggregatorTest extends InitializedNullHandlingTest
{
  private static final String FIELD_NAME = "histogram";

  @Test
  public void testSerde() throws Exception
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new ApproximateHistogramDruidModule().getJacksonModules());

    final FixedBucketsHistogramCountsPostAggregator there =
        new FixedBucketsHistogramCountsPostAggregator("counts", "test_field");
    final PostAggregator andBackAgain = mapper.readValue(
        "{\"type\":\"fixedBucketsHistogramCounts\",\"name\":\"counts\",\"fieldName\":\"test_field\"}",
        PostAggregator.class
    );

    Assertions.assertEquals(there, andBackAgain);
    Assertions.assertEquals(there, mapper.readValue(mapper.writeValueAsString(there), PostAggregator.class));
    Assertions.assertArrayEquals(there.getCacheKey(), andBackAgain.getCacheKey());
    Assertions.assertEquals(there.getDependentFields(), andBackAgain.getDependentFields());
  }

  @Test
  public void testCompute()
  {
    final FixedBucketsHistogram histogram = new FixedBucketsHistogram(
        0,
        10,
        5,
        FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW
    );
    histogram.add(1.0);
    histogram.add(4.5);
    histogram.add(5.0);
    histogram.add(9.9);
    // Outliers and missing values are tracked separately from the buckets.
    histogram.add(-1.0);
    histogram.add(25.0);
    histogram.incrementMissing();

    final Map<String, Object> metricValues = new HashMap<>();
    metricValues.put(FIELD_NAME, histogram);

    final FixedBucketsHistogramCountsPostAggregator postAgg =
        new FixedBucketsHistogramCountsPostAggregator("counts", FIELD_NAME);

    Assertions.assertArrayEquals(new Object[]{1L, 0L, 2L, 0L, 1L}, (Object[]) postAgg.compute(metricValues));
    Assertions.assertEquals(ColumnType.LONG_ARRAY, postAgg.getType(RowSignature.empty()));
  }

  @Test
  public void testComputeReturnsCopyOfCounts()
  {
    final FixedBucketsHistogram histogram = new FixedBucketsHistogram(
        0,
        10,
        2,
        FixedBucketsHistogram.OutlierHandlingMode.IGNORE
    );
    histogram.add(1.0);

    final Map<String, Object> metricValues = new HashMap<>();
    metricValues.put(FIELD_NAME, histogram);

    final Object[] counts = (Object[])
        new FixedBucketsHistogramCountsPostAggregator("counts", FIELD_NAME).compute(metricValues);
    histogram.add(1.0);

    Assertions.assertArrayEquals(new Object[]{1L, 0L}, counts);
  }

  @Test
  public void testComputeNull()
  {
    final FixedBucketsHistogramCountsPostAggregator postAgg =
        new FixedBucketsHistogramCountsPostAggregator("counts", FIELD_NAME);

    Assertions.assertNull(postAgg.compute(new HashMap<>()));
  }

  @Test
  public void testComputeNotFixedBucketsHistogram()
  {
    final Map<String, Object> metricValues = new HashMap<>();
    metricValues.put(FIELD_NAME, new ApproximateHistogram());

    final FixedBucketsHistogramCountsPostAggregator postAgg =
        new FixedBucketsHistogramCountsPostAggregator("counts", FIELD_NAME);

    final IAE e = Assertions.assertThrows(IAE.class, () -> postAgg.compute(metricValues));
    Assertions.assertEquals(
        "Field[histogram] must be a fixed buckets histogram, but was of type"
        + "[org.apache.druid.query.aggregation.histogram.ApproximateHistogram]",
        e.getMessage()
    );
  }

  @Test
  public void testComparator()
  {
    final Comparator comparator =
        new FixedBucketsHistogramCountsPostAggregator("counts", FIELD_NAME).getComparator();

    Assertions.assertTrue(comparator.compare(new Object[]{1L, 0L}, new Object[]{1L, 2L}) < 0);
    Assertions.assertEquals(0, comparator.compare(new Object[]{1L, 2L}, new Object[]{1L, 2L}));
    Assertions.assertTrue(comparator.compare(new Object[]{1L, 2L}, null) > 0);
  }

  @Test
  public void testToString()
  {
    Assertions.assertEquals(
        "FixedBucketsHistogramCountsPostAggregator{fieldName='test_field'}",
        new FixedBucketsHistogramCountsPostAggregator("counts", "test_field").toString()
    );
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(FixedBucketsHistogramCountsPostAggregator.class)
                  .withNonnullFields("name", "fieldName")
                  .usingGetClass()
                  .verify();
  }
}
