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

package org.apache.druid.query.aggregation.histogram.sql;

import com.google.common.collect.ImmutableList;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramCountsPostAggregator;
import org.apache.druid.query.aggregation.histogram.QuantilePostAggregator;
import org.apache.druid.query.aggregation.histogram.sql.FixedBucketsHistogramQuantileSqlAggregatorTest.FixedBucketsHistogramComponentSupplier;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.Collectors;

/**
 * Tests for {@link FixedBucketsHistogramObjectSqlAggregator} and
 * {@link FixedBucketsHistogramCountsOperatorConversion}. The test datasource has one row per value of "m1", which
 * goes from 1.0 to 6.0.
 */
@SqlTestFrameworkConfig.ComponentSupplier(FixedBucketsHistogramComponentSupplier.class)
public class FixedBucketsHistogramObjectSqlAggregatorTest extends BaseCalciteQueryTest
{
  private static final int NUM_BUCKETS = 20;

  @Test
  public void testCountsOnNumericColumnAndExpression()
  {
    testQuery(
        "SELECT\n"
        + "FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0.0, 10.0)),\n"
        + "FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(m1 * 2, 20, 0.0, 10.0)),\n"
        + "FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(m1 * 2, 20, 0.0, 10.0, 'clip')),\n"
        + "FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0.0, 10.0) FILTER(WHERE dim1 = 'abc'))\n"
        + "FROM foo",
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .virtualColumns(
                      new ExpressionVirtualColumn(
                          "v0",
                          "(\"m1\" * 2)",
                          ColumnType.FLOAT,
                          TestExprMacroTable.INSTANCE
                      )
                  )
                  .aggregators(ImmutableList.of(
                      histogramAggregator("a0", "m1", FixedBucketsHistogram.OutlierHandlingMode.IGNORE),
                      histogramAggregator("a1", "v0", FixedBucketsHistogram.OutlierHandlingMode.IGNORE),
                      histogramAggregator("a2", "v0", FixedBucketsHistogram.OutlierHandlingMode.CLIP),
                      new FilteredAggregatorFactory(
                          histogramAggregator("a3", "m1", FixedBucketsHistogram.OutlierHandlingMode.IGNORE),
                          equality("dim1", "abc", ColumnType.STRING)
                      )
                  ))
                  .postAggregators(
                      new FixedBucketsHistogramCountsPostAggregator("p0", "a0"),
                      new FixedBucketsHistogramCountsPostAggregator("p1", "a1"),
                      new FixedBucketsHistogramCountsPostAggregator("p2", "a2"),
                      new FixedBucketsHistogramCountsPostAggregator("p3", "a3")
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{
                counts(2, 4, 6, 8, 10, 12),
                // 10.0 and 12.0 are outside of the histogram's range.
                counts(4, 8, 12, 16),
                counts(4, 8, 12, 16, 19, 19),
                counts(12)
            }
        )
    );
  }

  @Test
  public void testCountsOnHistogramColumnWithGroupBy()
  {
    cannotVectorize();

    testQuery(
        "SELECT\n"
        + "dim2,\n"
        + "SUM(cnt),\n"
        + "FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(fbhist_m1, 20, 0.0, 10.0))\n"
        + "FROM foo\n"
        + "GROUP BY dim2",
        ImmutableList.of(
            GroupByQuery.builder()
                        .setDataSource(CalciteTests.DATASOURCE1)
                        .setInterval(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                        .setGranularity(Granularities.ALL)
                        .setDimensions(new DefaultDimensionSpec("dim2", "d0"))
                        .setAggregatorSpecs(
                            new LongSumAggregatorFactory("a0", "cnt"),
                            histogramAggregator("a1", "fbhist_m1", FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                        )
                        .setPostAggregatorSpecs(new FixedBucketsHistogramCountsPostAggregator("p0", "a1"))
                        .setContext(QUERY_CONTEXT_DEFAULT)
                        .build()
        ),
        ImmutableList.of(
            new Object[]{null, 2L, counts(4, 12)},
            new Object[]{"", 1L, counts(6)},
            new Object[]{"a", 2L, counts(2, 8)},
            new Object[]{"abc", 1L, counts(10)}
        )
    );
  }

  @Test
  public void testCountsAndQuantileShareHistogram()
  {
    testQuery(
        "SELECT\n"
        + "FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0.0, 10.0)),\n"
        + "APPROX_QUANTILE_FIXED_BUCKETS(m1, 0.5, 20, 0.0, 10.0)\n"
        + "FROM foo",
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(ImmutableList.of(
                      histogramAggregator("a0", "m1", FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                  ))
                  .postAggregators(
                      new QuantilePostAggregator("a1", "a0", 0.5f),
                      new FixedBucketsHistogramCountsPostAggregator("p0", "a0")
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{counts(2, 4, 6, 8, 10, 12), 3.5}
        )
    );
  }

  @Test
  public void testHistogramObject() throws Exception
  {
    final FixedBucketsHistogram expectedHistogram = new FixedBucketsHistogram(
        0.0,
        10.0,
        NUM_BUCKETS,
        FixedBucketsHistogram.OutlierHandlingMode.IGNORE
    );
    for (int m1 = 1; m1 <= 6; m1++) {
      expectedHistogram.add(m1);
    }

    testQuery(
        "SELECT FIXED_BUCKETS_HISTOGRAM(m1, 20, 0.0, 10.0) FROM foo",
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(ImmutableList.of(
                      histogramAggregator("a0", "m1", FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                  ))
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{queryFramework().queryJsonMapper().writeValueAsString(expectedHistogram)}
        )
    );
  }

  @Test
  public void testCountsOnEmptyResults()
  {
    cannotVectorize();

    testQuery(
        "SELECT FIXED_BUCKETS_HISTOGRAM_COUNTS(FIXED_BUCKETS_HISTOGRAM(fbhist_m1, 20, 0.0, 10.0))\n"
        + "FROM foo WHERE dim2 = 'nonexistent'",
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .filters(equality("dim2", "nonexistent", ColumnType.STRING))
                  .aggregators(ImmutableList.of(
                      histogramAggregator("a0", "fbhist_m1", FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                  ))
                  .postAggregators(new FixedBucketsHistogramCountsPostAggregator("p0", "a0"))
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{counts()}
        )
    );
  }

  @Test
  public void testCountsOnNonAggregatedColumnIsNotPlannable()
  {
    assertNotPlannable("SELECT FIXED_BUCKETS_HISTOGRAM_COUNTS(fbhist_m1) FROM foo");
  }

  @Test
  public void testCountsOnGroupingDimensionIsNotPlannable()
  {
    assertNotPlannable("SELECT dim2, FIXED_BUCKETS_HISTOGRAM_COUNTS(dim2) FROM foo GROUP BY dim2");
  }

  @Test
  public void testCountsOnNonHistogramAggregationIsNotPlannable()
  {
    assertNotPlannable("SELECT FIXED_BUCKETS_HISTOGRAM_COUNTS(SUM(cnt)) FROM foo");
  }

  private void assertNotPlannable(final String sql)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(sql, ImmutableList.of(), ImmutableList.of())
    );
    Assertions.assertTrue(
        e.getMessage().contains("FIXED_BUCKETS_HISTOGRAM_COUNTS can only be applied to a fixed buckets histogram"),
        e.getMessage()
    );
  }

  private static FixedBucketsHistogramAggregatorFactory histogramAggregator(
      final String name,
      final String fieldName,
      final FixedBucketsHistogram.OutlierHandlingMode outlierHandlingMode
  )
  {
    return new FixedBucketsHistogramAggregatorFactory(
        name,
        fieldName,
        NUM_BUCKETS,
        0.0d,
        10.0d,
        outlierHandlingMode,
        true
    );
  }

  /**
   * Expected bucket counts for a histogram that got one value in each of the given buckets. Arrays are returned
   * as JSON strings by default.
   */
  private static String counts(final int... buckets)
  {
    final long[] counts = new long[NUM_BUCKETS];
    for (final int bucket : buckets) {
      counts[bucket]++;
    }
    return Arrays.stream(counts).mapToObj(String::valueOf).collect(Collectors.joining(",", "[", "]"));
  }
}
