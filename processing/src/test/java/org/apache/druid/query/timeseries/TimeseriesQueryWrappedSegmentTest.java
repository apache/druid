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

package org.apache.druid.query.timeseries;

import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.Result;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.FilteredSegment;
import org.apache.druid.segment.IncrementalIndexSegment;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.TimeBoundaryInspector;
import org.apache.druid.segment.UnnestSegment;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nullable;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Tests that granular timeseries queries over {@link UnnestSegment} and {@link FilteredSegment} only visit the time
 * buckets covered by the underlying segment, rather than every bucket of the query interval.
 */
public class TimeseriesQueryWrappedSegmentTest extends InitializedNullHandlingTest
{
  private static final DataSource TABLE = new TableDataSource(QueryRunnerTestHelper.DATA_SOURCE);
  private static final DimFilter SPOT_FILTER =
      new SelectorDimFilter(QueryRunnerTestHelper.MARKET_DIMENSION, "spot", null);

  /**
   * Far wider than the data, but narrow enough that visiting every bucket fails the assertions instead of hanging.
   */
  private static final Interval WIDE_INTERVAL = Intervals.of("1900/2100");

  private enum BaseSegment
  {
    INCREMENTAL {
      @Override
      Segment create()
      {
        return new IncrementalIndexSegment(TestIndex.getIncrementalTestIndex(), QueryRunnerTestHelper.SEGMENT_ID);
      }
    },
    MMAPPED {
      @Override
      Segment create()
      {
        return new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), QueryRunnerTestHelper.SEGMENT_ID);
      }
    };

    abstract Segment create();
  }

  @ParameterizedTest
  @EnumSource(BaseSegment.class)
  public void test_unnest(final BaseSegment base)
  {
    // Each row has two values of the unnested dimension.
    assertBucketsMatchTable(base, QueryRunnerTestHelper.UNNEST_DATA_SOURCE, null, 2);
  }

  @ParameterizedTest
  @EnumSource(BaseSegment.class)
  public void test_filter(final BaseSegment base)
  {
    assertBucketsMatchTable(base, FilteredDataSource.create(TABLE, SPOT_FILTER), SPOT_FILTER, 1);
  }

  @ParameterizedTest
  @EnumSource(BaseSegment.class)
  public void test_unnestOverFilter(final BaseSegment base)
  {
    assertBucketsMatchTable(base, QueryRunnerTestHelper.UNNEST_FILTER_DATA_SOURCE, SPOT_FILTER, 2);
  }

  @ParameterizedTest
  @EnumSource(BaseSegment.class)
  public void test_timeBoundaryInspector_isNotExact(final BaseSegment base)
  {
    final Segment segment = base.create();

    for (final Segment wrapped : List.of(
        new FilteredSegment(segment, SPOT_FILTER),
        new UnnestSegment(
            segment,
            ((UnnestDataSource) QueryRunnerTestHelper.UNNEST_DATA_SOURCE).getVirtualColumn(),
            null
        )
    )) {
      final TimeBoundaryInspector inspector = wrapped.as(TimeBoundaryInspector.class);
      Assertions.assertNotNull(inspector);
      Assertions.assertEquals(DateTimes.of("2011-01-12"), inspector.getMinTime());
      Assertions.assertEquals(DateTimes.of("2011-04-15"), inspector.getMaxTime());
      // Rows may be removed, so the bounds cannot be used as the result of MIN(__time) and MAX(__time).
      Assertions.assertFalse(inspector.isMinMaxExact());
    }
  }

  /**
   * Asserts that a daily count on "dataSource" returns the same buckets as the same query on the underlying table with
   * "tableFilter", with "rowMultiplier" times as many rows in each.
   */
  private static void assertBucketsMatchTable(
      final BaseSegment base,
      final DataSource dataSource,
      @Nullable final DimFilter tableFilter,
      final long rowMultiplier
  )
  {
    final List<Result<Long>> expected =
        runDailyCount(base, TABLE, tableFilter)
            .stream()
            .map(result -> new Result<>(result.getTimestamp(), result.getValue() * rowMultiplier))
            .collect(Collectors.toList());

    // One bucket per day from 2011-01-12 to 2011-04-15.
    Assertions.assertEquals(94, expected.size());
    Assertions.assertEquals(expected, runDailyCount(base, dataSource, null));
  }

  private static List<Result<Long>> runDailyCount(
      final BaseSegment base,
      final DataSource dataSource,
      @Nullable final DimFilter filter
  )
  {
    // Does not set "skipEmptyBuckets", so there is a result for each bucket the engine visits.
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource(dataSource)
                                        .granularity(Granularities.DAY)
                                        .intervals(List.of(WIDE_INTERVAL))
                                        .filters(filter)
                                        .aggregators(new CountAggregatorFactory("rows"))
                                        .build();

    return QueryRunnerTestHelper
        .makeQueryRunnerWithSegmentMapFn(
            QueryRunnerTestHelper.newTimeseriesQueryRunnerFactory(),
            base.create(),
            query,
            base.name()
        )
        .run(QueryPlus.wrap(query))
        .map(result -> new Result<>(result.getTimestamp(), result.getValue().getLongMetric("rows")))
        .toList();
  }
}
