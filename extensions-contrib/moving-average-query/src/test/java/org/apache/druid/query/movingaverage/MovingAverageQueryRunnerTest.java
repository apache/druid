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

package org.apache.druid.query.movingaverage;

import org.apache.druid.data.input.Row;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QuerySegmentWalker;
import org.apache.druid.query.Result;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.post.ArithmeticPostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.ResultRow;
import org.apache.druid.query.groupby.having.DimFilterHavingSpec;
import org.apache.druid.query.groupby.having.DimensionSelectorHavingSpec;
import org.apache.druid.query.groupby.having.GreaterThanHavingSpec;
import org.apache.druid.query.groupby.having.HavingSpec;
import org.apache.druid.query.groupby.having.LessThanHavingSpec;
import org.apache.druid.query.groupby.orderby.DefaultLimitSpec;
import org.apache.druid.query.groupby.orderby.LimitSpec;
import org.apache.druid.query.groupby.orderby.OrderByColumnSpec;
import org.apache.druid.query.movingaverage.averagers.LongSumAveragerFactory;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesResultValue;
import org.apache.druid.server.RequestLogLine;
import org.apache.druid.server.log.NoopRequestLogger;
import org.apache.druid.server.log.RequestLogger;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class MovingAverageQueryRunnerTest
{
  @ParameterizedTest
  @MethodSource("loggingFailures")
  public void testQueryLoggingFailure(final boolean groupBy, final Exception failure) throws IOException
  {
    final AtomicReference<Query<?>> nestedQuery = new AtomicReference<>();
    final QuerySegmentWalker walker = new QuerySegmentWalker()
    {
      @Override
      public <T> QueryRunner<T> getQueryRunnerForIntervals(final Query<T> query, final Iterable<Interval> intervals)
      {
        nestedQuery.set(query);
        return (queryPlus, responseContext) -> Sequences.empty();
      }

      @Override
      public <T> QueryRunner<T> getQueryRunnerForSegments(final Query<T> query, final Iterable<SegmentDescriptor> specs)
      {
        return getQueryRunnerForIntervals(query, null);
      }
    };
    final RequestLogger logger = new RequestLogger()
    {
      @Override
      public void logNativeQuery(final RequestLogLine requestLogLine) throws IOException
      {
        if (failure instanceof IOException) {
          throw (IOException) failure;
        }
        throw (RuntimeException) failure;
      }

      @Override
      public void logSqlQuery(final RequestLogLine requestLogLine)
      {
        Assertions.fail("Unexpected SQL query logging");
      }
    };

    final MovingAverageQuery query = new MovingAverageQuery(
        new TableDataSource("test"),
        new MultipleIntervalSegmentSpec(List.of(Intervals.of("2000/P1D"))),
        null,
        Granularities.DAY,
        groupBy ? List.of(new DefaultDimensionSpec("dimension", "dimension")) : List.of(),
        List.of(new CountAggregatorFactory("count")),
        List.of(),
        null,
        List.of(),
        List.of(),
        null,
        Map.of()
    );
    final MovingAverageQueryRunner runner = new MovingAverageQueryRunner(walker, logger);

    final RuntimeException thrown = Assertions.assertThrows(
        RuntimeException.class,
        () -> runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty())
    );
    if (failure instanceof RuntimeException) {
      Assertions.assertSame(failure, thrown);
    } else {
      Assertions.assertEquals(RuntimeException.class, thrown.getClass());
      Assertions.assertSame(failure, thrown.getCause());
    }
    final Class<?> expectedQueryType = groupBy ? GroupByQuery.class : TimeseriesQuery.class;
    Assertions.assertEquals(expectedQueryType, nestedQuery.get().getClass());
  }

  static Stream<Arguments> loggingFailures()
  {
    return Stream.of(false, true).flatMap(
        groupBy -> Stream.of(
            Arguments.of(groupBy, new IOException("logging failed")),
            Arguments.of(groupBy, new IllegalStateException("logging failed"))
        )
    );
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("groupByHavingCases")
  public void testGroupByHavingSpecs(
      final String caseName,
      final HavingSpec havingSpec,
      final List<String> expectedProducts
  )
  {
    final List<Row> results = runGroupByMovingAverage(havingSpec, null);
    final List<String> actualProducts = results.stream()
                                               .map(row -> String.valueOf(row.getRaw("product")))
                                               .collect(Collectors.toList());
    Assertions.assertEquals(expectedProducts, actualProducts, caseName);
  }

  static Stream<Arguments> groupByHavingCases()
  {
    // Day 2 rows (after 2-day sum averager and postAverager):
    // a: sale=219, twoBucketSale=429, lastBucketSale=210.0
    // b: sale=279, twoBucketSale=559, lastBucketSale=280.0
    // c: sale=339, twoBucketSale=689, lastBucketSale=350.0
    // d: sale=399, twoBucketSale=819, lastBucketSale=420.0
    return Stream.of(
        Arguments.of(
            "greaterThan on averager",
            new GreaterThanHavingSpec("twoBucketSale", 600),
            List.of("c", "d")
        ),
        Arguments.of(
            "lessThan on postAverager",
            new LessThanHavingSpec("lastBucketSale", 300),
            List.of("a", "b")
        ),
        Arguments.of(
            "dimSelector on dimension",
            new DimensionSelectorHavingSpec("product", "b", null),
            List.of("b")
        ),
        Arguments.of(
            "dimFilter bound numeric on averager",
            new DimFilterHavingSpec(
                new BoundDimFilter("twoBucketSale", "500", "700", false, false, null, null, StringComparators.NUMERIC),
                true
            ),
            List.of("b", "c")
        )
    );
  }

  @Test
  public void testHavingAppliedBeforeLimitSpec()
  {
    final LimitSpec limitSpec = new DefaultLimitSpec(
        List.of(new OrderByColumnSpec("twoBucketSale", OrderByColumnSpec.Direction.DESCENDING)),
        1
    );
    // Product d has the largest twoBucketSale (819) but is excluded by having (lastBucketSale < 400).
    // Product c (twoBucketSale=689) must therefore be selected by limit=1.
    final List<Row> results = runGroupByMovingAverage(new LessThanHavingSpec("lastBucketSale", 400), limitSpec);
    Assertions.assertEquals(1, results.size());
    Assertions.assertEquals("c", results.get(0).getRaw("product"));
    Assertions.assertEquals(689L, results.get(0).getRaw("twoBucketSale"));
  }

  @Test
  public void testHavingWithNoDimensionsTimeseriesPath()
  {
    final long day1 = DateTimes.of("2020-01-01T00:00:00Z").getMillis();
    final long day2 = DateTimes.of("2020-01-02T00:00:00Z").getMillis();
    final long day3 = DateTimes.of("2020-01-03T00:00:00Z").getMillis();
    final List<Result<TimeseriesResultValue>> timeseriesRows = List.of(
        new Result<>(DateTimes.utc(day1), new TimeseriesResultValue(Map.of("sale", 100L))),
        new Result<>(DateTimes.utc(day2), new TimeseriesResultValue(Map.of("sale", 150L))),
        new Result<>(DateTimes.utc(day3), new TimeseriesResultValue(Map.of("sale", 300L)))
    );
    final QuerySegmentWalker walker = new QuerySegmentWalker()
    {
      @Override
      @SuppressWarnings("unchecked")
      public <T> QueryRunner<T> getQueryRunnerForIntervals(final Query<T> query, final Iterable<Interval> intervals)
      {
        Assertions.assertInstanceOf(TimeseriesQuery.class, query);
        return (queryPlus, responseContext) -> (Sequence<T>) Sequences.simple(timeseriesRows);
      }

      @Override
      public <T> QueryRunner<T> getQueryRunnerForSegments(final Query<T> query, final Iterable<SegmentDescriptor> specs)
      {
        return getQueryRunnerForIntervals(query, null);
      }
    };

    // Reporting interval covers day2 (twoBucketSale=250) and day3 (twoBucketSale=450); day1 is lookback.
    final MovingAverageQuery query = new MovingAverageQuery(
        new TableDataSource("test"),
        new MultipleIntervalSegmentSpec(List.of(Intervals.of("2020-01-02/2020-01-04"))),
        null,
        Granularities.DAY,
        List.of(),
        List.of(new LongSumAggregatorFactory("sale", "sale")),
        List.of(),
        new DimFilterHavingSpec(
            new BoundDimFilter("twoBucketSale", "400", null, false, false, null, null, StringComparators.NUMERIC),
            true
        ),
        List.of(new LongSumAveragerFactory("twoBucketSale", 2, 1, "sale")),
        List.of(),
        null,
        Map.of()
    );

    final MovingAverageQueryRunner runner = new MovingAverageQueryRunner(walker, NoopRequestLogger.instance());
    final List<Row> results = runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty()).toList();
    Assertions.assertEquals(1, results.size());
    Assertions.assertEquals(DateTimes.utc(day3), results.get(0).getTimestamp());
    Assertions.assertEquals(300L, results.get(0).getRaw("sale"));
    Assertions.assertEquals(450L, results.get(0).getRaw("twoBucketSale"));
  }

  private List<Row> runGroupByMovingAverage(final HavingSpec havingSpec, final LimitSpec limitSpec)
  {
    final MovingAverageQuery query = buildGroupByMovingAverageQuery(havingSpec, limitSpec);
    final MovingAverageQueryRunner runner = new MovingAverageQueryRunner(
        createGroupByWalker(),
        NoopRequestLogger.instance()
    );
    return runner.run(QueryPlus.wrap(query), ResponseContext.createEmpty()).toList();
  }

  private MovingAverageQuery buildGroupByMovingAverageQuery(final HavingSpec havingSpec, final LimitSpec limitSpec)
  {
    return new MovingAverageQuery(
        new TableDataSource("sample_sales"),
        new MultipleIntervalSegmentSpec(List.of(Intervals.of("2020-01-02/2020-01-03"))),
        null,
        Granularities.DAY,
        List.of(new DefaultDimensionSpec("product", "product")),
        List.of(new LongSumAggregatorFactory("currentBucketSale", "sale")),
        List.of(),
        havingSpec,
        List.of(new LongSumAveragerFactory("twoBucketSale", 2, 1, "currentBucketSale")),
        List.of(
            new ArithmeticPostAggregator(
                "lastBucketSale",
                "-",
                List.of(
                    new FieldAccessPostAggregator(null, "twoBucketSale"),
                    new FieldAccessPostAggregator(null, "currentBucketSale")
                )
            )
        ),
        limitSpec,
        Map.of()
    );
  }

  private QuerySegmentWalker createGroupByWalker()
  {
    final long day1 = DateTimes.of("2020-01-01T00:00:00Z").getMillis();
    final long day2 = DateTimes.of("2020-01-02T00:00:00Z").getMillis();
    final List<ResultRow> groupByRows = List.of(
        ResultRow.of(day1, "a", 210L),
        ResultRow.of(day1, "b", 280L),
        ResultRow.of(day1, "c", 350L),
        ResultRow.of(day1, "d", 420L),
        ResultRow.of(day2, "a", 219L),
        ResultRow.of(day2, "b", 279L),
        ResultRow.of(day2, "c", 339L),
        ResultRow.of(day2, "d", 399L)
    );
    return new QuerySegmentWalker()
    {
      @Override
      @SuppressWarnings("unchecked")
      public <T> QueryRunner<T> getQueryRunnerForIntervals(final Query<T> query, final Iterable<Interval> intervals)
      {
        Assertions.assertInstanceOf(GroupByQuery.class, query);
        return (queryPlus, responseContext) -> (Sequence<T>) Sequences.simple(groupByRows);
      }

      @Override
      public <T> QueryRunner<T> getQueryRunnerForSegments(final Query<T> query, final Iterable<SegmentDescriptor> specs)
      {
        return getQueryRunnerForIntervals(query, null);
      }
    };
  }
}
