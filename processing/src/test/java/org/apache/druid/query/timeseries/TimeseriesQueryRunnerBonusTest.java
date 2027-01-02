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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.PeriodGranularity;
import org.apache.druid.query.Druids;
import org.apache.druid.query.FinalizeResultsQueryRunner;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerFactory;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.Result;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.IncrementalIndexSegment;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

@ParameterizedClass

@MethodSource("constructorFeeder")
public class TimeseriesQueryRunnerBonusTest
{
  // The clock skips midnight on 2025-09-07, so that day starts at 01:00 and has 23 hours.
  private static final DateTimeZone SANTIAGO = DateTimes.inferTzFromString("America/Santiago");
  private static final Interval SANTIAGO_DST_START =
      new Interval(new DateTime("2025-09-06", SANTIAGO), new DateTime("2025-09-10", SANTIAGO));

  public static Iterable<Object[]> constructorFeeder()
  {
    return QueryRunnerTestHelper.transformToConstructionFeeder(Arrays.asList(false, true));
  }

  private final boolean descending;

  public TimeseriesQueryRunnerBonusTest(boolean descending)
  {
    this.descending = descending;
  }

  @Test
  public void testOneRowAtATime() throws Exception
  {
    final IncrementalIndex oneRowIndex = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            new IncrementalIndexSchema.Builder()
                .withMinTimestamp(DateTimes.of("2012-01-01T00:00:00Z").getMillis())
                .build()
        )
        .setMaxRowCount(1000)
        .build();

    List<Result<TimeseriesResultValue>> results;

    oneRowIndex.add(
        new MapBasedInputRow(
            DateTimes.of("2012-01-01T00:00:00Z").getMillis(),
            ImmutableList.of("dim1"),
            ImmutableMap.of("dim1", "x")
        )
    );

    results = runTimeseriesCount(oneRowIndex);

    Assertions.assertEquals(1, oneRowIndex.numRows(), "index size");
    Assertions.assertEquals(1, results.size(), "result size");
    Assertions.assertEquals(DateTimes.of("2012-01-01T00:00:00Z"), results.get(0).getTimestamp(), "result timestamp");
    Assertions.assertEquals(1, (long) results.get(0).getValue().getLongMetric("rows"), "result count metric");

    oneRowIndex.add(
        new MapBasedInputRow(
            DateTimes.of("2012-01-01T00:00:00Z").getMillis(),
            ImmutableList.of("dim1"),
            ImmutableMap.of("dim1", "y")
        )
    );

    results = runTimeseriesCount(oneRowIndex);

    Assertions.assertEquals(2, oneRowIndex.numRows(), "index size");
    Assertions.assertEquals(1, results.size(), "result size");
    Assertions.assertEquals(DateTimes.of("2012-01-01T00:00:00Z"), results.get(0).getTimestamp(), "result timestamp");
    Assertions.assertEquals(2, (long) results.get(0).getValue().getLongMetric("rows"), "result count metric");
  }

  @Test
  public void testDaysAfterDayWithoutMidnight()
  {
    final IncrementalIndex index = makeHourlyIndex(SANTIAGO_DST_START);
    assertRowsPerDay(new IncrementalIndexSegment(index, SegmentId.dummy("ds")), "false");
  }

  @Test
  public void testDaysAfterDayWithoutMidnightVectorized()
  {
    try (final QueryableIndex index = TestIndex.persistAndMemoryMap(makeHourlyIndex(SANTIAGO_DST_START))) {
      assertRowsPerDay(new QueryableIndexSegment(index, SegmentId.dummy("ds")), "force");
    }
  }

  private static IncrementalIndex makeHourlyIndex(Interval interval)
  {
    final IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            new IncrementalIndexSchema.Builder()
                .withMinTimestamp(interval.getStartMillis())
                .build()
        )
        .setMaxRowCount(1000)
        .build();
    for (DateTime time = interval.getStart(); time.isBefore(interval.getEnd()); time = time.plusHours(1)) {
      index.add(new MapBasedInputRow(time.getMillis(), ImmutableList.of("dim1"), ImmutableMap.of("dim1", "x")));
    }

    return index;
  }

  private void assertRowsPerDay(Segment segment, String vectorize)
  {
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource("xxx")
                                        .granularity(new PeriodGranularity(Period.days(1), null, SANTIAGO))
                                        .intervals(ImmutableList.of(SANTIAGO_DST_START))
                                        .aggregators(new CountAggregatorFactory("rows"))
                                        .descending(descending)
                                        .context(ImmutableMap.of(QueryContexts.VECTORIZE_KEY, vectorize))
                                        .build();
    final QueryRunnerFactory factory = new TimeseriesQueryRunnerFactory(
        new TimeseriesQueryQueryToolChest(),
        new TimeseriesQueryEngine(),
        QueryRunnerTestHelper.NOOP_QUERYWATCHER
    );
    final QueryRunner<Result<TimeseriesResultValue>> runner = makeQueryRunner(factory, segment);
    final Map<DateTime, Long> actual = new TreeMap<>();
    for (final Result<TimeseriesResultValue> result : runner.run(QueryPlus.wrap(query)).toList()) {
      actual.put(result.getTimestamp().withZone(SANTIAGO), result.getValue().getLongMetric("rows"));
    }
    Assertions.assertEquals(
        ImmutableMap.of(
            new DateTime("2025-09-06", SANTIAGO), 24L,
            new DateTime("2025-09-07T01", SANTIAGO), 23L,
            new DateTime("2025-09-08", SANTIAGO), 24L,
            new DateTime("2025-09-09", SANTIAGO), 24L
        ),
        actual
    );
  }

  private List<Result<TimeseriesResultValue>> runTimeseriesCount(IncrementalIndex index)
  {
    final QueryRunnerFactory factory = new TimeseriesQueryRunnerFactory(
        new TimeseriesQueryQueryToolChest(),
        new TimeseriesQueryEngine(),
        QueryRunnerTestHelper.NOOP_QUERYWATCHER
    );

    final QueryRunner<Result<TimeseriesResultValue>> runner = makeQueryRunner(
        factory,
        new IncrementalIndexSegment(index, SegmentId.dummy("ds"))
    );

    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("xxx")
                                  .granularity(Granularities.ALL)
                                  .intervals(ImmutableList.of(Intervals.of("2012-01-01T00:00:00Z/P1D")))
                                  .aggregators(new CountAggregatorFactory("rows"))
                                  .descending(descending)
                                  .build();
    return runner.run(QueryPlus.wrap(query)).toList();
  }

  private static <T> QueryRunner<T> makeQueryRunner(QueryRunnerFactory<T, Query<T>> factory, Segment adapter)
  {
    return new FinalizeResultsQueryRunner<>(factory.createRunner(adapter), factory.getToolchest());
  }
}
