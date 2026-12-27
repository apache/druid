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

import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QuerySegmentWalker;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.server.RequestLogLine;
import org.apache.druid.server.log.RequestLogger;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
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
}
