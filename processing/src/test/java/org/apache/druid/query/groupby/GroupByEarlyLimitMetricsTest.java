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

package org.apache.druid.query.groupby;

import com.google.common.base.Suppliers;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.druid.collections.CloseableDefaultBlockingPool;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.ForwardingQueryProcessingPool;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.BufferAggregator;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.CountBufferAggregator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GroupByEarlyLimitMetricsTest extends InitializedNullHandlingTest
{
  @TempDir
  Path temporaryDirectory;

  @Test
  void reportsSpillMetricsAfterTheLimitClosesLiveCombiner() throws Exception
  {
    final int bufferSize = 128 * 1024;
    final var processingConfig = new DruidProcessingConfig()
    {
      @Override
      public int getNumThreads()
      {
        return 2;
      }

      @Override
      public int intermediateComputeSizeBytes()
      {
        return bufferSize;
      }

      @Override
      public String getTmpDir()
      {
        return temporaryDirectory.toString();
      }
    };
    final var groupByConfig = new GroupByQueryConfig()
    {
      @Override
      public HumanReadableBytes getMaxOnDiskStorage()
      {
        return HumanReadableBytes.valueOf(8 * 1024 * 1024);
      }
    };
    final var metrics = new GroupByStatsProvider();
    final var workerEntered = new CountDownLatch(1);
    final var workerResumed = new CountDownLatch(1);
    final var releaseWorker = new CountDownLatch(1);
    final var pool = new ForwardingQueryProcessingPool(Execs.multiThreaded(2, "metrics-worker-%d"));
    try (var buffers = new CloseableDefaultBlockingPool<>(() -> ByteBuffer.allocate(bufferSize), 2)) {
      final var reservations = new GroupByResourcesReservationPool(buffers, groupByConfig);
      final var mapper = TestHelper.makeJsonMapper();
      final var engine = new GroupingEngine(
          processingConfig,
          Suppliers.ofInstance(groupByConfig),
          reservations,
          mapper,
          mapper,
          QueryRunnerTestHelper.NOOP_QUERYWATCHER,
          metrics
      );
      final var toolChest = new GroupByQueryQueryToolChest(engine, reservations, metrics);
      final AggregatorFactory gatedCount = new CountAggregatorFactory("rows")
      {
        @Override
        public AggregatorFactory getCombiningFactory()
        {
          return this;
        }

        @Override
        public BufferAggregator factorizeBuffered(final ColumnSelectorFactory selectors)
        {
          if (!selectors.getClass().getName().endsWith("ParallelCombiner$SettableColumnSelectorFactory")) {
            return super.factorizeBuffered(selectors);
          }
          return new CountBufferAggregator()
          {
            private int aggregated;

            @Override
            public void aggregate(final ByteBuffer buffer, final int position)
            {
              // The first rows are already published in the ring when the worker reaches the checkpoint.
              if (++aggregated == 8) {
                workerEntered.countDown();
                try {
                  assertTrue(Uninterruptibles.awaitUninterruptibly(releaseWorker, 10, TimeUnit.SECONDS));
                }
                finally {
                  workerResumed.countDown();
                }
              }
              super.aggregate(buffer, position);
            }
          };
        }
      };
      final GroupByQuery query = GroupByQuery.builder()
          .setDataSource("input")
          .setInterval(QueryRunnerTestHelper.FIRST_TO_THIRD)
          .setGranularity(Granularities.ALL)
          .setDimensions(DefaultDimensionSpec.of("key"))
          .setAggregatorSpecs(gatedCount)
          .setLimit(1)
          .setContext(
              QueryContext.builder()
                          .put(QueryContextParameters.TIMEOUT, 20_000L)
                          .putRaw(QueryContexts.QUERY_RESOURCE_ID, "early-limit-metrics")
                          .putRaw("applyLimitPushDown", false)
                          .putRaw("bufferGrouperMaxSize", 32)
                          .putRaw("maxOnDiskStorage", "8MiB")
                          .putRaw("numParallelCombineThreads", 2)
                          .toMap()
          )
          .build();
      final var queryMetrics = metrics.getPerQueryStatsContainer(query.context().getQueryResourceId());
      final List<ResultRow> rows = new ArrayList<>();
      for (int i = 0; i < 256; i++) {
        rows.add(ResultRow.of(StringUtils.format("key-%03d", i), 1L));
      }
      final QueryRunner<ResultRow> segment = (queryPlus, response) -> Sequences.simple(rows);

      try {
        final List<ResultRow> actual = toolChest.mergeResults(engine.mergeRunners(pool, List.of(segment)))
            .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
            .accumulate(new ArrayList<ResultRow>(), (result, row) -> {
              assertTrue(Uninterruptibles.awaitUninterruptibly(workerEntered, 10, TimeUnit.SECONDS));
              result.add(row);
              return result;
            });
        assertEquals(List.of(ResultRow.of("key-000", 1L)), actual);
        assertEquals(1, workerResumed.getCount(), "query returned while combiner was still blocked");
      }
      finally {
        releaseWorker.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
      }
      assertEquals(2, buffers.getPoolSize(), "buffers returned after worker exited");
      assertTrue(queryMetrics.getSpilledBytes() > 0, "test must cause an actual spill");
      assertTrue(queryMetrics.getSpillProximity() > 0, "test must record spill proximity");
      final var aggregate = metrics.getStatsSince();
      assertAll(
          () -> assertEquals(queryMetrics.getSpilledBytes(), aggregate.getSpilledBytes(), "reported spill bytes"),
          () -> assertEquals(queryMetrics.getMergeDictionarySize(), aggregate.getMergeDictionarySize(), "reported dictionary"),
          () -> assertEquals(
              queryMetrics.getMergeBufferUsedBytes(),
              aggregate.getMaxMergeBufferUsedBytes(),
              "reported merge buffer bytes"
          ),
          () -> assertEquals(
              queryMetrics.getSpillProximity(),
              aggregate.getMaxSpillProximity(),
              "reported spill proximity"
          )
      );
    }
    finally {
      releaseWorker.countDown();
      pool.shutdownNow();
    }
  }
}
