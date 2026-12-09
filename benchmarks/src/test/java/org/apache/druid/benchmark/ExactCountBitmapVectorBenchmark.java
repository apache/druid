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


package org.apache.druid.benchmark;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.benchmark.query.QueryBenchmarkUtil;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.Druids;
import org.apache.druid.query.FinalizeResultsQueryRunner;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerFactory;
import org.apache.druid.query.QueryToolChest;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountMergeAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountMergeAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountModule;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByQueryRunnerTest;
import org.apache.druid.query.groupby.TestGroupByBuffers;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQueryEngine;
import org.apache.druid.query.timeseries.TimeseriesQueryQueryToolChest;
import org.apache.druid.query.timeseries.TimeseriesQueryRunnerFactory;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Interval;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Compares a vectorized scan with a non vectorized scan of a native query that mixes a {@code longSum} with a Bitmap32
 * or Bitmap64 aggregator.
 * A query only vectorizes when every aggregator does, so this shows what the bitmap vector aggregators add on top of
 * the vectorized {@code longSum}.
 * <p>
 * The segment holds one row per input row (no rollup).
 * A row has a string dimension {@code g}, a long column {@code l} that is summed, a long column {@code v} that is the
 * input of the build aggregator, and stored Bitmap32 and Bitmap64 columns {@code bm32} and {@code bm64} (built from
 * {@code v}) that are the input of the merge aggregator.
 * <p>
 * For groupBy, only the segment scan differs between the modes.
 * Merging the per-segment results runs the same way in both, which dilutes the difference.
 */
@State(Scope.Benchmark)
@Fork(value = 2)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class ExactCountBitmapVectorBenchmark
{
  private static final int NUM_GROUPS = 100;
  private static final Interval INTERVAL = Intervals.of("2000-01-01/2000-01-02");

  @Param({"500000"})
  public int rows;

  /**
   * sparse: values in [1, 2^31 - 1], so nearly every row adds a new value.
   * clustered: values in [1, 200000], so the bitmaps are denser.
   * For timeseries, most rows of clustered hit an existing value.
   * For groupBy, each of the groups sees only a few thousand rows, so most rows still add a new value to their group.
   */
  @Param({"sparse", "clustered"})
  public String shape;

  /**
   * build: longSum + bitmap build over the long column.
   * merge: longSum + bitmap merge over the stored bitmaps.
   * sumOnly: longSum alone, as a baseline for the cost of the scan.
   * It does not depend on {@link #variant}, so run it with a single variant, e.g. {@code -p variant=32}.
   */
  @Param({"build", "merge", "sumOnly"})
  public String aggs;

  @Param({"32", "64"})
  public String variant;

  @Param({"timeseries", "groupBy"})
  public String engine;

  /**
   * none: only the aggregators of {@link #aggs}.
   * filterExpr: also a {@code l >= 100} filter, which matches about 90% of the rows, and a {@code longSum} of the
   * expression {@code l * 3 + 1}.
   * These are the parts of a query that run faster when vectorized, while the bitmap aggregators do the same work in
   * both modes.
   */
  @Param({"none", "filterExpr"})
  public String extras;

  @Param({"false", "force"})
  public String vectorize;

  private File tmpDir;
  private QueryableIndex index;
  private TestGroupByBuffers groupByBuffers;
  private QueryRunnerFactory factory;
  private QueryRunner runner;
  private Query query;

  @Setup
  public void setup() throws Exception
  {
    ExpressionProcessing.initializeForTests();
    Bitmap32ExactCountModule.registerSerde();
    Bitmap64ExactCountModule.registerSerde();
    tmpDir = FileUtils.createTempDir("bitmap32-vector-bench");

    final Random random = new Random(1234);
    final long start = INTERVAL.getStartMillis();
    final List<InputRow> inputRows = new ArrayList<>(rows);
    for (int i = 0; i < rows; i++) {
      final long v = "sparse".equals(shape) ? 1 + random.nextInt(Integer.MAX_VALUE - 1) : 1 + random.nextInt(200_000);
      inputRows.add(
          new MapBasedInputRow(
              start + i,
              ImmutableList.of("g", "l", "v"),
              ImmutableMap.of("g", "g" + random.nextInt(NUM_GROUPS), "l", (long) random.nextInt(1000), "v", v)
          )
      );
    }

    final DefaultObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new Bitmap32ExactCountModule().getJacksonModules());
    mapper.registerModules(new Bitmap64ExactCountModule().getJacksonModules());
    index = IndexBuilder
        .create(mapper)
        .tmpDir(tmpDir)
        .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
        .schema(
            IncrementalIndexSchema
                .builder()
                .withDimensionsSpec(
                    new DimensionsSpec(
                        ImmutableList.of(
                            new StringDimensionSchema("g"),
                            new LongDimensionSchema("l"),
                            new LongDimensionSchema("v")
                        )
                    )
                )
                .withMetrics(
                    new Bitmap32ExactCountBuildAggregatorFactory("bm32", "v"),
                    new Bitmap64ExactCountBuildAggregatorFactory("bm64", "v")
                )
                .withRollup(false)
                .build()
        )
        .rows(inputRows)
        .buildMMappedIndex();

    final List<AggregatorFactory> aggregators = new ArrayList<>();
    aggregators.add(new LongSumAggregatorFactory("s", "l"));
    final boolean is32 = "32".equals(variant);
    if ("build".equals(aggs)) {
      aggregators.add(
          is32
          ? new Bitmap32ExactCountBuildAggregatorFactory("b", "v")
          : new Bitmap64ExactCountBuildAggregatorFactory("b", "v")
      );
    } else if ("merge".equals(aggs)) {
      aggregators.add(
          is32
          ? new Bitmap32ExactCountMergeAggregatorFactory("m", "bm32")
          : new Bitmap64ExactCountMergeAggregatorFactory("m", "bm64")
      );
    }

    final boolean withExtras = "filterExpr".equals(extras);
    final VirtualColumns virtualColumns;
    final DimFilter filter;
    if (withExtras) {
      aggregators.add(new LongSumAggregatorFactory("e", "v0"));
      virtualColumns = VirtualColumns.create(
          new ExpressionVirtualColumn("v0", "l * 3 + 1", ColumnType.LONG, TestExprMacroTable.INSTANCE)
      );
      filter = new RangeFilter("l", ColumnType.LONG, 100L, null, false, null, null);
    } else {
      virtualColumns = VirtualColumns.EMPTY;
      filter = null;
    }

    final MultipleIntervalSegmentSpec intervals = new MultipleIntervalSegmentSpec(ImmutableList.of(INTERVAL));
    final SegmentId segmentId = SegmentId.dummy("bitmap32-vector");
    final QueryableIndexSegment segment = new QueryableIndexSegment(index, segmentId);

    if ("timeseries".equals(engine)) {
      factory = new TimeseriesQueryRunnerFactory(
          new TimeseriesQueryQueryToolChest(),
          new TimeseriesQueryEngine(),
          QueryBenchmarkUtil.NOOP_QUERYWATCHER
      );
      query = Druids
          .newTimeseriesQueryBuilder()
          .dataSource("ds")
          .intervals(intervals)
          .granularity(Granularities.ALL)
          .virtualColumns(virtualColumns)
          .filters(filter)
          .aggregators(aggregators)
          .context(ImmutableMap.of("vectorize", vectorize))
          .build();
    } else {
      groupByBuffers = TestGroupByBuffers.createDefault();
      factory = GroupByQueryRunnerTest.makeQueryRunnerFactory(new GroupByQueryConfig(), groupByBuffers);
      query = GroupByQuery
          .builder()
          .setDataSource("ds")
          .setQuerySegmentSpec(intervals)
          .setGranularity(Granularities.ALL)
          .setDimensions(new DefaultDimensionSpec("g", "g0"))
          .setVirtualColumns(virtualColumns)
          .setDimFilter(filter)
          .setAggregatorSpecs(aggregators)
          .setContext(ImmutableMap.of("vectorize", vectorize, "queryResourceId", "bitmap32-vector-bench"))
          .build();
    }
    runner = QueryBenchmarkUtil.makeQueryRunner(factory, segmentId, segment);

    // fail fast if force does not vectorize, and print a result for eyeballing the two modes against each other
    System.out.println(
        "RESULT " + variant + " " + engine + " " + aggs + " " + extras + " " + vectorize + " " + shape + ": "
        + abbreviate(run())
    );
  }

  @TearDown
  public void tearDown() throws Exception
  {
    if (groupByBuffers != null) {
      groupByBuffers.close();
    }
    index.close();
    FileUtils.deleteDirectory(tmpDir);
  }

  @Benchmark
  public void query(Blackhole blackhole)
  {
    blackhole.consume(run());
  }

  @SuppressWarnings("unchecked")
  private List<?> run()
  {
    final QueryToolChest toolChest = factory.getToolchest();
    final QueryRunner<?> theRunner = new FinalizeResultsQueryRunner<>(
        toolChest.mergeResults(toolChest.preMergeQueryDecoration(runner)),
        toolChest
    );
    return theRunner.run(QueryPlus.wrap(query), ResponseContext.createEmpty()).toList();
  }

  private static String abbreviate(final List<?> results)
  {
    final String s = results.toString();
    return s.length() > 200 ? s.substring(0, 200) + "..." : s;
  }
}
