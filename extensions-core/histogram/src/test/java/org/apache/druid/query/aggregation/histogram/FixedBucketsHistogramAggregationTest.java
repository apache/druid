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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.MapBasedRow;
import org.apache.druid.data.input.Row;
import org.apache.druid.data.input.impl.DelimitedInputFormat;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.query.aggregation.AggregationTestHelper;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByQueryRunnerTest;
import org.apache.druid.query.groupby.ResultRow;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 *
 */
public class FixedBucketsHistogramAggregationTest extends InitializedNullHandlingTest
{
  private AggregationTestHelper helper;

  @TempDir
  public File tempFolder;

  public void initFixedBucketsHistogramAggregationTest(final GroupByQueryConfig config)
  {
    ApproximateHistogramDruidModule.registerSerde();
    helper = AggregationTestHelper.createGroupByQueryAggregationTestHelper(
        Lists.newArrayList(new ApproximateHistogramDruidModule().getJacksonModules()),
        config,
        tempFolder
    );
  }

  public static Collection<?> constructorFeeder()
  {
    final List<Object[]> constructors = new ArrayList<>();
    for (GroupByQueryConfig config : GroupByQueryRunnerTest.testConfigs()) {
      constructors.add(new Object[]{config});
    }
    return constructors;
  }

  @AfterEach
  public void teardown() throws IOException
  {
    if (helper != null) {
      helper.close();
    }
  }

  @MethodSource("constructorFeeder")
  @ParameterizedTest(name = "{0}")
  public void testIngestWithNullsIgnoredAndQuery(final GroupByQueryConfig config) throws Exception
  {
    initFixedBucketsHistogramAggregationTest(config);
    MapBasedRow row = ingestAndQuery(this.getClass().getClassLoader().getResourceAsStream("sample.data.tsv"));
    FixedBucketsHistogram histogram = (FixedBucketsHistogram) row.getRaw("index_fbh");
    Assertions.assertEquals(5, histogram.getCount());
    Assertions.assertEquals(92.782760, row.getMetric("index_min").floatValue(), 0.0001);
    Assertions.assertEquals(135.109191, row.getMetric("index_max").floatValue(), 0.0001);
    Assertions.assertEquals(135.9499969482422, row.getMetric("index_quantile").floatValue(), 0.0001);
  }

  /**
   * When {@link org.apache.druid.segment.RowCombiningTimeAndDimsIterator#moveToNext} is merging indexes,
   * if {@link org.apache.druid.segment.MergingRowIterator#hasTimeAndDimsChangedSinceMark} is false, then
   * {@link org.apache.druid.query.aggregation.AggregateCombiner#reset} gets called. This is the only path
   * that calls this method.
   */
  @MethodSource("constructorFeeder")
  @ParameterizedTest(name = "{0}")
  public void testAggregateCombinerReset(final GroupByQueryConfig config) throws Exception
  {
    initFixedBucketsHistogramAggregationTest(config);
    String inputRows = "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t10\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t20\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t30\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t40\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t50\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t10\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t20\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t30\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t40\n"
                       + "2011-04-15T00:00:00.000Z\tspot\thealth\tpreferred\ta\u0001preferred\t50\n";
    MapBasedRow row = ingestAndQuery(new ByteArrayInputStream(inputRows.getBytes(StandardCharsets.UTF_8)));
    FixedBucketsHistogram histogram = (FixedBucketsHistogram) row.getRaw("index_fbh");
    Assertions.assertEquals(10, histogram.getCount());
    Assertions.assertEquals(10, row.getMetric("index_min").floatValue(), 0.0001);
    Assertions.assertEquals(50, row.getMetric("index_max").floatValue(), 0.0001);
    // Current interpolation logic doesn't consider min/max: it assumes the values seen were evenly-distributed between 50 and 51.
    Assertions.assertEquals(50.95, row.getMetric("index_quantile").floatValue(), 0.0001);
  }

  private MapBasedRow ingestAndQuery(InputStream inputDataStream) throws Exception
  {
    List<AggregatorFactory> metricSpec = List.of(
        new FixedBucketsHistogramAggregatorFactory(
            "index_fbh", "index", 200, 0, 200,
            FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW, null
        )
    );

    GroupByQuery query = GroupByQuery.builder()
                                     .setDataSource("test_datasource")
                                     .setGranularity(Granularities.ALL)
                                     .setInterval("1970/2050")
                                     .setAggregatorSpecs(
                                         new FixedBucketsHistogramAggregatorFactory(
                                             "index_fbh", "index_fbh", 200, 0, 200,
                                             FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW, true
                                         )
                                     )
                                     .setPostAggregatorSpecs(
                                         new MinPostAggregator("index_min", "index_fbh"),
                                         new MaxPostAggregator("index_max", "index_fbh"),
                                         new QuantilePostAggregator("index_quantile", "index_fbh", 0.99f)
                                     )
                                     .build();

    Sequence<ResultRow> seq = helper.createIndexAndRunQueryOnSegment(
        inputDataStream,
        new InputRowSchema(
            new TimestampSpec("timestamp", "auto", null),
            new DimensionsSpec(DimensionsSpec.getDefaultSchemas(List.of())),
            ColumnsFilter.all()
        ),
        DelimitedInputFormat.forColumns(
            List.of("timestamp", "market", "quality", "placement", "placementish", "index")
        ),
        metricSpec,
        0,
        Granularities.NONE,
        5, // ensure we get more than one index, to test merging
        query
    );

    return seq.toList().get(0).toMapBasedRow(query);
  }

  @Test
  public void testFilteredIngestion() throws Exception
  {
    ApproximateHistogramDruidModule.registerSerde();
    final AggregatorFactory filteredByDim = new FilteredAggregatorFactory(
        new FixedBucketsHistogramAggregatorFactory(
            "hist_dim",
            "val",
            10,
            0,
            100,
            FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW,
            null
        ),
        new SelectorDimFilter("dim", "a", null),
        "hist_dim"
    );
    final AggregatorFactory nestedFilteredBySameCol = new FilteredAggregatorFactory(
        new FilteredAggregatorFactory(
            new FixedBucketsHistogramAggregatorFactory(
                "hist_same",
                "val",
                10,
                0,
                100,
                FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW,
                null
            ),
            new SelectorDimFilter("val", "25", null)
        ),
        new SelectorDimFilter("dim", "a", null),
        "hist_same"
    );

    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(DimensionsSpec.EMPTY)
                    .withMetrics(filteredByDim, nestedFilteredBySameCol)
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(10)
            .build()
    ) {
      index.add(new MapBasedInputRow(0L, List.of(), ImmutableMap.of("dim", "a", "val", 25)));
      index.add(new MapBasedInputRow(0L, List.of(), ImmutableMap.of("dim", "a", "val", 75)));
      index.add(new MapBasedInputRow(0L, List.of(), ImmutableMap.of("dim", "b", "val", "not-a-number")));

      final Row row = index.iterator().next();
      final FixedBucketsHistogram histByDim = (FixedBucketsHistogram) row.getRaw("hist_dim");
      Assertions.assertEquals(2L, histByDim.getCount());
      Assertions.assertEquals(25.0, histByDim.getMin(), 0.0001);
      Assertions.assertEquals(75.0, histByDim.getMax(), 0.0001);

      final FixedBucketsHistogram histSameCol = (FixedBucketsHistogram) row.getRaw("hist_same");
      Assertions.assertEquals(1L, histSameCol.getCount());
      Assertions.assertEquals(25.0, histSameCol.getMin(), 0.0001);
      Assertions.assertEquals(25.0, histSameCol.getMax(), 0.0001);
    }
  }
}
