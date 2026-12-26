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

package org.apache.druid.query.aggregation.datasketches.hll;

import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.TgtHllType;
import org.apache.druid.collections.CloseableDefaultBlockingPool;
import org.apache.druid.collections.CloseableStupidPool;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringEncoding;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.Druids;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.dimension.ExtractionDimensionSpec;
import org.apache.druid.query.extraction.SubstringDimExtractionFn;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByResourcesReservationPool;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.GroupingEngine;
import org.apache.druid.query.groupby.ResultRow;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesQueryEngine;
import org.apache.druid.query.timeseries.TimeseriesResultValue;
import org.apache.druid.query.topn.DimensionAndMetricValueExtractor;
import org.apache.druid.query.topn.TopNQuery;
import org.apache.druid.query.topn.TopNQueryBuilder;
import org.apache.druid.query.topn.TopNQueryEngine;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.Cursors;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.NoopQueryableIndex;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.BaseColumnHolder;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

public class HllSketchBuildAggregatorFactoryTest extends InitializedNullHandlingTest
{
  private final ObjectMapper jsonMapper;

  public HllSketchBuildAggregatorFactoryTest()
  {
    this.jsonMapper = TestHelper.makeJsonMapper().copy();
    jsonMapper.registerModules(new HllSketchModule().getJacksonModules());
  }

  @Test
  public void testSerde() throws IOException
  {
    final HllSketchBuildAggregatorFactory factory = new HllSketchBuildAggregatorFactory(
        "foo",
        "bar",
        18,
        TgtHllType.HLL_8.name(),
        StringEncoding.UTF8,
        false,
        true
    );

    final String serializedString = jsonMapper.writeValueAsString(factory);

    Assertions.assertEquals(
        "{\"type\":\"HLLSketchBuild\",\"name\":\"foo\",\"fieldName\":\"bar\",\"lgK\":18,\"tgtHllType\":\"HLL_8\","
        + "\"stringEncoding\":\"utf8\",\"shouldFinalize\":false,\"round\":true}",
        serializedString
    );

    final AggregatorFactory factory2 = jsonMapper.readValue(
        serializedString,
        AggregatorFactory.class
    );

    Assertions.assertEquals(factory, factory2);
  }

  @Test
  public void testSerdeWithDefaults() throws IOException
  {
    final HllSketchBuildAggregatorFactory factory = new HllSketchBuildAggregatorFactory(
        "foo",
        "bar",
        null,
        null,
        null,
        null,
        false
    );

    final String serializedString = jsonMapper.writeValueAsString(factory);

    Assertions.assertEquals(
        "{\"type\":\"HLLSketchBuild\","
        + "\"name\":\"foo\","
        + "\"fieldName\":\"bar\","
        + "\"lgK\":12,"
        + "\"tgtHllType\":\"HLL_4\""
        + "}",
        serializedString
    );

    final AggregatorFactory factory2 = jsonMapper.readValue(
        serializedString,
        AggregatorFactory.class
    );

    Assertions.assertEquals(factory, factory2);
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(HllSketchBuildAggregatorFactory.class).usingGetClass().verify();
  }

  @TempDir
  public File temporaryFolder;

  @ParameterizedTest
  @CsvSource({"4,4,false,true", "50,12,false,false", "300,4,false,true", "300,4,false,false", "300,4,true,true", "300,4,true,false"})
  public void testExactIntermediateStateAndHipEstimate(
      final int cardinality,
      final int lgK,
      final boolean concise,
      final boolean count
  )
  {
    try (final QueryableIndex index = buildIndex(cardinality, concise);
         final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
             "hll-index-only-test", () -> ByteBuffer.allocate(100_000)
         )) {
      final TimeseriesQueryEngine engine = new TimeseriesQueryEngine(buffers);
      final QueryableIndexCursorFactory factory = new QueryableIndexCursorFactory(index);
      for (final StringEncoding encoding : StringEncoding.values()) {
        for (final String target : List.of("HLL_4", "HLL_6", "HLL_8")) {
          for (final boolean filtered : List.of(false, true)) {
            final HllSketchBuildAggregatorFactory aggregator = new HllSketchBuildAggregatorFactory(
                "sketch", "dim", lgK, target, encoding, false, false
            );
            final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                                .dataSource("test")
                                                .intervals(List.of(Intervals.ETERNITY))
                                                .granularity(Granularities.ALL)
                                                .filters(filtered ? new SelectorDimFilter("tenant", "A", null) : null)
                                                .aggregators(count ? List.of(aggregator, new CountAggregatorFactory("n")) : List.of(aggregator))
                                                .build();
            final TimeseriesQuery fast = query.withOverriddenContext(Map.of(
                "indexOnlyAggregation", true, "indexOnlyCostRatio", 1
            ));
            try (final CursorHolder holder = factory.makeCursorHolder(TimeseriesQueryEngine.makeCursorBuildSpec(fast, null))) {
              Assertions.assertEquals(!filtered || !count, holder.isPreAggregated());
            }
            // Compare both scalar and vectorized ordinary execution to the same dictionary result.
            final TimeseriesResultValue actual = engine.process(fast, factory, null, null).toList().getFirst().getValue();
            final HllSketch actualSketch = HllSketchHolder.fromObj(actual.getMetric("sketch")).getSketch();
            for (final String vectorize : List.of("false", "force")) {
              final TimeseriesResultValue expected = engine.process(
                  query.withOverriddenContext(Map.of("vectorize", vectorize)), factory, null, null
              ).toList().getFirst().getValue();
              final HllSketch expectedSketch = HllSketchHolder.fromObj(expected.getMetric("sketch")).getSketch();
              if (count) {
                Assertions.assertEquals(expected.getLongMetric("n"), actual.getLongMetric("n"));
              }
              Assertions.assertEquals(expectedSketch.getEstimate(), actualSketch.getEstimate());
              Assertions.assertArrayEquals(expectedSketch.toCompactByteArray(), actualSketch.toCompactByteArray());
            }
          }
        }
      }
    }
  }

  @Test
  public void testDescendingTimeOrderPreservesHllState()
  {
    try (final QueryableIndex index = buildIndex(300, false);
         final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
             "descending-hll-test", () -> ByteBuffer.allocate(100_000)
         )) {
      final QueryableIndex descending = new NoopQueryableIndex()
      {
        @Override
        public List<OrderBy> getOrdering()
        {
          return Cursors.descendingTimeOrder();
        }

        @Override
        public Interval getDataInterval()
        {
          return index.getDataInterval();
        }

        @Override
        public int getNumRows()
        {
          return index.getNumRows();
        }

        @Override
        public BitmapFactory getBitmapFactoryForDimensions()
        {
          return index.getBitmapFactoryForDimensions();
        }

        @Override
        public BaseColumnHolder getColumnHolder(final String columnName)
        {
          return index.getColumnHolder(columnName);
        }
      };
      final QueryableIndexCursorFactory factory = new QueryableIndexCursorFactory(descending);
      final TimeseriesQueryEngine engine = new TimeseriesQueryEngine(buffers);
      for (final boolean filtered : List.of(false, true)) {
        for (final StringEncoding encoding : StringEncoding.values()) {
          final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                              .dataSource("test")
                                              .intervals(List.of(Intervals.ETERNITY))
                                              .granularity(Granularities.ALL)
                                              .filters(filtered ? new SelectorDimFilter("tenant", "A", null) : null)
                                              .aggregators(new HllSketchBuildAggregatorFactory(
                                                  "sketch", "dim", 4, "HLL_4", encoding, false, false
                                              ))
                                              .context(Map.of("vectorize", "false"))
                                              .build();
          final TimeseriesQuery enabled = query.withOverriddenContext(Map.of(
              "indexOnlyAggregation", true, "indexOnlyCostRatio", 1
          ));
          assertSketchEquals(
              engine.process(query, factory, null, null).toList().getFirst().getValue().getMetric("sketch"),
              engine.process(enabled, factory, null, null).toList().getFirst().getValue().getMetric("sketch")
          );
          try (final CursorHolder holder = factory.makeCursorHolder(TimeseriesQueryEngine.makeCursorBuildSpec(enabled, null))) {
            Assertions.assertFalse(holder.isPreAggregated());
          }
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testGroupedHllWithFiltersAndExtraction(final boolean concise)
  {
    try (final QueryableIndex index = buildIndex(300, concise);
         final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
             "grouped-hll-index-only-test", () -> ByteBuffer.allocate(1_000_000)
         );
         final CloseableDefaultBlockingPool<ByteBuffer> mergeBuffers = new CloseableDefaultBlockingPool<>(
             () -> ByteBuffer.allocate(1_000_000), 2
         )) {
      final GroupingEngine groupBy = new GroupingEngine(
          new DruidProcessingConfig(),
          GroupByQueryConfig::new,
          new GroupByResourcesReservationPool(mergeBuffers, new GroupByQueryConfig()),
          TestHelper.makeJsonMapper(),
          TestHelper.makeSmileMapper(),
          (query, future) -> { },
          new GroupByStatsProvider()
      );
      final QueryableIndexCursorFactory factory = new QueryableIndexCursorFactory(index);
      final TopNQueryEngine topN = new TopNQueryEngine(buffers);
      final Segment segment = new QueryableIndexSegment(index, SegmentId.dummy("test"));
      final Map<String, Object> enabled = Map.of("indexOnlyAggregation", true, "indexOnlyCostRatio", 1);
      for (final boolean extraction : List.of(false, true)) {
        final DimensionSpec dimension = extraction
                                        ? new ExtractionDimensionSpec("dim", "dim", new SubstringDimExtractionFn(0, 4))
                                        : DefaultDimensionSpec.of("dim");
        for (final boolean filtered : List.of(false, true)) {
          final DimFilter filter = filtered ? new SelectorDimFilter("tenant", "A", null) : null;
          for (final StringEncoding encoding : StringEncoding.values()) {
            final AggregatorFactory aggregator = new HllSketchBuildAggregatorFactory(
                "sketch", "dim", 4, "HLL_4", encoding, false, false
            );
            final GroupByQuery query = GroupByQuery.builder()
                                                  .setDataSource("test")
                                                  .setGranularity(Granularities.ALL)
                                                  .setInterval(Intervals.ETERNITY)
                                                  .setDimensions(dimension)
                                                  .setDimFilter(filter)
                                                  .setAggregatorSpecs(List.of(aggregator))
                                                  .setContext(Map.of("vectorize", "false"))
                                                  .build();
            final GroupByQuery fast = query.withOverriddenContext(enabled);
            try (final CursorHolder holder = factory.makeCursorHolder(GroupingEngine.makeCursorBuildSpec(fast, null))) {
              Assertions.assertTrue(holder.isPreAggregated());
            }
            final List<ResultRow> expected = groupBy.process(query, factory, null, buffers, null).toList();
            final List<ResultRow> actual = groupBy.process(fast, factory, null, buffers, null).toList();
            Assertions.assertEquals(expected.size(), actual.size());
            Assertions.assertFalse(actual.isEmpty());
            for (int i = 0; i < expected.size(); i++) {
              Assertions.assertEquals(expected.get(i).get(0), actual.get(i).get(0));
              assertSketchEquals(expected.get(i).get(1), actual.get(i).get(1));
            }

            final TopNQuery topNQuery = new TopNQueryBuilder().dataSource("test")
                                                             .granularity(Granularities.ALL)
                                                             .intervals(List.of(Intervals.ETERNITY))
                                                             .dimension(dimension)
                                                             .filters(filter)
                                                             .aggregators(aggregator)
                                                             .metric("sketch")
                                                             .threshold(12)
                                                             .build();
            final TopNQuery fastTopN = topNQuery.withOverriddenContext(enabled);
            try (final CursorHolder holder = factory.makeCursorHolder(TopNQueryEngine.makeCursorBuildSpec(fastTopN, null))) {
              Assertions.assertTrue(holder.isPreAggregated());
            }
            final List<DimensionAndMetricValueExtractor> expectedTopN = topN.query(topNQuery, segment, null)
                                                                          .toList().getFirst().getValue().getValue();
            final List<DimensionAndMetricValueExtractor> actualTopN = topN.query(fastTopN, segment, null)
                                                                        .toList().getFirst().getValue().getValue();
            Assertions.assertEquals(expectedTopN.size(), actualTopN.size());
            Assertions.assertFalse(actualTopN.isEmpty());
            for (int i = 0; i < expectedTopN.size(); i++) {
              Assertions.assertEquals(expectedTopN.get(i).getDimensionValue("dim"), actualTopN.get(i).getDimensionValue("dim"));
              assertSketchEquals(expectedTopN.get(i).getMetric("sketch"), actualTopN.get(i).getMetric("sketch"));
            }
          }
        }
      }
    }
  }

  private static void assertSketchEquals(final Object expected, final Object actual)
  {
    final HllSketch expectedSketch = HllSketchHolder.fromObj(expected).getSketch();
    final HllSketch actualSketch = HllSketchHolder.fromObj(actual).getSketch();
    Assertions.assertEquals(expectedSketch.getEstimate(), actualSketch.getEstimate());
    Assertions.assertArrayEquals(expectedSketch.toCompactByteArray(), actualSketch.toCompactByteArray());
  }

  private QueryableIndex buildIndex(final int cardinality, final boolean concise)
  {
    final List<InputRow> rows = new ArrayList<>();
    final Random random = new Random(2187);
    for (int i = 0; i < cardinality * 20; i++) {
      final int value = random.nextInt(cardinality + 2);
      final Map<String, Object> event = new HashMap<>();
      event.put("dim", value == cardinality ? null : value == cardinality + 1 ? "" : "東京-" + value);
      event.put("tenant", i % 5 == 0 ? "B" : "A");
      rows.add(new MapBasedInputRow(1_700_000_000_000L + i, List.of("dim", "tenant"), event));
    }
    return IndexBuilder.create()
                       .tmpDir(temporaryFolder)
                       .schema(IncrementalIndexSchema.builder()
                                                     .withRollup(false)
                                                     .withDimensionsSpec(new DimensionsSpec(List.of(
                                                         new StringDimensionSchema("dim"),
                                                         new StringDimensionSchema("tenant")
                                                     )))
                                                     .build())
                       .indexSpec(IndexSpec.builder().withStringDictionaryEncoding(
                           new StringEncodingStrategy.FrontCoded(4)
                       ).withBitmapSerdeFactory(
                           concise ? new ConciseBitmapSerdeFactory() : IndexSpec.getDefault().getBitmapSerdeFactory()
                       ).build())
                       .rows(rows)
                       .buildMMappedIndex();
  }
}
