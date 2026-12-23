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

package org.apache.druid.segment;

import org.apache.druid.collections.CloseableDefaultBlockingPool;
import org.apache.druid.collections.CloseableStupidPool;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.BadQueryContextException;
import org.apache.druid.query.BitmapResultFactory;
import org.apache.druid.query.DefaultQueryMetrics;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.Druids;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.ExtractionDimensionSpec;
import org.apache.druid.query.extraction.SubstringDimExtractionFn;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.ColumnIndexSelector;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.FilterBundle;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByResourcesReservationPool;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.GroupingEngine;
import org.apache.druid.query.policy.RowFilterPolicy;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesQueryEngine;
import org.apache.druid.query.topn.DimensionTopNMetricSpec;
import org.apache.druid.query.topn.LexicographicTopNMetricSpec;
import org.apache.druid.query.topn.TopNMetricSpec;
import org.apache.druid.query.topn.TopNQuery;
import org.apache.druid.query.topn.TopNQueryBuilder;
import org.apache.druid.query.topn.TopNQueryEngine;
import org.apache.druid.segment.column.BaseColumn;
import org.apache.druid.segment.column.BaseColumnHolder;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnIndexCapabilities;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.SimpleColumnIndexCapabilities;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.data.ConciseBitmapSerdeFactory;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.selector.settable.SettableColumnValueSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.hamcrest.CoreMatchers;
import org.hamcrest.MatcherAssert;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public class QueryableIndexCursorFactoryTest
{
  @ParameterizedClass
  @MethodSource("constructorFeeder")
  public static class DimensionDictionarySelectorTest extends InitializedNullHandlingTest
  {
    @Parameter(0)
    public boolean vectorize;

    private DimensionDictionarySelector qualitySelector;
    private DimensionDictionarySelector placementishSelector;
    private DimensionDictionarySelector partialNullSelector;

    private Closer closer = Closer.create();

    public static Stream<Object[]> constructorFeeder()
    {
      return Stream.of(new Object[]{false}, new Object[]{true});
    }

    @BeforeEach
    public void setUp()
    {
      final QueryableIndex index = TestIndex.getMMappedTestIndex();
      final QueryableIndexCursorFactory cursorFactory = new QueryableIndexCursorFactory(index);
      if (vectorize) {
        final VectorCursor cursor = closer.register(cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)).asVectorCursor();

        final VectorColumnSelectorFactory columnSelectorFactory = cursor.getColumnSelectorFactory();

        qualitySelector =
            columnSelectorFactory.makeSingleValueDimensionSelector(DefaultDimensionSpec.of("quality"));
        placementishSelector =
            columnSelectorFactory.makeMultiValueDimensionSelector(DefaultDimensionSpec.of("placementish"));
        partialNullSelector =
            columnSelectorFactory.makeSingleValueDimensionSelector(DefaultDimensionSpec.of("partial_null_column"));
      } else {
        final CursorHolder cursorHolder = closer.register(cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN));
        final Cursor cursor = cursorHolder.asCursor();
        final ColumnSelectorFactory columnSelectorFactory = cursor.getColumnSelectorFactory();

        qualitySelector =
            columnSelectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("quality"));
        placementishSelector =
            columnSelectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("placementish"));
        partialNullSelector =
            columnSelectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("partial_null_column"));
      }
    }

    @AfterEach
    public void tearDown() throws IOException
    {
      closer.close();
    }

    @Test
    public void test_getCardinality_quality()
    {
      Assertions.assertEquals(9, qualitySelector.getValueCardinality());
    }

    @Test
    public void test_getCardinality_placementish()
    {
      Assertions.assertEquals(9, placementishSelector.getValueCardinality());
    }

    @Test
    public void test_getCardinality_partialNullColumn()
    {
      Assertions.assertEquals(2, partialNullSelector.getValueCardinality());
    }

    @Test
    public void test_lookupName_quality()
    {
      Assertions.assertEquals("automotive", qualitySelector.lookupName(0));
      Assertions.assertEquals("business", qualitySelector.lookupName(1));
      Assertions.assertEquals("entertainment", qualitySelector.lookupName(2));
      Assertions.assertEquals("health", qualitySelector.lookupName(3));
      Assertions.assertEquals("mezzanine", qualitySelector.lookupName(4));
      Assertions.assertEquals("news", qualitySelector.lookupName(5));
      Assertions.assertEquals("premium", qualitySelector.lookupName(6));
      Assertions.assertEquals("technology", qualitySelector.lookupName(7));
      Assertions.assertEquals("travel", qualitySelector.lookupName(8));
    }

    @Test
    public void test_lookupName_placementish()
    {
      Assertions.assertEquals("a", placementishSelector.lookupName(0));
      Assertions.assertEquals("b", placementishSelector.lookupName(1));
      Assertions.assertEquals("e", placementishSelector.lookupName(2));
      Assertions.assertEquals("h", placementishSelector.lookupName(3));
      Assertions.assertEquals("m", placementishSelector.lookupName(4));
      Assertions.assertEquals("n", placementishSelector.lookupName(5));
      Assertions.assertEquals("p", placementishSelector.lookupName(6));
      Assertions.assertEquals("preferred", placementishSelector.lookupName(7));
      Assertions.assertEquals("t", placementishSelector.lookupName(8));
    }

    @Test
    public void test_lookupName_partialNull()
    {
      Assertions.assertNull(partialNullSelector.lookupName(0));
      Assertions.assertEquals("value", partialNullSelector.lookupName(1));
    }

    @Test
    public void test_lookupNameUtf8_quality()
    {
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("automotive")), qualitySelector.lookupNameUtf8(0));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("business")), qualitySelector.lookupNameUtf8(1));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("entertainment")), qualitySelector.lookupNameUtf8(2));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("health")), qualitySelector.lookupNameUtf8(3));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("mezzanine")), qualitySelector.lookupNameUtf8(4));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("news")), qualitySelector.lookupNameUtf8(5));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("premium")), qualitySelector.lookupNameUtf8(6));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("technology")), qualitySelector.lookupNameUtf8(7));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("travel")), qualitySelector.lookupNameUtf8(8));
    }

    @Test
    public void test_lookupNameUtf8_placementish()
    {
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("a")), placementishSelector.lookupNameUtf8(0));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("b")), placementishSelector.lookupNameUtf8(1));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("e")), placementishSelector.lookupNameUtf8(2));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("h")), placementishSelector.lookupNameUtf8(3));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("m")), placementishSelector.lookupNameUtf8(4));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("n")), placementishSelector.lookupNameUtf8(5));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("p")), placementishSelector.lookupNameUtf8(6));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("preferred")), placementishSelector.lookupNameUtf8(7));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("t")), placementishSelector.lookupNameUtf8(8));
    }

    @Test
    public void test_lookupNameUtf8_partialNull()
    {
      Assertions.assertNull(partialNullSelector.lookupNameUtf8(0));
      Assertions.assertEquals(ByteBuffer.wrap(StringUtils.toUtf8("value")), partialNullSelector.lookupNameUtf8(1));
    }

    @Test
    public void test_lookupNameUtf8_buffersAreNotShared()
    {
      // Different buffer on different calls; enables callers to safely modify position, limit as promised in
      // the javadocs.
      Assertions.assertNotSame(qualitySelector.lookupNameUtf8(0), qualitySelector.lookupNameUtf8(0));
    }

    @Test
    public void test_supportsLookupNameUtf8_quality()
    {
      Assertions.assertTrue(partialNullSelector.supportsLookupNameUtf8());
    }

    @Test
    public void test_supportsLookupNameUtf8_placementish()
    {
      Assertions.assertTrue(partialNullSelector.supportsLookupNameUtf8());
    }

    @Test
    public void test_supportsLookupNameUtf8_partialNull()
    {
      Assertions.assertTrue(partialNullSelector.supportsLookupNameUtf8());
    }
  }

  public static class ManySelectorsOneColumnTest extends InitializedNullHandlingTest
  {
    private Cursor cursor;
    private ColumnSelectorFactory columnSelectorFactory;
    private final Closer closer = Closer.create();

    @BeforeEach
    public void setUp()
    {
      final QueryableIndex index = TestIndex.getMMappedTestIndex();
      final QueryableIndexCursorFactory cursorFactory = new QueryableIndexCursorFactory(index);
      final CursorHolder cursorHolder = closer.register(cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN));
      cursor = cursorHolder.asCursor();
      columnSelectorFactory = cursor.getColumnSelectorFactory();
    }

    @AfterEach
    public void testDown() throws IOException
    {
      closer.close();
    }

    @Test
    public void testTwoSelectorsOneComplexColumn()
    {
      final ColumnValueSelector<?> valueSelector = columnSelectorFactory.makeColumnValueSelector("quality_uniques");
      MatcherAssert.assertThat(valueSelector.getObject(), CoreMatchers.instanceOf(HyperLogLogCollector.class));

      final DimensionSelector dimensionSelector =
          columnSelectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("quality_uniques"));
      Assertions.assertNull(dimensionSelector.getObject());
    }

    @Test
    public void testTwoSelectorsOneNumericColumn()
    {
      final ColumnValueSelector<?> valueSelector = columnSelectorFactory.makeColumnValueSelector("index");
      MatcherAssert.assertThat(valueSelector.getObject(), CoreMatchers.instanceOf(Double.class));

      final DimensionSelector dimensionSelector =
          columnSelectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("index"));
      Assertions.assertEquals("100.0", dimensionSelector.getObject());
    }

    @Test
    public void testTwoSelectorsOneStringColumn()
    {
      final ColumnValueSelector<?> valueSelector = columnSelectorFactory.makeColumnValueSelector("market");
      MatcherAssert.assertThat(valueSelector.getObject(), CoreMatchers.instanceOf(String.class));

      final DimensionSelector dimensionSelector =
          columnSelectorFactory.makeDimensionSelector(DefaultDimensionSpec.of("market"));
      MatcherAssert.assertThat(dimensionSelector.getObject(), CoreMatchers.instanceOf(String.class));
    }
  }

  @Nested
  public class IndexOnlyAggregationTest extends InitializedNullHandlingTest
  {
    private static final long START = 1_700_000_000_000L;
    private static final Map<String, Object> ENABLED = Map.of("indexOnlyAggregation", true);

    @TempDir
    public File temporaryFolder;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNativeGroupByAndTopN(final boolean frontCoded)
    {
      try (final QueryableIndex index = buildIndex(frontCoded, true);
           final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
               "index-only-test", () -> ByteBuffer.allocate(100_000)
           );
           final CloseableDefaultBlockingPool<ByteBuffer> mergeBuffers = new CloseableDefaultBlockingPool<>(
               () -> ByteBuffer.allocate(100_000), 2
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
        for (final boolean filtered : List.of(false, true)) {
          for (final boolean count : List.of(false, true)) {
            final GroupByQuery query = GroupByQuery.builder()
                                                  .setDataSource("test")
                                                  .setGranularity(Granularities.ALL)
                                                  .setInterval(Intervals.ETERNITY)
                                                  .addDimension("dim")
                                                  .setDimFilter(filtered ? new SelectorDimFilter("tenant", "A", null) : null)
                                                  .setAggregatorSpecs(count ? List.of(new CountAggregatorFactory("n")) : List.of())
                                                  .build();
            final GroupByQuery fast = query.withOverriddenContext(ENABLED);
            try (final CursorHolder holder = factory.makeCursorHolder(GroupingEngine.makeCursorBuildSpec(fast, null))) {
              Assertions.assertEquals(!filtered || !count, holder.isPreAggregated());
            }
            Assertions.assertEquals(
                groupBy.process(query, factory, null, buffers, null).toList(),
                groupBy.process(fast, factory, null, buffers, null).toList()
            );
          }
          final TopNQuery query = new TopNQueryBuilder().dataSource("test")
                                                       .granularity(Granularities.ALL)
                                                       .intervals(List.of(Intervals.ETERNITY))
                                                       .dimension("dim")
                                                       .aggregators(new CountAggregatorFactory("n"))
                                                       .filters(filtered ? new SelectorDimFilter("tenant", "A", null) : null)
                                                       .metric("n")
                                                       .threshold(3)
                                                       .build();
          final TopNQueryEngine topN = new TopNQueryEngine(buffers);
          final Segment segment = new QueryableIndexSegment(index, SegmentId.dummy("test"));
          Assertions.assertEquals(
              topN.query(query, segment, null).toList(),
              topN.query(query.withOverriddenContext(ENABLED), segment, null).toList()
          );
        }
      }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testTopNPagination(final boolean frontCoded)
    {
      try (final QueryableIndex index = buildIndex(frontCoded, true);
           final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
               "index-only-topn-pagination", () -> ByteBuffer.allocate(100_000)
           )) {
        final TopNQueryEngine topN = new TopNQueryEngine(buffers);
        final Segment segment = new QueryableIndexSegment(index, SegmentId.dummy("test"));
        for (final String previousStop : List.of("", "a", "b", "東京", "\uFFFF")) {
          for (final TopNMetricSpec metric : List.of(
              new LexicographicTopNMetricSpec(previousStop),
              new DimensionTopNMetricSpec(previousStop, null)
          )) {
            final TopNQuery query = new TopNQueryBuilder().dataSource("test")
                                                         .granularity(Granularities.ALL)
                                                         .intervals(List.of(Intervals.ETERNITY))
                                                         .dimension("dim")
                                                         .aggregators(new CountAggregatorFactory("n"))
                                                         .metric(metric)
                                                         .threshold(2)
                                                         .build();
            final TopNQuery fast = query.withOverriddenContext(ENABLED);
            try (final CursorHolder holder = segment.as(CursorFactory.class).makeCursorHolder(
                TopNQueryEngine.makeCursorBuildSpec(fast, null)
            )) {
              Assertions.assertTrue(holder.isPreAggregated());
            }
            Assertions.assertEquals(
                topN.query(query, segment, null).toList(),
                topN.query(fast, segment, null).toList(),
                metric.toString()
            );
          }
        }
      }
    }

    @ParameterizedTest
    @CsvSource({"false,true", "true,false", "true,true"})
    public void testQueryMetrics(final boolean filtered, final boolean count)
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        for (final boolean enabled : List.of(false, true)) {
          final Map<String, List<Object>> reports = new HashMap<>();
          final DefaultQueryMetrics<Query<?>> metrics = new DefaultQueryMetrics<>()
          {
            @Override
            public BitmapResultFactory<?> makeBitmapResultFactory(final BitmapFactory bitmapFactory)
            {
              reports.computeIfAbsent("bitmapFactory", ignored -> new ArrayList<>()).add(true);
              return super.makeBitmapResultFactory(bitmapFactory);
            }

            @Override
            public DefaultQueryMetrics<Query<?>> reportSegmentRows(final long numRows)
            {
              reports.computeIfAbsent("segmentRows", ignored -> new ArrayList<>()).add(numRows);
              return this;
            }

            @Override
            public DefaultQueryMetrics<Query<?>> reportPreFilteredRows(final long numRows)
            {
              reports.computeIfAbsent("preFilteredRows", ignored -> new ArrayList<>()).add(numRows);
              return this;
            }

            @Override
            public DefaultQueryMetrics<Query<?>> reportBitmapConstructionTime(final long timeNs)
            {
              reports.computeIfAbsent("bitmapTime", ignored -> new ArrayList<>()).add(timeNs);
              return this;
            }

            @Override
            public void filterBundle(final FilterBundle.BundleInfo bundleInfo)
            {
              reports.computeIfAbsent("filterBundle", ignored -> new ArrayList<>()).add(bundleInfo);
            }
          };
          final SelectorFilter filter = filtered ? new SelectorFilter("tenant", "A") : null;
          final CursorBuildSpec spec = CursorBuildSpec.builder(spec())
                                                     .setAggregators(count ? List.of(new CountAggregatorFactory("n")) : List.of())
                                                     .setFilter(filter)
                                                     .setQueryContext(QueryContext.of(Map.of("indexOnlyAggregation", enabled)))
                                                     .setQueryMetrics(metrics)
                                                     .build();
          try (final CursorHolder holder = factory.makeCursorHolder(spec)) {
            Assertions.assertEquals(enabled && (!filtered || !count), holder.isPreAggregated());
            Assertions.assertNotNull(holder.asCursor());
            Assertions.assertNotNull(holder.asCursor());
          }
          Assertions.assertEquals(List.of(1000L), reports.get("segmentRows"));
          if (filtered) {
            Assertions.assertNotNull(reports.get("bitmapFactory"));
            Assertions.assertEquals(List.of(666L), reports.get("preFilteredRows"));
            Assertions.assertEquals(1, reports.get("bitmapTime").size());
            Assertions.assertTrue((long) reports.get("bitmapTime").getFirst() >= 0);
            Assertions.assertEquals(1, reports.get("filterBundle").size());
            final FilterBundle.BundleInfo info = (FilterBundle.BundleInfo) reports.get("filterBundle").getFirst();
            Assertions.assertNull(info.getMatcher());
            Assertions.assertEquals(666, info.getIndex().getSelectionSize());
            Assertions.assertEquals(filter.toString(), info.getIndex().getFilter());
          } else {
            Assertions.assertFalse(reports.containsKey("preFilteredRows"));
            Assertions.assertFalse(reports.containsKey("bitmapTime"));
            Assertions.assertFalse(reports.containsKey("filterBundle"));
          }
        }
      }
    }

    @Test
    public void testPolicyFiltersAreApplied()
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        final CursorFactory restricted = new RestrictedCursorFactory(
            factory,
            RowFilterPolicy.from(new SelectorDimFilter("dim", "a", null))
        );
        final CursorBuildSpec spec = CursorBuildSpec.builder(spec()).setAggregators(List.of())
                                                   .setQueryContext(QueryContext.of(Map.of(
                                                       "indexOnlyAggregation", true, "indexOnlyCostRatio", 1
                                                   ))).build();
        try (final CursorHolder holder = restricted.makeCursorHolder(spec)) {
          Assertions.assertTrue(holder.isPreAggregated());
          Assertions.assertEquals(
              values(factory, CursorBuildSpec.builder(spec).setFilter(new SelectorFilter("dim", "a")).build()),
              values(restricted, spec)
          );
          Assertions.assertNotEquals(values(factory, spec), values(restricted, spec));
        }
      }
    }

    @Test
    public void testTopNTiesAcrossMultiplePasses()
    {
      try (final QueryableIndex index = buildIndex(false, true, 100);
           final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
               "index-only-topn-ties", () -> ByteBuffer.allocate(128)
           )) {
        final TopNQueryEngine topN = new TopNQueryEngine(buffers);
        final Segment segment = new QueryableIndexSegment(index, SegmentId.dummy("test"));
        for (final boolean filtered : List.of(false, true)) {
          for (final int threshold : List.of(3, 51)) {
            final TopNQuery query = new TopNQueryBuilder().dataSource("test")
                                                         .granularity(Granularities.ALL)
                                                         .intervals(List.of(Intervals.ETERNITY))
                                                         .dimension("dim")
                                                         .aggregators(new CountAggregatorFactory("n"))
                                                         .filters(filtered ? new SelectorDimFilter("tenant", "A", null) : null)
                                                         .metric("n")
                                                         .threshold(threshold)
                                                         .build();
            final TopNQuery fast = query.withOverriddenContext(Map.of(
                "indexOnlyAggregation", true, "indexOnlyCostRatio", 1
            ));
            try (final CursorHolder holder = segment.as(CursorFactory.class).makeCursorHolder(
                TopNQueryEngine.makeCursorBuildSpec(fast, null)
            )) {
              Assertions.assertEquals(!filtered, holder.isPreAggregated());
            }
            Assertions.assertEquals(topN.query(query, segment, null).toList(), topN.query(fast, segment, null).toList());
          }
        }
      }
    }

    @Test
    public void testTopNExtractionCutoffTies()
    {
      try (final QueryableIndex index = buildIndex(false, true, -1);
           final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
               "index-only-topn-extraction", () -> ByteBuffer.allocate(100_000)
           )) {
        final TopNQueryEngine topN = new TopNQueryEngine(buffers);
        final Segment segment = new QueryableIndexSegment(index, SegmentId.dummy("test"));
        final TopNQuery query = new TopNQueryBuilder().dataSource("test")
                                                     .granularity(Granularities.ALL)
                                                     .intervals(List.of(Intervals.ETERNITY))
                                                     .dimension(new ExtractionDimensionSpec(
                                                         "dim", "dim", new SubstringDimExtractionFn(0, 2)
                                                     ))
                                                     .aggregators(new CountAggregatorFactory("n"))
                                                     .metric("n")
                                                     .threshold(1)
                                                     .build();
        final TopNQuery fast = query.withOverriddenContext(ENABLED);
        try (final CursorHolder holder = segment.as(CursorFactory.class).makeCursorHolder(
            TopNQueryEngine.makeCursorBuildSpec(fast, null)
        )) {
          Assertions.assertTrue(holder.isPreAggregated());
        }
        Assertions.assertEquals(topN.query(query, segment, null).toList(), topN.query(fast, segment, null).toList());
      }
    }

    @Test
    public void testNoForwardColumnReads()
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final QueryableIndex guarded = new NoopQueryableIndex()
        {
          @Override
          public Interval getDataInterval()
          {
            return index.getDataInterval();
          }

          @Override
          public List<OrderBy> getOrdering()
          {
            return index.getOrdering();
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
            final BaseColumnHolder delegate = index.getColumnHolder(columnName);
            return new BaseColumnHolder()
            {
              @Override
              public BaseColumn getColumn()
              {
                throw new AssertionError("Read forward column: " + columnName);
              }

              @Override
              public ColumnCapabilities getCapabilities()
              {
                return delegate.getCapabilities();
              }

              @Override
              public int getLength()
              {
                return delegate.getLength();
              }

              @Override
              public ColumnIndexSupplier getIndexSupplier()
              {
                return delegate.getIndexSupplier();
              }

              @Override
              public SettableColumnValueSelector makeNewSettableColumnValueSelector()
              {
                throw new AssertionError("Created forward selector: " + columnName);
              }
            };
          }
        };
        Assertions.assertEquals(
            counts(new QueryableIndexCursorFactory(index), spec()),
            counts(new QueryableIndexCursorFactory(guarded, null), spec())
        );
        final CursorBuildSpec filtered = CursorBuildSpec.builder(spec()).setAggregators(List.of())
                                                       .setFilter(new SelectorFilter("tenant", "A")).build();
        Assertions.assertEquals(
            values(new QueryableIndexCursorFactory(index), filtered),
            values(new QueryableIndexCursorFactory(guarded, null), filtered)
        );
      }
    }

    @Test
    public void testFullRowCoverageWithLooseSegmentInterval()
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final QueryableIndex looseInterval = new NoopQueryableIndex()
        {
          @Override
          public Interval getDataInterval()
          {
            return Intervals.utc(0, START + 1000);
          }

          @Override
          public List<OrderBy> getOrdering()
          {
            return index.getOrdering();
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
        final TimeBoundaryInspector inspector = QueryableIndexTimeBoundaryInspector.create(index);
        final CursorBuildSpec full = CursorBuildSpec.builder(spec()).setInterval(Intervals.utc(START, START + 1000)).build();
        final CursorFactory factory = new QueryableIndexCursorFactory(looseInterval, inspector);
        try (final CursorHolder holder = factory.makeCursorHolder(full)) {
          Assertions.assertTrue(holder.isPreAggregated());
        }
        Assertions.assertEquals(
            counts(new QueryableIndexCursorFactory(index), CursorBuildSpec.builder(full).setQueryContext(QueryContext.empty()).build()),
            counts(factory, full)
        );
        Assertions.assertFalse(isIndexOnly(looseInterval, null, full));
        Assertions.assertFalse(isIndexOnly(
            looseInterval,
            inspector,
            CursorBuildSpec.builder(full).setInterval(Intervals.utc(START, START + 999)).build()
        ));
      }
    }

    @Test
    public void testCostRatio()
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        final CursorBuildSpec dictionary = CursorBuildSpec.builder(spec()).setQueryContext(QueryContext.of(
            Map.of("indexOnlyAggregation", true, "indexOnlyCostRatio", 1)
        )).build();
        final CursorBuildSpec scan = CursorBuildSpec.builder(spec()).setQueryContext(QueryContext.of(
            Map.of("indexOnlyAggregation", true, "indexOnlyCostRatio", Integer.MAX_VALUE)
        )).build();
        try (final CursorHolder dictionaryHolder = factory.makeCursorHolder(dictionary);
             final CursorHolder scanHolder = factory.makeCursorHolder(scan)) {
          Assertions.assertTrue(dictionaryHolder.isPreAggregated());
          Assertions.assertFalse(scanHolder.isPreAggregated());
        }
        Assertions.assertEquals(counts(factory, scan), counts(factory, dictionary));
        Assertions.assertFalse(isIndexOnly(
            index,
            null,
            CursorBuildSpec.builder(dictionary).setGroupingColumns(List.of("mv")).build()
        ));
        for (final Object invalid : List.of(0, -1, 1.5, "invalid")) {
          final CursorBuildSpec invalidSpec = CursorBuildSpec.builder(spec()).setQueryContext(QueryContext.of(
              Map.of("indexOnlyAggregation", true, "indexOnlyCostRatio", invalid)
          )).build();
          Assertions.assertThrows(BadQueryContextException.class, () -> factory.makeCursorHolder(invalidSpec));
        }
      }
    }

    @Test
    public void testFallbacks()
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorBuildSpec spec = spec();
        final List<CursorBuildSpec> unsupported = List.of(
            CursorBuildSpec.builder(spec).setQueryContext(QueryContext.empty()).build(),
            CursorBuildSpec.builder(spec).setInterval(Intervals.utc(START, START + 10)).build(),
            CursorBuildSpec.builder(spec).setGroupingColumns(List.of("mv")).build(),
            CursorBuildSpec.builder(spec).setGroupingColumns(List.of("missing")).build(),
            CursorBuildSpec.builder(spec).setGroupingColumns(List.of("dim", "tenant")).build(),
            CursorBuildSpec.builder(spec).setGroupingColumns(List.of("id")).build(),
            CursorBuildSpec.builder(spec).setAggregators(List.of(new LongSumAggregatorFactory("n", "dim"))).build(),
            CursorBuildSpec.builder(spec).setFilter(new SelectorFilter("tenant", "missing")).build(),
            CursorBuildSpec.builder(spec).setFilter(new SelectorFilter("id", "7")).build(),
            CursorBuildSpec.builder(spec).setQueryContext(QueryContext.of(
                Map.of("indexOnlyAggregation", true, "vectorize", "force")
            )).build()
        );
        for (final CursorBuildSpec fallback : unsupported) {
          Assertions.assertFalse(isIndexOnly(index, null, fallback), fallback.toString());
        }
      }
      try (final QueryableIndex index = buildIndex(false, false)) {
        Assertions.assertFalse(isIndexOnly(index, null, spec()));
      }
    }

    @Test
    public void testSparseFilterUsesScan()
    {
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        final CursorBuildSpec filtered = CursorBuildSpec.builder(spec()).setAggregators(List.of())
                                                       .setFilter(new SelectorFilter("tenant", "B"))
                                                       .build();
        try (final CursorHolder holder = factory.makeCursorHolder(filtered)) {
          Assertions.assertFalse(holder.isPreAggregated());
        }
        Assertions.assertEquals(
            values(factory, CursorBuildSpec.builder(filtered).setQueryContext(QueryContext.empty()).build()),
            values(factory, filtered)
        );
      }
    }

    @Test
    public void testBitmapFilterNullSemantics()
    {
      final DimFilter equals = new EqualityFilter("dim", ColumnType.STRING, "a", null);
      final DimFilter tenant = new SelectorDimFilter("tenant", "A", null);
      final List<DimFilter> filters = List.of(
          equals,
          new NotDimFilter(equals),
          new NullFilter("dim", null),
          new AndDimFilter(List.of(tenant, new NotDimFilter(equals))),
          new OrDimFilter(List.of(tenant, equals)),
          new LikeDimFilter("dim", "%", null, null)
      );
      try (final QueryableIndex index = buildIndex(true, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        for (final DimFilter filter : filters) {
          final CursorBuildSpec filtered = CursorBuildSpec.builder(spec()).setAggregators(List.of())
                                                         .setFilter(filter.toFilter())
                                                         .setQueryContext(QueryContext.of(Map.of(
                                                             "indexOnlyAggregation", true, "indexOnlyCostRatio", 1
                                                         )))
                                                         .build();
          try (final CursorHolder holder = factory.makeCursorHolder(filtered)) {
            Assertions.assertTrue(holder.isPreAggregated(), filter.toString());
          }
          Assertions.assertEquals(
              values(factory, CursorBuildSpec.builder(filtered).setQueryContext(QueryContext.empty()).build()),
              values(factory, filtered),
              filter.toString()
          );
        }
      }
    }

    @Test
    public void testInexactBitmapCannotBypassMatcher()
    {
      final Filter filter = new SelectorFilter("tenant", "A")
      {
        @Override
        public BitmapColumnIndex getBitmapColumnIndex(final ColumnIndexSelector selector)
        {
          return new BitmapColumnIndex()
          {
            @Override
            public ColumnIndexCapabilities getIndexCapabilities()
            {
              return new SimpleColumnIndexCapabilities(false, false);
            }

            @Override
            public int estimatedComputeCost()
            {
              return 0;
            }

            @Override
            public <T> T computeBitmapResult(final BitmapResultFactory<T> resultFactory, final boolean includeUnknown)
            {
              return resultFactory.wrapAllTrue(selector.getBitmapFactory().complement(
                  selector.getBitmapFactory().makeEmptyImmutableBitmap(), selector.getNumRows()
              ));
            }
          };
        }
      };
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        final CursorBuildSpec filtered = CursorBuildSpec.builder(spec()).setFilter(filter).build();
        Assertions.assertFalse(isIndexOnly(index, null, filtered));
        Assertions.assertEquals(
            counts(factory, CursorBuildSpec.builder(filtered).setQueryContext(QueryContext.empty()).build()),
            counts(factory, filtered)
        );
      }
    }

    @Test
    public void testCountWithoutGrouping()
    {
      try (final QueryableIndex index = buildIndex(false, true);
           final CloseableStupidPool<ByteBuffer> buffers = new CloseableStupidPool<>(
               "index-only-count", () -> ByteBuffer.allocate(100_000)
           )) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        final TimeseriesQueryEngine engine = new TimeseriesQueryEngine(buffers);
        for (final String tenant : List.of("all", "A", "missing")) {
          for (final boolean skipEmptyBuckets : List.of(false, true)) {
            final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                                .dataSource("test")
                                                .intervals(List.of(Intervals.ETERNITY))
                                                .granularity(Granularities.ALL)
                                                .filters("all".equals(tenant) ? null : new SelectorDimFilter("tenant", tenant, null))
                                                .aggregators(new CountAggregatorFactory("n"), new CountAggregatorFactory("m"))
                                                .context(Map.of("skipEmptyBuckets", skipEmptyBuckets))
                                                .build();
            final TimeseriesQuery fast = query.withOverriddenContext(ENABLED);
            try (final CursorHolder holder = factory.makeCursorHolder(TimeseriesQueryEngine.makeCursorBuildSpec(fast, null))) {
              Assertions.assertTrue(holder.isPreAggregated());
            }
            final var expected = engine.process(query, factory, null, null).toList();
            final var actual = engine.process(fast, factory, null, null).toList();
            Assertions.assertEquals(expected, actual);
            if (!actual.isEmpty()) {
              final long count = "all".equals(tenant) ? 1000L : "A".equals(tenant) ? 666L : 0L;
              Assertions.assertEquals(count, actual.getFirst().getValue().getLongMetric("n"));
              Assertions.assertEquals(count, actual.getFirst().getValue().getLongMetric("m"));
            }
          }
        }
        final CursorFactory restricted = new RestrictedCursorFactory(
            factory,
            RowFilterPolicy.from(new SelectorDimFilter("tenant", "A", null))
        );
        final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder().dataSource("test")
                                            .intervals(List.of(Intervals.ETERNITY))
                                            .granularity(Granularities.ALL)
                                            .aggregators(new CountAggregatorFactory("n"))
                                            .context(ENABLED)
                                            .build();
        Assertions.assertEquals(
            666L,
            engine.process(query, restricted, null, null).toList().getFirst().getValue().getLongMetric("n")
        );
        final TimeseriesQuery partial = query.withQuerySegmentSpec(
            new MultipleIntervalSegmentSpec(List.of(Intervals.utc(START, START + 10)))
        );
        try (final CursorHolder holder = factory.makeCursorHolder(TimeseriesQueryEngine.makeCursorBuildSpec(partial, null))) {
          Assertions.assertFalse(holder.isPreAggregated());
        }
        Assertions.assertEquals(
            10L,
            engine.process(partial, factory, null, null).toList().getFirst().getValue().getLongMetric("n")
        );
      }
    }

    @ParameterizedTest
    @CsvSource({"A,true", "B,false"})
    public void testFilterBundleIsBuiltOnce(final String tenant, final boolean count)
    {
      final AtomicInteger builds = new AtomicInteger();
      final Filter filter = new SelectorFilter("tenant", tenant)
      {
        @Override
        public <T> FilterBundle makeFilterBundle(
            final FilterBundle.Builder builder,
            final BitmapResultFactory<T> resultFactory,
            final int applyRowCount,
            final int totalRowCount,
            final boolean includeUnknown
        )
        {
          builds.incrementAndGet();
          return super.makeFilterBundle(builder, resultFactory, applyRowCount, totalRowCount, includeUnknown);
        }
      };
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorFactory factory = new QueryableIndexCursorFactory(index);
        final CursorBuildSpec fallback = CursorBuildSpec.builder(spec())
                                                       .setAggregators(count ? List.of(new CountAggregatorFactory("n")) : List.of())
                                                       .setFilter(filter)
                                                       .build();
        try (final CursorHolder holder = factory.makeCursorHolder(fallback)) {
          Assertions.assertFalse(holder.isPreAggregated());
          holder.canVectorize();
          for (int pass = 0; pass < 2; pass++) {
            final Cursor cursor = holder.asCursor();
            int rows = 0;
            while (!cursor.isDone()) {
              rows++;
              cursor.advance();
            }
            Assertions.assertEquals("A".equals(tenant) ? 666 : 334, rows);
          }
        }
        Assertions.assertEquals(1, builds.get());
      }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFilterAutoArrangementAndEarlyExit(final boolean autoArrange)
    {
      final AtomicInteger expensiveBuilds = new AtomicInteger();
      final Filter expensive = new SelectorFilter("tenant", "A")
      {
        @Override
        public BitmapColumnIndex getBitmapColumnIndex(final ColumnIndexSelector selector)
        {
          final BitmapColumnIndex delegate = super.getBitmapColumnIndex(selector);
          return new BitmapColumnIndex()
          {
            @Override
            public ColumnIndexCapabilities getIndexCapabilities()
            {
              return delegate.getIndexCapabilities();
            }

            @Override
            public int estimatedComputeCost()
            {
              return Integer.MAX_VALUE;
            }

            @Override
            public <T> T computeBitmapResult(final BitmapResultFactory<T> resultFactory, final boolean includeUnknown)
            {
              expensiveBuilds.incrementAndGet();
              return delegate.computeBitmapResult(resultFactory, includeUnknown);
            }
          };
        }
      };
      try (final QueryableIndex index = buildIndex(false, true)) {
        final CursorBuildSpec filtered = CursorBuildSpec.builder(spec()).setAggregators(List.of())
                                                       .setFilter(new AndFilter(List.of(
                                                           expensive,
                                                           new SelectorFilter("tenant", "missing")
                                                       )))
                                                       .setQueryContext(QueryContext.of(Map.of(
                                                           "indexOnlyAggregation", true,
                                                           "cursorAutoArrangeFilters", autoArrange
                                                       )))
                                                       .build();
        try (final CursorHolder holder = new QueryableIndexCursorFactory(index).makeCursorHolder(filtered)) {
          Assertions.assertFalse(holder.isPreAggregated());
          holder.canVectorize();
          Assertions.assertTrue(holder.asCursor().isDone());
        }
        Assertions.assertEquals(autoArrange ? 0 : 1, expensiveBuilds.get());
      }
    }

    private boolean isIndexOnly(
        final QueryableIndex index,
        final TimeBoundaryInspector inspector,
        final CursorBuildSpec spec
    )
    {
      try (final CursorHolder holder = new QueryableIndexCursorFactory(index, inspector).makeCursorHolder(spec)) {
        return holder.isPreAggregated();
      }
    }

    private Set<Object> values(final CursorFactory factory, final CursorBuildSpec spec)
    {
      try (final CursorHolder holder = factory.makeCursorHolder(spec)) {
        final Cursor cursor = holder.asCursor();
        final DimensionSelector dimension = cursor.getColumnSelectorFactory().makeDimensionSelector(DefaultDimensionSpec.of("dim"));
        final Set<Object> results = new HashSet<>();
        while (!cursor.isDone()) {
          results.add(dimension.getObject());
          cursor.advance();
        }
        return results;
      }
    }

    private CursorBuildSpec spec()
    {
      return CursorBuildSpec.builder()
                            .setGroupingColumns(List.of("dim"))
                            .setAggregators(List.of(new CountAggregatorFactory("n")))
                            .setQueryContext(QueryContext.of(ENABLED))
                            .build();
    }

    private Map<Object, Object> counts(final CursorFactory factory, final CursorBuildSpec spec)
    {
      try (final CursorHolder holder = factory.makeCursorHolder(spec)) {
        final Cursor cursor = holder.asCursor();
        final ColumnSelectorFactory selectors = cursor.getColumnSelectorFactory();
        final ColumnValueSelector<?> dimension = selectors.makeColumnValueSelector("dim");
        final AggregatorFactory aggregator = holder.isPreAggregated()
                                            ? holder.getAggregatorsForPreAggregated().getFirst()
                                            : spec.getAggregators().getFirst();
        final Map<Object, Object> results = new HashMap<>();
        while (!cursor.isDone()) {
          try (final org.apache.druid.query.aggregation.Aggregator count = aggregator.factorize(selectors)) {
            count.aggregate();
            results.merge(dimension.getObject(), count.get(), (a, b) -> (long) a + (long) b);
          }
          cursor.advance();
        }
        return results;
      }
    }

    private QueryableIndex buildIndex(final boolean frontCoded, final boolean bitmap)
    {
      return buildIndex(frontCoded, bitmap, 0);
    }

    private QueryableIndex buildIndex(final boolean frontCoded, final boolean bitmap, final int cardinality)
    {
      final Random random = new Random(9182);
      final String[] values = cardinality < 0
                              ? new String[]{"BB", "Aa", "BBBB", "AaAa"}
                              : new String[]{null, "", "z", "a", "東京"};
      final List<InputRow> rows = new ArrayList<>();
      for (int i = 0; i < 1000; i++) {
        final Map<String, Object> event = new HashMap<>();
        event.put("dim", cardinality < 0 ? values[i % values.length]
                                         : cardinality == 0 ? values[random.nextInt(values.length)] : "value-" + i % cardinality);
        event.put("tenant", i % 3 == 0 ? "B" : "A");
        event.put("mv", Arrays.asList("a", "b"));
        event.put("id", String.valueOf(i));
        rows.add(new MapBasedInputRow(START + i, List.of("dim", "tenant", "mv", "id"), event));
      }
      return IndexBuilder.create()
                         .tmpDir(temporaryFolder)
                         .schema(IncrementalIndexSchema.builder()
                                                       .withRollup(false)
                                                       .withDimensionsSpec(new DimensionsSpec(List.of(
                                                           new StringDimensionSchema("dim", null, bitmap),
                                                           new StringDimensionSchema("tenant"),
                                                           new StringDimensionSchema("mv"),
                                                           new StringDimensionSchema("id")
                                                       )))
                                                       .build())
                         .indexSpec(IndexSpec.builder().withStringDictionaryEncoding(
                             frontCoded ? new StringEncodingStrategy.FrontCoded(4) : StringEncodingStrategy.DEFAULT
                         ).withBitmapSerdeFactory(
                             frontCoded ? new ConciseBitmapSerdeFactory() : IndexSpec.getDefault().getBitmapSerdeFactory()
                         ).build())
                         .rows(rows)
                         .buildMMappedIndex();
    }
  }
}
