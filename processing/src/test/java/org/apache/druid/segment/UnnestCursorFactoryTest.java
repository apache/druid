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

import com.google.common.collect.ImmutableList;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.ResourceInputSource;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.NestedDataTestUtils;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.filter.OrFilter;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.segment.generator.GeneratorBasicSchemas;
import org.apache.druid.segment.generator.GeneratorSchemaInfo;
import org.apache.druid.segment.generator.SegmentGenerator;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexCursorFactory;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.join.PostJoinCursor;
import org.apache.druid.segment.transform.TransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.apache.druid.utils.CloseableUtils;
import org.hamcrest.CoreMatchers;
import org.hamcrest.MatcherAssert;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToLongFunction;

import static org.apache.druid.segment.filter.FilterTestUtils.not;
import static org.apache.druid.segment.filter.FilterTestUtils.selector;
import static org.apache.druid.segment.filter.Filters.and;
import static org.apache.druid.segment.filter.Filters.or;

public class UnnestCursorFactoryTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public static final TemporaryFolderExtension SHARED_TEMPORARY_FOLDER = TemporaryFolderExtension.classScoped();
  private static Closer CLOSER;
  private static IncrementalIndex INCREMENTAL_INDEX;
  private static IncrementalIndexCursorFactory INCREMENTAL_INDEX_CURSOR_FACTORY;
  private static QueryableIndex QUERYABLE_INDEX;
  private static UnnestCursorFactory UNNEST_CURSOR_FACTORY;
  private static UnnestCursorFactory UNNEST_CURSOR_FACTORY1;
  private static UnnestCursorFactory UNNEST_ARRAYS;
  private static List<UnnestCursorFactory> CURSOR_FACTORIES;
  private static String INPUT_COLUMN_NAME = "multi-string1";
  private static String OUTPUT_COLUMN_NAME = "unnested-multi-string1";
  private static String OUTPUT_COLUMN_NAME1 = "unnested-multi-string1-again";


  @BeforeAll
  public static void setup() throws IOException
  {
    CLOSER = Closer.create();
    final GeneratorSchemaInfo schemaInfo = GeneratorBasicSchemas.SCHEMA_MAP.get("expression-testbench");

    final DataSegment dataSegment = DataSegment.builder(SegmentId.of("foo", schemaInfo.getDataInterval(), "1", 0))
                                               .shardSpec(new LinearShardSpec(0))
                                               .size(0)
                                               .build();
    final SegmentGenerator segmentGenerator = CLOSER.register(new SegmentGenerator());

    final int numRows = 2;
    INCREMENTAL_INDEX = CLOSER.register(
        segmentGenerator.generateIncrementalIndex(dataSegment, schemaInfo, Granularities.HOUR, numRows)
    );
    INCREMENTAL_INDEX_CURSOR_FACTORY = new IncrementalIndexCursorFactory(INCREMENTAL_INDEX);
    UNNEST_CURSOR_FACTORY = new UnnestCursorFactory(
        INCREMENTAL_INDEX_CURSOR_FACTORY,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    UNNEST_CURSOR_FACTORY1 = new UnnestCursorFactory(
        UNNEST_CURSOR_FACTORY,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME1, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final InputSource inputSource = ResourceInputSource.of(
        UnnestCursorFactoryTest.class.getClassLoader(),
        NestedDataTestUtils.ALL_TYPES_TEST_DATA_FILE
    );
    IndexBuilder bob = IndexBuilder.create()
                                   .tmpDir(SHARED_TEMPORARY_FOLDER.newFolder("index"))
                                   .schema(
                                       IncrementalIndexSchema.builder()
                                                             .withTimestampSpec(TimestampSpec.DEFAULT)
                                                             .withDimensionsSpec(NestedDataTestUtils.AUTO_DISCOVERY)
                                                             .withQueryGranularity(Granularities.DAY)
                                                             .withRollup(false)
                                                             .withMinTimestamp(0)
                                                             .build()
                                   )
                                   .indexSpec(IndexSpec.getDefault())
                                   .inputSource(inputSource)
                                   .inputFormat(TestIndex.DEFAULT_JSON_INPUT_FORMAT)
                                   .transform(TransformSpec.NONE)
                                   .inputTmpDir(SHARED_TEMPORARY_FOLDER.newFolder("input"));
    QUERYABLE_INDEX = CLOSER.register(bob.buildMMappedIndex());
    UNNEST_ARRAYS = new UnnestCursorFactory(
        new QueryableIndexCursorFactory(QUERYABLE_INDEX),
        new ExpressionVirtualColumn("u", "\"arrayLongNulls\"", ColumnType.LONG, ExprMacroTable.nil()),
        null
    );

    CURSOR_FACTORIES = ImmutableList.of(
        UNNEST_CURSOR_FACTORY,
        UNNEST_CURSOR_FACTORY1
    );
  }

  @AfterAll
  public static void teardown()
  {
    CloseableUtils.closeAndSuppressExceptions(CLOSER, throwable -> {
    });
  }

  @Test
  public void test_capabilities()
  {
    String colName = "multi-string1";
    for (UnnestCursorFactory cursorFactory : CURSOR_FACTORIES) {
      cursorFactory.getColumnCapabilities(colName);
      Assertions.assertEquals(
          cursorFactory.getColumnCapabilities(colName).toColumnType(),
          INCREMENTAL_INDEX_CURSOR_FACTORY.getColumnCapabilities(colName).toColumnType()
      );

      assertColumnReadsIdentifier(cursorFactory.getUnnestColumn(), colName);
    }
  }

  @Test
  public void test_unnest_factory_column_capabilities()
  {
    String colName = "multi-string1";
    List<String> columnsInTable = Arrays.asList(
        "string1",
        "long1",
        "double1",
        "float1",
        "multi-string1",
        OUTPUT_COLUMN_NAME
    );
    List<ValueType> valueTypes = Arrays.asList(
        ValueType.STRING,
        ValueType.LONG,
        ValueType.DOUBLE,
        ValueType.FLOAT,
        ValueType.STRING,
        ValueType.STRING
    );
    UnnestCursorFactory cursorFactory = UNNEST_CURSOR_FACTORY;

    for (int i = 0; i < columnsInTable.size(); i++) {
      ColumnCapabilities capabilities = cursorFactory.getColumnCapabilities(columnsInTable.get(i));
      Assertions.assertEquals(capabilities.getType(), valueTypes.get(i));
    }
    assertColumnReadsIdentifier(cursorFactory.getUnnestColumn(), colName);
    Assertions.assertEquals(
        cursorFactory.getColumnCapabilities(OUTPUT_COLUMN_NAME).isDictionaryEncoded(),
        ColumnCapabilities.Capable.TRUE // passed through from dict-encoded input
    );
    Assertions.assertEquals(
        cursorFactory.getColumnCapabilities(OUTPUT_COLUMN_NAME).hasMultipleValues(),
        ColumnCapabilities.Capable.FALSE
    );
  }

  @Test
  public void test_unnest_factory_basic()
  {
    try (final CursorHolder cursorHolder = UNNEST_CURSOR_FACTORY.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Cursor cursor = cursorHolder.asCursor();

      ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();

      DimensionSelector dimSelector = factory.makeDimensionSelector(DefaultDimensionSpec.of(OUTPUT_COLUMN_NAME));
      int count = 0;

      List<Object> rows = new ArrayList<>();
      // test cursor reset
      while (!cursor.isDone()) {
        cursor.advance();
      }
      cursor.reset();

      while (!cursor.isDone()) {
        Object dimSelectorVal = dimSelector.getObject();
        rows.add(dimSelectorVal);
        cursor.advance();
        count++;
      }
        /*
      each row has 8 entries.
      unnest 2 rows -> 16 rows after unnest
       */
      Assertions.assertEquals(count, 16);
      Assertions.assertEquals(
          Arrays.asList("0", "1", "2", "3", "4", "5", "6", "7", "10", "11", "12", "13", "14", "15", "8", "9"),
          rows
      );
    }
  }

  @Test
  public void test_unnest_factory_ordering_ends_at_query_virtual_column() throws IOException
  {
    // The query's virtual columns apply on top of the unnest, where the base cannot see them, so the unnest must end
    // the ordering at any that shadows a base column.
    try (final QueryableIndex index = SmallSegmentTestHelper.makeIndex(SHARED_TEMPORARY_FOLDER.newFolder("ordering"))) {
      final UnnestCursorFactory factory = new UnnestCursorFactory(
          new QueryableIndexCursorFactory(index),
          new ExpressionVirtualColumn("u", "\"mv\"", null, ExprMacroTable.nil()),
          null
      );
      final List<OrderBy> baseOrdering = index.getOrdering();
      Assertions.assertEquals("dim2", baseOrdering.get(2).getColumnName());

      final VirtualColumn dim2 = new ExpressionVirtualColumn("dim2", "'q'", null, ExprMacroTable.nil());
      final CursorBuildSpec spec = CursorBuildSpec.builder().setVirtualColumns(VirtualColumns.create(dim2)).build();
      try (final CursorHolder holder = factory.makeCursorHolder(spec)) {
        Assertions.assertEquals(baseOrdering.subList(0, 2), holder.getOrdering());
      }
    }
  }

  @Test
  public void test_unnest_factory_async_awaits_base_then_produces_unnest_cursor()
  {
    // base produces its holder asynchronously (mimics a partial segment downloading its columns). The unnest async
    // holder must stay not-ready until the base completes, then yield the same unnested rows as the sync path.
    final DeferredCursorFactory base = new DeferredCursorFactory(INCREMENTAL_INDEX_CURSOR_FACTORY);
    final UnnestCursorFactory unnest = new UnnestCursorFactory(
        base,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final AsyncCursorHolder asyncHolder = unnest.makeCursorHolderAsync(CursorBuildSpec.FULL_SCAN);
    try {
      Assertions.assertFalse(asyncHolder.isReady(), "unnest holder must wait for the base to complete");

      base.complete();
      Assertions.assertTrue(asyncHolder.isReady(), "unnest holder becomes ready once the base completes");

      try (final CursorHolder cursorHolder = asyncHolder.release()) {
        final Cursor cursor = cursorHolder.asCursor();
        final DimensionSelector dimSelector =
            cursor.getColumnSelectorFactory().makeDimensionSelector(DefaultDimensionSpec.of(OUTPUT_COLUMN_NAME));
        final List<Object> rows = new ArrayList<>();
        while (!cursor.isDone()) {
          rows.add(dimSelector.getObject());
          cursor.advance();
        }
        Assertions.assertEquals(
            Arrays.asList("0", "1", "2", "3", "4", "5", "6", "7", "10", "11", "12", "13", "14", "15", "8", "9"),
            rows
        );
      }
    }
    finally {
      // no-op after release(); cancels the base load if an assertion above bailed before release()
      asyncHolder.close();
    }
  }

  @Test
  public void test_unnest_factory_prefetch_delegates_base_spec()
  {
    // prefetch must warm the base with exactly the spec the async build hands it (rewritten for the unnest input
    // column), and the handle tracks the base's handle.
    final DeferredCursorFactory base = new DeferredCursorFactory(INCREMENTAL_INDEX_CURSOR_FACTORY);
    final UnnestCursorFactory unnest = new UnnestCursorFactory(
        base,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );
    final CursorBuildSpec spec = CursorBuildSpec.builder().setPhysicalColumns(Set.of(OUTPUT_COLUMN_NAME)).build();

    unnest.makeCursorHolderAsync(spec).close();
    final CursorPrefetch prefetch = unnest.prefetch(spec);
    try {
      Assertions.assertEquals(base.getPendingSpec(), base.getPrefetchSpec(), "prefetch spec must match the build spec");
      Assertions.assertNotEquals(spec, base.getPrefetchSpec(), "the base sees the rewritten spec, not the caller's");
      Assertions.assertFalse(prefetch.isReady(), "prefetch waits for the base");
      base.completePrefetch();
      Assertions.assertTrue(prefetch.isReady());
    }
    finally {
      prefetch.close();
    }
    Assertions.assertFalse(base.prefetchCanceled.get());
  }

  @Test
  public void test_unnest_factory_prefetch_close_before_ready_cancels_base()
  {
    final DeferredCursorFactory base = new DeferredCursorFactory(INCREMENTAL_INDEX_CURSOR_FACTORY);
    final UnnestCursorFactory unnest = new UnnestCursorFactory(
        base,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final CursorPrefetch prefetch = unnest.prefetch(CursorBuildSpec.FULL_SCAN);
    Assertions.assertFalse(prefetch.isReady());
    prefetch.close();
    Assertions.assertTrue(base.prefetchCanceled.get(), "closing the prefetch before it's ready cancels the base");
  }

  @Test
  public void test_unnest_factory_async_close_before_ready_cancels_base()
  {
    final DeferredCursorFactory base = new DeferredCursorFactory(INCREMENTAL_INDEX_CURSOR_FACTORY);
    final UnnestCursorFactory unnest = new UnnestCursorFactory(
        base,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final AsyncCursorHolder asyncHolder = unnest.makeCursorHolderAsync(CursorBuildSpec.FULL_SCAN);
    Assertions.assertFalse(asyncHolder.isReady());
    asyncHolder.close();
    Assertions.assertTrue(base.canceled.get(), "closing the unnest holder before it's ready cancels the base load");
  }

  @Test
  public void test_unnest_factory_basic_array_column()
  {
    try (final CursorHolder cursorHolder = UNNEST_ARRAYS.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Cursor cursor = cursorHolder.asCursor();

      ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();

      ColumnValueSelector dimSelector = factory.makeColumnValueSelector("u");
      int count = 0;

      List<Object> rows = new ArrayList<>();
      // test cursor reset
      while (!cursor.isDone()) {
        cursor.advance();
      }
      cursor.reset();

      while (!cursor.isDone()) {
        Object dimSelectorVal = dimSelector.getObject();
        rows.add(dimSelectorVal);
        cursor.advance();
        count++;
      }
      Assertions.assertEquals(count, 12);
      Assertions.assertEquals(
          Arrays.asList(2L, 3L, 1L, null, 3L, 1L, null, 2L, 9L, 1L, 2L, 3L),
          rows
      );
    }
  }

  @Test
  public void test_unnest_factory_basic_row_based_array_column()
  {
    UnnestCursorFactory cursorFactory = new UnnestCursorFactory(
        new RowBasedCursorFactory<>(
            Sequences.simple(
                Arrays.asList(
                    new Object[]{1L, new Object[]{1L, 2L}},
                    new Object[]{1L, new Object[]{3L, 4L, 5L}},
                    new Object[]{2L, new Object[]{6L, null, 7L}},
                    new Object[]{2L, null},
                    new Object[]{3L, new Object[]{8L, 9L, 10L}}
                )
            ),
            new RowAdapter<>()
            {
              @Override
              public ToLongFunction<Object[]> timestampFunction()
              {
                return value -> (long) value[0];
              }

              @Override
              public Function<Object[], Object> columnFunction(String columnName)
              {
                if ("a".equals(columnName)) {
                  return objects -> objects[1];
                }
                return null;
              }
            },
            RowSignature.builder().add("arrayLongNulls", ColumnType.LONG_ARRAY).build()
        ),
        new ExpressionVirtualColumn("u", "\"a\"", ColumnType.LONG, ExprMacroTable.nil()),
        null
    );
    try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Cursor cursor = cursorHolder.asCursor();

      ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();

      ColumnValueSelector dimSelector = factory.makeColumnValueSelector("u");
      int count = 0;

      List<Object> rows = new ArrayList<>();
      // test cursor reset
      while (!cursor.isDone()) {
        cursor.advance();
      }
      cursor.reset();

      while (!cursor.isDone()) {
        Object dimSelectorVal = dimSelector.getObject();
        rows.add(dimSelectorVal);
        cursor.advance();
        count++;
      }
      Assertions.assertEquals(count, 11);
      Assertions.assertEquals(
          Arrays.asList(1L, 2L, 3L, 4L, 5L, 6L, null, 7L, 8L, 9L, 10L),
          rows
      );
    }
  }

  @Test
  public void test_two_levels_of_unnest()
  {
    try (final CursorHolder cursorHolder = UNNEST_CURSOR_FACTORY1.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Cursor cursor = cursorHolder.asCursor();
      ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();

      DimensionSelector dimSelector = factory.makeDimensionSelector(DefaultDimensionSpec.of(OUTPUT_COLUMN_NAME1));
      ColumnValueSelector valueSelector = factory.makeColumnValueSelector(OUTPUT_COLUMN_NAME1);

      int count = 0;
      while (!cursor.isDone()) {
        Object dimSelectorVal = dimSelector.getObject();
        Object valueSelectorVal = valueSelector.getObject();
        if (dimSelectorVal == null) {
          Assertions.assertNull(dimSelectorVal);
        } else if (valueSelectorVal == null) {
          Assertions.assertNull(valueSelectorVal);
        }
        cursor.advance();
        count++;
      }
      /*
      each row has 8 entries.
      unnest 2 rows -> 16 entries also the value cardinality, but null is not present in the dictionary and so is
                       fabricated so cardinality is 17
      unnest of unnest -> 16*8 = 128 rows
       */
      Assertions.assertEquals(count, 128);
      Assertions.assertEquals(dimSelector.getValueCardinality(), 17);
    }
  }

  @Test
  public void test_pushdown_or_filters_unnested_and_original_dimension_with_unnest()
  {
    final TestCursorFactory testCursorFactory = new TestCursorFactory(INCREMENTAL_INDEX);
    final UnnestCursorFactory cursorFactory = new UnnestCursorFactory(
        testCursorFactory,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final VirtualColumn vc = cursorFactory.getUnnestColumn();

    final String inputColumn = cursorFactory.getUnnestInputIfDirectAccess(vc);

    final OrFilter baseFilter = new OrFilter(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "1"),
        selector(inputColumn, "2")
    ));

    final OrFilter expectedPushDownFilter = new OrFilter(ImmutableList.of(
        selector(inputColumn, "1"),
        selector(inputColumn, "2")
    ));

    final CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                                     .setFilter(baseFilter)
                                                     .build();
    try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(buildSpec)) {
      Cursor cursor = cursorHolder.asCursor();
      final Filter pushDownFilter = testCursorFactory.getPushDownFilter();

      Assertions.assertEquals(expectedPushDownFilter, pushDownFilter);
      Assertions.assertEquals(cursor.getClass(), PostJoinCursor.class);
      final Filter postFilter = ((PostJoinCursor) cursor).getPostJoinFilter();
      // OR-case so base filter should match the postJoinFilter
      Assertions.assertEquals(baseFilter, postFilter);
    }
  }

  @Test
  public void test_nested_filters_unnested_and_original_dimension_with_unnest()
  {
    final TestCursorFactory testCursorFactory = new TestCursorFactory(INCREMENTAL_INDEX);
    final UnnestCursorFactory cursorFactory = new UnnestCursorFactory(
        testCursorFactory,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final VirtualColumn vc = cursorFactory.getUnnestColumn();

    final String inputColumn = cursorFactory.getUnnestInputIfDirectAccess(vc);

    final OrFilter baseFilter = new OrFilter(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "1"),
        new AndFilter(ImmutableList.of(
            selector(inputColumn, "2"),
            selector(OUTPUT_COLUMN_NAME, "10")
        ))
    ));

    final OrFilter expectedPushDownFilter = new OrFilter(ImmutableList.of(
        selector(inputColumn, "1"),
        new AndFilter(ImmutableList.of(
            selector(inputColumn, "2"),
            selector(inputColumn, "10")
        ))
    ));

    final CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                                     .setFilter(baseFilter)
                                                     .build();
    try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(buildSpec)) {
      Cursor cursor = cursorHolder.asCursor();
      final Filter pushDownFilter = testCursorFactory.getPushDownFilter();

      Assertions.assertEquals(expectedPushDownFilter, pushDownFilter);
      Assertions.assertEquals(cursor.getClass(), PostJoinCursor.class);
      final Filter postFilter = ((PostJoinCursor) cursor).getPostJoinFilter();
      // OR-case so base filter should match the postJoinFilter
      Assertions.assertEquals(baseFilter, postFilter);
    }
  }

  @Test
  public void test_nested_filters_unnested_and_topLevel1And3filtersInOR()
  {
    final Filter testQueryFilter = and(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "3"),
        or(ImmutableList.of(
            selector("newcol", "2"),
            selector(INPUT_COLUMN_NAME, "2"),
            selector(OUTPUT_COLUMN_NAME, "1")
        ))
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(multi-string1 = 3 && (newcol = 2 || multi-string1 = 2 || multi-string1 = 1))",
        "(unnested-multi-string1 = 3 && (newcol = 2 || multi-string1 = 2 || unnested-multi-string1 = 1))"
    );
  }

  @Test
  public void test_nested_multiLevel_filters_unnested()
  {
    final Filter testQueryFilter = and(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "3"),
        or(ImmutableList.of(
            or(ImmutableList.of(
                selector("newcol", "2"),
                selector(INPUT_COLUMN_NAME, "2"),
                and(ImmutableList.of(
                    selector("newcol", "3"),
                    selector(INPUT_COLUMN_NAME, "7")
                ))
            )),
            selector(OUTPUT_COLUMN_NAME, "1")
        ))
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(multi-string1 = 3 && (newcol = 2 || multi-string1 = 2 || (newcol = 3 && multi-string1 = 7) || multi-string1 = 1))",
        "(unnested-multi-string1 = 3 && (newcol = 2 || multi-string1 = 2 || (newcol = 3 && multi-string1 = 7) || unnested-multi-string1 = 1))"
    );
  }

  @Test
  public void test_nested_multiLevel_filters_unnested5Level()
  {
    final Filter testQueryFilter = or(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "3"),
        or(ImmutableList.of(
            or(ImmutableList.of(
                selector("newcol", "2"),
                selector(INPUT_COLUMN_NAME, "2"),
                and(ImmutableList.of(
                    selector("newcol", "3"),
                    and(ImmutableList.of(
                        selector(INPUT_COLUMN_NAME, "7"),
                        selector("newcol_1", "10")
                    ))
                ))
            )),
            selector(OUTPUT_COLUMN_NAME, "1")
        ))
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(multi-string1 = 3 || newcol = 2 || multi-string1 = 2 || (newcol = 3 && multi-string1 = 7 && newcol_1 = 10) || multi-string1 = 1)",
        "(unnested-multi-string1 = 3 || newcol = 2 || multi-string1 = 2 || (newcol = 3 && multi-string1 = 7 && newcol_1 = 10) || unnested-multi-string1 = 1)"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_topLevelORAnd3filtersInOR()
  {
    final Filter testQueryFilter = or(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "3"),
        and(ImmutableList.of(
            selector("newcol", "2"),
            selector(INPUT_COLUMN_NAME, "2"),
            selector(OUTPUT_COLUMN_NAME, "1")
        ))
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(multi-string1 = 3 || (newcol = 2 && multi-string1 = 2 && multi-string1 = 1))",
        "(unnested-multi-string1 = 3 || (newcol = 2 && multi-string1 = 2 && unnested-multi-string1 = 1))"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_topLevelAND3filtersInORWithNestedOrs()
  {
    final Filter testQueryFilter = and(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "3"),
        or(ImmutableList.of(
            selector("newcol", "2"),
            selector(INPUT_COLUMN_NAME, "2")
        )),
        or(ImmutableList.of(
            selector("newcol", "4"),
            selector(INPUT_COLUMN_NAME, "8"),
            selector(OUTPUT_COLUMN_NAME, "6")
        ))
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(multi-string1 = 3 && (newcol = 2 || multi-string1 = 2) && (newcol = 4 || multi-string1 = 8 || multi-string1 = 6))",
        "(unnested-multi-string1 = 3 && (newcol = 2 || multi-string1 = 2) && (newcol = 4 || multi-string1 = 8 || unnested-multi-string1 = 6))"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_topLevelAND2sdf()
  {
    final Filter testQueryFilter = and(ImmutableList.of(
        not(selector(OUTPUT_COLUMN_NAME, "3")),
        selector(INPUT_COLUMN_NAME, "2")
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "multi-string1 = 2",
        "(~(unnested-multi-string1 = 3) && multi-string1 = 2)"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_topLevelOR2sdf()
  {
    final Filter testQueryFilter = or(ImmutableList.of(
        not(selector(OUTPUT_COLUMN_NAME, "3")),
        selector(INPUT_COLUMN_NAME, "2")
    ));
    // a NOT on the unnested column has no base filter, so neither has an OR that holds it: the rows of the base that
    // only the NOT matches would be lost
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "",
        "(~(unnested-multi-string1 = 3) || multi-string1 = 2)"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_topLevelOR_with_AND_of_NOTs()
  {
    final Filter testQueryFilter = or(ImmutableList.of(
        and(ImmutableList.of(
            not(selector(OUTPUT_COLUMN_NAME, "3")),
            not(selector(OUTPUT_COLUMN_NAME, "4"))
        )),
        selector(INPUT_COLUMN_NAME, "2")
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "",
        "((~(unnested-multi-string1 = 3) && ~(unnested-multi-string1 = 4)) || multi-string1 = 2)"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_topLevelOR_with_AND_of_NOT_and_base()
  {
    // the AND has a base filter without its NOT, so the OR can still be pushed down, looser
    final Filter testQueryFilter = or(ImmutableList.of(
        and(ImmutableList.of(
            not(selector(OUTPUT_COLUMN_NAME, "3")),
            selector("newcol", "5")
        )),
        selector("newcol", "2")
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(newcol = 5 || newcol = 2)",
        "((~(unnested-multi-string1 = 3) && newcol = 5) || newcol = 2)"
    );
  }

  @Test
  public void test_nested_filters_unnested_and_nestedOR_with_NOT()
  {
    final Filter testQueryFilter = and(ImmutableList.of(
        or(ImmutableList.of(
            selector(OUTPUT_COLUMN_NAME, "1"),
            not(selector(OUTPUT_COLUMN_NAME, "2"))
        )),
        selector("newcol", "2")
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "newcol = 2",
        "((unnested-multi-string1 = 1 || ~(unnested-multi-string1 = 2)) && newcol = 2)"
    );
  }

  @Test
  public void test_unnest_filter_with_NOT_pushes_its_other_conjuncts()
  {
    final Filter unnestFilter = and(ImmutableList.of(
        selector(OUTPUT_COLUMN_NAME, "1"),
        not(selector(OUTPUT_COLUMN_NAME, "2"))
    ));
    final UnnestCursorFactory.UnnestFilterSplit filterSplit = computeFilterSplit(
        selector("newcol", "2"),
        unnestFilter,
        VirtualColumns.EMPTY
    );
    Assertions.assertEquals("(newcol = 2 && multi-string1 = 1)", String.valueOf(filterSplit.getBaseTableFilter()));
    Assertions.assertEquals(
        "(unnested-multi-string1 = 1 && ~(unnested-multi-string1 = 2))",
        String.valueOf(filterSplit.getPostUnnestFilter())
    );
  }

  @Test
  public void test_filter_on_query_virtual_column_is_not_pushed_down()
  {
    // a query virtual column is computed after the unnest, and may read the unnested column
    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v", "concat(\"" + OUTPUT_COLUMN_NAME + "\", 'x')", ColumnType.STRING, ExprMacroTable.nil())
    );
    final Filter testQueryFilter = and(ImmutableList.of(
        selector("v", "3x"),
        selector("newcol", "2"),
        selector(OUTPUT_COLUMN_NAME, "3")
    ));
    final UnnestCursorFactory.UnnestFilterSplit filterSplit =
        computeFilterSplit(testQueryFilter, null, queryVirtualColumns);
    Assertions.assertEquals("(newcol = 2 && multi-string1 = 3)", String.valueOf(filterSplit.getBaseTableFilter()));
    Assertions.assertEquals(
        "(v = 3x && newcol = 2 && unnested-multi-string1 = 3)",
        String.valueOf(filterSplit.getPostUnnestFilter())
    );

    // the same without the unnested column: what does not read v is pushed down, and the whole filter still runs after
    final Filter baseAndVirtual = and(ImmutableList.of(selector("v", "3x"), selector("newcol", "2")));
    final UnnestCursorFactory.UnnestFilterSplit filterSplit2 =
        computeFilterSplit(baseAndVirtual, null, queryVirtualColumns);
    Assertions.assertEquals("newcol = 2", String.valueOf(filterSplit2.getBaseTableFilter()));
    Assertions.assertEquals("(v = 3x && newcol = 2)", String.valueOf(filterSplit2.getPostUnnestFilter()));
  }

  @Test
  public void test_not_pushdown_not_filter()
  {
    final Filter testQueryFilter = and(ImmutableList.of(
        not(selector(OUTPUT_COLUMN_NAME, "3")),
        or(ImmutableList.of(
            or(ImmutableList.of(
                selector("newcol", "2"),
                selector(INPUT_COLUMN_NAME, "2"),
                and(ImmutableList.of(
                    selector("newcol", "3"),
                    selector(INPUT_COLUMN_NAME, "7")
                ))
            )),
            selector(OUTPUT_COLUMN_NAME, "1")
        ))
    ));
    testComputeBaseAndPostUnnestFilters(
        testQueryFilter,
        "(newcol = 2 || multi-string1 = 2 || (newcol = 3 && multi-string1 = 7) || multi-string1 = 1)",
        "(~(unnested-multi-string1 = 3) && (newcol = 2 || multi-string1 = 2 || (newcol = 3 && multi-string1 = 7) || unnested-multi-string1 = 1))"
    );
  }

  @Test
  public void testPartialArrayPushdown()
  {
    final Filter testQueryFilter = and(
        ImmutableList.of(
            new EqualityFilter("u", ColumnType.LONG, 1L, null),
            new EqualityFilter("str", ColumnType.STRING, "a", null),
            new EqualityFilter("long", ColumnType.LONG, 1L, null)
        )
    );
    testComputeBaseAndPostUnnestFilters(
        UNNEST_ARRAYS,
        testQueryFilter,
        "(str = a && long = 1 (LONG))",
        "(u = 1 (LONG) && str = a && long = 1 (LONG))"
    );
  }

  @Test
  public void testPartialArrayPushdownNested()
  {
    final Filter testQueryFilter = and(
        ImmutableList.of(
            and(
                ImmutableList.of(
                    new EqualityFilter("u", ColumnType.LONG, 1L, null),
                    new EqualityFilter("str", ColumnType.STRING, "a", null)
                )
            ),
            new EqualityFilter("long", ColumnType.LONG, 1L, null)
        )
    );
    // this seems wrong since we should be able to push down str = a and long = 1
    testComputeBaseAndPostUnnestFilters(
        UNNEST_ARRAYS,
        testQueryFilter,
        "(str = a && long = 1 (LONG))",
        "(u = 1 (LONG) && str = a && long = 1 (LONG))"
    );
  }

  @Test
  public void testPartialArrayPushdown2()
  {
    final Filter testQueryFilter = and(
        ImmutableList.of(
            or(
                ImmutableList.of(
                    new EqualityFilter("u", ColumnType.LONG, 1L, null),
                    new EqualityFilter("str", ColumnType.STRING, "a", null)
                )
            ),
            new EqualityFilter("long", ColumnType.LONG, 1L, null)
        )
    );
    testComputeBaseAndPostUnnestFilters(
        UNNEST_ARRAYS,
        testQueryFilter,
        "long = 1 (LONG)",
        "((u = 1 (LONG) || str = a) && long = 1 (LONG))"
    );
  }

  @Test
  public void testArrayCannotPushdown2()
  {
    final Filter testQueryFilter = or(
        ImmutableList.of(
            or(
                ImmutableList.of(
                    new EqualityFilter("u", ColumnType.LONG, 1L, null),
                    new EqualityFilter("str", ColumnType.STRING, "a", null)
                )
            ),
            new EqualityFilter("long", ColumnType.LONG, 1L, null)
        )
    );
    testComputeBaseAndPostUnnestFilters(
        UNNEST_ARRAYS,
        testQueryFilter,
        "",
        "(u = 1 (LONG) || str = a || long = 1 (LONG))"
    );
  }

  @Test
  public void test_pushdown_filters_unnested_dimension_with_unnest()
  {
    final TestCursorFactory testCursorFactory = new TestCursorFactory(INCREMENTAL_INDEX);
    final DimFilter filter = new SelectorDimFilter(OUTPUT_COLUMN_NAME, "1", null);
    final UnnestCursorFactory unnestCursorFactory = new UnnestCursorFactory(
        testCursorFactory,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        filter
    );

    final VirtualColumn vc = unnestCursorFactory.getUnnestColumn();

    final String inputColumn = unnestCursorFactory.getUnnestInputIfDirectAccess(vc);

    final Filter expectedPushDownFilter =
        selector(inputColumn, "1");

    try (final CursorHolder cursorHolder = unnestCursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Cursor cursor = cursorHolder.asCursor();
      final Filter pushDownFilter = testCursorFactory.getPushDownFilter();

      Assertions.assertEquals(expectedPushDownFilter, pushDownFilter);
      Assertions.assertEquals(cursor.getClass(), PostJoinCursor.class);
      final Filter postFilter = ((PostJoinCursor) cursor).getPostJoinFilter();
      Assertions.assertEquals(filter.toFilter(), postFilter);

      int count = 0;
      while (!cursor.isDone()) {
        cursor.advance();
        count++;
      }
      Assertions.assertEquals(1, count);
    }
  }


  @Test
  public void test_pushdown_filters_unnested_dimension_outside()
  {
    final TestCursorFactory testCursorFactory = new TestCursorFactory(INCREMENTAL_INDEX);
    final UnnestCursorFactory unnestCursorFactory = new UnnestCursorFactory(
        testCursorFactory,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + INPUT_COLUMN_NAME + "\"", null, ExprMacroTable.nil()),
        null
    );

    final VirtualColumn vc = unnestCursorFactory.getUnnestColumn();

    final String inputColumn = unnestCursorFactory.getUnnestInputIfDirectAccess(vc);

    final Filter expectedPushDownFilter =
        selector(inputColumn, "1");

    final Filter queryFilter = new SelectorFilter(OUTPUT_COLUMN_NAME, "1", null);
    final CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                                     .setFilter(queryFilter)
                                                     .build();

    try (final CursorHolder cursorHolder = unnestCursorFactory.makeCursorHolder(buildSpec)) {
      Cursor cursor = cursorHolder.asCursor();
      final Filter pushDownFilter = testCursorFactory.getPushDownFilter();

      Assertions.assertEquals(expectedPushDownFilter, pushDownFilter);
      Assertions.assertEquals(cursor.getClass(), PostJoinCursor.class);
      final Filter postFilter = ((PostJoinCursor) cursor).getPostJoinFilter();
      Assertions.assertEquals(queryFilter, postFilter);

      int count = 0;
      while (!cursor.isDone()) {
        cursor.advance();
        count++;
      }
      Assertions.assertEquals(1, count);
    }
  }

  @Test
  public void testUnnestValueMatcherValueDoesntExist()
  {
    final String inputColumn = "multi-string5";
    final GeneratorSchemaInfo schemaInfo = GeneratorBasicSchemas.SCHEMA_MAP.get("expression-testbench");

    final DataSegment dataSegment = DataSegment.builder(SegmentId.of("foo", schemaInfo.getDataInterval(), "1", 0))
                                               .shardSpec(new LinearShardSpec(0))
                                               .size(0)
                                               .build();
    final SegmentGenerator segmentGenerator = CLOSER.register(new SegmentGenerator());

    IncrementalIndex index = CLOSER.register(
        segmentGenerator.generateIncrementalIndex(dataSegment, schemaInfo, Granularities.HOUR, 100)
    );
    IncrementalIndexCursorFactory cursorFactory = new IncrementalIndexCursorFactory(index);
    UnnestCursorFactory unnestCursorFactory = new UnnestCursorFactory(
        cursorFactory,
        new ExpressionVirtualColumn(OUTPUT_COLUMN_NAME, "\"" + inputColumn + "\"", null, ExprMacroTable.nil()),
        null
    );

    try (final CursorHolder cursorHolder = unnestCursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Cursor cursor = cursorHolder.asCursor();
      ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();

      DimensionSelector dimSelector = factory.makeDimensionSelector(DefaultDimensionSpec.of(OUTPUT_COLUMN_NAME));
      // wont match anything
      ValueMatcher matcher = dimSelector.makeValueMatcher("x");
      int count = 0;
      while (!cursor.isDone()) {
        Object dimSelectorVal = dimSelector.getObject();
        if (dimSelectorVal == null) {
          Assertions.assertNull(dimSelectorVal);
          Assertions.assertTrue(matcher.matches(true));
        }
        Assertions.assertFalse(matcher.matches(false));
        cursor.advance();
        count++;
      }
      Assertions.assertEquals(count, 569);
    }
  }

  @Test
  public void testTransformCursor()
  {
    final String inputColumn = "col";
    final String unnestColumn = "unnest";
    ExpressionVirtualColumn identifier = new ExpressionVirtualColumn(
        unnestColumn,
        "\"" + inputColumn + "\"",
        ColumnType.STRING_ARRAY,
        ExprMacroTable.nil()
    );
    CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                               .setPhysicalColumns(Set.of(unnestColumn))
                                               .setGroupingColumns(List.of(unnestColumn))
                                               .build();


    CursorBuildSpec expected = CursorBuildSpec.builder()
                                              .setPhysicalColumns(Set.of(inputColumn))
                                              .setVirtualColumns(VirtualColumns.create(identifier))
                                              .build();

    CursorBuildSpec transformed = UnnestCursorFactory.transformCursorBuildSpec(
        buildSpec,
        identifier,
        null
    );

    Assertions.assertEquals(expected, transformed);
  }

  @Test
  public void testTransformCursorMoreGrouping()
  {
    final String unnestColumn = "unnest";
    ExpressionVirtualColumn identifier = new ExpressionVirtualColumn(
        unnestColumn,
        "\"a\"",
        ColumnType.STRING_ARRAY,
        ExprMacroTable.nil()
    );
    CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                               .setPhysicalColumns(Set.of(unnestColumn, "b", "c"))
                                               .setGroupingColumns(List.of(unnestColumn, "b", "c"))
                                               .build();


    CursorBuildSpec expected = CursorBuildSpec.builder()
                                              .setPhysicalColumns(Set.of("a", "b", "c"))
                                              .setVirtualColumns(VirtualColumns.create(identifier))
                                              .build();

    CursorBuildSpec transformed = UnnestCursorFactory.transformCursorBuildSpec(
        buildSpec,
        identifier,
        null
    );

    Assertions.assertEquals(expected, transformed);
  }

  @Test
  public void testTransformCursorFilter()
  {
    final String unnestColumn = "unnest";
    ExpressionVirtualColumn identifier = new ExpressionVirtualColumn(
        unnestColumn,
        "\"a\"",
        ColumnType.STRING_ARRAY,
        ExprMacroTable.nil()
    );
    Filter unnestEquals = new EqualityFilter(unnestColumn, ColumnType.STRING, "value", null);
    Filter bRange = new RangeFilter("b", ColumnType.LONG, 1L, 10L, false, false, null);
    CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                               .setPhysicalColumns(Set.of(unnestColumn, "b", "c"))
                                               .setGroupingColumns(List.of(unnestColumn, "b", "c"))
                                               .setFilter(bRange)
                                               .build();

    UnnestCursorFactory.UnnestFilterSplit split = UnnestCursorFactory.computeBaseAndPostUnnestFilters(
        buildSpec.getFilter(),
        unnestEquals,
        buildSpec.getVirtualColumns(),
        identifier,
        "a",
        ColumnCapabilitiesImpl.createDefault().setType(ColumnType.STRING_ARRAY)
    );

    // expect unnest filter not pushed down since is array column
    CursorBuildSpec expected = CursorBuildSpec.builder()
                                              .setPhysicalColumns(Set.of("a", "b", "c"))
                                              .setVirtualColumns(VirtualColumns.create(identifier))
                                              .setFilter(bRange)
                                              .build();

    CursorBuildSpec transformed = UnnestCursorFactory.transformCursorBuildSpec(
        buildSpec,
        identifier,
        split.getBaseTableFilter()
    );

    Assertions.assertEquals(expected, transformed);
  }

  @Test
  public void testTransformCursorFilterMvd()
  {
    final String unnestColumn = "unnest";
    ExpressionVirtualColumn identifier = new ExpressionVirtualColumn(
        unnestColumn,
        "\"a\"",
        ColumnType.STRING_ARRAY,
        ExprMacroTable.nil()
    );
    Filter unnestEquals = new EqualityFilter(unnestColumn, ColumnType.STRING, "value", null);
    Filter bRange = new RangeFilter("b", ColumnType.LONG, 1L, 10L, false, false, null);
    CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                               .setPhysicalColumns(Set.of(unnestColumn, "b", "c"))
                                               .setGroupingColumns(List.of(unnestColumn, "b", "c"))
                                               .setFilter(bRange)
                                               .build();

    UnnestCursorFactory.UnnestFilterSplit split = UnnestCursorFactory.computeBaseAndPostUnnestFilters(
        buildSpec.getFilter(),
        unnestEquals,
        buildSpec.getVirtualColumns(),
        identifier,
        "a",
        ColumnCapabilitiesImpl.createDefault().setHasMultipleValues(true).setType(ColumnType.STRING)
    );

    // since unnest column is mvd, expect pushdown filter as on base table
    CursorBuildSpec expected = CursorBuildSpec.builder()
                                              .setPhysicalColumns(Set.of("a", "b", "c"))
                                              .setVirtualColumns(VirtualColumns.create(identifier))
                                              .setFilter(
                                                  new AndFilter(
                                                      List.of(
                                                          bRange,
                                                          new EqualityFilter("a", ColumnType.STRING, "value", null)
                                                      )
                                                  )
                                              )
                                              .build();

    CursorBuildSpec transformed = UnnestCursorFactory.transformCursorBuildSpec(
        buildSpec,
        identifier,
        split.getBaseTableFilter()
    );

    Assertions.assertEquals(expected, transformed);
  }

  @Test
  public void testTransformCursorArray()
  {
    final String unnestColumn = "unnest";
    ExpressionVirtualColumn array = new ExpressionVirtualColumn(
        unnestColumn,
        "array(x, y, z)",
        ColumnType.DOUBLE_ARRAY,
        ExprMacroTable.nil()
    );
    CursorBuildSpec buildSpec = CursorBuildSpec.builder()
                                               .setPhysicalColumns(Set.of(unnestColumn))
                                               .setGroupingColumns(List.of(unnestColumn))
                                               .build();


    CursorBuildSpec expected = CursorBuildSpec.builder()
                                              .setPhysicalColumns(Set.of("x", "y", "z"))
                                              .setVirtualColumns(VirtualColumns.create(array))
                                              .build();

    CursorBuildSpec transformed = UnnestCursorFactory.transformCursorBuildSpec(
        buildSpec,
        array,
        null
    );

    Assertions.assertEquals(expected, transformed);
  }

  public void testComputeBaseAndPostUnnestFilters(
      Filter testQueryFilter,
      String expectedBasePushDown,
      String expectedPostUnnest
  )
  {
    testComputeBaseAndPostUnnestFilters(
        UNNEST_CURSOR_FACTORY,
        testQueryFilter,
        expectedBasePushDown,
        expectedPostUnnest
    );
  }

  public void testComputeBaseAndPostUnnestFilters(
      UnnestCursorFactory cursorFactory,
      Filter testQueryFilter,
      String expectedBasePushDown,
      String expectedPostUnnest
  )
  {
    final String inputColumn = cursorFactory.getUnnestInputIfDirectAccess(cursorFactory.getUnnestColumn());
    Assertions.assertNotNull(inputColumn);
    final VirtualColumn vc = cursorFactory.getUnnestColumn();
    UnnestCursorFactory.UnnestFilterSplit filterSplit = UnnestCursorFactory.computeBaseAndPostUnnestFilters(
        testQueryFilter,
        null,
        VirtualColumns.EMPTY,
        cursorFactory.getUnnestColumn(),
        inputColumn,
        vc.capabilities(cursorFactory, inputColumn)
    );
    Filter actualPushDownFilter = filterSplit.getBaseTableFilter();
    Filter actualPostUnnestFilter = filterSplit.getPostUnnestFilter();
    Assertions.assertEquals(
        expectedBasePushDown,
        actualPushDownFilter == null ? "" : actualPushDownFilter.toString(),
        "Expects only top level child of And Filter to push down to base"
    );
    Assertions.assertEquals(
        expectedPostUnnest,
        actualPostUnnestFilter == null ? "" : actualPostUnnestFilter.toString(),
        "Should have post unnest filter"
    );
  }

  private static UnnestCursorFactory.UnnestFilterSplit computeFilterSplit(
      Filter queryFilter,
      Filter unnestFilter,
      VirtualColumns queryVirtualColumns
  )
  {
    final String inputColumn = UNNEST_CURSOR_FACTORY.getUnnestInputIfDirectAccess(UNNEST_CURSOR_FACTORY.getUnnestColumn());
    return UnnestCursorFactory.computeBaseAndPostUnnestFilters(
        queryFilter,
        unnestFilter,
        queryVirtualColumns,
        UNNEST_CURSOR_FACTORY.getUnnestColumn(),
        inputColumn,
        UNNEST_CURSOR_FACTORY.getUnnestColumn().capabilities(UNNEST_CURSOR_FACTORY, inputColumn)
    );
  }

  private static void assertColumnReadsIdentifier(final VirtualColumn column, final String identifier)
  {
    MatcherAssert.assertThat(column, CoreMatchers.instanceOf(ExpressionVirtualColumn.class));
    Assertions.assertEquals("\"" + identifier + "\"", ((ExpressionVirtualColumn) column).getExpression());
  }
}

/**
 * Class to test the flow of pushing down filters into the base cursor
 * while using the {@link UnnestCursorFactory}. This class keeps a reference of the filter
 * which is pushed down to the cursor which serves as a checkpoint to validate
 * if the right filter is being pushed down
 */
class TestCursorFactory extends IncrementalIndexCursorFactory
{

  private Filter pushDownFilter;

  public TestCursorFactory(IncrementalIndex index)
  {
    super(index);
  }

  public Filter getPushDownFilter()
  {
    return pushDownFilter;
  }

  @Override
  public CursorHolder makeCursorHolder(CursorBuildSpec spec)
  {
    this.pushDownFilter = spec.getFilter();
    return super.makeCursorHolder(spec);
  }
}
