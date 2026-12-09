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

package org.apache.druid.segment.transform;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputSourceReader;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.data.input.ListBasedInputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.Druids;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.ColumnSelector;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.NilColumnValueSelector;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.data.ReadableOffset;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ScanTransformTest extends InitializedNullHandlingTest
{
  private static final long TIMESTAMP = DateTimes.of("2024-01-01").getMillis();

  private static InputRow makeRow(Object... kvPairs)
  {
    Preconditions.checkArgument(kvPairs.length % 2 == 0, "kvPairs must have even length");
    final LinkedHashMap<String, Object> event = new LinkedHashMap<>();
    final List<String> dimensions = new ArrayList<>();
    for (int i = 0; i < kvPairs.length; i += 2) {
      final String key = (String) kvPairs[i];
      event.put(key, kvPairs[i + 1]);
      if (!ColumnHolder.TIME_COLUMN_NAME.equals(key)) {
        dimensions.add(key);
      }
    }
    return new MapBasedInputRow(TIMESTAMP, dimensions, event);
  }

  private static ScanQuery makeUnnestQuery(String inputColumn, String outputName)
  {
    return makeUnnestQuery(inputColumn, outputName, ColumnType.STRING, null);
  }

  private static ScanQuery makeUnnestQuery(
      String inputColumn,
      String outputName,
      ColumnType outputType,
      SelectorDimFilter unnestFilter
  )
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(UnnestDataSource.create(
                     new TableDataSource("__input__"),
                     new ExpressionVirtualColumn(outputName, "\"" + inputColumn + "\"", outputType, ExprMacroTable.nil()),
                     unnestFilter
                 ))
                 .eternityInterval()
                 .columns((List<String>) null)
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                 .build();
  }

  private static BaseTransformer makeTransformer(ScanQuery query)
  {
    return new ScanTransformSpec(query).toTransformer();
  }

  @Test
  public void testBasicUnnest()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final InputRow input = makeRow("user", "alice", "tags", List.of("a", "b", "c"));

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(3, result.size());

    Assertions.assertEquals("a", result.get(0).getRaw("tag"));
    Assertions.assertEquals("alice", result.get(0).getRaw("user"));
    Assertions.assertEquals(TIMESTAMP, result.get(0).getTimestampFromEpoch());

    Assertions.assertEquals("b", result.get(1).getRaw("tag"));
    Assertions.assertEquals("c", result.get(2).getRaw("tag"));
  }

  @Test
  public void testUnnestEmptyArray()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final InputRow input = makeRow("user", "alice", "tags", List.of());

    final List<InputRow> result = transformer.transformToList(input);
    // Empty array produces 0 rows, matching native CROSS JOIN UNNEST semantics
    Assertions.assertEquals(0, result.size());
  }

  @Test
  public void testUnnestMissingColumn()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("services", "svc"));
    final InputRow input = makeRow("user", "alice", "host", "web-01");

    final List<InputRow> result = transformer.transformToList(input);
    // Missing column produces 0 rows, matching native CROSS JOIN UNNEST semantics
    Assertions.assertEquals(0, result.size());
  }

  @Test
  public void testUnnestSingleElement()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final InputRow input = makeRow("user", "alice", "tags", List.of("only"));

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertEquals("only", result.get(0).getRaw("tag"));
  }

  @Test
  public void testUnnestScalarValue()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final InputRow input = makeRow("user", "alice", "tags", "scalar");

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertEquals("scalar", result.get(0).getRaw("tag"));
  }

  @Test
  public void testUnnestArrayOfJsonObjects()
  {
    final BaseTransformer transformer = makeTransformer(
        makeUnnestQuery("items", "item", ColumnType.NESTED_DATA, null)
    );
    final InputRow input = makeRow("user", "alice", "items", List.of(
        Map.of("product", "shirt", "price", 25),
        Map.of("product", "pants", "price", 40),
        Map.of("product", "hat", "price", 15)
    ));

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(3, result.size());

    final Object item0 = result.get(0).getRaw("item");
    Assertions.assertNotNull(item0);
    Assertions.assertTrue(item0 instanceof Map, "Expected a Map, got " + item0.getClass());
    Assertions.assertEquals("shirt", ((Map<?, ?>) item0).get("product"));

    final Object item2 = result.get(2).getRaw("item");
    Assertions.assertTrue(item2 instanceof Map);
    Assertions.assertEquals("hat", ((Map<?, ?>) item2).get("product"));
  }

  @Test
  public void testUnnestNestedArrays()
  {
    final BaseTransformer transformer = makeTransformer(
        makeUnnestQuery("data", "element", ColumnType.NESTED_DATA, null)
    );
    final InputRow input = makeRow(
        "user", "alice",
        "data", List.of(List.of(1, 2), List.of(3))
    );

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(2, result.size());

    final Object elem0 = result.get(0).getRaw("element");
    Assertions.assertNotNull(elem0);
    Assertions.assertArrayEquals(new Object[]{1L, 2L}, (Object[]) elem0);

    final Object elem1 = result.get(1).getRaw("element");
    Assertions.assertNotNull(elem1);
    Assertions.assertArrayEquals(new Object[]{3L}, (Object[]) elem1);

    Assertions.assertEquals("alice", result.get(0).getRaw("user"));
    Assertions.assertEquals("alice", result.get(1).getRaw("user"));
  }

  @Test
  public void testTimestampPreservation()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final InputRow input = makeRow("tags", List.of("a", "b"));

    final List<InputRow> result = transformer.transformToList(input);
    for (final InputRow row : result) {
      Assertions.assertEquals(TIMESTAMP, row.getTimestampFromEpoch());
    }
  }

  @Test
  public void testWithUnnestFilter()
  {
    final BaseTransformer transformer = makeTransformer(
        makeUnnestQuery("tags", "tag", ColumnType.STRING, new SelectorDimFilter("tag", "b", null))
    );
    final InputRow input = makeRow("user", "alice", "tags", List.of("a", "b", "c"));

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertEquals("b", result.get(0).getRaw("tag"));
  }

  @Test
  public void testNonTimeOrderByIsRejectedBeforePagination()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn(
                                           "tag",
                                           "\"tags\"",
                                           ColumnType.STRING,
                                           ExprMacroTable.nil()
                                       ),
                                       null
                                   ))
                                   .eternityInterval()
                                   .orderBy(List.of(OrderBy.ascending("tag")))
                                   .limit(1)
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    final ISE e = Assertions.assertThrows(ISE.class, () -> new ScanTransformSpec(query).toTransformer());
    Assertions.assertTrue(
        e.getMessage().contains("Cannot execute query with orderBy"),
        e.getMessage()
    );
  }

  @Test
  public void testScanQueryLimitCapsPerRowExpansion()
  {
    // The query re-executes fresh for each input row, so this row's own unnested elements are the
    // query's entire result set for that execution — limit:1 caps it to the first unnested element.
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                                       null
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .limit(1)
                                   .build();

    final BaseTransformer transformer = new ScanTransformSpec(query).toTransformer();
    final InputRow input = makeRow("user", "alice", "tags", List.of("a", "b", "c"));

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertEquals("a", result.get(0).getRaw("tag"));
  }

  @Test
  public void testScanQueryOffsetSkipsPerRowExpansion()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                                       null
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .offset(1)
                                   .limit(1)
                                   .build();

    final BaseTransformer transformer = new ScanTransformSpec(query).toTransformer();
    final InputRow input = makeRow("user", "alice", "tags", List.of("a", "b", "c"));

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertEquals("b", result.get(0).getRaw("tag"));
  }

  @Test
  public void testScanQueryLimitAppliesIndependentlyPerInputRow()
  {
    // limit is bound to each execution of the query, i.e. each input row's own expansion — not a
    // running total across the multiple input rows a reader processes over its lifetime.
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                                       null
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .limit(1)
                                   .build();

    final BaseTransformer transformer = new ScanTransformSpec(query).toTransformer();

    final List<InputRow> firstResult = transformer.transformToList(
        makeRow("user", "alice", "tags", List.of("a", "b"))
    );
    final List<InputRow> secondResult = transformer.transformToList(
        makeRow("user", "bob", "tags", List.of("x", "y"))
    );

    Assertions.assertEquals(1, firstResult.size());
    Assertions.assertEquals("a", firstResult.get(0).getRaw("tag"));
    Assertions.assertEquals(1, secondResult.size());
    Assertions.assertEquals("x", secondResult.get(0).getRaw("tag"));
  }

  @Test
  public void testScanQueryColumnsProjectionIsRejected()
  {
    // ScanQuery.columns is the native scan-query projection: when non-empty, ScanQueryEngine emits
    // exactly those columns and nothing else. Honoring that here would mean dropping any raw field
    // ingestion still needs (e.g. metric inputs for aggregators), so ScanTransformSpec rejects a
    // non-empty projection outright rather than silently diverging from scan-query semantics.
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                                       null
                                   ))
                                   .eternityInterval()
                                   .columns(List.of("tag"))
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> new ScanTransformSpec(query));
    Assertions.assertTrue(
        e.getMessage().contains("does not support a non-empty 'columns' projection"),
        "unexpected message: " + e.getMessage()
    );
  }

  @Test
  public void testNonListResultFormatIsRejected()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new TableDataSource("__input__"))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                   .build();
    final DruidException e = Assertions.assertThrows(DruidException.class, () -> new ScanTransformSpec(query));
    Assertions.assertTrue(e.getMessage().contains("resultFormat"), e.getMessage());
  }

  @Test
  public void testNonDefaultBatchSizeIsRejected()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new TableDataSource("__input__"))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .batchSize(1)
                                   .build();
    final DruidException e = Assertions.assertThrows(DruidException.class, () -> new ScanTransformSpec(query));
    Assertions.assertTrue(e.getMessage().contains("batchSize"), e.getMessage());
  }

  @Test
  public void testTimeVirtualColumnIsRejected()
  {
    // Query virtual columns are rejected while the query is built. Unnest outputs are not, so ScanTransformSpec checks those.
    final IAE e = Assertions.assertThrows(
        IAE.class,
        () -> Druids.newScanQueryBuilder()
                    .dataSource(new TableDataSource("__input__"))
                    .virtualColumns(
                        new ExpressionVirtualColumn("__time", "0", ColumnType.LONG, ExprMacroTable.nil())
                    )
                    .eternityInterval()
                    .build()
    );
    Assertions.assertTrue(e.getMessage().contains("__time"), e.getMessage());
  }

  @Test
  public void testTimeUnnestOutputIsRejected()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn(
                                           "__time",
                                           "\"tags\"",
                                           ColumnType.LONG,
                                           ExprMacroTable.nil()
                                       ),
                                       null
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();
    final DruidException e = Assertions.assertThrows(DruidException.class, () -> new ScanTransformSpec(query));
    Assertions.assertTrue(e.getMessage().contains("__time"), e.getMessage());
  }

  @Test
  public void testBoundedIntervalIsRejected()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new TableDataSource("__input__"))
                                   .intervals(new MultipleIntervalSegmentSpec(List.of(Intervals.of("2024-01-01/2024-01-02"))))
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> new ScanTransformSpec(query));
    Assertions.assertTrue(e.getMessage().contains("only supports an eternity interval"), e.getMessage());
  }

  @Test
  public void testGetRequiredColumnsIncludesUnnestFilterFields()
  {
    // Inner unnest filters on a raw field that is not otherwise a dimension, metric or transform input.
    // If these are missing from getRequiredColumns(), InputRowSchemas.createColumnsFilter() can prune the
    // field before ScanTransformer runs, and the filter would then see null and wrongly reject rows.
    final UnnestDataSource inner = UnnestDataSource.create(
        new TableDataSource("__input__"),
        new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
        new SelectorDimFilter("innerFilterField", "keep", null)
    );
    final UnnestDataSource outer = UnnestDataSource.create(
        inner,
        new ExpressionVirtualColumn("tag2", "\"tags2\"", ColumnType.STRING, ExprMacroTable.nil()),
        new SelectorDimFilter("outerFilterField", "keep", null)
    );
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(outer)
                                   .eternityInterval()
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    Assertions.assertEquals(
        Set.of("tags", "tags2", "innerFilterField", "outerFilterField"),
        new ScanTransformSpec(query).getRequiredColumns()
    );
  }

  @Test
  public void testTransformerWithSingleScanTransform()
  {
    final ScanTransformSpec spec = new ScanTransformSpec(
        makeUnnestQuery("tags", "tag")
    );

    final BaseTransformer transformer = spec.toTransformer();
    Assertions.assertTrue(transformer.hasMultiRowTransform());
    Assertions.assertTrue(transformer instanceof ScanTransformer);

    final InputRow input = makeRow("user", "alice", "tags", List.of("x", "y"));
    final List<InputRow> result = transformer.transformToList(input);

    Assertions.assertEquals(2, result.size());
    Assertions.assertEquals("x", result.get(0).getRaw("tag"));
    Assertions.assertEquals("y", result.get(1).getRaw("tag"));
  }

  @Test
  public void testNestedUnnestCrossJoin()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(UnnestDataSource.create(
                  UnnestDataSource.create(
                      new TableDataSource("__input__"),
                      new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                      null
                  ),
                  new ExpressionVirtualColumn("color", "\"colors\"", ColumnType.STRING, ExprMacroTable.nil()),
                  null
              ))
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();
    Assertions.assertTrue(transformer.hasMultiRowTransform());

    final InputRow input = makeRow(
        "user", "alice",
        "tags", List.of("a", "b"),
        "colors", List.of("red", "blue", "green")
    );
    final List<InputRow> result = transformer.transformToList(input);

    // 2 tags x 3 colors = 6 rows (cross join)
    Assertions.assertEquals(6, result.size());
  }

  @Test
  public void testNestedUnnestWithMissingOuterColumn()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(UnnestDataSource.create(
                  UnnestDataSource.create(
                      new TableDataSource("__input__"),
                      new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                      null
                  ),
                  new ExpressionVirtualColumn("svc", "\"services\"", ColumnType.NESTED_DATA, ExprMacroTable.nil()),
                  null
              ))
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();

    // tags present (2 elements), services missing
    final InputRow input = makeRow("trace_id", "abc", "tags", List.of("music", "blll"));
    final List<InputRow> result = transformer.transformToList(input);

    // Nested unnest is a cross join: tags x services. With services missing, the cross join
    // produces 0 rows — matching native CROSS JOIN UNNEST semantics.
    Assertions.assertEquals(0, result.size());
  }

  @Test
  public void testNestedUnnestFlattensNestedArrays()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(UnnestDataSource.create(
                  UnnestDataSource.create(
                      new TableDataSource("__input__"),
                      new ExpressionVirtualColumn("inner", "\"data\"", ColumnType.NESTED_DATA, ExprMacroTable.nil()),
                      null
                  ),
                  new ExpressionVirtualColumn("val", "\"inner\"", ColumnType.LONG, ExprMacroTable.nil()),
                  null
              ))
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();

    final InputRow input = makeRow(
        "user", "alice",
        "data", List.of(List.of(1, 2), List.of(3))
    );
    final List<InputRow> result = transformer.transformToList(input);

    // First unnest: [[1,2],[3]] -> [1,2], [3] (2 rows)
    // Second unnest: [1,2] -> 1, 2 and [3] -> 3 (3 rows total)
    Assertions.assertEquals(3, result.size());

    final List<Object> values = new ArrayList<>();
    for (final InputRow row : result) {
      values.add(row.getRaw("val"));
      Assertions.assertEquals("alice", row.getRaw("user"));
    }
    Assertions.assertEquals(3, values.size());
    Assertions.assertEquals(1, ((Number) values.get(0)).intValue());
    Assertions.assertEquals(2, ((Number) values.get(1)).intValue());
    Assertions.assertEquals(3, ((Number) values.get(2)).intValue());
  }

  @Test
  public void testScanTransformWithQueryFilter()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(UnnestDataSource.create(
                  new TableDataSource("__input__"),
                  new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                  null
              ))
              .eternityInterval()
              .filters(new SelectorDimFilter("user", "not_alice", null))
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();
    final InputRow input = makeRow("user", "alice", "tags", List.of("a", "b"));
    final List<InputRow> result = transformer.transformToList(input);
    // Filter rejects the row (user != "not_alice"), so 0 rows — matching native scan query semantics
    Assertions.assertEquals(0, result.size());
  }

  @Test
  public void testTransformerWithoutScanTransform()
  {
    final TransformSpec spec = new TransformSpec(null, null);
    final BaseTransformer transformer = spec.toTransformer();
    Assertions.assertFalse(transformer.hasMultiRowTransform());
    Assertions.assertTrue(transformer instanceof Transformer);

    final InputRow input = makeRow("user", "alice");
    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
  }

  @Test
  public void testTransformerTransformToListWithNull()
  {
    final TransformSpec spec = new TransformSpec(null, null);
    final BaseTransformer transformer = spec.toTransformer();
    Assertions.assertTrue(transformer.transformToList(null).isEmpty());
  }

  // --- Serde tests ---

  @Test
  public void testScanTransformSpecSerde() throws Exception
  {
    final ScanTransformSpec spec = new ScanTransformSpec(
        makeUnnestQuery("tags", "tag", ColumnType.STRING, new SelectorDimFilter("tag", "a", null))
    );

    final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();
    final String json = jsonMapper.writeValueAsString(spec);
    final BaseTransformSpec deserialized = jsonMapper.readValue(json, BaseTransformSpec.class);
    Assertions.assertTrue(deserialized instanceof ScanTransformSpec);
    Assertions.assertEquals(spec, deserialized);
    Assertions.assertTrue(json.contains("\"type\":\"scan\""));
  }

  @Test
  public void testPlainTransformSpecOmitsType() throws Exception
  {
    final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();
    final String json = jsonMapper.writeValueAsString(TransformSpec.NONE);
    Assertions.assertFalse(json.contains("\"type\""));
    final BaseTransformSpec read = jsonMapper.readValue("{}", BaseTransformSpec.class);
    Assertions.assertInstanceOf(TransformSpec.class, read);
  }

  @Test
  public void testUnknownTransformSpecTypeIsRejected()
  {
    final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> jsonMapper.readValue("{\"type\":\"unnest\"}", BaseTransformSpec.class)
    );
    Assertions.assertTrue(e.getMessage().contains("unnest"));
  }

  @Test
  public void testBlendedEventMapKeepsExcludedMetric()
  {
    final InputRow firstInput = new MapBasedInputRow(TIMESTAMP, List.of("user", "tags"), new BlendedEventMap(1024));
    final InputRow secondInput = new MapBasedInputRow(TIMESTAMP, List.of("user", "tags"), new BlendedEventMap(2048));
    final BaseTransformer transformer = new ScanTransformSpec(makeUnnestQuery("tags", "tag"))
        .toTransformer(Set.of("bytes_sent"));

    final List<InputRow> first = transformer.transformToList(firstInput);
    final List<InputRow> second = transformer.transformToList(secondInput);
    Assertions.assertEquals(1, first.size());
    Assertions.assertEquals(1024, first.get(0).getRaw("bytes_sent"));
    Assertions.assertEquals(2048, second.get(0).getRaw("bytes_sent"));
    Assertions.assertFalse(first.get(0).getDimensions().contains("bytes_sent"));
    Assertions.assertTrue(first.get(0).getDimensions().contains("tag"));
  }

  @Test
  public void testExplicitDimensionsKeepOnlyDeclaredGeneratedColumns()
  {
    final LinkedHashMap<String, Object> event = new LinkedHashMap<>();
    event.put("user", "alice");
    event.put("country", "US");
    event.put("tags", List.of("a"));
    final InputRow input = new MapBasedInputRow(TIMESTAMP, List.of("user"), event);
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(UnnestDataSource.create(
                                       new TableDataSource("__input__"),
                                       new ExpressionVirtualColumn(
                                           "tag",
                                           "\"tags\"",
                                           ColumnType.STRING,
                                           ExprMacroTable.nil()
                                       ),
                                       null
                                   ))
                                   .virtualColumns(new ExpressionVirtualColumn(
                                       "is_us",
                                       "\"country\" == 'US'",
                                       ColumnType.STRING,
                                       ExprMacroTable.nil()
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    final List<InputRow> declared = new ScanTransformSpec(query).toTransformer(
        DimensionsSpec.builder().setDefaultSchemaDimensions(List.of("user", "tag")).build()
    ).transformToList(input);
    Assertions.assertEquals(List.of("user", "tag"), declared.get(0).getDimensions());

    final List<InputRow> userOnly = new ScanTransformSpec(query).toTransformer(
        DimensionsSpec.builder().setDefaultSchemaDimensions(List.of("user")).build()
    ).transformToList(input);
    Assertions.assertEquals(List.of("user"), userOnly.get(0).getDimensions());

    final List<InputRow> discovered = new ScanTransformSpec(query).toTransformer().transformToList(input);
    Assertions.assertEquals(List.of("user", "is_us", "tag"), discovered.get(0).getDimensions());
  }

  @Test
  public void testNonInputTableIsRejected()
  {
    final DruidException table = Assertions.assertThrows(
        DruidException.class,
        () -> new ScanTransformSpec(
            Druids.newScanQueryBuilder()
                  .dataSource(new TableDataSource("other"))
                  .eternityInterval()
                  .columns((List<String>) null)
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                  .build()
        )
    );
    Assertions.assertTrue(table.getMessage().contains("__input__"));

    final DruidException query = Assertions.assertThrows(
        DruidException.class,
        () -> new ScanTransformSpec(
            Druids.newScanQueryBuilder()
                  .dataSource(new QueryDataSource(makeUnnestQuery("tags", "tag")))
                  .eternityInterval()
                  .columns((List<String>) null)
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                  .build()
        )
    );
    Assertions.assertTrue(query.getMessage().contains("__input__"));
  }

  @Test
  public void testEmptyExpansionSurfacesOneNullRow() throws IOException
  {
    final BaseTransformer transformer = makeTransformer(
        makeUnnestQuery("tags", "tag", ColumnType.STRING, new SelectorDimFilter("tag", "missing", null))
    );
    final InputRow input = makeRow("user", "alice", "tags", List.of("a"));
    try (CloseableIterator<InputRow> entityRows = new TransformingInputEntityReader(
        new SingleRowEntityReader(input),
        transformer
    ).read()) {
      Assertions.assertNull(entityRows.next());
      Assertions.assertFalse(entityRows.hasNext());
    }
    try (CloseableIterator<InputRow> sourceRows = new TransformingInputSourceReader(
        new SingleRowSourceReader(input),
        transformer
    ).read(null)) {
      Assertions.assertNull(sourceRows.next());
      Assertions.assertFalse(sourceRows.hasNext());
    }
  }

  @Test
  public void testUnnestPreservesNonDimensionEventFields()
  {
    // Simulates a fixed-dimensions ingestion with a metric: `bytes_sent` is in the raw event map
    // but excluded from getDimensions() because DataSchema added it to dimensionExclusions.
    // The expanded rows must still carry `bytes_sent` so downstream aggregators can read it, but must
    // NOT promote it to a dimension — IncrementalIndex treats getDimensions() as authoritative and
    // would otherwise auto-discover/store the metric source field as a dimension.
    final LinkedHashMap<String, Object> event = new LinkedHashMap<>();
    event.put("user", "alice");
    event.put("tags", List.of("a", "b"));
    event.put("bytes_sent", 1024L);
    final InputRow input = new MapBasedInputRow(TIMESTAMP, List.of("user", "tags"), event);

    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final List<InputRow> result = transformer.transformToList(input);

    Assertions.assertEquals(2, result.size());
    for (final InputRow row : result) {
      Assertions.assertEquals(1024L, row.getRaw("bytes_sent"));
      Assertions.assertEquals("alice", row.getRaw("user"));
      Assertions.assertFalse(
          row.getDimensions().contains("bytes_sent"),
          "metric source field must not be promoted to a dimension"
      );
      Assertions.assertTrue(row.getDimensions().contains("user"));
      Assertions.assertTrue(row.getDimensions().contains("tag"));
    }
    Assertions.assertEquals("a", result.get(0).getRaw("tag"));
    Assertions.assertEquals("b", result.get(1).getRaw("tag"));
  }

  @Test
  public void testUnnestDoesNotDiscoverMetricSourceFieldAsDimension()
  {
    // Same scenario as above, but with multiple metric source fields (bytes_sent, latency_ms) that
    // are never referenced by dimensions, virtual columns, or unnest output. None of them should
    // appear in the expanded rows' dimensions.
    final LinkedHashMap<String, Object> event = new LinkedHashMap<>();
    event.put("host", "web-01");
    event.put("tags", List.of("x", "y", "z"));
    event.put("bytes_sent", 2048L);
    event.put("latency_ms", 42L);
    final InputRow input = new MapBasedInputRow(TIMESTAMP, List.of("host", "tags"), event);

    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final List<InputRow> result = transformer.transformToList(input);

    Assertions.assertEquals(3, result.size());
    for (final InputRow row : result) {
      Assertions.assertEquals(2048L, row.getRaw("bytes_sent"));
      Assertions.assertEquals(42L, row.getRaw("latency_ms"));
      Assertions.assertEquals(List.of("host", "tags", "tag"), row.getDimensions());
      Assertions.assertFalse(row.getDimensions().contains("bytes_sent"));
      Assertions.assertFalse(row.getDimensions().contains("latency_ms"));
    }
  }

  @Test
  public void testGeneratedVirtualColumnOutputExcludedFromDimensions()
  {
    // "rate" is a virtual column consumed only by an aggregator, so DataSchema would put it in
    // dimensionExclusions. Since it's generated by the scan query (not a raw event field), it can only
    // be kept out of the dimension list if ScanTransformer is told about the exclusion explicitly.
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new TableDataSource("__input__"))
                                   .virtualColumns(new ExpressionVirtualColumn(
                                       "rate",
                                       "\"total\" / 2",
                                       ColumnType.LONG,
                                       ExprMacroTable.nil()
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    final BaseTransformer transformer = new ScanTransformSpec(query).toTransformer(Set.of("rate"));
    final InputRow input = makeRow("user", "alice", "total", 10L);

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertEquals(5L, result.get(0).getRaw("rate"));
    Assertions.assertFalse(
        result.get(0).getDimensions().contains("rate"),
        "metric-only virtual column output must not be promoted to a dimension"
    );
    Assertions.assertTrue(result.get(0).getDimensions().contains("user"));
    Assertions.assertTrue(result.get(0).getDimensions().contains("total"));
  }

  @Test
  public void testGeneratedVirtualColumnOutputPromotedToDimensionWithoutExclusions()
  {
    // Same query as above, but via the no-arg toTransformer() (no dimensionExclusions supplied).
    // Without exclusion info, "rate" is promoted to a dimension — this documents the pre-existing behavior.
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new TableDataSource("__input__"))
                                   .virtualColumns(new ExpressionVirtualColumn(
                                       "rate",
                                       "\"total\" / 2",
                                       ColumnType.LONG,
                                       ExprMacroTable.nil()
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();

    final BaseTransformer transformer = new ScanTransformSpec(query).toTransformer();
    final InputRow input = makeRow("user", "alice", "total", 10L);

    final List<InputRow> result = transformer.transformToList(input);
    Assertions.assertEquals(1, result.size());
    Assertions.assertTrue(result.get(0).getDimensions().contains("rate"));
  }

  @Test
  public void testListBasedInputRowPreservesNonDimensionFieldsThroughUnnest()
  {
    // CSV/TSV/delimited ingestion produces ListBasedInputRow, not MapBasedInputRow. A metric-only field
    // (bytes_sent) must still be carried into the expanded rows' event maps, same as for MapBasedInputRow.
    final RowSignature signature = RowSignature.builder()
                                                .add("user", ColumnType.STRING)
                                                .add("tags", ColumnType.STRING_ARRAY)
                                                .add("bytes_sent", ColumnType.LONG)
                                                .build();
    final InputRow input = new ListBasedInputRow(
        signature,
        DateTimes.utc(TIMESTAMP),
        List.of("user", "tags"),
        List.of("alice", List.of("a", "b"), 1024L)
    );

    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));
    final List<InputRow> result = transformer.transformToList(input);

    Assertions.assertEquals(2, result.size());
    for (final InputRow row : result) {
      Assertions.assertEquals(1024L, row.getRaw("bytes_sent"));
      Assertions.assertEquals("alice", row.getRaw("user"));
      Assertions.assertFalse(
          row.getDimensions().contains("bytes_sent"),
          "metric source field must not be promoted to a dimension for list-backed rows either"
      );
    }
    Assertions.assertEquals("a", result.get(0).getRaw("tag"));
    Assertions.assertEquals("b", result.get(1).getRaw("tag"));
  }

  @Test
  public void testUnsupportedInputRowTypeThrowsDefensiveException()
  {
    // Extension InputRow implementations (e.g. DeltaInputRow from druid-deltalake-extensions) implement
    // InputRow directly rather than extending MapBasedInputRow/ListBasedInputRow, and have no generic
    // Map-shaped view of their raw fields. ScanTransformer has no way to preserve non-dimension event
    // fields (e.g. metrics) for such rows, so it must fail loudly instead of silently dropping them.
    final InputRow input = new OpaqueInputRow(makeRow("user", "alice", "tags", List.of("a", "b")));
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));

    DruidExceptionMatcher.defensive().expectMessageContains(
        "ScanTransformer does not support input rows of type"
    ).assertThrowsAndMatches(() -> transformer.transformToList(input));
  }

  @Test
  public void testReusedVirtualColumnSelectorEvaluatesEachRow()
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new TableDataSource("__input__"))
                                   .virtualColumns(new ExpressionVirtualColumn(
                                       "upper_user",
                                       "upper(\"user\")",
                                       ColumnType.STRING,
                                       TestExprMacroTable.INSTANCE
                                   ))
                                   .eternityInterval()
                                   .columns((List<String>) null)
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                                   .build();
    final BaseTransformer transformer = new ScanTransformSpec(query).toTransformer();

    final InputRow first = transformer.transformToList(makeRow("user", "alice")).get(0);
    final InputRow second = transformer.transformToList(makeRow("user", "bob")).get(0);

    Assertions.assertEquals("ALICE", first.getRaw("upper_user"));
    Assertions.assertEquals("BOB", second.getRaw("upper_user"));
    Assertions.assertEquals("alice", first.getRaw("user"));
    Assertions.assertEquals("bob", second.getRaw("user"));
  }

  @Test
  public void testSchemaChangeRebuildsCachedColumns()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(new TableDataSource("__input__"))
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();

    final InputRow wide = transformer.transformToList(makeRow("user", "alice", "extra", "1")).get(0);
    final InputRow narrow = transformer.transformToList(makeRow("user", "bob")).get(0);
    final InputRow wideAgain = transformer.transformToList(makeRow("user", "carol", "extra", "2")).get(0);

    Assertions.assertEquals("1", wide.getRaw("extra"));
    Assertions.assertEquals("alice", wide.getRaw("user"));
    Assertions.assertNull(narrow.getRaw("extra"));
    Assertions.assertFalse(narrow.getDimensions().contains("extra"));
    Assertions.assertEquals("bob", narrow.getRaw("user"));
    Assertions.assertEquals("2", wideAgain.getRaw("extra"));
    Assertions.assertEquals("carol", wideAgain.getRaw("user"));
  }

  @Test
  public void testCachedDimensionListIsSharedAndImmutable()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(new TableDataSource("__input__"))
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();

    final InputRow first = transformer.transformToList(makeRow("user", "alice")).get(0);
    final InputRow second = transformer.transformToList(makeRow("user", "bob")).get(0);

    Assertions.assertEquals(List.of("user"), first.getDimensions());
    Assertions.assertSame(first.getDimensions(), second.getDimensions());
    Assertions.assertThrows(UnsupportedOperationException.class, () -> first.getDimensions().add("extra"));
    Assertions.assertEquals(List.of("user"), second.getDimensions());

    final InputRow wide = transformer.transformToList(makeRow("user", "carol", "extra", "1")).get(0);
    Assertions.assertEquals(List.of("user", "extra"), wide.getDimensions());
    Assertions.assertNotSame(first.getDimensions(), wide.getDimensions());
    Assertions.assertThrows(UnsupportedOperationException.class, () -> wide.getDimensions().add("nope"));
    Assertions.assertEquals(List.of("user"), first.getDimensions());
  }

  @Test
  public void testFailedSchemaRebuildLeavesPreviousCache()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(new TableDataSource("__input__"))
              .virtualColumns(new SelectorThatFailsOnField())
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();

    final InputRow first = transformer.transformToList(makeRow("user", "alice")).get(0);
    Assertions.assertEquals(List.of("user", SelectorThatFailsOnField.OUTPUT_NAME), first.getDimensions());

    final ISE e = Assertions.assertThrows(
        ISE.class,
        () -> transformer.transformToList(makeRow("user", "bob", SelectorThatFailsOnField.FAIL_FIELD, true))
    );
    Assertions.assertTrue(e.getMessage().contains("selector construction failed"), e.getMessage());

    final InputRow again = transformer.transformToList(makeRow("user", "carol")).get(0);
    Assertions.assertEquals(List.of("user", SelectorThatFailsOnField.OUTPUT_NAME), again.getDimensions());
    Assertions.assertFalse(again.getDimensions().contains(SelectorThatFailsOnField.FAIL_FIELD));
    Assertions.assertEquals("carol", again.getRaw("user"));
    Assertions.assertSame(first.getDimensions(), again.getDimensions());
  }

  @Test
  public void testReusedUnnestSelectorFollowsEachInputRow()
  {
    final BaseTransformer transformer = makeTransformer(makeUnnestQuery("tags", "tag"));

    final List<InputRow> first = transformer.transformToList(makeRow("user", "alice", "tags", List.of("a", "b")));
    final List<InputRow> second = transformer.transformToList(makeRow("user", "bob", "tags", List.of("c")));

    Assertions.assertEquals(List.of("a", "b"), first.stream().map(row -> row.getRaw("tag")).toList());
    Assertions.assertEquals(List.of("alice", "alice"), first.stream().map(row -> row.getRaw("user")).toList());
    Assertions.assertEquals(List.of("c"), second.stream().map(row -> row.getRaw("tag")).toList());
    Assertions.assertEquals("bob", second.get(0).getRaw("user"));
  }

  @Test
  public void testReusedSelectorAfterFilteredRow()
  {
    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(new TableDataSource("__input__"))
              .virtualColumns(new ExpressionVirtualColumn(
                  "upper_user",
                  "upper(\"user\")",
                  ColumnType.STRING,
                  TestExprMacroTable.INSTANCE
              ))
              .eternityInterval()
              .filters(new SelectorDimFilter("user", "bob", null))
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();

    Assertions.assertTrue(transformer.transformToList(makeRow("user", "alice")).isEmpty());
    final InputRow matched = transformer.transformToList(makeRow("user", "bob")).get(0);
    Assertions.assertEquals("BOB", matched.getRaw("upper_user"));
    Assertions.assertTrue(transformer.transformToList(makeRow("user", "carol")).isEmpty());
    final InputRow matchedAgain = transformer.transformToList(makeRow("user", "bob")).get(0);
    Assertions.assertEquals("BOB", matchedAgain.getRaw("upper_user"));
    Assertions.assertEquals("bob", matchedAgain.getRaw("user"));
  }

  /**
   * Fails selector construction when {@link #FAIL_FIELD} is set, so a failed rebuild can be checked.
   */
  private static final class SelectorThatFailsOnField implements VirtualColumn
  {
    static final String OUTPUT_NAME = "marker";
    static final String FAIL_FIELD = "fail";

    @Override
    public String getOutputName()
    {
      return OUTPUT_NAME;
    }

    @Override
    public ColumnValueSelector<?> makeColumnValueSelector(
        final String columnName,
        final ColumnSelectorFactory columnSelectorFactory,
        @Nullable final ColumnSelector columnSelector,
        @Nullable final ReadableOffset offset
    )
    {
      final Object fail = columnSelectorFactory.makeColumnValueSelector(FAIL_FIELD).getObject();
      if (Boolean.TRUE.equals(fail)) {
        throw new ISE("selector construction failed");
      }
      return NilColumnValueSelector.instance();
    }

    @Override
    public ColumnCapabilities capabilities(final String columnName)
    {
      return ColumnCapabilitiesImpl.createDefault();
    }

    @Override
    public List<String> requiredColumns()
    {
      return List.of(FAIL_FIELD);
    }

    @Override
    public byte[] getCacheKey()
    {
      return new byte[] {1};
    }

    @Override
    public boolean equals(final Object o)
    {
      return o instanceof SelectorThatFailsOnField;
    }

    @Override
    public int hashCode()
    {
      return SelectorThatFailsOnField.class.hashCode();
    }
  }

  /**
   * A minimal {@link InputRow} that delegates to another row without extending
   * {@link MapBasedInputRow} or {@link ListBasedInputRow} — simulates an extension-provided row type
   * such as {@code DeltaInputRow}, which has no generic Map-shaped view of its raw fields.
   */
  private static class OpaqueInputRow implements InputRow
  {
    private final InputRow delegate;

    private OpaqueInputRow(final InputRow delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public List<String> getDimensions()
    {
      return delegate.getDimensions();
    }

    @Override
    public long getTimestampFromEpoch()
    {
      return delegate.getTimestampFromEpoch();
    }

    @Override
    public org.joda.time.DateTime getTimestamp()
    {
      return delegate.getTimestamp();
    }

    @Override
    public List<String> getDimension(String dimension)
    {
      return delegate.getDimension(dimension);
    }

    @Override
    public Object getRaw(String dimension)
    {
      return delegate.getRaw(dimension);
    }

    @Override
    public Number getMetric(String metric)
    {
      return delegate.getMetric(metric);
    }

    @Override
    public int compareTo(org.apache.druid.data.input.Row o)
    {
      return delegate.compareTo(o);
    }
  }

  /**
   * keySet lists only the dimensions. {@code get("bytes_sent")} still returns the metric, as a
   * Kafka or Kinesis blended event map does.
   */
  private static class BlendedEventMap extends AbstractMap<String, Object>
  {
    private final Map<String, Object> visible = new LinkedHashMap<>();

    private final int bytesSent;

    private BlendedEventMap(final int bytesSent)
    {
      this.bytesSent = bytesSent;
      visible.put("user", "alice");
      visible.put("tags", List.of("a"));
    }

    @Override
    public Set<Map.Entry<String, Object>> entrySet()
    {
      return visible.entrySet();
    }

    @Override
    public Object get(final Object key)
    {
      if ("bytes_sent".equals(key)) {
        return bytesSent;
      }
      return visible.get(key);
    }
  }

  private static class SingleRowEntityReader implements InputEntityReader
  {
    private final InputRow row;

    private SingleRowEntityReader(final InputRow row)
    {
      this.row = row;
    }

    @Override
    public CloseableIterator<InputRow> read()
    {
      return CloseableIterators.withEmptyBaggage(List.of(row).iterator());
    }

    @Override
    public CloseableIterator<InputRowListPlusRawValues> sample()
    {
      return CloseableIterators.withEmptyBaggage(List.<InputRowListPlusRawValues>of().iterator());
    }
  }

  private static class SingleRowSourceReader implements InputSourceReader
  {
    private final InputRow row;

    private SingleRowSourceReader(final InputRow row)
    {
      this.row = row;
    }

    @Override
    public CloseableIterator<InputRow> read(final InputStats inputStats)
    {
      return CloseableIterators.withEmptyBaggage(List.of(row).iterator());
    }

    @Override
    public CloseableIterator<InputRowListPlusRawValues> sample()
    {
      return CloseableIterators.withEmptyBaggage(List.<InputRowListPlusRawValues>of().iterator());
    }
  }
}
