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
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.Druids;
import org.apache.druid.query.NestedDataTestUtils;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.Result;
import org.apache.druid.query.aggregation.AggregationTestHelper;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.FilterTuning;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Supplier;

@ParameterizedClass

@MethodSource("constructorFeeder")
public class NestedDataTimeseriesQueryTest extends InitializedNullHandlingTest
{
  public static Iterable<Object[]> constructorFeeder()
  {
    final List<BiFunction<TemporaryFolderExtension, Closer, List<Segment>>> segmentsGenerators =
        NestedDataTestUtils.getSegmentGeneratorsWithTempDir(NestedDataTestUtils.ALL_TYPES_TEST_DATA_FILE);

    return QueryRunnerTestHelper.cartesian(
        // runners
        segmentsGenerators,
        // vectorize?
        ImmutableList.of("false", "force")
    );
  }

  private static <T> void assertExpectedResults(Iterable<Result<T>> expectedResults, Iterable<Result<T>> results)
  {
    TestHelper.assertExpectedResults(expectedResults, results);
  }

  @RegisterExtension
  public final TemporaryFolderExtension tempFolder = TemporaryFolderExtension.testCaseScoped();

  private final Closer closer;
  private final AggregationTestHelper helper;

  private final BiFunction<TemporaryFolderExtension, Closer, List<Segment>> segmentsGenerator;
  private final QueryContexts.Vectorize vectorize;
  private final String segmentsName;

  public NestedDataTimeseriesQueryTest(
      BiFunction<TemporaryFolderExtension, Closer, List<Segment>> segmentsGenerator,
      String vectorize
  )
  {
    this.helper = AggregationTestHelper.createTimeseriesQueryAggregationTestHelper(
        BuiltInTypesModule.getJacksonModulesList(),
        tempFolder
    );
    this.segmentsGenerator = segmentsGenerator;
    this.segmentsName = segmentsGenerator.toString();
    this.vectorize = QueryContextParameters.VECTORIZE.parse(vectorize);
    this.closer = Closer.create();
  }

  public Map<String, Object> getContext()
  {
    return QueryContext.ofMap(
        QueryContextParameters.VECTORIZE,
        vectorize,
        QueryContextParameters.VECTORIZE_VIRTUAL_COLUMNS,
        vectorize
    );
  }

  @Test
  public void testCount()
  {
    // this doesn't really have anything to do with nested columns
    // just a smoke test to make sure everything else is sane
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 14L)
                )
            )
        )
    );
  }

  @Test
  public void testSums()
  {
    /*
      "long":1,     "double":1.0,  "variantNumeric": 1,     "obj":{"a": 100, "b": {"x": "a", "y": 1.1, "z": [1, 2, 3, 4]}},     "complexObj":{"x": 1234, ...}
      "long":2,                    "variantNumeric": 1.1,   "obj":{"a": 200, "b": {"x": "b", "y": 1.1, "z": [2, 4, 6]}},        "complexObj":{"x": 10,  ... }
      "long":3,     "double":2.0,  "variantNumeric": 1.0,   "obj":{"a": 300},                                                   "complexObj":{"x": 4.4, ... }
      "long":4,     "double":3.3,                           "obj":{"a": 400, "b": {"x": "d", "y": 1.1, "z": [3, 4]}},           "complexObj":{"x": 1234,... }
      "long": null, "double":4.4,  "variantNumeric": -1000, "obj":{"a": 500, "b": {"x": "e", "z": [1, 2, 3, 4]}},               "complexObj":{"x": 11,  ... }
      "long":5,     "double":5.9,  "variantNumeric": 3.33,  "obj":{"a": 600, "b": {"x": "f", "y": 1.1, "z": [6, 7, 8, 9]}},
                    "double":null, "variantNumeric": -0.13, "obj":{"a": 700, "b": {"x": "g", "y": 1.1, "z": [9, null, 9, 9]}},  "complexObj":{"x": 400, ... }
     */
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .aggregators(
                                      new CountAggregatorFactory("count"),
                                      new LongSumAggregatorFactory("sumLong", "long"),
                                      new DoubleSumAggregatorFactory("sumDouble", "double"),
                                      new LongSumAggregatorFactory("sumNestedLong", "v0"),
                                      new DoubleSumAggregatorFactory("sumNestedDouble", "v1"),
                                      new DoubleSumAggregatorFactory("sumNestedLongFromArray", "v2"),
                                      new DoubleSumAggregatorFactory("sumVariantNumeric", "variantNumeric"),
                                      new DoubleSumAggregatorFactory("sumNestedVariantNumeric", "v3")
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn("obj", "$.a", "v0", ColumnType.LONG),
                                      new NestedFieldVirtualColumn("obj", "$.b.y", "v1", ColumnType.DOUBLE),
                                      new NestedFieldVirtualColumn("obj", "$.b.z[0]", "v2", ColumnType.LONG),
                                      new NestedFieldVirtualColumn("complexObj", "$.x", "v3", ColumnType.DOUBLE)
                                  )
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.<String, Object>builder()
                                .put("count", 14L)
                                .put("sumLong", 30L)
                                .put("sumDouble", 33.2)
                                .put("sumNestedLong", 5600L)
                                .put("sumNestedDouble", 11.0)
                                .put("sumNestedLongFromArray", 44.0)
                                .put("sumVariantNumeric", -1987.3999999999999)
                                .put("sumNestedVariantNumeric", 5786.8)
                                .build()
                )
            )
        )
    );
  }

  @Test
  public void testSumsNoVectorize()
  {
    if (QueryContexts.Vectorize.FORCE.equals(vectorize)) {
      // variant types cannot vectorize aggregators because string wrapper for numbers is not supported for vectorize
      return;
    }
    /*
    "variant": 1,       "variantWithArrays": 1,
    "variant": "b",     "variantWithArrays": "b",
    "variant": 3.0,     "variantWithArrays": 3.0,
    "variant": "1",     "variantWithArrays": "1",
    "variant": "hello", "variantWithArrays": "hello",

    "variant": 51,      "variantWithArrays": [51, -35],
     */
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .aggregators(
                                      new CountAggregatorFactory("count"),
                                      new LongSumAggregatorFactory("sumVariantLong", "variant"),
                                      new DoubleSumAggregatorFactory("sumVariantDouble", "variant"),
                                      new LongSumAggregatorFactory("sumVariantArraysLong", "variantWithArrays"),
                                      new DoubleSumAggregatorFactory("sumVariantArraysDouble", "variantWithArrays")
                                  )
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.<String, Object>builder()
                                .put("count", 14L)
                                .put("sumVariantLong", 112L)
                                .put("sumVariantDouble", 112.0)
                                .put("sumVariantArraysLong", 10L)
                                .put("sumVariantArraysDouble", 10.0)
                                .build()
                )
            )
        )
    );
  }

  @Test
  public void testFilterLong()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new OrDimFilter(
                                        new AndDimFilter(
                                            new EqualityFilter("long", ColumnType.LONG, 2L, null),
                                            new EqualityFilter("v0", ColumnType.LONG, 2L, null)
                                        ),
                                        NullFilter.forColumn("long"),
                                        NullFilter.forColumn("v1")
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "long",
                                          "$.",
                                          "v0",
                                          ColumnType.LONG
                                      ),
                                      new NestedFieldVirtualColumn(
                                          "obj",
                                          "$.b.z[1]",
                                          "v1",
                                          ColumnType.STRING
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 8L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterLongArrayElementFilters()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          NullFilter.forColumn("v0"),
                                          NullFilter.forColumn("v1"),
                                          NullFilter.forColumn("v2")
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "arrayLongNulls",
                                          "$[1]",
                                          "v0",
                                          ColumnType.STRING
                                      ),
                                      new NestedFieldVirtualColumn(
                                          "arrayLongNulls",
                                          "$[1]",
                                          "v1",
                                          ColumnType.LONG
                                      ),
                                      new NestedFieldVirtualColumn(
                                          "arrayStringNulls",
                                          "$[1]",
                                          "v2",
                                          ColumnType.LONG
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 8L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantAsString()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("variant", ColumnType.STRING, "hello", null),
                                          new EqualityFilter("v0", ColumnType.STRING, "hello", null)
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variant",
                                          "$.",
                                          "v0",
                                          ColumnType.STRING
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantAsStringNoIndexes()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("variant", ColumnType.STRING, "hello", new FilterTuning(false, null, null)),
                                          new EqualityFilter("v0", ColumnType.STRING, "hello", new FilterTuning(false, null, null))
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variant",
                                          "$.",
                                          "v0",
                                          ColumnType.STRING
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantAsLong()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("variant", ColumnType.LONG, 51L, null),
                                          new EqualityFilter("v0", ColumnType.LONG, 51L, null)
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variant",
                                          "$.",
                                          "v0",
                                          ColumnType.LONG
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantAsLongNoIndexes()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("variant", ColumnType.LONG, 51L, new FilterTuning(false, null, null)),
                                          new EqualityFilter("v0", ColumnType.LONG, 51L, new FilterTuning(false, null, null))
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variant",
                                          "$.",
                                          "v0",
                                          ColumnType.LONG
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantArrayAsString()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("v0", ColumnType.STRING, "1", null)
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variantWithArrays",
                                          "$.",
                                          "v0",
                                          ColumnType.STRING
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 4L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantArrayAsDouble()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("v0", ColumnType.DOUBLE, 3.0, null)
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variantWithArrays",
                                          "$.",
                                          "v0",
                                          ColumnType.STRING
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantArrayAsArray()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new AndDimFilter(
                                          new EqualityFilter("variantWithArrays", ColumnType.LONG_ARRAY, Arrays.asList(51, -35), null),
                                          new EqualityFilter("v0", ColumnType.LONG_ARRAY, Arrays.asList(51, -35), null)
                                      )
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "variantWithArrays",
                                          "$.",
                                          "v0",
                                          ColumnType.STRING_ARRAY
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantArrayStringArray()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new EqualityFilter("variantWithArrays", ColumnType.STRING_ARRAY, Collections.singletonList("hello"), null)
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "long",
                                          "$.",
                                          "v0",
                                          ColumnType.LONG
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testFilterVariantArrayStringArrayNoIndexes()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(
                                      new EqualityFilter("variantWithArrays", ColumnType.STRING_ARRAY, Collections.singletonList("hello"), new FilterTuning(false, null, null))
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn(
                                          "long",
                                          "$.",
                                          "v0",
                                          ColumnType.LONG
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", 2L)
                )
            )
        )
    );
  }

  @Test
  public void testSumArrayElement()
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .aggregators(
                                      new CountAggregatorFactory("count"),
                                      new LongSumAggregatorFactory("sumNestedVariantNumericArrayElement", "v0")
                                  )
                                  .virtualColumns(
                                      new NestedFieldVirtualColumn("obj", "$.c[1]", "v0", ColumnType.LONG)
                                  )
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.<String, Object>builder()
                                .put("count", 14L)
                                .put("sumNestedVariantNumericArrayElement", 246L)
                                .build()
                )
            )
        )
    );
  }

  @Test
  public void testFilterPathWithArraysAsString()
  {
    /*
      "obj":{... "c": [100], ...}
      "obj":{... "c": ["a", "123"], ...}
      "obj":{...}
      "obj":{... "c": {"a": 1}, ...}
      "obj":{... "c": "hello", ...}
      "obj":{... "c": 12.3, ...}
      "obj":{... "c": null, ...}
     */
    final NestedFieldVirtualColumn path = new NestedFieldVirtualColumn("obj", "$.c", "v0", ColumnType.STRING);
    assertFilteredPathCount(path, NullFilter.forColumn("v0"), 8L);
    assertFilteredPathCount(path, NotDimFilter.of(new EqualityFilter("v0", ColumnType.STRING, "hello", null)), 4L);
    assertFilteredPathCount(path, new EqualityFilter("v1", ColumnType.STRING, "HELLO", null), 2L);
  }

  @Test
  public void testFilterPathWithSingleNullElementArrayAsString()
  {
    /*
      "complexObj":{... "z": {"a": [1.1, 2.2, 3.3], ...}}
      "complexObj":{... "z": {"a": [5.5], ...}}
      "complexObj":{... "z": {"a": [], ...}}
      "complexObj":{... "z": {"a": [1.1, 2.2, 3.3], ...}}
      "complexObj":{... "z": {"a": [null], ...}}

      "complexObj":{... "z": {}}
     */
    final NestedFieldVirtualColumn path = new NestedFieldVirtualColumn(
        "complexObj",
        "$.z.a",
        "v0",
        ColumnType.STRING
    );
    assertFilteredPathCount(path, NullFilter.forColumn("v0"), 12L);
    assertFilteredPathCount(path, new EqualityFilter("v0", ColumnType.STRING, "5.5", null), 2L);
    assertFilteredPathCount(path, new EqualityFilter("v0", ColumnType.STRING, "null", null), 0L);
  }

  /**
   * Counts the rows matching a filter on the nested field "v0", or on the uppercase of that field, "v1".
   */
  private void assertFilteredPathCount(NestedFieldVirtualColumn path, DimFilter filter, long expectedCount)
  {
    TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                  .dataSource("test_datasource")
                                  .intervals(Collections.singletonList(Intervals.ETERNITY))
                                  .filters(filter)
                                  .virtualColumns(
                                      path,
                                      new ExpressionVirtualColumn(
                                          "v1",
                                          "upper(\"v0\")",
                                          ColumnType.STRING,
                                          TestExprMacroTable.INSTANCE
                                      )
                                  )
                                  .aggregators(new CountAggregatorFactory("count"))
                                  .context(getContext())
                                  .build();
    runResults(
        query,
        ImmutableList.of(
            new Result<>(
                DateTimes.of("2023-01-01T00:00:00.000Z"),
                new TimeseriesResultValue(
                    ImmutableMap.of("count", expectedCount)
                )
            )
        )
    );
  }


  private void runResults(
      TimeseriesQuery timeseriesQuery,
      List<Result<TimeseriesResultValue>> expectedResults
  )
  {
    List<Segment> segments = segmentsGenerator.apply(tempFolder, closer);
    Supplier<List<Result<TimeseriesResultValue>>> runner =
        () -> helper.runQueryOnSegmentsObjs(segments, timeseriesQuery).toList();
    final CursorBuildSpec spec = TimeseriesQueryEngine.makeCursorBuildSpec(timeseriesQuery, null);
    boolean allCanVectorize = segments.stream()
                                      .allMatch(
                                          s -> {
                                            final CursorHolder cursorHolder = s.as(CursorFactory.class)
                                                                               .makeCursorHolder(spec);
                                            final boolean canVectorize = cursorHolder.canVectorize();
                                            cursorHolder.close();
                                            return canVectorize;
                                          });

    if (!allCanVectorize) {
      if (vectorize == QueryContexts.Vectorize.FORCE) {
        Throwable t = Assertions.assertThrows(RuntimeException.class, runner::get);
        Assertions.assertEquals(
            "org.apache.druid.java.util.common.ISE: Cannot vectorize!",
            t.getMessage()
        );
        return;
      }
    }

    List<Result<TimeseriesResultValue>> results = runner.get();
    assertExpectedResults(
        expectedResults,
        results
    );
  }
}
