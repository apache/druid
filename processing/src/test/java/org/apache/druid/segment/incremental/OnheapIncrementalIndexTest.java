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

package org.apache.druid.segment.incremental;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.Row;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.AggregatorsModule;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.Parser;
import org.apache.druid.query.aggregation.Aggregator;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.StringMaxAggregatorFactory;
import org.apache.druid.query.aggregation.StringMinAggregatorFactory;
import org.apache.druid.query.aggregation.cardinality.CardinalityAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.StringFirstAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.ExtractionDimensionSpec;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.extraction.SubstringDimExtractionFn;
import org.apache.druid.query.filter.ExpressionDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionIndexer;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.TestColumnSelectorFactory;
import org.apache.druid.segment.TestObjectColumnSelector;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.virtual.ExpressionSelectors;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class OnheapIncrementalIndexTest extends InitializedNullHandlingTest
{
  private static final ObjectMapper MAPPER = new DefaultObjectMapper();

  @Test
  public void testSpecSerde() throws JsonProcessingException
  {
    final OnheapIncrementalIndex.Spec spec = new OnheapIncrementalIndex.Spec(true);
    final OnheapIncrementalIndex.Spec fromJson = MAPPER.readValue(
        MAPPER.writeValueAsString(spec),
        OnheapIncrementalIndex.Spec.class
    );
    Assertions.assertEquals(spec, fromJson);
    Assertions.assertEquals(Runtime.getRuntime().maxMemory() / 6, fromJson.getDefaultMaxBytesInMemory(new RuntimeInfo()));
  }

  @Test
  public void testProjectionHappyPath()
  {
    DimensionsSpec dimensionsSpec = DimensionsSpec.builder()
                                                  .setDimensions(List.of(
                                                      new StringDimensionSchema("string"),
                                                      new LongDimensionSchema("long")
                                                  ))
                                                  .build();
    AggregatorFactory aggregatorFactory = new DoubleSumAggregatorFactory("double", "double");
    AggregateProjectionSpec projectionSpec =
        AggregateProjectionSpec.builder("proj")
                               .groupingColumns(new StringDimensionSchema("string"))
                               .aggregators(
                                   new LongSumAggregatorFactory("sum_long", "long"),
                                   new DoubleSumAggregatorFactory("double", "double")
                               )
                               .build();

    IncrementalIndex index = IndexBuilder.create()
                                         .schema(IncrementalIndexSchema.builder()
                                                                       .withDimensionsSpec(dimensionsSpec)
                                                                       .withRollup(true)
                                                                       .withMetrics(aggregatorFactory)
                                                                       .withProjections(List.of(projectionSpec))
                                                                       .build())
                                         .buildIncrementalIndex();
    Assertions.assertNotNull(index.getProjection("proj"));
  }

  @Test
  public void testProjectionDuplicatedName()
  {
    // arrange
    DimensionsSpec dimensionsSpec = DimensionsSpec.EMPTY;
    AggregatorFactory aggregatorFactory = new DoubleSumAggregatorFactory("double", "double");
    AggregateProjectionSpec.Builder bob = new AggregateProjectionSpec.Builder().aggregators(aggregatorFactory);
    // act & assert
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> IndexBuilder.create()
                          .schema(IncrementalIndexSchema.builder()
                                                        .withDimensionsSpec(dimensionsSpec)
                                                        .withRollup(true)
                                                        .withMetrics(aggregatorFactory)
                                                        .withProjections(
                                                            List.of(
                                                                bob.name("proj").build(),
                                                                bob.name("proj").build()
                                                            )
                                                        )
                                                        .build())
                          .buildIncrementalIndex()
    );
    Assertions.assertEquals(DruidException.Category.DEFENSIVE, e.getCategory());
    Assertions.assertEquals("duplicate projection[proj]", e.getMessage());
  }

  @Test
  public void testSpecEqualsAndHashCode()
  {
    EqualsVerifier.forClass(OnheapIncrementalIndex.Spec.class)
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testBadProjectionMismatchedDimensionTypes()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () ->
            IndexBuilder.create()
                        .schema(
                            IncrementalIndexSchema.builder()
                                                  .withDimensionsSpec(
                                                      DimensionsSpec.builder()
                                                                    .setDimensions(
                                                                        List.of(
                                                                            new StringDimensionSchema("string"),
                                                                            new LongDimensionSchema("long")
                                                                        )
                                                                    )
                                                                    .build()
                                                  )
                                                  .withProjections(
                                                      List.of(
                                                          AggregateProjectionSpec.builder("mismatched dims")
                                                                                 .groupingColumns(new LongDimensionSchema("string"))
                                                                                 .build()
                                                      )
                                                  )
                                                  .build()
                        ).buildIncrementalIndex()
    );
    Assertions.assertEquals(
        "projection[mismatched dims] contains dimension[string] with different type[LONG] than type[STRING] in base table",
        t.getMessage()
    );
  }

  @Test
  public void testBadProjectionDimensionNoVirtualColumnOrBaseTable()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () ->
            IndexBuilder.create()
                        .schema(
                            IncrementalIndexSchema.builder()
                                                  .withDimensionsSpec(
                                                      DimensionsSpec.builder()
                                                                    .setDimensions(
                                                                        List.of(
                                                                            new StringDimensionSchema("string"),
                                                                            new LongDimensionSchema("long")
                                                                        )
                                                                    )
                                                                    .build()
                                                  )
                                                  .withProjections(
                                                      List.of(
                                                          AggregateProjectionSpec.builder("sad grouping column")
                                                                                 .virtualColumns(
                                                                                     new ExpressionVirtualColumn(
                                                                                         "v0",
                                                                                         "cast(long, 'double')",
                                                                                         ColumnType.DOUBLE,
                                                                                         TestExprMacroTable.INSTANCE
                                                                                     )
                                                                                 )
                                                                                 .groupingColumns(
                                                                                     new DoubleDimensionSchema("v0"),
                                                                                     new StringDimensionSchema("missing")
                                                                                 )
                                                                                 .build()
                                                      )
                                                  )
                                                  .build()
                        ).buildIncrementalIndex()
    );
    Assertions.assertEquals(
        "projection[sad grouping column] contains dimension[missing] that is not present on the base table or a virtual column",
        t.getMessage()
    );
  }

  @Test
  public void testBadProjectionVirtualColumnNoDimension()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () ->
            IndexBuilder.create()
                        .schema(
                            IncrementalIndexSchema.builder()
                                                  .withDimensionsSpec(
                                                      DimensionsSpec.builder()
                                                                    .setDimensions(
                                                                        List.of(
                                                                            new StringDimensionSchema("string"),
                                                                            new LongDimensionSchema("long")
                                                                        )
                                                                    )
                                                                    .build()
                                                  )
                                                  .withProjections(
                                                      List.of(
                                                          AggregateProjectionSpec.builder("sad virtual column")
                                                                                 .virtualColumns(
                                                                                     new ExpressionVirtualColumn(
                                                                                         "v0",
                                                                                         "double",
                                                                                         ColumnType.DOUBLE,
                                                                                         TestExprMacroTable.INSTANCE
                                                                                     )
                                                                                 )
                                                                                 .groupingColumns(
                                                                                     new LongDimensionSchema("long")
                                                                                 )
                                                                                 .build()
                                                      )
                                                  )
                                                  .build()
                        ).buildIncrementalIndex()
    );
    Assertions.assertEquals(
        "projection[sad virtual column] contains virtual column[v0] that references an input[double] which is not a dimension in the base table",
        t.getMessage()
    );
  }

  @Test
  public void testBadProjectionRollupMismatchedAggType()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () ->
            IndexBuilder.create()
                        .schema(
                            IncrementalIndexSchema.builder()
                                                  .withDimensionsSpec(
                                                      DimensionsSpec.builder()
                                                                    .setDimensions(
                                                                        List.of(
                                                                            new StringDimensionSchema("string"),
                                                                            new LongDimensionSchema("long")
                                                                        )
                                                                    )
                                                                    .build()
                                                  )
                                                  .withRollup(true)
                                                  .withMetrics(
                                                      new DoubleSumAggregatorFactory("sum_double", "sum_double")
                                                  )
                                                  .withProjections(
                                                      List.of(
                                                          AggregateProjectionSpec.builder("mismatched agg")
                                                                                 .groupingColumns(new StringDimensionSchema(
                                                                                     "string"))
                                                                                 .aggregators(
                                                                                     new LongSumAggregatorFactory(
                                                                                         "sum_double",
                                                                                         "sum_double"
                                                                                     )
                                                                                 )
                                                                                 .build()
                                                      )
                                                  )
                                                  .build()
                        ).buildIncrementalIndex()
    );
    Assertions.assertEquals(
        "projection[mismatched agg] contains aggregator[sum_double] that is not the 'combining' aggregator of base table aggregator[sum_double]",
        t.getMessage()
    );
  }

  @Test
  public void testBadProjectionRollupBadAggInput()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () ->
            IndexBuilder.create()
                        .schema(
                            IncrementalIndexSchema.builder()
                                                  .withDimensionsSpec(
                                                      DimensionsSpec.builder()
                                                                    .setDimensions(
                                                                        List.of(
                                                                            new StringDimensionSchema("string"),
                                                                            new LongDimensionSchema("long")
                                                                        )
                                                                    )
                                                                    .build()
                                                  )
                                                  .withRollup(true)
                                                  .withMetrics(
                                                      new DoubleSumAggregatorFactory("double", "double")
                                                  )
                                                  .withProjections(
                                                      List.of(
                                                          AggregateProjectionSpec.builder("renamed agg")
                                                                                 .groupingColumns(new StringDimensionSchema(
                                                                                     "string"))
                                                                                 .aggregators(
                                                                                     new LongSumAggregatorFactory(
                                                                                         "sum_long",
                                                                                         "long"
                                                                                     ),
                                                                                     new DoubleSumAggregatorFactory(
                                                                                         "sum_double",
                                                                                         "double"
                                                                                     )
                                                                                 )
                                                                                 .build()
                                                      )
                                                  )
                                                  .build()
                        ).buildIncrementalIndex()
    );
    Assertions.assertEquals(
        "projection[renamed agg] contains aggregator[sum_double] that references aggregator[double] in base table but this is not supported, projection aggregators which reference base table aggregates must be 'combining' aggregators with the same name as the base table column",
        t.getMessage()
    );
  }

  @Test
  public void testBadProjectionVirtualColumnAggInput()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () ->
            IndexBuilder.create()
                        .schema(
                            IncrementalIndexSchema.builder()
                                                  .withDimensionsSpec(
                                                      DimensionsSpec.builder()
                                                                    .setDimensions(
                                                                        List.of(
                                                                            new StringDimensionSchema("string"),
                                                                            new LongDimensionSchema("long")
                                                                        )
                                                                    )
                                                                    .build()
                                                  )
                                                  .withProjections(
                                                      List.of(
                                                          AggregateProjectionSpec.builder("sad agg virtual column")
                                                                                 .virtualColumns(
                                                                                     new ExpressionVirtualColumn(
                                                                                         "v0",
                                                                                         "long + 100",
                                                                                         ColumnType.LONG,
                                                                                         TestExprMacroTable.INSTANCE
                                                                                     )
                                                                                 )
                                                                                 .groupingColumns(
                                                                                     new LongDimensionSchema("long")
                                                                                 )
                                                                                 .aggregators(
                                                                                     new LongSumAggregatorFactory(
                                                                                         "v0_sum",
                                                                                         "v0"
                                                                                     )
                                                                                 )
                                                                                 .build()
                                                      )
                                                  )
                                                  .build()
                        ).buildIncrementalIndex()
    );
    Assertions.assertEquals(
        "projection[sad agg virtual column] contains aggregator[v0_sum] that is has required field[v0] which is a virtual column, this is not yet supported",
        t.getMessage()
    );
  }


  @Test
  public void testTimestampOutOfRange()
  {
    // arrange
    DimensionsSpec dimensionsSpec = DimensionsSpec.builder()
                                                  .setDimensions(List.of(
                                                      new StringDimensionSchema("string"),
                                                      new LongDimensionSchema("long")
                                                  ))
                                                  .build();
    AggregatorFactory aggregatorFactory = new DoubleSumAggregatorFactory("double", "double");
    AggregateProjectionSpec projectionSpec =
        AggregateProjectionSpec.builder("proj")
                               .groupingColumns(new StringDimensionSchema("string"))
                               .aggregators(
                                   new LongSumAggregatorFactory("sum_long", "long"),
                                   new DoubleSumAggregatorFactory("double", "double")
                               )
                               .build();

    final DateTime minTimestamp = DateTimes.of("2001-01-01T01:00:00");
    final DateTime minTimestampProjectionTimestamp = Granularities.YEAR.bucketStart(minTimestamp);
    final DateTime outOfRangeTimestamp = minTimestamp.minusDays(1);

    final IncrementalIndex index = IndexBuilder.create()
                                               .schema(IncrementalIndexSchema.builder()
                                                                             .withDimensionsSpec(dimensionsSpec)
                                                                             .withRollup(true)
                                                                             .withMetrics(aggregatorFactory)
                                                                             .withProjections(List.of(projectionSpec))
                                                                             .withMinTimestamp(minTimestamp.getMillis())
                                                                             .build())
                                               .buildIncrementalIndex();

    IncrementalIndexAddResult addResult = index.add(
        new MapBasedInputRow(
            minTimestamp,
            List.of("string", "long"),
            Map.of(
                "string", "hello",
                "long", 10L
            )
        )
    );
    Assertions.assertTrue(addResult.isRowAdded());

    final Map<String, Object> rowMap = new LinkedHashMap<>();
    rowMap.put("string", "hello");
    rowMap.put("long", 10L);

    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () -> index.add(
            new MapBasedInputRow(
                outOfRangeTimestamp.getMillis(),
                List.of("string", "long"),
                rowMap
            )
        )
    );

    Assertions.assertEquals(
        "Cannot add row[{timestamp="
        + outOfRangeTimestamp
        + ", event={string=hello, long=10}, dimensions=[string, long]}] because it is below the minTimestamp["
        + minTimestamp
        + "]",
        t.getMessage()
    );

    AggregateProjectionSpec projectionSpecYear =
        AggregateProjectionSpec.builder("proj")
                               .virtualColumns(Granularities.toVirtualColumn(Granularities.YEAR, "g"))
                               .groupingColumns(new StringDimensionSchema("string"), new LongDimensionSchema("g"))
                               .aggregators(
                                   new LongSumAggregatorFactory("sum_long", "long"),
                                   new DoubleSumAggregatorFactory("double", "double")
                               )
                               .build();
    IncrementalIndex index2 = IndexBuilder.create()
                                          .schema(IncrementalIndexSchema.builder()
                                                                        .withDimensionsSpec(dimensionsSpec)
                                                                        .withRollup(true)
                                                                        .withMetrics(aggregatorFactory)
                                                                        .withProjections(List.of(projectionSpecYear))
                                                                        .withMinTimestamp(minTimestamp.getMillis())
                                                                        .build())
                                          .buildIncrementalIndex();

    t = Assertions.assertThrows(
        DruidException.class,
        () -> index2.add(
            new MapBasedInputRow(
                minTimestamp,
                List.of("string", "long"),
                rowMap
            )
        )
    );

    Assertions.assertEquals(
        "Cannot add row[{timestamp="
        + minTimestamp
        + ", event={string=hello, long=10}, dimensions=[string, long]}] to projection[proj] because projection effective timestamp["
        + minTimestampProjectionTimestamp
        + "] is below the minTimestamp["
        + minTimestamp + "]",
        t.getMessage()
    );
  }

  @Test
  public void testExpressionSelectorCacheUsesExpressionIdentity()
  {
    final OnheapIncrementalIndex.CachingColumnSelectorFactory selectorFactory = makeCachingColumnSelectorFactory();
    final Expr expression = Parser.parse("value", TestExprMacroTable.INSTANCE);
    final Expr structurallyEqualExpression = Parser.parse("value", TestExprMacroTable.INSTANCE);
    final Expr differentExpression = Parser.parse("other", TestExprMacroTable.INSTANCE);

    Assertions.assertNotSame(expression, structurallyEqualExpression);

    final ColumnValueSelector<ExprEval> firstSelector = selectorFactory.getOrCreateExprEvalSelector(expression);
    Assertions.assertSame(firstSelector, selectorFactory.getOrCreateExprEvalSelector(expression));

    final ColumnValueSelector<ExprEval> structurallyEqualSelector =
        selectorFactory.getOrCreateExprEvalSelector(structurallyEqualExpression);
    Assertions.assertNotSame(firstSelector, structurallyEqualSelector);
    Assertions.assertSame(
        structurallyEqualSelector,
        selectorFactory.getOrCreateExprEvalSelector(structurallyEqualExpression)
    );

    final ColumnValueSelector<ExprEval> differentSelector =
        selectorFactory.getOrCreateExprEvalSelector(differentExpression);
    Assertions.assertNotSame(structurallyEqualSelector, differentSelector);
    Assertions.assertSame(differentSelector, selectorFactory.getOrCreateExprEvalSelector(differentExpression));
  }

  @Test
  public void testExpressionSelectorCacheReusesSelector()
  {
    final OnheapIncrementalIndex.CachingColumnSelectorFactory selectorFactory = makeCachingColumnSelectorFactory();
    final Expr expression = Parser.parse("value + 1", TestExprMacroTable.INSTANCE);

    final ColumnValueSelector<?> firstSelector = ExpressionSelectors.makeExprEvalSelector(selectorFactory, expression);
    final ColumnValueSelector<?> secondSelector = ExpressionSelectors.makeExprEvalSelector(selectorFactory, expression);
    Assertions.assertSame(firstSelector, secondSelector);
  }

  @Test
  public void testExpressionSelectorCacheReusesConstantSelector()
  {
    final OnheapIncrementalIndex.CachingColumnSelectorFactory selectorFactory = makeCachingColumnSelectorFactory();
    final Expr constantExpression = Parser.parse("'constant'", TestExprMacroTable.INSTANCE);
    final ColumnValueSelector<ExprEval> firstConstantSelector =
        ExpressionSelectors.makeExprEvalSelector(selectorFactory, constantExpression);
    final ColumnValueSelector<ExprEval> secondConstantSelector =
        ExpressionSelectors.makeExprEvalSelector(selectorFactory, constantExpression);
    Assertions.assertSame(firstConstantSelector, secondConstantSelector);
  }

  @Test
  public void testExpressionSelectorCacheDoesNotShareAggregatorState()
  {
    final OnheapIncrementalIndex.CachingColumnSelectorFactory selectorFactory = makeCachingColumnSelectorFactory();
    final AggregatorFactory aggregatorFactory = new LongSumAggregatorFactory(
        "sum",
        null,
        "value + 1",
        TestExprMacroTable.INSTANCE
    );
    final Aggregator firstAggregator = aggregatorFactory.factorize(selectorFactory);
    final Aggregator secondAggregator = aggregatorFactory.factorize(selectorFactory);

    Assertions.assertNotSame(firstAggregator, secondAggregator);
    firstAggregator.aggregate();
    Assertions.assertEquals(2L, firstAggregator.getLong());
    Assertions.assertTrue(secondAggregator.isNull());
  }

  @Test
  public void testExpressionIngestionProducesExpectedResults()
  {
    final int rowCount = 10_000;
    final int rollupKeyCount = 100;
    final List<InputRow> rows = new ArrayList<>(rowCount);
    long expectedSum = 0L;
    for (int rowNumber = 0; rowNumber < rowCount; rowNumber++) {
      final long value = rowNumber % 100;
      rows.add(
          new MapBasedInputRow(
              0L,
              Collections.singletonList("key"),
              ImmutableMap.of(
                  "key", "key-" + rowNumber % rollupKeyCount,
                  "value", value
              )
          )
      );
      // Each row contributes the result of the ingestion expression "value + 1".
      expectedSum += value + 1;
    }

    try (
        OnheapIncrementalIndex index = (OnheapIncrementalIndex) new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(new DimensionsSpec(Collections.singletonList(new StringDimensionSchema("key"))))
                    .withMetrics(
                        new LongSumAggregatorFactory(
                            "sum",
                            null,
                            "value + 1",
                            TestExprMacroTable.INSTANCE
                        )
                    )
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(rowCount + 1)
            .build()
    ) {
      for (final InputRow row : rows) {
        index.add(row);
      }

      long actualSum = 0L;
      for (final IncrementalIndexRow row : index.getFacts().keySet()) {
        actualSum += index.getMetricLongValue(row.getRowIndex(), 0);
      }

      Assertions.assertEquals(rollupKeyCount, index.numRows());
      Assertions.assertEquals(expectedSum, actualSum);
    }
  }

  @Test
  public void testExpressionIngestionWithChangingArrayBindingsAcrossRollupKeys()
  {
    final List<InputRow> rows = List.of(
        new MapBasedInputRow(
            0L,
            Collections.singletonList("key"),
            ImmutableMap.of("key", "key-0",
                            "Aa", List.of("a1", "a2"),
                            "BB", "b")
        ),
        new MapBasedInputRow(
            0L,
            Collections.singletonList("key"),
            ImmutableMap.of("key", "key-1",
                            "Aa", "a",
                            "BB", List.of("b1", "b2"))
        ),
        new MapBasedInputRow(
            0L,
            Collections.singletonList("key"),
            ImmutableMap.of("key", "key-2",
                            "Aa", List.of("x"),
                            "BB", "yz")
        ),
        new MapBasedInputRow(
            0L,
            Collections.singletonList("key"),
            ImmutableMap.of("key", "key-3",
                            "Aa", "xy",
                            "BB", List.of("z"))
        )
    );

    try (
        OnheapIncrementalIndex index = (OnheapIncrementalIndex) new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(new DimensionsSpec(Collections.singletonList(new StringDimensionSchema("key"))))
                    .withMetrics(
                        new LongSumAggregatorFactory(
                            "sum",
                            null,
                            "strlen(array_to_string(concat(\"Aa\", \"BB\"), ','))",
                            TestExprMacroTable.INSTANCE
                        )
                    )
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(rows.size() + 1)
            .build()
    ) {
      for (final InputRow row : rows) {
        index.add(row);
      }

      long actualSum = 0L;
      for (final IncrementalIndexRow row : index.getFacts().keySet()) {
        actualSum += index.getMetricLongValue(row.getRowIndex(), 0);
      }

      Assertions.assertEquals(rows.size(), index.numRows());

      // Per-row expression results are 7, 7, 3, and 3, for a total of 20.
      // For example: Row 1: Aa = ["a1", "a2"], BB = "b", concat("Aa", "BB") = ["a1b", "a2b"], array_to_string = "a1b,a2b", length is 7
      Assertions.assertEquals(20L, actualSum);
    }
  }

  @Test
  public void testExpressionSelectorCacheReevaluatesNonDeterministicExpressionAcrossRollupKeys()
  {
    // MapBasedInputRow exposes its timestamp as __time. Use the same value for both rollup keys.
    final long inputTimestamp = 0L;
    try (
        OnheapIncrementalIndex index = (OnheapIncrementalIndex) new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(new DimensionsSpec(Collections.singletonList(new StringDimensionSchema("key"))))
                    .withMetrics(
                        new LongSumAggregatorFactory(
                            "expressionResult",
                            null,
                            "now() - __time",
                            ExprMacroTable.nil()
                        )
                    )
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(3)
            .build()
    ) {
      index.add(
          new MapBasedInputRow(
              inputTimestamp,
              Collections.singletonList("key"),
              ImmutableMap.of("key", "key-0")
          )
      );

      // Since __time is 0, wait until a new now() evaluation must be greater than the first result.
      final IncrementalIndexRow firstIndexRow = index.getFacts().keySet().iterator().next();
      final long firstExpressionResult = index.getMetricLongValue(firstIndexRow.getRowIndex(), 0);
      final long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
      while (System.currentTimeMillis() <= firstExpressionResult) {
        Assertions.assertTrue(System.nanoTime() < waitDeadline, "Timed out waiting for the clock to advance");
        Thread.onSpinWait();
      }

      index.add(
          new MapBasedInputRow(
              inputTimestamp,
              Collections.singletonList("key"),
              ImmutableMap.of("key", "key-1")
          )
      );

      final List<Long> expressionResults = new ArrayList<>();
      for (final IncrementalIndexRow row : index.getFacts().keySet()) {
        expressionResults.add(index.getMetricLongValue(row.getRowIndex(), 0));
      }

      Assertions.assertEquals(2, expressionResults.size());
      Assertions.assertTrue(
          expressionResults.stream().anyMatch(expressionResult -> expressionResult > firstExpressionResult),
          "The non-deterministic expression should be reevaluated for the second rollup key"
      );
    }
  }

  private static OnheapIncrementalIndex.CachingColumnSelectorFactory makeCachingColumnSelectorFactory()
  {
    final TestObjectColumnSelector<Long> valueSelector = new TestObjectColumnSelector<Long>()
    {
      @Override
      public Class<Long> classOfObject()
      {
        return Long.class;
      }

      @Override
      public Long getObject()
      {
        return 1L;
      }
    };

    final ColumnSelectorFactory delegate = new TestColumnSelectorFactory()
        .addColumnSelector("value", valueSelector)
        .addCapabilities("value", null)
        .addColumnSelector("other", valueSelector)
        .addCapabilities("other", null);
    return new OnheapIncrementalIndex.CachingColumnSelectorFactory(delegate);
  }

  @Test
  public void testFilteredComplexMetricsIngestion() throws Exception
  {
    AggregatorsModule.registerComplexMetricsAndSerde();
    final AggregatorFactory huAgg = new FilteredAggregatorFactory(
        new HyperUniquesAggregatorFactory("hu", "val", false, true),
        new SelectorDimFilter("dim", "a", null),
        "hu"
    );
    final AggregatorFactory stringFirstAgg = new FilteredAggregatorFactory(
        new StringFirstAggregatorFactory("sf", "val", null, 1024),
        new SelectorDimFilter("dim", "a", null),
        "sf"
    );
    final AggregatorFactory cardinalityAgg = new FilteredAggregatorFactory(
        new CardinalityAggregatorFactory("card", null, List.of(DefaultDimensionSpec.of("val")), false, true),
        new SelectorDimFilter("dim", "a", null),
        "card"
    );
    final AggregatorFactory nestedAgg = new FilteredAggregatorFactory(
        new FilteredAggregatorFactory(
            new HyperUniquesAggregatorFactory("hu_nested", "val", false, true),
            new SelectorDimFilter("dim2", "y", null)
        ),
        new SelectorDimFilter("dim", "a", null),
        "hu_nested"
    );

    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withQueryGranularity(Granularities.MINUTE)
                    .withDimensionsSpec(DimensionsSpec.EMPTY)
                    .withMetrics(huAgg, stringFirstAgg, cardinalityAgg, nestedAgg)
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(10)
            .build()
    ) {
      index.add(new MapBasedInputRow(10L, List.of(), ImmutableMap.of("dim", "b", "dim2", "y", "val", "ignored")));
      index.add(new MapBasedInputRow(20L, List.of(), ImmutableMap.of("dim", "a", "dim2", "n", "val", "v1")));
      index.add(new MapBasedInputRow(30L, List.of(), ImmutableMap.of("dim", "a", "dim2", "y", "val", "v2")));

      Assertions.assertEquals(1, index.numRows());
      final Row row = index.iterator().next();
      Assertions.assertEquals(2L, huAgg.finalizeComputation(row.getRaw("hu")));
      Assertions.assertEquals("v1", stringFirstAgg.finalizeComputation(row.getRaw("sf")));
      Assertions.assertEquals(2L, cardinalityAgg.finalizeComputation(row.getRaw("card")));
      Assertions.assertEquals(1L, nestedAgg.finalizeComputation(row.getRaw("hu_nested")));
    }
  }

  @Test
  public void testFilteredComplexMetricSameColumnAsFilterAcrossRollupKeys() throws Exception
  {
    AggregatorsModule.registerComplexMetricsAndSerde();
    final AggregatorFactory huSameCol = new FilteredAggregatorFactory(
        new HyperUniquesAggregatorFactory("hu_same", "val", false, true),
        new SelectorDimFilter("val", "a", null),
        "hu_same"
    );
    final AggregatorFactory sfExprSameCol = new FilteredAggregatorFactory(
        new StringFirstAggregatorFactory("sf_expr", "val", null, 1024),
        new ExpressionDimFilter("val == 'a'", TestExprMacroTable.INSTANCE),
        "sf_expr"
    );
    final AggregatorFactory huVirtualFilter = new FilteredAggregatorFactory(
        new HyperUniquesAggregatorFactory("hu_vc", "val", false, true),
        new SelectorDimFilter("v_val", "a_sfx", null),
        "hu_vc"
    );

    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(new DimensionsSpec(List.of(new StringDimensionSchema("key"))))
                    .withVirtualColumns(
                        VirtualColumns.create(
                            new ExpressionVirtualColumn(
                                "v_val",
                                "concat(val, '_sfx')",
                                ColumnType.STRING,
                                TestExprMacroTable.INSTANCE
                            )
                        )
                    )
                    .withMetrics(huSameCol, sfExprSameCol, huVirtualFilter)
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(10)
            .build()
    ) {
      index.add(new MapBasedInputRow(10L, List.of("key"), ImmutableMap.of("key", "k1", "val", "a")));
      index.add(new MapBasedInputRow(20L, List.of("key"), ImmutableMap.of("key", "k2", "val", "b")));
      index.add(new MapBasedInputRow(30L, List.of("key"), ImmutableMap.of("key", "k3", "val", "a")));

      final Map<String, Row> rowsByKey = new LinkedHashMap<>();
      for (final Row row : index) {
        rowsByKey.put(row.getDimension("key").get(0), row);
      }

      Assertions.assertEquals(1L, huSameCol.finalizeComputation(rowsByKey.get("k1").getRaw("hu_same")));
      Assertions.assertEquals("a", sfExprSameCol.finalizeComputation(rowsByKey.get("k1").getRaw("sf_expr")));
      Assertions.assertEquals(1L, huVirtualFilter.finalizeComputation(rowsByKey.get("k1").getRaw("hu_vc")));

      Assertions.assertEquals(0L, huSameCol.finalizeComputation(rowsByKey.get("k2").getRaw("hu_same")));
      Assertions.assertNull(sfExprSameCol.finalizeComputation(rowsByKey.get("k2").getRaw("sf_expr")));
      Assertions.assertEquals(0L, huVirtualFilter.finalizeComputation(rowsByKey.get("k2").getRaw("hu_vc")));

      Assertions.assertEquals(1L, huSameCol.finalizeComputation(rowsByKey.get("k3").getRaw("hu_same")));
      Assertions.assertEquals("a", sfExprSameCol.finalizeComputation(rowsByKey.get("k3").getRaw("sf_expr")));
      Assertions.assertEquals(1L, huVirtualFilter.finalizeComputation(rowsByKey.get("k3").getRaw("hu_vc")));
    }
  }

  @Test
  public void testProjectionWithFilteredComplexMetric() throws Exception
  {
    AggregatorsModule.registerComplexMetricsAndSerde();
    final AggregatorFactory baseFilteredHu = new FilteredAggregatorFactory(
        new HyperUniquesAggregatorFactory("hu_base", "val", false, true),
        new SelectorDimFilter("dim", "a", null),
        "hu_base"
    );
    final AggregatorFactory projFilteredSf = new FilteredAggregatorFactory(
        new StringFirstAggregatorFactory("sf_proj", "val", null, 1024),
        new SelectorDimFilter("val", "v2", null),
        "sf_proj"
    );
    final AggregateProjectionSpec projectionSpec =
        AggregateProjectionSpec.builder("proj")
                               .groupingColumns(new StringDimensionSchema("dim"))
                               .aggregators(
                                   baseFilteredHu.getCombiningFactory(),
                                   projFilteredSf
                               )
                               .build();

    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(
                        new DimensionsSpec(
                            List.of(new StringDimensionSchema("dim"), new StringDimensionSchema("val"))
                        )
                    )
                    .withMetrics(baseFilteredHu)
                    .withProjections(List.of(projectionSpec))
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(10)
            .build()
    ) {
      index.add(new MapBasedInputRow(10L, List.of("dim", "val"), ImmutableMap.of("dim", "a", "val", "v1")));
      index.add(new MapBasedInputRow(20L, List.of("dim", "val"), ImmutableMap.of("dim", "a", "val", "v2")));
      index.add(new MapBasedInputRow(30L, List.of("dim", "val"), ImmutableMap.of("dim", "b", "val", "v1")));

      final IncrementalIndexRowSelector projection = index.getProjection("proj");
      Assertions.assertNotNull(projection);
      final int huOffset = projection.getMetric("hu_base").getIndex();
      final int sfOffset = projection.getMetric("sf_proj").getIndex();
      final IncrementalIndex.DimensionDesc dimDesc = projection.getDimension("dim");

      final Map<String, Object> huByDim = new LinkedHashMap<>();
      final Map<String, Object> sfByDim = new LinkedHashMap<>();
      @SuppressWarnings("rawtypes")
      final DimensionIndexer dimIndexer = dimDesc.getIndexer();
      for (final IncrementalIndexRow row : projection.getFacts().keySet()) {
        final String dim = String.valueOf(
            dimIndexer.convertUnsortedEncodedKeyComponentToActualList(row.getDims()[dimDesc.getIndex()])
        );
        huByDim.put(dim, baseFilteredHu.finalizeComputation(projection.getMetricObjectValue(row.getRowIndex(), huOffset)));
        sfByDim.put(dim, projFilteredSf.finalizeComputation(projection.getMetricObjectValue(row.getRowIndex(), sfOffset)));
      }

      Assertions.assertEquals(2L, huByDim.get("a"));
      Assertions.assertEquals(0L, huByDim.get("b"));
      Assertions.assertEquals("v2", sfByDim.get("a"));
      Assertions.assertNull(sfByDim.get("b"));
    }
  }

  @Test
  public void testStringMinMaxRollupAndSelectors()
  {
    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(new DimensionsSpec(List.of(new StringDimensionSchema("dim"))))
                    .withMetrics(
                        new StringMinAggregatorFactory("min_val", "val"),
                        new StringMaxAggregatorFactory("max_val", "val")
                    )
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(10)
            .build()
    ) {
      // Group "a": "z", "", "b", null -> min="", max="z"
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "a", "val", "z")));
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "a", "val", "")));
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "a", "val", "b")));
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "a")));
      // Group "b": all nulls -> min=null, max=null
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "b")));
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "b")));

      Assertions.assertEquals(2, index.numRows());

      Assertions.assertEquals(ColumnType.STRING, Objects.requireNonNull(index.getColumnCapabilities("min_val")).toColumnType());
      Assertions.assertEquals(ColumnType.STRING, Objects.requireNonNull(index.getColumnCapabilities("max_val")).toColumnType());

      final IncrementalIndexCursorFactory cursorFactory = new IncrementalIndexCursorFactory(index);
      try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
        final Cursor cursor = cursorHolder.asCursor();
        Assertions.assertNotNull(cursor);

        final DimensionSelector dimSelector = cursor.getColumnSelectorFactory()
                                                  .makeDimensionSelector(DefaultDimensionSpec.of("dim"));
        final ColumnValueSelector<?> minValSelector = cursor.getColumnSelectorFactory()
                                                            .makeColumnValueSelector("min_val");
        final ColumnValueSelector<?> maxValSelector = cursor.getColumnSelectorFactory()
                                                            .makeColumnValueSelector("max_val");
        final DimensionSelector minDimSelector = cursor.getColumnSelectorFactory()
                                                     .makeDimensionSelector(DefaultDimensionSpec.of("min_val"));
        final DimensionSelector maxExtSelector = cursor.getColumnSelectorFactory()
                                                     .makeDimensionSelector(
                                                         new ExtractionDimensionSpec(
                                                             "max_val",
                                                             "max_ext",
                                                             new SubstringDimExtractionFn(0, 1)
                                                         )
                                                     );

        Assertions.assertEquals(String.class, minValSelector.classOfObject());
        Assertions.assertEquals(String.class, maxValSelector.classOfObject());

        final Map<String, String> minByDim = new LinkedHashMap<>();
        final Map<String, String> maxByDim = new LinkedHashMap<>();
        final Map<String, String> minDimByDim = new LinkedHashMap<>();
        final Map<String, String> maxExtByDim = new LinkedHashMap<>();

        while (!cursor.isDone()) {
          final String dim = String.valueOf(dimSelector.getObject());
          minByDim.put(dim, (String) minValSelector.getObject());
          maxByDim.put(dim, (String) maxValSelector.getObject());
          minDimByDim.put(dim, (String) minDimSelector.getObject());
          maxExtByDim.put(dim, (String) maxExtSelector.getObject());
          cursor.advance();
        }

        Assertions.assertEquals("", minByDim.get("a"));
        Assertions.assertEquals("z", maxByDim.get("a"));
        Assertions.assertEquals("", minDimByDim.get("a"));
        Assertions.assertEquals("z", maxExtByDim.get("a"));

        Assertions.assertNull(minByDim.get("b"));
        Assertions.assertTrue(minByDim.containsKey("b"));
        Assertions.assertNull(maxByDim.get("b"));
        Assertions.assertNull(minDimByDim.get("b"));
        Assertions.assertNull(maxExtByDim.get("b"));
      }
    }
  }

  @Test
  public void testStringMinMaxPreserveExistingMetrics()
  {
    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(new DimensionsSpec(List.of(new StringDimensionSchema("dim"))))
                    .withMetrics(
                        new StringMinAggregatorFactory("min_val", "val"),
                        new StringMaxAggregatorFactory("max_val", "val")
                    )
                    .withRollup(true)
                    .build()
            )
            .setPreserveExistingMetrics(true)
            .setMaxRowCount(10)
            .build()
    ) {
      // Raw input row
      index.add(new MapBasedInputRow(10L, List.of("dim"), ImmutableMap.of("dim", "a", "val", "m")));
      // Pre-aggregated row for same group
      index.add(
          new MapBasedInputRow(
              10L,
              List.of("dim"),
              ImmutableMap.of("dim", "a", "min_val", "b", "max_val", "x")
          )
      );
      // Pre-aggregated row only for group "b"
      index.add(
          new MapBasedInputRow(
              10L,
              List.of("dim"),
              ImmutableMap.of("dim", "b", "min_val", "", "max_val", "k")
          )
      );
      Assertions.assertEquals(2, index.numRows());

      final IncrementalIndexCursorFactory cursorFactory = new IncrementalIndexCursorFactory(index);
      try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
        final Cursor cursor = cursorHolder.asCursor();
        Assertions.assertNotNull(cursor);

        final DimensionSelector dimSelector = cursor.getColumnSelectorFactory()
                                                  .makeDimensionSelector(DefaultDimensionSpec.of("dim"));
        final ColumnValueSelector<?> minValSelector = cursor.getColumnSelectorFactory()
                                                            .makeColumnValueSelector("min_val");
        final ColumnValueSelector<?> maxValSelector = cursor.getColumnSelectorFactory()
                                                            .makeColumnValueSelector("max_val");

        final Map<String, String> minByDim = new LinkedHashMap<>();
        final Map<String, String> maxByDim = new LinkedHashMap<>();
        while (!cursor.isDone()) {
          final String dim = String.valueOf(dimSelector.getObject());
          minByDim.put(dim, (String) minValSelector.getObject());
          maxByDim.put(dim, (String) maxValSelector.getObject());
          cursor.advance();
        }

        Assertions.assertEquals("b", minByDim.get("a"));
        Assertions.assertEquals("x", maxByDim.get("a"));
        Assertions.assertEquals("", minByDim.get("b"));
        Assertions.assertEquals("k", maxByDim.get("b"));
      }
    }
  }
}
