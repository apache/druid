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

package org.apache.druid.query.aggregation.datasketches.kll.sql;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.druid.error.DruidException;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchToCDFPostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchToHistogramPostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchToQuantilePostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchToQuantilesPostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchToRankPostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.query.aggregation.datasketches.kll.sql.KllDoublesSketchSqlAggregatorTest.KllDoublesSketchComponentSupplier;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.sql.calcite.util.SqlTestFramework.StandardComponentSupplier;
import org.apache.druid.sql.calcite.util.TestDataBuilder;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@SqlTestFrameworkConfig.ComponentSupplier(KllDoublesSketchComponentSupplier.class)
public class KllDoublesSketchSqlAggregatorTest extends BaseCalciteQueryTest
{
  protected static class KllDoublesSketchComponentSupplier extends StandardComponentSupplier
  {
    public KllDoublesSketchComponentSupplier(final TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      // DoublesSketchModule provides the functions that read sketches, such as DS_GET_QUANTILE.
      return DruidModuleCollection.of(super.getCoreModule(), new DoublesSketchModule(), new KllSketchModule());
    }

    @Override
    public SpecificSegmentsQuerySegmentWalker addSegmentsToWalker(
        final SpecificSegmentsQuerySegmentWalker walker,
        final ObjectMapper jsonMapper
    )
    {
      KllSketchModule.registerSerde();

      final QueryableIndex index =
          IndexBuilder.create(jsonMapper)
                      .tmpDir(tempDirProducer.newTempFolder())
                      .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
                      .schema(
                          new IncrementalIndexSchema.Builder()
                              .withMetrics(
                                  new CountAggregatorFactory("cnt"),
                                  new DoubleSumAggregatorFactory("m1", "m1"),
                                  new KllDoublesSketchAggregatorFactory("kll_m1", "m1", null, null, null)
                              )
                              .withRollup(false)
                              .build()
                      )
                      .rows(TestDataBuilder.ROWS1)
                      .buildMMappedIndex();

      return walker.add(
          DataSegment.builder(SegmentId.of(CalciteTests.DATASOURCE1, index.getDataInterval(), "1", 0))
                     .shardSpec(new LinearShardSpec(0))
                     .size(0)
                     .build(),
          index
      );
    }
  }

  @Test
  public void testQuantileOnNumbersAndSketches()
  {
    testQuery(
        """
            SELECT
              DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1), 0.5),
              DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1, 400), 0.98),
              DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1 * 2), 0.5),
              DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(kll_m1), 0.5)
            FROM foo""",
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(querySegmentSpec(Filtration.eternity()))
                  .granularity(Granularities.ALL)
                  .virtualColumns(expressionVirtualColumn("v0", "(\"m1\" * 2)", ColumnType.DOUBLE))
                  .aggregators(
                      new KllDoublesSketchAggregatorFactory("a0", "m1", null, null, false),
                      new KllDoublesSketchAggregatorFactory("a1", "m1", 400, null, false),
                      new KllDoublesSketchAggregatorFactory("a2", "v0", null, null, false),
                      new KllDoublesSketchAggregatorFactory("a3", "kll_m1", null, null, false)
                  )
                  .postAggregators(
                      quantilePostAgg("p1", "p0", "a0", 0.5),
                      quantilePostAgg("p3", "p2", "a1", 0.98),
                      quantilePostAgg("p5", "p4", "a2", 0.5),
                      quantilePostAgg("p7", "p6", "a3", 0.5)
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(new Object[]{3.0, 6.0, 6.0, 3.0})
    );
  }

  @Test
  public void testReadFunctions()
  {
    testQuery(
        """
            SELECT
              DS_GET_QUANTILES(DS_KLL_DOUBLES_SKETCH(kll_m1), 0.25, 0.75),
              DS_HISTOGRAM(DS_KLL_DOUBLES_SKETCH(kll_m1), 2.5),
              DS_RANK(DS_KLL_DOUBLES_SKETCH(kll_m1), 3),
              DS_CDF(DS_KLL_DOUBLES_SKETCH(kll_m1), 2.5)
            FROM foo""",
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(querySegmentSpec(Filtration.eternity()))
                  .granularity(Granularities.ALL)
                  .aggregators(new KllDoublesSketchAggregatorFactory("a0", "kll_m1", null, null, false))
                  .postAggregators(
                      new KllDoublesSketchToQuantilesPostAggregator(
                          "p1",
                          new FieldAccessPostAggregator("p0", "a0"),
                          new double[]{0.25, 0.75}
                      ),
                      new KllDoublesSketchToHistogramPostAggregator(
                          "p3",
                          new FieldAccessPostAggregator("p2", "a0"),
                          new double[]{2.5},
                          null
                      ),
                      new KllDoublesSketchToRankPostAggregator("p5", new FieldAccessPostAggregator("p4", "a0"), 3),
                      new KllDoublesSketchToCDFPostAggregator(
                          "p7",
                          new FieldAccessPostAggregator("p6", "a0"),
                          new double[]{2.5}
                      )
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(new Object[]{"[2.0,5.0]", "[2.0,4.0]", 0.5, "[0.3333333333333333,1.0]"})
    );
  }

  @Test
  public void testSummary()
  {
    testBuilder()
        .sql("SELECT DS_QUANTILE_SUMMARY(DS_KLL_DOUBLES_SKETCH(m1)) LIKE '%KllDoublesSketch%' FROM foo")
        .expectedResults(ImmutableList.of(new Object[]{true}))
        .run();
  }

  @Test
  public void testQuantilesSketchesStillWork()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  DS_GET_QUANTILE(DS_QUANTILES_SKETCH(m1), 0.5),
                  DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1), 0.5)
                FROM foo"""
        )
        .expectedResults(ImmutableList.of(new Object[]{3.0, 3.0}))
        .run();
  }

  @Test
  public void testSketchFromSubquery()
  {
    testBuilder()
        .sql(
            """
                SELECT DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(sketch), 0.5)
                FROM (SELECT dim2, DS_KLL_DOUBLES_SKETCH(m1) AS sketch FROM foo GROUP BY dim2)"""
        )
        .expectedResults(ImmutableList.of(new Object[]{3.0}))
        .run();
  }

  @Test
  public void testGroupBy()
  {
    testBuilder()
        .sql(
            """
                SELECT dim2, DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1), 0.5)
                FROM foo
                GROUP BY dim2
                ORDER BY 2 DESC"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc", 5.0},
                new Object[]{"", 3.0},
                new Object[]{null, 2.0},
                new Object[]{"a", 1.0}
            )
        )
        .run();
  }

  @Test
  public void testGroupByUsesK()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  DS_QUANTILE_SUMMARY(DS_KLL_DOUBLES_SKETCH(m1, 400)) LIKE '% K  % : 400%',
                  DS_QUANTILE_SUMMARY(DS_KLL_DOUBLES_SKETCH(kll_m1, 400)) LIKE '% K  % : 400%'
                FROM foo
                GROUP BY dim2"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{true, true},
                new Object[]{true, true},
                new Object[]{true, true},
                new Object[]{true, true}
            )
        )
        .run();
  }

  @Test
  public void testDecodedSketches()
  {
    final String sketch1 = makeBase64Sketch(1, 2, 3);
    final String sketch2 = makeBase64Sketch(4, 5);

    // The virtual column must have the type of the sketch, otherwise the sketches are read as numbers and ignored.
    cannotVectorize();
    testQuery(
        StringUtils.format(
            """
                SELECT DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(DECODE_BASE64_COMPLEX('KllDoublesSketch', x)), 0.5)
                FROM (VALUES ('%s'), ('%s')) AS t (x)""",
            sketch1,
            sketch2
        ),
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(
                      InlineDataSource.fromIterable(
                          ImmutableList.of(new Object[]{sketch1}, new Object[]{sketch2}),
                          RowSignature.builder().add("x", ColumnType.STRING).build()
                      )
                  )
                  .intervals(querySegmentSpec(Filtration.eternity()))
                  .granularity(Granularities.ALL)
                  .virtualColumns(
                      expressionVirtualColumn(
                          "v0",
                          "complex_decode_base64('KllDoublesSketch',\"x\")",
                          KllSketchModule.DOUBLES_TYPE
                      )
                  )
                  .aggregators(new KllDoublesSketchAggregatorFactory("a0", "v0", null, null, false))
                  .postAggregators(
                      quantilePostAgg("p1", "p0", "a0", 0.5)
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(new Object[]{3.0})
    );
  }

  @Test
  public void testReturnsSketch()
  {
    testBuilder()
        .sql("SELECT DS_KLL_DOUBLES_SKETCH(m1) FROM foo")
        .expectedResults(ImmutableList.of(new Object[]{"\"" + makeBase64Sketch(1, 2, 3, 4, 5, 6) + "\""}))
        .run();
  }

  @Test
  public void testFinalizeOuterSketches()
  {
    testBuilder()
        .sql("SELECT DS_KLL_DOUBLES_SKETCH(m1) FROM foo")
        .queryContext(
            QueryContext.builder()
                        .putAll(QUERY_CONTEXT_DEFAULT)
                        .put(QueryContextParameters.SQL_FINALIZE_OUTER_SKETCHES, true)
                        .toMap()
        )
        .expectedResults(ImmutableList.of(new Object[]{"6"}))
        .run();
  }

  @Test
  public void testNoMatchingRows()
  {
    testBuilder()
        .sql(
            """
                SELECT
                  DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1), 0.5),
                  DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(kll_m1), 0.5),
                  DS_GET_QUANTILES(DS_KLL_DOUBLES_SKETCH(m1), 0.5, 0.9),
                  DS_RANK(DS_KLL_DOUBLES_SKETCH(m1), 3),
                  DS_KLL_DOUBLES_SKETCH(m1)
                FROM foo
                WHERE dim2 = 'nonexistent'"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{
                    Double.NaN,
                    Double.NaN,
                    "[\"NaN\",\"NaN\"]",
                    Double.NaN,
                    "\"" + makeBase64Sketch() + "\""
                }
            )
        )
        .run();
  }

  @Test
  public void testStringAndNullInput()
  {
    // Strings are cast to numbers, and values that are not numbers are ignored.
    testBuilder()
        .sql(
            """
                SELECT
                  DS_KLL_DOUBLES_SKETCH(dim1),
                  DS_KLL_DOUBLES_SKETCH(NULL),
                  DS_KLL_DOUBLES_SKETCH(CAST(NULL AS DOUBLE))
                FROM foo"""
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{
                    "\"" + makeBase64Sketch(10.1, 2, 1) + "\"",
                    "\"" + makeBase64Sketch() + "\"",
                    "\"" + makeBase64Sketch() + "\""
                }
            )
        )
        .run();
  }

  @ParameterizedTest
  @ValueSource(strings = {"m1 > 1", "ARRAY[1.0, 2.0]", "PARSE_JSON('1')", "DS_QUANTILES_SKETCH(m1)"})
  public void testInvalidInputTypes(final String input)
  {
    // The subquery lets the input be an aggregation.
    testQueryThrows(
        StringUtils.format("SELECT DS_KLL_DOUBLES_SKETCH(x) FROM (SELECT %s AS x FROM foo GROUP BY m1)", input),
        invalidSqlContains("Cannot apply 'DS_KLL_DOUBLES_SKETCH'")
    );
  }

  @ParameterizedTest
  @ValueSource(ints = {8, 65535})
  public void testValidK(final int k)
  {
    testBuilder()
        .sql(StringUtils.format("SELECT DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1, %d), 0.5) FROM foo", k))
        .expectedResults(ImmutableList.of(new Object[]{3.0}))
        .run();
  }

  @ParameterizedTest
  @ValueSource(strings = {"7", "65536", "200.9", "4294967496"})
  public void testInvalidK(final String k)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testBuilder().sql(StringUtils.format("SELECT DS_KLL_DOUBLES_SKETCH(m1, %s) FROM foo", k)).run()
    );
    Assertions.assertEquals(
        StringUtils.format(
            "Function[DS_KLL_DOUBLES_SKETCH] requires parameter[k] to be an integer from [8] to [65535], got[%s]",
            k
        ),
        e.getMessage()
    );
  }

  private static PostAggregator quantilePostAgg(
      final String name,
      final String fieldAccessName,
      final String aggregatorName,
      final double fraction
  )
  {
    return new KllDoublesSketchToQuantilePostAggregator(
        name,
        new FieldAccessPostAggregator(fieldAccessName, aggregatorName),
        fraction
    );
  }

  private static String makeBase64Sketch(final double... values)
  {
    final KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance();
    for (final double value : values) {
      sketch.update(value);
    }
    return StringUtils.encodeBase64String(sketch.toByteArray());
  }
}
