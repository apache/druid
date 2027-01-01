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

package org.apache.druid.msq.exec;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.quantiles.DoublesSketch;
import org.apache.datasketches.quantiles.UpdateDoublesSketch;
import org.apache.druid.data.input.impl.InlineInputSource;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.msq.indexing.LegacyMSQSpec;
import org.apache.druid.msq.indexing.MSQTuningConfig;
import org.apache.druid.msq.indexing.destination.TaskReportMSQDestination;
import org.apache.druid.msq.test.MSQTestBase;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchBuildAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchMergeAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchToQuantilePostAggregator;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchToQuantilePostAggregator;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.external.ExternalDataSource;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.planner.ColumnMapping;
import org.apache.druid.sql.calcite.planner.ColumnMappings;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Test;

/**
 * Tests of MSQ with functions from the "druid-datasketches" extension.
 */
public class MSQDataSketchesTest extends MSQTestBase
{
  @Test
  public void testHavingOnDsHll()
  {
    RowSignature resultSignature =
        RowSignature.builder()
                    .add("dim2", ColumnType.STRING)
                    .add("col", ColumnType.ofComplex("HLLSketchBuild"))
                    .build();

    GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource(CalciteTests.DATASOURCE1)
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setDimensions(dimensions(new DefaultDimensionSpec("dim2", "d0")))
                    .setAggregatorSpecs(
                        aggregators(
                            new HllSketchBuildAggregatorFactory("a0", "m1", 12, "HLL_4", null, false, true)
                        )
                    )
                    .setHavingSpec(having(expressionFilter(("(hll_sketch_estimate(\"a0\") > 1.0)"))))
                    .setContext(DEFAULT_MSQ_CONTEXT)
                    .build();

    testSelectQuery()
        .setSql("SELECT dim2, DS_HLL(m1) as col\n"
                + "FROM foo\n"
                + "GROUP BY dim2\n"
                + "HAVING HLL_SKETCH_ESTIMATE(col) > 1")
        .setExpectedMSQSpec(LegacyMSQSpec.builder()
                                   .query(query)
                                   .columnMappings(new ColumnMappings(ImmutableList.of(
                                       new ColumnMapping("d0", "dim2"),
                                       new ColumnMapping("a0", "col")
                                   )))
                                   .tuningConfig(MSQTuningConfig.defaultConfig())
                                   .destination(TaskReportMSQDestination.INSTANCE)
                                   .build())
        .setQueryContext(DEFAULT_MSQ_CONTEXT)
        .setExpectedRowSignature(resultSignature)
        .setExpectedResultRows(
            ImmutableList.of(
                new Object[]{null, "\"AgEHDAMIAgCOlN8Fp9xhBA==\""},
                new Object[]{"a", "\"AgEHDAMIAgALpZ0PPgu1BA==\""}
            )
        )
        .verifyResults();
  }

  @Test
  public void testEmptyHllSketch()
  {
    RowSignature resultSignature =
        RowSignature.builder()
                    .add("c", ColumnType.LONG)
                    .build();

    GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource(CalciteTests.DATASOURCE1)
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setAggregatorSpecs(
                        aggregators(
                            new FilteredAggregatorFactory(
                                new HllSketchBuildAggregatorFactory("a0", "dim2", 12, "HLL_4", null, true, true),
                                equality("dim1", "nonexistent", ColumnType.STRING),
                                "a0"
                            )
                        )
                    )
                    .setContext(DEFAULT_MSQ_CONTEXT)
                    .build();

    testSelectQuery()
        .setSql("SELECT APPROX_COUNT_DISTINCT_DS_HLL(dim2) FILTER(WHERE dim1 = 'nonexistent') AS c FROM druid.foo")
        .setExpectedMSQSpec(LegacyMSQSpec.builder()
                                   .query(query)
                                   .columnMappings(new ColumnMappings(ImmutableList.of(
                                       new ColumnMapping("a0", "c"))
                                   ))
                                   .tuningConfig(MSQTuningConfig.defaultConfig())
                                   .destination(TaskReportMSQDestination.INSTANCE)
                                   .build())
        .setQueryContext(DEFAULT_MSQ_CONTEXT)
        .setExpectedRowSignature(resultSignature)
        .setExpectedResultRows(
            ImmutableList.of(
                new Object[]{0L}
            )
        )
        .verifyResults();
  }

  @Test
  public void testQuantilesOnDecodedExternalSketches() throws JsonProcessingException
  {
    final InlineInputSource inputSource = new InlineInputSource(
        StringUtils.format(
            "{\"x\":\"%s\"}\n{\"x\":\"%s\"}\n",
            makeBase64QuantilesSketch(1, 2, 3),
            makeBase64QuantilesSketch(4, 5)
        )
    );

    final RowSignature resultSignature =
        RowSignature.builder()
                    .add("q1", ColumnType.DOUBLE)
                    .add("q2", ColumnType.DOUBLE)
                    .build();

    final GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource(
                        new ExternalDataSource(
                            inputSource,
                            new JsonInputFormat(null, null, null, null, null),
                            RowSignature.builder().add("x", ColumnType.STRING).build()
                        )
                    )
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setVirtualColumns(
                        expressionVirtualColumn(
                            "v0",
                            "complex_decode_base64('quantilesDoublesSketch',\"x\")",
                            DoublesSketchModule.TYPE
                        )
                    )
                    .setAggregatorSpecs(
                        aggregators(
                            new DoublesSketchAggregatorFactory("a0:agg", "v0", 128),
                            new DoublesSketchAggregatorFactory("a1", "v0", 128, null, false)
                        )
                    )
                    .setPostAggregatorSpecs(
                        new DoublesSketchToQuantilePostAggregator(
                            "a0",
                            new FieldAccessPostAggregator("a0:agg", "a0:agg"),
                            0.5f
                        ),
                        new DoublesSketchToQuantilePostAggregator(
                            "p1",
                            new FieldAccessPostAggregator("p0", "a1"),
                            0.5
                        )
                    )
                    .setContext(DEFAULT_MSQ_CONTEXT)
                    .build();

    testSelectQuery()
        .setSql(
            StringUtils.format(
                """
                    SELECT
                      APPROX_QUANTILE_DS(DECODE_BASE64_COMPLEX('quantilesDoublesSketch', x), 0.5) AS q1,
                      DS_GET_QUANTILE(DS_QUANTILES_SKETCH(DECODE_BASE64_COMPLEX('quantilesDoublesSketch', x)), 0.5) AS q2
                    FROM TABLE(EXTERN(
                      '%s',
                      '{"type": "json"}'
                    )) EXTEND (x VARCHAR)""",
                queryFramework().queryJsonMapper().writeValueAsString(inputSource)
            )
        )
        .setExpectedMSQSpec(LegacyMSQSpec.builder()
                                   .query(query)
                                   .columnMappings(new ColumnMappings(ImmutableList.of(
                                       new ColumnMapping("a0", "q1"),
                                       new ColumnMapping("p1", "q2")
                                   )))
                                   .tuningConfig(MSQTuningConfig.defaultConfig())
                                   .destination(TaskReportMSQDestination.INSTANCE)
                                   .build())
        .setQueryContext(DEFAULT_MSQ_CONTEXT)
        .setExpectedRowSignature(resultSignature)
        .setExpectedResultRows(ImmutableList.of(new Object[]{3.0, 3.0}))
        .verifyResults();
  }

  @Test
  public void testKllDoublesSketch()
  {
    final RowSignature resultSignature =
        RowSignature.builder()
                    .add("dim2", ColumnType.STRING)
                    .add("q", ColumnType.DOUBLE)
                    .build();

    final GroupByQuery query =
        GroupByQuery.builder()
                    .setDataSource(CalciteTests.DATASOURCE1)
                    .setInterval(querySegmentSpec(Filtration.eternity()))
                    .setGranularity(Granularities.ALL)
                    .setDimensions(new DefaultDimensionSpec("dim2", "d0", ColumnType.STRING))
                    .setAggregatorSpecs(
                        aggregators(new KllDoublesSketchAggregatorFactory("a0", "m1", null, null, false))
                    )
                    .setPostAggregatorSpecs(
                        new KllDoublesSketchToQuantilePostAggregator(
                            "p1",
                            new FieldAccessPostAggregator("p0", "a0"),
                            0.5
                        )
                    )
                    .setContext(DEFAULT_MSQ_CONTEXT)
                    .build();

    testSelectQuery()
        .setSql("SELECT dim2, DS_GET_QUANTILE(DS_KLL_DOUBLES_SKETCH(m1), 0.5) AS q FROM foo GROUP BY dim2")
        .setExpectedMSQSpec(LegacyMSQSpec.builder()
                                   .query(query)
                                   .columnMappings(new ColumnMappings(ImmutableList.of(
                                       new ColumnMapping("d0", "dim2"),
                                       new ColumnMapping("p1", "q")
                                   )))
                                   .tuningConfig(MSQTuningConfig.defaultConfig())
                                   .destination(TaskReportMSQDestination.INSTANCE)
                                   .build())
        .setQueryContext(DEFAULT_MSQ_CONTEXT)
        .setExpectedRowSignature(resultSignature)
        .setExpectedResultRows(
            ImmutableList.of(
                new Object[]{null, 2.0},
                new Object[]{"", 3.0},
                new Object[]{"a", 1.0},
                new Object[]{"abc", 5.0}
            )
        )
        .verifyResults();
  }

  @Test
  public void testInsertKllDoublesSketchWithRollup()
  {
    final RowSignature rowSignature =
        RowSignature.builder()
                    .add("__time", ColumnType.LONG)
                    .add("dim2", ColumnType.STRING)
                    .add("sketch", KllSketchModule.DOUBLES_TYPE)
                    .build();

    testIngestQuery()
        .setSql(
            """
                INSERT INTO foo1
                SELECT TIMESTAMP '2000-01-01' AS __time, dim2, DS_KLL_DOUBLES_SKETCH(m1) AS sketch
                FROM foo
                GROUP BY 1, 2
                PARTITIONED BY ALL"""
        )
        .setExpectedDataSource("foo1")
        .setQueryContext(QueryContexts.override(DEFAULT_MSQ_CONTEXT, ROLLUP_CONTEXT_PARAMS))
        .setExpectedRowSignature(rowSignature)
        .setExpectedSegments(ImmutableSet.of(SegmentId.of("foo1", Intervals.ETERNITY, "test", 0)))
        .setExpectedRollUp(true)
        .addExpectedAggregatorFactory(new KllDoublesSketchMergeAggregatorFactory("sketch", null, null, false))
        .setExpectedResultRows(
            ImmutableList.of(
                new Object[]{946684800000L, null, "2 values from 2.0 to 6.0"},
                new Object[]{946684800000L, "", "1 values from 3.0 to 3.0"},
                new Object[]{946684800000L, "a", "2 values from 1.0 to 4.0"},
                new Object[]{946684800000L, "abc", "1 values from 5.0 to 5.0"}
            )
        )
        .verifyResults();
  }

  @Override
  protected Object segmentToAssertionValueMapper(final Object value)
  {
    if (value instanceof KllDoublesSketch) {
      // KLL sketches do not implement equals.
      final KllDoublesSketch sketch = (KllDoublesSketch) value;
      return StringUtils.format(
          "%d values from %s to %s",
          sketch.getN(),
          sketch.getMinItem(),
          sketch.getMaxItem()
      );
    }
    return super.segmentToAssertionValueMapper(value);
  }

  private static String makeBase64QuantilesSketch(final double... values)
  {
    final UpdateDoublesSketch sketch = DoublesSketch.builder().setK(128).build();
    for (final double value : values) {
      sketch.update(value);
    }
    return StringUtils.encodeBase64String(sketch.toByteArray());
  }
}
