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

package org.apache.druid.query.aggregation.exact.count.bitmap32.sql;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.error.DruidException;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountMergeAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap32.RoaringBitmap32Counter;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.sql.calcite.util.SqlTestFramework.StandardComponentSupplier;
import org.apache.druid.sql.calcite.util.TestDataBuilder;
import org.apache.druid.sql.calcite.util.datasets.TestDataSet;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@SqlTestFrameworkConfig.ComponentSupplier(Bitmap32ExactCountSqlAggregatorTest.Bitmap32ExactCountSqlAggComponentSupplier.class)
public class Bitmap32ExactCountSqlAggregatorTest extends BaseCalciteQueryTest
{
  private static final String DATA_SOURCE = "numfoo";
  private static final String ROLLUP_DATA_SOURCE = "rolled_up";

  /**
   * Rows of the rollup data source, as the value of dim and the value of v, which is null for some rows.
   * All rows have the same timestamp, so the rows of one dim value are rolled up into one row.
   * Group a has duplicates and a null, group b only has nulls, group c has a null and a duplicate,
   * and group d has the ends of the 32 bit range.
   */
  private static final Object[][] ROLLUP_ROWS = {
      {"a", 1L}, {"b", null}, {"c", null},
      {"a", 2L}, {"d", (long) Integer.MAX_VALUE}, {"a", 2L},
      {"c", 5L}, {"a", null}, {"d", (long) Integer.MIN_VALUE},
      {"b", null}, {"a", 3L}, {"d", 0L},
      {"c", 5L}, {"d", -1L}, {"a", 1L}
  };

  public static class Bitmap32ExactCountSqlAggComponentSupplier extends StandardComponentSupplier
  {
    public Bitmap32ExactCountSqlAggComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(super.getCoreModule(), new Bitmap32ExactCountModule());
    }

    @Override
    public SpecificSegmentsQuerySegmentWalker addSegmentsToWalker(
        SpecificSegmentsQuerySegmentWalker walker,
        ObjectMapper jsonMapper
    )
    {
      Bitmap32ExactCountModule.registerSerde();
      final QueryableIndex index =
          IndexBuilder.create(jsonMapper)
                      .tmpDir(tempDirProducer.newTempFolder())
                      .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
                      .schema(
                          IncrementalIndexSchema.builder()
                                                .withDimensionsSpec(TestDataSet.NUMFOO.getInputRowSchema()
                                                                                      .getDimensionsSpec())
                                                .withMetrics(
                                                    new Bitmap32ExactCountBuildAggregatorFactory(
                                                        "unique_m1_values",
                                                        "m1"
                                                    ),
                                                    new HyperUniquesAggregatorFactory(
                                                        "hyper_unique_m1",
                                                        "m1"
                                                    )
                                                )
                                                .withRollup(false)
                                                .build()
                      )
                      .rows(TestDataBuilder.ROWS1_WITH_NUMERIC_DIMS)
                      .buildMMappedIndex();

      walker.add(
          DataSegment.builder(SegmentId.of(DATA_SOURCE, index.getDataInterval(), "1", 0))
                     .shardSpec(new LinearShardSpec(0))
                     .size(0)
                     .build(),
          index
      );

      // persisted every 3 rows, and the persisted indexes merged into one segment,
      // which reads their counters back and folds them with the merge aggregator
      final QueryableIndex rollupIndex =
          IndexBuilder.create(jsonMapper)
                      .tmpDir(tempDirProducer.newTempFolder())
                      .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
                      .schema(
                          IncrementalIndexSchema.builder()
                                                .withDimensionsSpec(
                                                    DimensionsSpec.builder()
                                                                  .setDimensions(
                                                                      ImmutableList.of(new StringDimensionSchema("dim"))
                                                                  )
                                                                  .build()
                                                )
                                                .withMetrics(
                                                    new Bitmap32ExactCountBuildAggregatorFactory("unique_v", "v")
                                                )
                                                .withRollup(true)
                                                .build()
                      )
                      .intermediaryPersistSize(3)
                      .rows(rollupRows())
                      .buildMMappedMergedIndex();

      return walker.add(
          DataSegment.builder(SegmentId.of(ROLLUP_DATA_SOURCE, rollupIndex.getDataInterval(), "1", 0))
                     .shardSpec(new LinearShardSpec(0))
                     .size(0)
                     .build(),
          rollupIndex
      );
    }

    private static List<InputRow> rollupRows()
    {
      final List<InputRow> rows = new ArrayList<>();
      for (final Object[] row : ROLLUP_ROWS) {
        final Map<String, Object> event = new HashMap<>();
        event.put("dim", row[0]);
        event.put("v", row[1]);
        rows.add(new MapBasedInputRow(DateTimes.of("2000-01-01"), ImmutableList.of("dim"), event));
      }
      return rows;
    }
  }

  @Test
  public void testExactCountOnStringColumnTypeThrowsError()
  {
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            "SELECT BITMAP32_EXACT_COUNT(dim1) FROM " + DATA_SOURCE,
            ImmutableList.of(),
            ImmutableList.of()
        )
    );

    Assertions.assertTrue(e.getMessage().contains("Aggregation [BITMAP32_EXACT_COUNT] does not support type [STRING]"));
  }

  /**
   * FLOAT and DOUBLE columns are accepted, and their values are read as longs, which drops the fractional part.
   * dbl1 has 1.0, 1.7 and 0.0, and f1 has 1.0, 0.1 and 0.0, so both count 2 distinct values.
   */
  @Test
  public void testExactCountOnFloatingPointColumns()
  {
    testQuery(
        "SELECT BITMAP32_EXACT_COUNT(dbl1), BITMAP32_EXACT_COUNT(f1) FROM " + DATA_SOURCE,
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(DATA_SOURCE)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(
                      ImmutableList.of(
                          new Bitmap32ExactCountBuildAggregatorFactory("a0", "dbl1"),
                          new Bitmap32ExactCountBuildAggregatorFactory("a1", "f1")
                      )
                  )
                  .context(Collections.emptyMap())
                  .build()
        ),
        ImmutableList.of(new Object[]{2L, 2L})
    );
  }

  @Test
  public void testExactCountOnHyperUniqueColumnTypeThrowsError()
  {
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            "SELECT BITMAP32_EXACT_COUNT(hyper_unique_m1) FROM " + DATA_SOURCE,
            ImmutableList.of(),
            ImmutableList.of()
        )
    );

    Assertions.assertTrue(e.getMessage().contains(
        "Cannot apply 'BITMAP32_EXACT_COUNT' to arguments of type 'BITMAP32_EXACT_COUNT(<COMPLEX<HYPERUNIQUE>>)'"));
  }

  @Test
  public void testExactCountOnNonNumericStringLiteralThrowsError()
  {
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            "SELECT BITMAP32_EXACT_COUNT('abc') FROM " + DATA_SOURCE,
            ImmutableList.of(),
            ImmutableList.of()
        )
    );

    Assertions.assertTrue(e.getMessage().contains(
        "Function [BITMAP32_EXACT_COUNT] argument [1] must be numeric, got string literal ['abc']"));
  }

  @Test
  public void testExactCountOnPreAggregatedColumn()
  {
    String sql = "SELECT BITMAP32_EXACT_COUNT(unique_m1_values) FROM " + DATA_SOURCE;
    testQuery(
        sql,
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(DATA_SOURCE)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(
                      ImmutableList.of(
                          new Bitmap32ExactCountMergeAggregatorFactory(
                              "a0",
                              "unique_m1_values"
                          )
                      )
                  )
                  .context(Collections.emptyMap())
                  .build()
        ),
        ImmutableList.of(
            new Object[]{6L} // m1 string inputs: "1.0"-"6.0" are 6 unique values
        )
    );
  }

  @Test
  public void testExactCountOnBitmapExpression()
  {
    final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
    counter.add(1);
    counter.add(2);
    counter.add(3);
    final String base64 = StringUtils.encodeBase64String(counter.toByteBuffer().array());
    final String base64Value = DruidExpression.stringLiteral(base64);

    // The argument is a bitmap expression, not a direct column, so it is materialized as
    // virtual column v0 for the merge aggregator. Every row contributes the same bitmap
    // with values 1, 2 and 3, so the exact count is 3.
    testQuery(
        "SELECT BITMAP32_EXACT_COUNT(DECODE_BASE64_COMPLEX('Bitmap32ExactCountMerge', '"
        + base64
        + "')) FROM " + DATA_SOURCE,
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(DATA_SOURCE)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .virtualColumns(
                      expressionVirtualColumn(
                          "v0",
                          StringUtils.format(
                              "complex_decode_base64('Bitmap32ExactCountMerge',%s)",
                              base64Value
                          ),
                          Bitmap32ExactCountMergeAggregatorFactory.TYPE
                      )
                  )
                  .aggregators(
                      ImmutableList.of(
                          new Bitmap32ExactCountMergeAggregatorFactory(
                              "a0",
                              "v0"
                          )
                      )
                  )
                  .context(Collections.emptyMap())
                  .build()
        ),
        ImmutableList.of(
            new Object[]{3L}
        )
    );
  }

  @Test
  public void testExactCountWithGroupBy()
  {
    String sql = "SELECT __time, BITMAP32_EXACT_COUNT(l1) FROM " + DATA_SOURCE + " "
                 + "GROUP BY __time "
                 + "ORDER BY __time";
    testQuery(
        sql,
        ImmutableList.of(
            GroupByQuery.builder()
                        .setDataSource(DATA_SOURCE)
                        .setInterval(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                        .setGranularity(Granularities.ALL)
                        .setDimensions(ImmutableList.of(new DefaultDimensionSpec("__time", "d0", ColumnType.LONG)))
                        .setAggregatorSpecs(
                            ImmutableList.of(
                                new Bitmap32ExactCountBuildAggregatorFactory("a0", "l1")
                            )
                        )
                        .setContext(Collections.emptyMap())
                        .build()
        ),
        ImmutableList.of(
            new Object[]{946684800000L, 1L}, // 2000-01-01, l1=7L
            new Object[]{946771200000L, 1L}, // 2000-01-02, l1=325323L
            new Object[]{946857600000L, 1L}, // 2000-01-03, l1=0L
            new Object[]{978307200000L, 0L}, // 2001-01-01, l1 is null
            new Object[]{978393600000L, 0L}, // 2001-01-02, l1 is null
            new Object[]{978480000000L, 0L}  // 2001-01-03, l1 is null
        )
    );
  }

  @Test
  public void testExactCountOnPreAggregatedWithGroupBy()
  {
    String sql = "SELECT __time, BITMAP32_EXACT_COUNT(unique_m1_values) FROM " + DATA_SOURCE + " "
                 + "GROUP BY __time "
                 + "ORDER BY __time";

    testQuery(
        sql,
        ImmutableList.of(
            GroupByQuery.builder()
                        .setDataSource(DATA_SOURCE)
                        .setInterval(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                        .setGranularity(Granularities.ALL)
                        .setDimensions(ImmutableList.of(new DefaultDimensionSpec("__time", "d0", ColumnType.LONG)))
                        .setAggregatorSpecs(
                            ImmutableList.of(
                                new Bitmap32ExactCountMergeAggregatorFactory("a0", "unique_m1_values")
                            )
                        )
                        .setContext(Collections.emptyMap())
                        .build()
        ),
        ImmutableList.of(
            new Object[]{946684800000L, 1L}, // 2000-01-01, m1="1.0"
            new Object[]{946771200000L, 1L}, // 2000-01-02, m1="2.0"
            new Object[]{946857600000L, 1L}, // 2000-01-03, m1="3.0"
            new Object[]{978307200000L, 1L}, // 2001-01-01, m1="4.0"
            new Object[]{978393600000L, 1L}, // 2001-01-02, m1="5.0"
            new Object[]{978480000000L, 1L}  // 2001-01-03, m1="6.0"
        )
    );
  }

  /**
   * The counters of a rolled up segment that was merged from several persists have the exact counts.
   * Group b only has nulls, so its stored counter is empty, and is read back as an empty counter.
   */
  @Test
  public void testExactCountOnRolledUpSegmentMergedFromPersists()
  {
    testQuery(
        "SELECT dim, BITMAP32_EXACT_COUNT(unique_v) FROM " + ROLLUP_DATA_SOURCE + " GROUP BY dim",
        ImmutableList.of(
            GroupByQuery.builder()
                        .setDataSource(ROLLUP_DATA_SOURCE)
                        .setInterval(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                        .setGranularity(Granularities.ALL)
                        .setDimensions(ImmutableList.of(new DefaultDimensionSpec("dim", "d0")))
                        .setAggregatorSpecs(
                            ImmutableList.of(new Bitmap32ExactCountMergeAggregatorFactory("a0", "unique_v"))
                        )
                        .setContext(Collections.emptyMap())
                        .build()
        ),
        ImmutableList.of(
            new Object[]{"a", 3L}, // 1, 2 and 3
            new Object[]{"b", 0L},
            new Object[]{"c", 1L}, // 5
            new Object[]{"d", 4L}  // Integer.MAX_VALUE, Integer.MIN_VALUE, 0 and -1
        )
    );
  }

  /**
   * The tests below cover vectorized paths that the tests above do not reach.
   * Each runs in every vectorize mode, and with vectorize=force it fails if the query does not vectorize.
   * The numfoo rows have l1 = 7, 325323, 0, null, null, null and dim1 = "", "10.1", "2", "1", "def", "abc".
   * The tests use a vector size of 2, so the rows are read as the vectors [r0, r1], [r2, r3] and [r4, r5].
   * <p>
   * In the first test the [r2, r3] vector spans both years, so the 2001 bucket starts in the middle of a vector.
   * Timeseries also initializes position 0 again for every bucket.
   */
  @Test
  public void testExactCountOnTimeseriesWithMultipleBuckets()
  {
    testBuilder()
        .sql(
            "SELECT FLOOR(__time TO YEAR), BITMAP32_EXACT_COUNT(l1), BITMAP32_EXACT_COUNT(unique_m1_values) "
            + "FROM " + DATA_SOURCE + " "
            + "GROUP BY 1"
        )
        // 2000: l1 = 7, 325323, 0 and m1 = 1, 2, 3; 2001: l1 is null and m1 = 4, 5, 6
        .expectedResults(
            ImmutableList.of(
                new Object[]{946684800000L, 3L, 3L},
                new Object[]{978307200000L, 0L, 3L}
            )
        )
        .run();
  }

  /**
   * A filtered aggregator passes the matching rows of a vector to the aggregator.
   * Only r3 has dim1 = '1', and its l1 is null, so the build count is 0.
   * Reading the row at the index of the match instead, r2 with l1 = 0, would count 1.
   * The two aggregators have different filters, so the filters are not moved to the query.
   */
  @Test
  public void testExactCountWithFilter()
  {
    testBuilder()
        .sql(
            "SELECT "
            + "BITMAP32_EXACT_COUNT(l1) FILTER (WHERE dim1 = '1'), "
            + "BITMAP32_EXACT_COUNT(unique_m1_values) FILTER (WHERE l1 IS NOT NULL) "
            + "FROM " + DATA_SOURCE
        )
        // m1 of rows with a non null l1: 1, 2, 3
        .expectedResults(ImmutableList.of(new Object[]{0L, 3L}))
        .run();
  }

  @Test
  public void testExactCountOnExpression()
  {
    testBuilder()
        .sql("SELECT BITMAP32_EXACT_COUNT(l1 + 1) FROM " + DATA_SOURCE)
        // 8, 325324 and 1; null stays null and is not counted
        .expectedResults(ImmutableList.of(new Object[]{3L}))
        .run();
  }

  /**
   * The smallest initial hash table holds only a couple of groups, so the six groups make it grow.
   * Growth relocates every group into a new buffer, which the aggregator state must follow.
   */
  @Test
  public void testExactCountGroupByWithHashTableGrowth()
  {
    testBuilder()
        .sql(
            "SELECT __time, BITMAP32_EXACT_COUNT(l1), BITMAP32_EXACT_COUNT(unique_m1_values) FROM " + DATA_SOURCE + " "
            + "GROUP BY __time "
            + "ORDER BY __time"
        )
        .queryContext(ImmutableMap.of("bufferGrouperInitialBuckets", 4))
        .expectedResults(
            ImmutableList.of(
                new Object[]{946684800000L, 1L, 1L},
                new Object[]{946771200000L, 1L, 1L},
                new Object[]{946857600000L, 1L, 1L},
                new Object[]{978307200000L, 0L, 1L},
                new Object[]{978393600000L, 0L, 1L},
                new Object[]{978480000000L, 0L, 1L}
            )
        )
        .run();
  }
}
