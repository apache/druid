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

package org.apache.druid.query.aggregation.exact.count.bitmap64.sql;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.error.DruidException;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountMergeAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap64.RoaringBitmap64Counter;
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

import java.util.Collections;

@SqlTestFrameworkConfig.ComponentSupplier(Bitmap64ExactCountSqlAggregatorTest.Bitmap64ExactCountSqlAggComponentSupplier.class)
public class Bitmap64ExactCountSqlAggregatorTest extends BaseCalciteQueryTest
{
  private static final String DATA_SOURCE = "numfoo";

  public static class Bitmap64ExactCountSqlAggComponentSupplier extends StandardComponentSupplier
  {
    public Bitmap64ExactCountSqlAggComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(super.getCoreModule(), new Bitmap64ExactCountModule());
    }

    @Override
    public SpecificSegmentsQuerySegmentWalker addSegmentsToWalker(
        SpecificSegmentsQuerySegmentWalker walker,
        ObjectMapper jsonMapper
    )
    {
      Bitmap64ExactCountModule.registerSerde();
      final QueryableIndex index =
          IndexBuilder.create(jsonMapper)
                      .tmpDir(tempDirProducer.newTempFolder())
                      .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
                      .schema(
                          IncrementalIndexSchema.builder()
                                                .withDimensionsSpec(TestDataSet.NUMFOO.getInputRowSchema()
                                                                                      .getDimensionsSpec())
                                                .withMetrics(
                                                    new Bitmap64ExactCountBuildAggregatorFactory(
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

      return walker.add(
          DataSegment.builder(SegmentId.of(DATA_SOURCE, index.getDataInterval(), "1", 0))
                     .shardSpec(new LinearShardSpec(0))
                     .size(0)
                     .build(),
          index
      );
    }
  }

  @Test
  public void testExactCountOnStringColumnTypeThrowsError()
  {
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            "SELECT BITMAP64_EXACT_COUNT(dim1) FROM " + DATA_SOURCE,
            ImmutableList.of(),
            ImmutableList.of()
        )
    );

    Assertions.assertTrue(e.getMessage().contains("Aggregation [BITMAP64_EXACT_COUNT] does not support type [STRING]"));
  }

  @Test
  public void testExactCountOnHyperUniqueColumnTypeThrowsError()
  {
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            "SELECT BITMAP64_EXACT_COUNT(hyper_unique_m1) FROM " + DATA_SOURCE,
            ImmutableList.of(),
            ImmutableList.of()
        )
    );

    Assertions.assertTrue(e.getMessage().contains(
        "Cannot apply 'BITMAP64_EXACT_COUNT' to arguments of type 'BITMAP64_EXACT_COUNT(<COMPLEX<HYPERUNIQUE>>)'"));
  }

  @Test
  public void testExactCountOnNonNumericStringLiteralThrowsError()
  {
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> testQuery(
            "SELECT BITMAP64_EXACT_COUNT('abc') FROM " + DATA_SOURCE,
            ImmutableList.of(),
            ImmutableList.of()
        )
    );

    Assertions.assertTrue(e.getMessage().contains(
        "Function [BITMAP64_EXACT_COUNT] argument [1] must be numeric, got string literal ['abc']"));
  }

  @Test
  public void testExactCountOnPreAggregatedColumn()
  {
    String sql = "SELECT BITMAP64_EXACT_COUNT(unique_m1_values) FROM " + DATA_SOURCE;
    testQuery(
        sql,
        ImmutableList.of(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(DATA_SOURCE)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(
                      ImmutableList.of(
                          new Bitmap64ExactCountMergeAggregatorFactory(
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
    final RoaringBitmap64Counter counter = new RoaringBitmap64Counter();
    counter.add(1);
    counter.add(2);
    counter.add(3);
    final String base64 = StringUtils.encodeBase64String(counter.toByteBuffer().array());
    final String base64Value = DruidExpression.stringLiteral(base64);

    // The argument is a bitmap expression, not a direct column, so it is materialized as
    // virtual column v0 for the merge aggregator. Every row contributes the same bitmap
    // with values 1, 2 and 3, so the exact count is 3.
    testQuery(
        "SELECT BITMAP64_EXACT_COUNT(DECODE_BASE64_COMPLEX('Bitmap64ExactCountMerge', '"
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
                              "complex_decode_base64('Bitmap64ExactCountMerge',%s)",
                              base64Value
                          ),
                          Bitmap64ExactCountMergeAggregatorFactory.TYPE
                      )
                  )
                  .aggregators(
                      ImmutableList.of(
                          new Bitmap64ExactCountMergeAggregatorFactory(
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
    String sql = "SELECT __time, BITMAP64_EXACT_COUNT(l1) FROM " + DATA_SOURCE + " "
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
                                new Bitmap64ExactCountBuildAggregatorFactory("a0", "l1")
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
    String sql = "SELECT __time, BITMAP64_EXACT_COUNT(unique_m1_values) FROM " + DATA_SOURCE + " "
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
                                new Bitmap64ExactCountMergeAggregatorFactory("a0", "unique_m1_values")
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
            "SELECT FLOOR(__time TO YEAR), BITMAP64_EXACT_COUNT(l1), BITMAP64_EXACT_COUNT(unique_m1_values) "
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
            + "BITMAP64_EXACT_COUNT(l1) FILTER (WHERE dim1 = '1'), "
            + "BITMAP64_EXACT_COUNT(unique_m1_values) FILTER (WHERE l1 IS NOT NULL) "
            + "FROM " + DATA_SOURCE
        )
        // m1 of rows with a non null l1: 1, 2, 3
        .expectedResults(ImmutableList.of(new Object[]{0L, 3L}))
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
            "SELECT __time, BITMAP64_EXACT_COUNT(l1), BITMAP64_EXACT_COUNT(unique_m1_values) FROM " + DATA_SOURCE + " "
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

  @Test
  public void testExactCountOnLongValuesOutside32Bit()
  {
    testBuilder()
        .sql("SELECT BITMAP64_EXACT_COUNT(CASE WHEN dim1 = '' THEN 4294967296 ELSE 0 END) FROM " + DATA_SOURCE)
        // 2^32 and 0 are distinct, but both would be 0 if the values were cut down to 32 bits
        .expectedResults(ImmutableList.of(new Object[]{2L}))
        .run();
  }
}
