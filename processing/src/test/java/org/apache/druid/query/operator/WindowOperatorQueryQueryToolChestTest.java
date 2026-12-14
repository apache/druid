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

package org.apache.druid.query.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.DefaultGenericQueryMetricsFactory;
import org.apache.druid.query.Druids;
import org.apache.druid.query.FrameSignaturePair;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.ResultSerializationMode;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.DimFilters;
import org.apache.druid.query.operator.window.WindowOperatorFactory;
import org.apache.druid.query.operator.window.ranking.WindowRowNumberProcessor;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.TestRowsAndColumns;
import org.apache.druid.query.rowsandcols.column.IntArrayColumn;
import org.apache.druid.query.rowsandcols.semantic.DefaultFrameMaker;
import org.apache.druid.query.rowsandcols.semantic.FrameMaker;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class WindowOperatorQueryQueryToolChestTest extends InitializedNullHandlingTest
{

  private final WindowOperatorQueryQueryToolChest toolchest =
      new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance());

  /**
   * The scans of the merged rows limit the bytes that they materialize to the query's
   * {@code maxBytesMaterializedInWindow}, given here as a human-readable size.
   */
  @Test
  public void mergeResultsLimitsMaterializedBytesToQueryContext()
  {
    final RowSignature signature = RowSignature.builder().add("length", ColumnType.LONG).build();
    final int[] lengths = new int[1_000];
    for (int i = 0; i < lengths.length; i++) {
      lengths[i] = i;
    }
    final WindowOperatorQuery query = new WindowOperatorQuery(
        new QueryDataSource(
            Druids.newScanQueryBuilder()
                  .dataSource(new TableDataSource("test"))
                  .intervals(new LegacySegmentSpec(Intervals.ETERNITY))
                  .columns("length")
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                  .context(new HashMap<>())
                  .build()
        ),
        new LegacySegmentSpec(Intervals.ETERNITY),
        // A raw map, since the typed setter takes a number rather than a human-readable size.
        Map.of(QueryContextParameters.MAX_BYTES_MATERIALIZED_IN_WINDOW.getName(), "1KiB"),
        signature,
        ImmutableList.of(
            new ScanOperatorFactory(
                null,
                DimFilters.not(DimFilters.dimEquals("length", "-1")),
                null,
                List.of("length"),
                null,
                null
            )
        ),
        ImmutableList.of()
    );

    final ResourceLimitExceededException exception = Assertions.assertThrows(
        ResourceLimitExceededException.class,
        () -> toolchest.mergeResults(
            (queryPlus, responseContext) -> Sequences.simple(
                Collections.singletonList(
                    MapOfColumnsRowsAndColumns.fromMap(ImmutableMap.of("length", new IntArrayColumn(lengths)))
                )
            )
        ).run(QueryPlus.wrap(query)).toList()
    );
    Assertions.assertTrue(exception.getMessage().contains("1,024"), exception.getMessage());
  }

  @Test
  public void mergeResultsWithRowResultSerializationMode()
  {
    RowSignature inputSignature = RowSignature.builder()
                                              .add("length", ColumnType.LONG)
                                              .build();
    RowSignature outputSignature = RowSignature.builder()
                                               .addAll(inputSignature)
                                               .add("w0", ColumnType.LONG)
                                               .build();

    final WindowOperatorQuery query = new WindowOperatorQuery(
        new QueryDataSource(
            Druids.newScanQueryBuilder()
                  .dataSource(new TableDataSource("test"))
                  .intervals(new LegacySegmentSpec(Intervals.ETERNITY))
                  .columns("length")
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                  .context(new HashMap<>())
                  .build()
        ),
        new LegacySegmentSpec(Intervals.ETERNITY),
        new HashMap<>(),
        outputSignature,
        ImmutableList.of(
            new WindowOperatorFactory(new WindowRowNumberProcessor("w0"))
        ),
        ImmutableList.of()
    );
    List results = toolchest.mergeResults(
        (queryPlus, responseContext) -> Sequences.simple(
            Collections.singletonList(
                MapOfColumnsRowsAndColumns.fromMap(
                    ImmutableMap.of("length", new IntArrayColumn(new int[]{1, 5, 10}))
                )
            )
        )
    ).run(QueryPlus.wrap(query)).toList();

    Assertions.assertInstanceOf(Object[].class, results.get(0));
    Assertions.assertEquals(3, results.size());
    List<Object[]> expectedResults = ImmutableList.of(
        new Object[]{1, 1},
        new Object[]{5, 2},
        new Object[]{10, 3}
    );

    for (int i = 0; i < 3; ++i) {
      Assertions.assertArrayEquals(expectedResults.get(i), (Object[]) results.get(i));
    }
  }

  @Test
  public void testFrameResultsIncludeAllFramesOfOneBatch()
  {
    final int rowCount = 1_000;
    final DefaultFrameMaker maker = new DefaultFrameMaker(
        MapOfColumnsRowsAndColumns.builder().add("value", new long[rowCount]).build(),
        512
    );
    final TestRowsAndColumns batch = new TestRowsAndColumns().withAsImpl(FrameMaker.class, () -> maker);
    final WindowOperatorQuery query = new WindowOperatorQuery(
        new TableDataSource("test"),
        new LegacySegmentSpec(Intervals.ETERNITY),
        QueryContext.ofMap(QueryContextParameters.SERIALIZATION, ResultSerializationMode.FRAMES),
        maker.computeSignature(),
        List.of(),
        List.of()
    );
    final List<?> results = toolchest.mergeResults((queryPlus, responseContext) -> Sequences.of(batch))
                                      .run(QueryPlus.wrap(query))
                                      .toList();
    Assertions.assertTrue(results.size() > 1);
    int total = 0;
    for (final Object result : results) {
      final FrameSignaturePair pair = Assertions.assertInstanceOf(FrameSignaturePair.class, result);
      Assertions.assertEquals(query.getRowSignature(), pair.getRowSignature());
      total += pair.getFrame().numRows();
    }
    Assertions.assertEquals(rowCount, total);
  }

  @Test
  public void mergeResultsWithFrameResultSerializationMode()
  {
    RowSignature inputSignature = RowSignature.builder()
                                              .add("length", ColumnType.LONG)
                                              .build();
    RowSignature outputSignature = RowSignature.builder()
                                               .addAll(inputSignature)
                                               .add("w0", ColumnType.LONG)
                                               .build();

    final WindowOperatorQuery query = new WindowOperatorQuery(
        new QueryDataSource(
            Druids.newScanQueryBuilder()
                  .dataSource(new TableDataSource("test"))
                  .intervals(new LegacySegmentSpec(Intervals.ETERNITY))
                  .columns("length")
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                  .context(new HashMap<>())
                  .build()
        ),
        new LegacySegmentSpec(Intervals.ETERNITY),
        QueryContext.ofMap(QueryContextParameters.SERIALIZATION, ResultSerializationMode.FRAMES),
        outputSignature,
        ImmutableList.of(
            new WindowOperatorFactory(new WindowRowNumberProcessor("w0"))
        ),
        ImmutableList.of()
    );
    List results = toolchest.mergeResults(
        (queryPlus, responseContext) -> Sequences.simple(
            Collections.singletonList(
                MapOfColumnsRowsAndColumns.fromMap(
                    ImmutableMap.of("length", new IntArrayColumn(new int[]{1, 5, 10}))
                )
            )
        )
    ).run(QueryPlus.wrap(query)).toList();

    Assertions.assertInstanceOf(FrameSignaturePair.class, results.get(0));
    Assertions.assertEquals(1, results.size());

    FrameReader reader = FrameReader.create(((FrameSignaturePair) results.get(0)).getRowSignature());
    List<List<Object>> resultRows = FrameTestUtil.readRowsFromCursorFactory(
        reader.makeCursorFactory(((FrameSignaturePair) results.get(0)).getFrame())
    ).toList();

    List<List<Object>> expectedResults = ImmutableList.of(
        ImmutableList.of(1L, 1L),
        ImmutableList.of(5L, 2L),
        ImmutableList.of(10L, 3L)
    );
    Assertions.assertEquals(expectedResults, resultRows);
  }
}
