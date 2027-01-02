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

import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.query.DefaultGenericQueryMetricsFactory;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.operator.window.WindowOperatorFactory;
import org.apache.druid.query.operator.window.ranking.WindowRowNumberProcessor;
import org.apache.druid.query.rowsandcols.LazilyDecoratedRowsAndColumns;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.ArrayListSegment;
import org.apache.druid.segment.FilteredSegment;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

public class WindowOperatorQueryQueryRunnerFactoryTest
{
  private static final RowSignature SIGNATURE = RowSignature.builder().add("value", ColumnType.STRING).build();

  /**
   * The merged results keep materialized rows that don't fit in one frame as one {@link RowsAndColumns}.
   * Window operators partition each {@link RowsAndColumns} on their own, so a window over all the rows, such as
   * {@code ROW_NUMBER() OVER ()}, would otherwise restart at each frame.
   */
  @Test
  public void testMergedResultsKeepRowsInSeveralFramesTogether()
  {
    final Object[][] values = new Object[1_000][];
    for (int i = 0; i < values.length; i++) {
      values[i] = new Object[]{"value" + i};
    }
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(
        values,
        SIGNATURE
    );
    final LazilyDecoratedRowsAndColumns decorated =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(900), null, null, 4_096L);
    final QueryRunner<RowsAndColumns> runner = (queryPlus, responseContext) -> Sequences.simple(List.of(decorated));

    final WindowOperatorQueryQueryRunnerFactory factory = new WindowOperatorQueryQueryRunnerFactory(
        new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance())
    );
    final List<RowsAndColumns> results =
        factory.mergeRunners(null, List.of(runner)).run(QueryPlus.wrap(query())).toList();
    Assertions.assertNull(decorated.toFrameRowsAndColumns(), "the rows should take several frames");
    Assertions.assertEquals(1, results.size());

    final Operator window = new WindowOperatorFactory(new WindowRowNumberProcessor("rowNumber")).wrap(
        new NaivePartitioningOperatorFactory(List.of()).wrap(new SequenceOperator(Sequences.simple(results)))
    );
    final List<RowsAndColumns> windowed = new OperatorSequence(() -> window).toList();
    Assertions.assertEquals(1, windowed.size());
    final ColumnAccessor rowNumbers = windowed.get(0).findColumn("rowNumber").toAccessor();
    Assertions.assertEquals(900, rowNumbers.numRows());
    Assertions.assertEquals(900, rowNumbers.getInt(899));
  }

  @Test
  public void testImplicitScansRespectMaterializationLimit()
  {
    final ArrayListSegment<String> segment = new ArrayListSegment<>(
        new ArrayList<>(List.of("x".repeat(2_000))),
        column -> row -> "value".equals(column) ? row : null,
        SIGNATURE
    );
    assertLimited(segment, Intervals.utc(0, 1));
    assertLimited(new FilteredSegment(segment, null), Intervals.ETERNITY);
  }

  private static void assertLimited(final Segment segment, final Interval interval)
  {
    final WindowOperatorQueryQueryToolChest toolChest =
        new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance());
    final WindowOperatorQueryQueryRunnerFactory factory = new WindowOperatorQueryQueryRunnerFactory(toolChest);
    final WindowOperatorQuery query = new WindowOperatorQuery(
        new TableDataSource("test"),
        new LegacySegmentSpec(interval),
        QueryContext.ofMap(QueryContextParameters.MAX_BYTES_MATERIALIZED_IN_WINDOW, 1_024L),
        SIGNATURE,
        List.of(),
        List.of()
    );
    final QueryRunner<RowsAndColumns> runner = factory.mergeRunners(null, List.of(factory.createRunner(segment)));
    final ResourceLimitExceededException e = Assertions.assertThrows(
        ResourceLimitExceededException.class,
        () -> toolChest.mergeResults(runner).run(QueryPlus.wrap(query)).toList()
    );
    Assertions.assertTrue(e.getMessage().contains("maxBytesMaterializedInWindow"), e.getMessage());
  }

  private static WindowOperatorQuery query()
  {
    return new WindowOperatorQuery(
        new QueryDataSource(
            Druids.newScanQueryBuilder()
                  .dataSource(new TableDataSource("test"))
                  .intervals(new LegacySegmentSpec(Intervals.ETERNITY))
                  .columns("value")
                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                  .context(new HashMap<>())
                  .build()
        ),
        new LegacySegmentSpec(Intervals.ETERNITY),
        new HashMap<>(),
        SIGNATURE,
        List.of(),
        List.of()
    );
  }
}
