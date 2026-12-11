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
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.rowsandcols.LazilyDecoratedRowsAndColumns;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.FrameRowsAndColumns;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;

public class WindowOperatorQueryQueryRunnerFactoryTest
{
  /**
   * The merged results return materialized rows as their frames, which are several if the rows don't fit in one, in
   * order, so each frame can be sent on its own.
   */
  @Test
  public void testMergedResultsReturnRowsAsTheirFrames()
  {
    final Object[][] values = new Object[1_000][];
    for (int i = 0; i < values.length; i++) {
      values[i] = new Object[]{"value" + i};
    }
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(
        values,
        RowSignature.builder().add("value", ColumnType.STRING).build()
    );
    final LazilyDecoratedRowsAndColumns decorated =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(900), null, null, 4_096L);
    final QueryRunner<RowsAndColumns> runner = (queryPlus, responseContext) -> Sequences.simple(List.of(decorated));

    final WindowOperatorQueryQueryRunnerFactory factory = new WindowOperatorQueryQueryRunnerFactory(
        new WindowOperatorQueryQueryToolChest(DefaultGenericQueryMetricsFactory.instance())
    );
    final List<RowsAndColumns> results =
        factory.mergeRunners(null, List.of(runner)).run(QueryPlus.wrap(query())).toList();

    Assertions.assertTrue(results.size() > 1, "frames: " + results.size());
    int numRows = 0;
    for (final RowsAndColumns result : results) {
      Assertions.assertInstanceOf(ColumnBasedFrameRowsAndColumns.class, result);
      Assertions.assertNotNull(result.as(FrameRowsAndColumns.class));
      Assertions.assertEquals("value" + numRows, result.findColumn("value").toAccessor().getObject(0));
      numRows += result.numRows();
    }
    Assertions.assertEquals(900, numRows);
  }

  private static WindowOperatorQuery query()
  {
    final RowSignature signature = RowSignature.builder().add("value", ColumnType.STRING).build();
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
        signature,
        List.of(),
        List.of()
    );
  }
}
