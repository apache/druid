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

package org.apache.druid.server.system.table;

import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.NaiveSortOperatorFactory;
import org.apache.druid.query.operator.OffsetLimit;
import org.apache.druid.query.operator.Operator;
import org.apache.druid.query.operator.OperatorSequence;
import org.apache.druid.query.operator.ScanOperatorFactory;
import org.apache.druid.query.operator.SegmentToRowsAndColumnsOperator;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Window queries read a system table as {@link RowsAndColumns} through the leaf scan of the query.
 */
public class SystemTableRowsAndColumnsTest
{
  private static final DimFilter ON_DATASOURCE = new EqualityFilter("datasource", ColumnType.STRING, "allowed", null);
  private static final DimFilter ON_TASK_ID = new EqualityFilter("task_id", ColumnType.STRING, "task2", null);

  @BeforeAll
  public static void setUpClass()
  {
    ExpressionProcessing.initializeForTests();
  }

  /**
   * The leaf scan's filter on a pushdown column reaches the provider, and the provider builds only the columns that
   * the scan projects and filters on.
   */
  @Test
  public void testPushesFilterAndColumnsToProvider()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();

    final List<Object> taskIds = readTaskIds(segment(provider, SystemTableAccess.ALL_ROWS), ON_DATASOURCE);

    Assertions.assertEquals(List.of("task1"), taskIds);
    Assertions.assertEquals(1, provider.filters.size());
    Assertions.assertTrue(provider.columns.isRead("task_id"));
    Assertions.assertTrue(provider.columns.isRead("datasource"));
  }

  /**
   * A filter on a column that the provider can't filter on still applies to the rows.
   */
  @Test
  public void testAppliesFilterOnOtherColumns()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();

    final List<Object> taskIds = readTaskIds(segment(provider, SystemTableAccess.ALL_ROWS), ON_TASK_ID);

    Assertions.assertEquals(List.of("task2"), taskIds);
    Assertions.assertEquals(List.of(), provider.filters);
  }

  /**
   * Without a filter, the provider builds only the columns that the scan projects.
   */
  @Test
  public void testReadsOnlyProjectedColumns()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();

    final Segment segment = new SystemTableSegment(
        provider,
        SystemTableCursorFactoryTest.SIGNATURE,
        Set.of(),
        SystemTableAccess.ALL_ROWS,
        null
    );

    final List<Object> taskIds = readTaskIds(segment, null);

    Assertions.assertEquals(List.of("task1", "task2"), taskIds);
    Assertions.assertEquals(List.of(), provider.filters);
    Assertions.assertTrue(provider.columns.isRead("task_id"));
    Assertions.assertFalse(provider.columns.isRead("datasource"));
  }

  /**
   * A window query copies the decorated rows of each segment into a frame before it merges them.
   * Rows that are filtered and projected as they're read are already what the scan returns, so they aren't decorated.
   * Copying a large system table into a frame can exceed the frame's capacity.
   */
  @Test
  public void testFilteredAndProjectedRowsArentDecorated()
  {
    final Operator operator = new ScanOperatorFactory(
        null,
        new EqualityFilter("datasource", ColumnType.STRING, "allowed", null),
        null,
        List.of("task_id"),
        null,
        null
    ).wrap(
        new SegmentToRowsAndColumnsOperator(
            segment(new SystemTableCursorFactoryTest.RecordingProvider(), SystemTableAccess.ALL_ROWS)
        )
    );
    final List<RowsAndColumns> results = new OperatorSequence(() -> operator).toList();

    Assertions.assertEquals(1, results.size());
    Assertions.assertInstanceOf(SystemTableRowsAndColumns.class, results.get(0));
    Assertions.assertEquals(List.of("task_id"), List.copyOf(results.get(0).getColumnNames()));
    Assertions.assertNull(results.get(0).findColumn("datasource"));
    Assertions.assertEquals(List.of("task1"), taskIds(results));
  }

  /**
   * The rows still go through the caller's access, whether the scan is filtered or not.
   */
  @Test
  public void testAppliesAccess()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> !"allowed".equals(row[0]));

    Assertions.assertEquals(
        List.of("task2"),
        readTaskIds(segment(new SystemTableCursorFactoryTest.RecordingProvider(), access), null)
    );
    Assertions.assertEquals(
        List.of(),
        readTaskIds(segment(new SystemTableCursorFactoryTest.RecordingProvider(), access), ON_DATASOURCE)
    );
  }

  /**
   * The leaf scan's filter reads masked values, and a filter on a masked column isn't pushed down, since the provider
   * would filter on the real values.
   * Here the access reads the real datasource to authorize rows, and masks it.
   */
  @Test
  public void testFiltersOnMaskedValues()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]), Map.of("datasource", "hidden"));

    Assertions.assertEquals(List.of(), readTaskIds(segment(provider, access), ON_DATASOURCE));
    Assertions.assertEquals(List.of(), provider.filters);
    Assertions.assertEquals(
        List.of("task1"),
        readTaskIds(segment(provider, access), new EqualityFilter("datasource", ColumnType.STRING, "hidden", null))
    );
  }

  /**
   * The leaf scan's offset and limit apply to the rows that match its filter.
   */
  @Test
  public void testAppliesOffsetAndLimit()
  {
    final Operator operator = new ScanOperatorFactory(
        null,
        null,
        new OffsetLimit(1, 1),
        List.of("task_id"),
        null,
        null
    ).wrap(new SegmentToRowsAndColumnsOperator(
        segment(new SystemTableCursorFactoryTest.RecordingProvider(), SystemTableAccess.ALL_ROWS)
    ));

    Assertions.assertEquals(List.of("task2"), taskIds(new OperatorSequence(() -> operator).toList()));
  }

  /**
   * A limit of 0 returns no rows, without reading the provider.
   */
  @Test
  public void testZeroLimitReturnsNoRows()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();
    final Operator operator = new ScanOperatorFactory(
        null,
        null,
        new OffsetLimit(0, 0),
        List.of("task_id"),
        null,
        null
    ).wrap(new SegmentToRowsAndColumnsOperator(segment(provider, SystemTableAccess.ALL_ROWS)));

    Assertions.assertEquals(List.of(), taskIds(new OperatorSequence(() -> operator).toList()));
    Assertions.assertNull(provider.columns);
  }

  /**
   * A leaf scan with virtual columns reads the rows through the table's cursor factory, which still pushes the filter
   * down and computes the virtual columns.
   */
  @Test
  public void testReadsVirtualColumnsThroughCursorFactory()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();
    final Operator operator = new ScanOperatorFactory(
        null,
        ON_DATASOURCE,
        null,
        List.of("upper_task_id"),
        VirtualColumns.create(
            new ExpressionVirtualColumn("upper_task_id", "upper(task_id)", ColumnType.STRING, TestExprMacroTable.INSTANCE)
        ),
        null
    ).wrap(new SegmentToRowsAndColumnsOperator(segment(provider, SystemTableAccess.ALL_ROWS)));

    final List<RowsAndColumns> results = new OperatorSequence(() -> operator).toList();

    final List<Object> values = new ArrayList<>();
    for (final RowsAndColumns rac : results) {
      final ColumnAccessor accessor = rac.findColumn("upper_task_id").toAccessor();
      for (int row = 0; row < rac.numRows(); row++) {
        values.add(accessor.getObject(row));
      }
    }
    Assertions.assertEquals(List.of("TASK1"), values);
    Assertions.assertEquals(1, provider.filters.size());
    Assertions.assertTrue(provider.columns.isRead("task_id"));
  }

  /**
   * Without a leaf scan, the rows are read with every column.
   */
  @Test
  public void testReadsEveryColumnWithoutScan()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider = new SystemTableCursorFactoryTest.RecordingProvider();
    final Operator operator = new NaiveSortOperatorFactory(List.of(ColumnWithDirection.descending("task_id")))
        .wrap(new SegmentToRowsAndColumnsOperator(segment(provider, SystemTableAccess.ALL_ROWS)));

    final List<RowsAndColumns> results = new OperatorSequence(() -> operator).toList();

    Assertions.assertEquals(List.of("task2", "task1"), taskIds(results));
    Assertions.assertTrue(provider.columns.isRead("task_id"));
    Assertions.assertTrue(provider.columns.isRead("datasource"));
  }

  /**
   * Runs {@code SELECT task_id FROM tasks [WHERE filter] ORDER BY task_id} as the planner does, with a leaf scan and a
   * sort.
   */
  private static List<Object> readTaskIds(final Segment segment, @Nullable final DimFilter filter)
  {
    Operator operator = new SegmentToRowsAndColumnsOperator(segment);
    operator = new ScanOperatorFactory(null, filter, null, List.of("task_id"), null, null).wrap(operator);
    operator = new NaiveSortOperatorFactory(List.of(ColumnWithDirection.ascending("task_id"))).wrap(operator);
    final Operator finalOperator = operator;
    return taskIds(new OperatorSequence(() -> finalOperator).toList());
  }

  private static List<Object> taskIds(final List<RowsAndColumns> results)
  {
    final List<Object> taskIds = new ArrayList<>();
    for (final RowsAndColumns rac : results) {
      final ColumnAccessor accessor = rac.findColumn("task_id").toAccessor();
      for (int row = 0; row < rac.numRows(); row++) {
        taskIds.add(accessor.getObject(row));
      }
    }
    return taskIds;
  }

  private static Segment segment(final SystemTableDataProvider provider, final SystemTableAccess access)
  {
    // The access reads the datasource column, so it's an authorization column.
    return new SystemTableSegment(
        provider,
        SystemTableCursorFactoryTest.SIGNATURE,
        Set.of("datasource"),
        access,
        null
    );
  }
}
