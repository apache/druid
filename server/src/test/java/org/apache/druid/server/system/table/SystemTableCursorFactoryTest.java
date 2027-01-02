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

import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public class SystemTableCursorFactoryTest
{
  static final RowSignature SIGNATURE = RowSignature.builder()
                                                            .add("datasource", ColumnType.STRING)
                                                            .add("task_id", ColumnType.STRING)
                                                            .build();
  static final List<Object[]> ROWS = List.of(
      new Object[]{"allowed", "task1"},
      new Object[]{"secret", "task2"}
  );

  @BeforeAll
  public static void setUpClass()
  {
    ExpressionProcessing.initializeForTests();
  }

  /**
   * Only conjuncts that read pushdown columns, and that no virtual column replaces, reach the provider.
   */
  @Test
  public void testPushesDownOnlyConjunctsOnPushdownColumns()
  {
    final RecordingProvider provider = new RecordingProvider();
    final Filter onDatasource = new EqualityFilter("datasource", ColumnType.STRING, "allowed", null);
    final Filter onTaskId = new EqualityFilter("task_id", ColumnType.STRING, "task1", null);

    final List<Object> taskIds = readTaskIds(
        new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS),
        CursorBuildSpec.builder().setFilter(new AndFilter(List.of(onDatasource, onTaskId))).build()
    );

    Assertions.assertEquals(List.of(onDatasource), provider.filters);
    // The whole filter applies to the provider's rows, which may include rows that don't match the pushed filters.
    Assertions.assertEquals(List.of("task1"), taskIds);
  }

  @Test
  public void testDoesNotPushDownFilterOnReplacedColumn()
  {
    final RecordingProvider provider = new RecordingProvider();

    readTaskIds(
        new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS),
        CursorBuildSpec.builder()
                       .setVirtualColumns(VirtualColumns.create(spoofedDatasource()))
                       .setFilter(new EqualityFilter("datasource", ColumnType.STRING, "allowed", null))
                       .build()
    );

    Assertions.assertEquals(List.of(), provider.filters);
  }

  /**
   * Rows are authorized before virtual columns are computed, so a virtual column that replaces the column the row
   * predicate reads can't reveal rows the caller may not read.
   */
  @Test
  public void testRowsAreAuthorizedBeforeVirtualColumns()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));

    final List<Object> taskIds = readTaskIds(
        new SystemTableCursorFactory(new RecordingProvider(), SIGNATURE, Set.of(), access),
        CursorBuildSpec.builder().setVirtualColumns(VirtualColumns.create(spoofedDatasource())).build()
    );

    Assertions.assertEquals(List.of("task1"), taskIds);
  }

  /**
   * Values the caller may not read are replaced wherever the query reads them, filters included, after rows are
   * authorized on their real values.
   * Here the access reads the real datasource to authorize rows, and masks it.
   * Filters on the masked column aren't pushed down, since the provider would filter on the real values.
   */
  @Test
  public void testMaskedValuesAreReplacedBeneathTheQuery()
  {
    final RecordingProvider provider = new RecordingProvider();
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]), Map.of("datasource", "hidden"));
    final SystemTableCursorFactory cursorFactory =
        new SystemTableCursorFactory(provider, SIGNATURE, Set.of("datasource"), access);

    Assertions.assertEquals(List.of("hidden"), readValues(cursorFactory, CursorBuildSpec.FULL_SCAN, "datasource"));
    Assertions.assertEquals(
        List.of(),
        readTaskIds(cursorFactory, filterSpec(new EqualityFilter("datasource", ColumnType.STRING, "allowed", null)))
    );
    Assertions.assertEquals(List.of(), provider.filters);
    Assertions.assertEquals(
        List.of("task1"),
        readTaskIds(cursorFactory, filterSpec(new EqualityFilter("datasource", ColumnType.STRING, "hidden", null)))
    );
  }

  /**
   * The provider isn't asked for a masked column, so it doesn't compute values that the caller may not read.
   * Masked values don't prevent vectorization.
   */
  @Test
  public void testMaskedColumnsAreNotRead()
  {
    final RecordingProvider provider = new RecordingProvider();
    final SystemTableAccess access = new SystemTableAccess(null, Map.of("task_id", "hidden"));
    final SystemTableCursorFactory cursorFactory = new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), access);

    Assertions.assertEquals(List.of("hidden", "hidden"), readTaskIds(cursorFactory, CursorBuildSpec.FULL_SCAN));
    Assertions.assertEquals(SystemTableColumnSelection.of(SIGNATURE, Set.of("datasource"), Set.of()), provider.columns);
    try (CursorHolder holder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Assertions.assertTrue(holder.canVectorize());
    }
  }

  @Test
  public void testPassesQueriedColumnsToProvider()
  {
    final RecordingProvider provider = new RecordingProvider();

    readTaskIds(
        new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS),
        CursorBuildSpec.builder().setPhysicalColumns(Set.of("task_id")).build()
    );

    Assertions.assertEquals(SystemTableColumnSelection.of(SIGNATURE, Set.of("task_id"), Set.of()), provider.columns);
  }

  /**
   * A query that stops reading early, like one with a limit, still closes the iterator of the provider's rows.
   */
  @Test
  public void testClosesProviderIteratorWhenQueryStopsEarly()
  {
    final AtomicBoolean closed = new AtomicBoolean();
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
        () -> CloseableIterators.wrap(ROWS.iterator(), () -> closed.set(true)),
        columns,
        maxRows
    );

    try (CursorHolder holder = new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS)
        .makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
      Assertions.assertFalse(holder.asCursor().isDone());
    }

    Assertions.assertTrue(closed.get());
  }

  private static ExpressionVirtualColumn spoofedDatasource()
  {
    return new ExpressionVirtualColumn("datasource", "'allowed'", ColumnType.STRING, ExprMacroTable.nil());
  }

  static List<Object> readTaskIds(final CursorFactory cursorFactory, final CursorBuildSpec spec)
  {
    return readValues(cursorFactory, spec, "task_id");
  }

  private static List<Object> readValues(final CursorFactory cursorFactory, final CursorBuildSpec spec, final String column)
  {
    final List<Object> values = new ArrayList<>();
    try (CursorHolder holder = cursorFactory.makeCursorHolder(spec)) {
      final Cursor cursor = holder.asCursor();
      final ColumnValueSelector<?> selector = cursor.getColumnSelectorFactory().makeColumnValueSelector(column);
      while (!cursor.isDone()) {
        values.add(selector.getObject());
        cursor.advance();
      }
    }
    return values;
  }

  private static CursorBuildSpec filterSpec(final Filter filter)
  {
    return CursorBuildSpec.builder().setFilter(filter).build();
  }

  static class RecordingProvider implements SystemTableDataProvider
  {
    List<Filter> filters;
    SystemTableColumnSelection columns;

    @Override
    public Set<String> getPushdownColumns()
    {
      return Set.of("datasource");
    }

    @Override
    public Iterable<SystemTableRowGroup> getRowGroups(
        final List<Filter> filters,
        final SystemTableColumnSelection columns,
        final int maxRows
    )
    {
      this.filters = filters;
      this.columns = columns;
      return SystemTableRowGroup.fromRows(ROWS, columns, maxRows);
    }
  }

  /**
   * The provider gets the row limit only when every row it returns reaches the caller:
   * when it gets the whole filter and the caller may read every row.
   */
  @Test
  public void testProviderGetsRowLimitOnlyWhenEveryRowReachesCaller()
  {
    final Filter a = new EqualityFilter("a", ColumnType.STRING, "x", null);
    final Filter b = new EqualityFilter("b", ColumnType.STRING, "y", null);
    final Filter both = new AndFilter(List.of(a, b));
    final SystemTableAccess someRows = new SystemTableAccess(row -> true);

    Assertions.assertEquals(
        10,
        SystemTableCursorFactory.getProviderRowLimit(10, null, List.of(), SystemTableAccess.ALL_ROWS)
    );
    Assertions.assertEquals(
        10,
        SystemTableCursorFactory.getProviderRowLimit(10, both, List.of(a, b), SystemTableAccess.ALL_ROWS)
    );
    Assertions.assertNull(
        SystemTableCursorFactory.getProviderRowLimit(10, both, List.of(a), SystemTableAccess.ALL_ROWS)
    );
    Assertions.assertNull(SystemTableCursorFactory.getProviderRowLimit(10, a, List.of(a), someRows));
  }
}
