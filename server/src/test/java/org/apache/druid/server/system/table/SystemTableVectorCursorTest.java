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

import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class SystemTableVectorCursorTest
{
  private static final RowSignature SIGNATURE = RowSignature.builder()
                                                            .add("datasource", ColumnType.STRING)
                                                            .add("size", ColumnType.LONG)
                                                            .build();
  private static final List<Object[]> ROWS = List.of(
      new Object[]{"allowed", 1L},
      new Object[]{"secret", 2L},
      new Object[]{"allowed", null},
      new Object[]{"allowed", 4}
  );

  @BeforeAll
  public static void setUpClass()
  {
    ExpressionProcessing.initializeForTests();
  }

  /**
   * A query with a filter reads rows one at a time, which applies the filter; other queries can vectorize.
   */
  @Test
  public void testVectorizesOnlyQueriesWithoutFilters()
  {
    final Filter filter = new EqualityFilter("datasource", ColumnType.STRING, "allowed", null);
    final CursorBuildSpec aggregation = CursorBuildSpec.builder()
                                                       .setAggregators(List.of(new LongSumAggregatorFactory("s", "size")))
                                                       .build();

    try (CursorHolder holder = cursorFactory(SystemTableAccess.ALL_ROWS).makeCursorHolder(aggregation)) {
      Assertions.assertTrue(holder.canVectorize());
    }
    try (CursorHolder holder = cursorFactory(SystemTableAccess.ALL_ROWS).makeCursorHolder(
        CursorBuildSpec.builder(aggregation).setFilter(filter).build()
    )) {
      Assertions.assertFalse(holder.canVectorize());
    }
  }

  /**
   * The cursor reads only the rows the caller may read, and reads numbers and nulls of long columns.
   * Each batch is one of the provider's row groups, of at most the query's vector size, without the rows the caller may
   * not read.
   */
  @Test
  public void testReadsAuthorizedRowsInBatches()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));

    final List<List<Object>> batches = new ArrayList<>();
    // The access reads datasource, so it's an authorization column, which the cursor gives the access.
    final SystemTableCursorFactory cursorFactory = new SystemTableCursorFactory(
        (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(ROWS, columns, maxRows),
        SIGNATURE,
        Set.of("datasource"),
        access
    );
    try (CursorHolder holder = cursorFactory.makeCursorHolder(spec(2, null))) {
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorObjectSelector datasource = cursor.getColumnSelectorFactory().makeObjectSelector("datasource");
      final VectorValueSelector size = cursor.getColumnSelectorFactory().makeValueSelector("size");
      while (!cursor.isDone()) {
        final List<Object> batch = new ArrayList<>();
        for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
          batch.add(datasource.getObjectVector()[i]);
          batch.add(size.getNullVector()[i] ? null : size.getLongVector()[i]);
        }
        batches.add(batch);
        cursor.advance();
      }
    }

    Assertions.assertEquals(
        List.of(List.of("allowed", 1L), Arrays.asList("allowed", null, "allowed", 4L)),
        batches
    );
  }

  /**
   * Masked values are read through constant virtual columns beneath the query, so vectors hold the replacements.
   * Rows are still authorized on the real values, which the access reads.
   */
  @Test
  public void testReadsMaskedValues()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]), Map.of("datasource", "hidden"));
    final SystemTableCursorFactory cursorFactory = new SystemTableCursorFactory(
        (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(ROWS, columns, maxRows),
        SIGNATURE,
        Set.of("datasource"),
        access
    );

    final List<Object> datasources = new ArrayList<>();
    try (CursorHolder holder = cursorFactory.makeCursorHolder(spec(4, null))) {
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorObjectSelector datasource = cursor.getColumnSelectorFactory().makeObjectSelector("datasource");
      while (!cursor.isDone()) {
        datasources.addAll(Arrays.asList(datasource.getObjectVector()).subList(0, cursor.getCurrentVectorSize()));
        cursor.advance();
      }
    }

    Assertions.assertEquals(List.of("hidden", "hidden", "hidden"), datasources);
  }

  /**
   * Columns the query doesn't read aren't copied into the batches, and read as nulls.
   */
  @Test
  public void testReadsOnlyQueriedColumns()
  {
    try (CursorHolder holder = cursorFactory(SystemTableAccess.ALL_ROWS).makeCursorHolder(spec(4, Set.of("size")))) {
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorObjectSelector datasource = cursor.getColumnSelectorFactory().makeObjectSelector("datasource");
      final VectorValueSelector size = cursor.getColumnSelectorFactory().makeValueSelector("size");

      Assertions.assertEquals(4, cursor.getCurrentVectorSize());
      Assertions.assertArrayEquals(new Object[4], Arrays.copyOf(datasource.getObjectVector(), 4));
      Assertions.assertEquals(2L, size.getLongVector()[1]);
    }
  }

  /**
   * Resetting the cursor after it advanced reads the rows again; resetting it on its first batch doesn't.
   */
  @Test
  public void testResetReadsRowsAgainOnlyAfterAdvancing()
  {
    final AtomicInteger reads = new AtomicInteger();
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
        () -> {
          reads.incrementAndGet();
          return ROWS.iterator();
        },
        columns,
        maxRows
    );

    try (CursorHolder holder = new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS)
        .makeCursorHolder(spec(2, null))) {
      final VectorCursor cursor = holder.asVectorCursor();
      cursor.reset();
      Assertions.assertEquals(1, reads.get());

      cursor.advance();
      cursor.reset();
      Assertions.assertEquals(2, reads.get());
      Assertions.assertEquals(2, cursor.getCurrentVectorSize());
    }
  }

  /**
   * Closing the cursor holder before reading every row, as a query with a limit does, closes the provider's rows.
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
        .makeCursorHolder(spec(1, null))) {
      Assertions.assertFalse(holder.asVectorCursor().isDone());
      Assertions.assertFalse(closed.get());
    }

    Assertions.assertTrue(closed.get());
  }

  /**
   * The query reads the provider's row groups directly as batches.
   * Rows the caller may not read are removed from each batch, and a batch whose rows are all removed is skipped,
   * since an empty batch would end the cursor.
   */
  @Test
  public void testReadsAuthorizedRowsFromRowGroups()
  {
    final List<Object[]> rows = List.of(
        new Object[]{"allowed", 1L},
        new Object[]{"secret", 2L},
        new Object[]{"secret", 3L},
        new Object[]{"secret", 4L},
        new Object[]{"allowed", null}
    );
    final AtomicBoolean closed = new AtomicBoolean();
    // The provider refills one row group of 2 rows, so the second group's rows are all removed.
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> () -> new CloseableIterator<>()
    {
      private final SystemTableRowGroup rowGroup = new SystemTableRowGroup(SIGNATURE, 2);
      private int next;

      @Override
      public boolean hasNext()
      {
        return next < rows.size();
      }

      @Override
      public SystemTableRowGroup next()
      {
        int row = 0;
        for (; row < rowGroup.capacity() && next < rows.size(); row++, next++) {
          rowGroup.setString(0, row, (String) rows.get(next)[0]);
          if (rows.get(next)[1] == null) {
            rowGroup.setNull(1, row);
          } else {
            rowGroup.setLong(1, row, (Long) rows.get(next)[1]);
          }
        }
        rowGroup.setSize(row);
        return rowGroup;
      }

      @Override
      public void close()
      {
        closed.set(true);
      }
    };
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));

    final List<List<Object>> batches = new ArrayList<>();
    try (CursorHolder holder = new SystemTableCursorFactory(provider, SIGNATURE, Set.of("datasource"), access)
        .makeCursorHolder(spec(2, Set.of("size")))) {
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorValueSelector size = cursor.getColumnSelectorFactory().makeValueSelector("size");
      while (!cursor.isDone()) {
        final List<Object> batch = new ArrayList<>();
        for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
          batch.add(size.getNullVector()[i] ? null : size.getLongVector()[i]);
        }
        batches.add(batch);
        cursor.advance();
      }
    }

    Assertions.assertEquals(List.of(List.of(1L), Arrays.asList((Object) null)), batches);
    Assertions.assertTrue(closed.get());
  }

  /**
   * A vectorized query asks the provider for row groups of its vector size only, and the row cursor's row groups
   * aren't requested.
   */
  @Test
  public void testVectorizedQueryRequestsOnlyVectorSizedRowGroups()
  {
    final List<Integer> requestedMaxRows = new ArrayList<>();
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> {
      requestedMaxRows.add(maxRows);
      return SystemTableRowGroup.fromRows(ROWS, columns, maxRows);
    };

    try (CursorHolder holder = new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS)
        .makeCursorHolder(spec(2, null))) {
      Assertions.assertEquals(List.of(), requestedMaxRows);
      Assertions.assertFalse(holder.asVectorCursor().isDone());
    }

    Assertions.assertEquals(List.of(2), requestedMaxRows);
  }

  @Test
  public void testRejectsValueOfWrongType()
  {
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
        List.<Object[]>of(new Object[]{"allowed", "not a number"}),
        columns,
        maxRows
    );

    try (CursorHolder holder = new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS)
        .makeCursorHolder(spec(2, null))) {
      final DruidException e = Assertions.assertThrows(DruidException.class, holder::asVectorCursor);
      Assertions.assertEquals("Column[size] of type[LONG] has a value of class[java.lang.String]", e.getMessage());
    }
  }

  private static SystemTableCursorFactory cursorFactory(final SystemTableAccess access)
  {
    return new SystemTableCursorFactory(
        (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(ROWS, columns, maxRows),
        SIGNATURE,
        Set.of(),
        access
    );
  }

  /**
   * A column the provider fills without the query reading it reads as null.
   * Only the columns the query reads are moved when unauthorized rows are removed, so the other columns no longer line
   * up with the kept rows, and reading them could return values of removed rows.
   */
  @Test
  public void testColumnsTheQueryDoesNotReadAreNullEvenIfFilled()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));
    // The provider fills every column, whatever the query reads.
    final SystemTableCursorFactory cursorFactory = new SystemTableCursorFactory(
        (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
            ROWS,
            SystemTableColumnSelection.all(SIGNATURE),
            maxRows
        ),
        SIGNATURE,
        Set.of("datasource"),
        access
    );

    try (CursorHolder holder = cursorFactory.makeCursorHolder(spec(4, Set.of("datasource")))) {
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorValueSelector size = cursor.getColumnSelectorFactory().makeValueSelector("size");

      Assertions.assertEquals(3, cursor.getCurrentVectorSize());
      for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
        Assertions.assertTrue(size.getNullVector()[i]);
      }
    }
  }

  /**
   * Resetting the cursor after it advanced closes the provider's rows it was reading before reading them again.
   */
  @Test
  public void testResetClosesProviderIteratorItWasReading()
  {
    final AtomicInteger closes = new AtomicInteger();
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
        () -> CloseableIterators.wrap(ROWS.iterator(), closes::incrementAndGet),
        columns,
        maxRows
    );

    try (CursorHolder holder = new SystemTableCursorFactory(provider, SIGNATURE, Set.of(), SystemTableAccess.ALL_ROWS)
        .makeCursorHolder(spec(1, null))) {
      final VectorCursor cursor = holder.asVectorCursor();
      cursor.advance();
      Assertions.assertEquals(0, closes.get());

      cursor.reset();
      Assertions.assertEquals(1, closes.get());
      Assertions.assertFalse(cursor.isDone());
    }
    Assertions.assertEquals(2, closes.get());
  }

  private static CursorBuildSpec spec(final int vectorSize, @Nullable final Set<String> physicalColumns)
  {
    return CursorBuildSpec.builder()
                          .setPhysicalColumns(physicalColumns)
                          .setQueryContext(
                              QueryContext.of(QueryContext.ofMap(QueryContextParameters.VECTOR_SIZE, vectorSize))
                          )
                          .build();
  }
}
