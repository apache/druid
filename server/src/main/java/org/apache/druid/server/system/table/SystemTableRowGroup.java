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
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.Arrays;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.stream.IntStream;

/**
 * A group of consecutive rows of a system table, held as one array per column.
 * A {@link SystemTableDataProvider} returns a table's rows as row groups, which vectorized queries read directly.
 *
 * <p>A {@code LONG} column is a {@code long[]} with a {@code boolean[]} of null flags,
 * a {@code STRING} column is an {@code Object[]} of {@link String}s,
 * and a column of any other type is an {@code Object[]} of values as a row of the table holds them.
 * Only {@code LONG} and {@code STRING} columns can be read by vectorized queries.
 * A provider may refill the same row group for each group of a pass over the rows, so whoever fills a row must set
 * every column it fills, nulls included.
 * Columns that nobody fills read as null.</p>
 *
 * <p>Unlike {@link SystemTableRowsAndColumns}, which holds the whole result of a query on a table, a row group holds
 * only some of the table's rows, and is valid only until the next row group of the same pass is read.</p>
 */
public final class SystemTableRowGroup
{
  private final int capacity;

  /**
   * use long instead of Long to avoid box and unbox
   */
  private final long[][] longColumns;
  private final boolean[][] nullColumns;

  private final Object[][] objectColumns;
  /**
   * Whether each column is a {@code STRING} column, whose values must be strings.
   */
  private final boolean[] stringColumns;
  private int size;

  /**
   * Creates an empty row group.
   *
   * @param signature the table's row signature
   * @param capacity  the number of rows the group holds at most
   */
  public SystemTableRowGroup(final RowSignature signature, final int capacity)
  {
    this.capacity = capacity;
    this.longColumns = new long[signature.size()][];
    this.nullColumns = new boolean[signature.size()][];
    this.objectColumns = new Object[signature.size()][];
    this.stringColumns = new boolean[signature.size()];
    for (int column = 0; column < signature.size(); column++) {
      final ColumnType type = signature.getColumnType(column).orElse(null);
      stringColumns[column] = ColumnType.STRING.equals(type);
      if (ColumnType.LONG.equals(type)) {
        longColumns[column] = new long[capacity];
        nullColumns[column] = new boolean[capacity];
        Arrays.fill(nullColumns[column], true);
      } else {
        objectColumns[column] = new Object[capacity];
      }
    }
  }

  /**
   * Returns the given rows as row groups that hold the selected columns.
   * For providers that build each row as an array.
   *
   * @param rows    rows of the table, whose iterator is closed once the row groups' iterator is closed if it's
   *                {@link Closeable}
   * @param columns the columns to copy from the rows
   * @param maxRows the number of rows that a row group holds at most
   */
  public static Iterable<SystemTableRowGroup> fromRows(
      final Iterable<Object[]> rows,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    final RowSignature signature = columns.getRowSignature();
    final int[] selectedColumns = selectedColumns(columns);
    return () -> new CloseableIterator<>()
    {
      private final Iterator<Object[]> rowIterator = rows.iterator();
      private final SystemTableRowGroup group = new SystemTableRowGroup(signature, maxRows);
      private boolean ready;

      @Override
      public boolean hasNext()
      {
        if (!ready) {
          int row = 0;
          for (; row < maxRows && rowIterator.hasNext(); row++) {
            group.setRow(row, rowIterator.next(), selectedColumns, signature);
          }
          group.setSize(row);
          ready = row > 0;
        }
        return ready;
      }

      @Override
      public SystemTableRowGroup next()
      {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        ready = false;
        return group;
      }

      @Override
      public void close()
      {
        if (rowIterator instanceof Closeable closeable) {
          CloseableUtils.closeAndWrapExceptions(closeable);
        }
      }
    };
  }

  /**
   * Returns the rows of the given row groups, each as an array that holds the selected columns.
   *
   * @param rowGroups row groups of the table, whose iterator is closed once the rows' iterator is closed if it's
   *                  {@link Closeable}
   * @param columns   the columns to copy from the row groups
   */
  public static Iterable<Object[]> toRows(
      final Iterable<SystemTableRowGroup> rowGroups,
      final SystemTableColumnSelection columns
  )
  {
    final int columnCount = columns.getRowSignature().size();
    final int[] selectedColumns = selectedColumns(columns);
    return () -> new CloseableIterator<>()
    {
      private final Iterator<SystemTableRowGroup> groupIterator = rowGroups.iterator();
      @Nullable
      private SystemTableRowGroup group;
      private int row;

      @Override
      public boolean hasNext()
      {
        while (group == null || row >= group.size()) {
          if (!groupIterator.hasNext()) {
            group = null;
            return false;
          }
          group = groupIterator.next();
          row = 0;
        }
        return true;
      }

      @Override
      public Object[] next()
      {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        final Object[] values = new Object[columnCount];
        for (final int column : selectedColumns) {
          values[column] = group.get(column, row);
        }
        row++;
        return values;
      }

      @Override
      public void close()
      {
        if (groupIterator instanceof Closeable closeable) {
          CloseableUtils.closeAndWrapExceptions(closeable);
        }
      }
    };
  }

  /**
   * Returns the number of rows the group holds at most.
   */
  public int capacity()
  {
    return capacity;
  }

  /**
   * Returns the number of rows the group holds: its rows are the first {@code size()} rows of its columns.
   */
  public int size()
  {
    return size;
  }

  /**
   * Sets the number of rows the group holds, once they're filled.
   */
  public void setSize(final int size)
  {
    if (size < 0 || size > capacity) {
      throw DruidException.defensive("Row group of capacity[%d] can't hold [%d] rows", capacity, size);
    }
    this.size = size;
  }

  /**
   * Sets a value of a {@code LONG} column.
   */
  public void setLong(final int column, final int row, final long value)
  {
    longColumns[column][row] = value;
    nullColumns[column][row] = false;
  }

  /**
   * Sets a value of a {@code STRING} column.
   */
  public void setString(final int column, final int row, @Nullable final String value)
  {
    objectColumns[column][row] = value;
  }

  /**
   * Sets a value of a column that is neither {@code LONG} nor {@code STRING}, as a row of the table holds it.
   */
  public void setObject(final int column, final int row, @Nullable final Object value)
  {
    if (objectColumns[column] == null || stringColumns[column]) {
      throw DruidException.defensive(
          "Column[%d] is a LONG or STRING column, so its values can't be set as objects",
          column
      );
    }
    objectColumns[column][row] = value;
  }

  /**
   * Sets a value of a column of any type to null.
   */
  public void setNull(final int column, final int row)
  {
    if (longColumns[column] != null) {
      longColumns[column][row] = 0L;
      nullColumns[column][row] = true;
    } else {
      objectColumns[column][row] = null;
    }
  }

  /**
   * Returns a value as a row of the table holds it: a {@link Long} for a {@code LONG} column, a {@link String} for a
   * {@code STRING} column, the value as it was set for a column of another type, or null.
   */
  @Nullable
  public Object get(final int column, final int row)
  {
    if (longColumns[column] != null) {
      return nullColumns[column][row] ? null : longColumns[column][row];
    }
    return objectColumns[column][row];
  }

  /**
   * Copies the given columns of one row of the group to another.
   */
  void copyRow(final int fromRow, final int toRow, final int[] columns)
  {
    for (final int column : columns) {
      if (longColumns[column] != null) {
        longColumns[column][toRow] = longColumns[column][fromRow];
        nullColumns[column][toRow] = nullColumns[column][fromRow];
      } else {
        objectColumns[column][toRow] = objectColumns[column][fromRow];
      }
    }
  }

  long[] getLongColumn(final int column)
  {
    return longColumns[column];
  }

  boolean[] getNullColumn(final int column)
  {
    return nullColumns[column];
  }

  Object[] getObjectColumn(final int column)
  {
    return objectColumns[column];
  }

  /**
   * Returns the positions of the selected columns in the table's row signature.
   */
  static int[] selectedColumns(final SystemTableColumnSelection columns)
  {
    return IntStream.range(0, columns.getRowSignature().size()).filter(columns::isRead).toArray();
  }

  private void setRow(final int row, final Object[] values, final int[] columns, final RowSignature signature)
  {
    for (final int column : columns) {
      final Object value = values[column];
      if (value == null) {
        setNull(column, row);
      } else if (longColumns[column] != null) {
        if (!(value instanceof Number)) {
          throw invalidValue(signature, column, value);
        }
        setLong(column, row, ((Number) value).longValue());
      } else if (stringColumns[column]) {
        if (!(value instanceof String)) {
          throw invalidValue(signature, column, value);
        }
        setString(column, row, (String) value);
      } else {
        setObject(column, row, value);
      }
    }
  }

  private static DruidException invalidValue(final RowSignature signature, final int column, final Object value)
  {
    return DruidException.defensive(
        "Column[%s] of type[%s] has a value of class[%s]",
        signature.getColumnName(column),
        signature.getColumnType(column).orElse(null),
        value.getClass().getName()
    );
  }
}
