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

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import org.apache.druid.java.util.common.guava.Accumulators;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.OffsetLimit;
import org.apache.druid.query.rowsandcols.ArrayListRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.Column;
import org.apache.druid.query.rowsandcols.semantic.DefaultRowsAndColumnsDecorator;
import org.apache.druid.query.rowsandcols.semantic.RowsAndColumnsDecorator;
import org.apache.druid.segment.CloseableShapeshifter;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.RowBasedColumnSelectorFactory;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.filter.AndFilter;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The rows of a system table on this server as {@link RowsAndColumns}, which is how window queries read a segment.
 *
 * <p>The rows aren't read until they're needed.
 * The decorations that the leaf operators of a window query apply, such as the filter, the limit and the projected
 * columns, are collected first.
 * The rows are then read with only the columns that the query reads.
 * The filter's conjuncts on pushdown columns reach the provider, and the whole filter and the limit apply to the rows
 * as they're read.
 * Leaf operators with virtual columns, a time range or an ordering read the rows through the table's cursor factory
 * instead.</p>
 *
 * <p>Without this, a window query on a system table builds every row with every column before it filters them, as
 * an {@code ORDER BY} on a column of {@code sys.segments} other than {@code __time} does.</p>
 */
public class SystemTableRowsAndColumns implements RowsAndColumns, CloseableShapeshifter
{
  private final SystemTableDataProvider provider;
  private final RowSignature rowSignature;
  private final Set<String> authorizationColumns;
  private final SystemTableAccess access;
  @Nullable
  private final Set<String> readColumns;
  @Nullable
  private final Filter filter;
  private final OffsetLimit offsetLimit;
  @Nullable
  private final List<String> outputColumns;
  private final SystemTableCursorFactory cursorFactory;
  private final Supplier<RowsAndColumns> rows;

  /**
   * @param authorizationColumns columns that the access reads, which are read whatever columns the query reads
   * @param readColumns          columns that the query reads, or null if it may read every column
   */
  public SystemTableRowsAndColumns(
      final SystemTableDataProvider provider,
      final RowSignature rowSignature,
      final Set<String> authorizationColumns,
      final SystemTableAccess access,
      @Nullable final Set<String> readColumns
  )
  {
    this(
        provider,
        rowSignature,
        authorizationColumns,
        access,
        readColumns,
        null,
        OffsetLimit.NONE,
        null
    );
  }

  /**
   * @param filter      filter that the rows must match, or null to read every row
   * @param offsetLimit   offset and limit of the rows that match the filter
   * @param outputColumns columns that these rows have, or null if they have every column of the table
   */
  private SystemTableRowsAndColumns(
      final SystemTableDataProvider provider,
      final RowSignature rowSignature,
      final Set<String> authorizationColumns,
      final SystemTableAccess access,
      @Nullable final Set<String> readColumns,
      @Nullable final Filter filter,
      final OffsetLimit offsetLimit,
      @Nullable final List<String> outputColumns
  )
  {
    this.provider = provider;
    this.rowSignature = rowSignature;
    this.authorizationColumns = authorizationColumns;
    this.access = access;
    this.readColumns = readColumns;
    this.filter = filter;
    this.offsetLimit = offsetLimit;
    this.outputColumns = outputColumns;
    this.cursorFactory =
        new SystemTableCursorFactory(provider, rowSignature, authorizationColumns, access);
    this.rows = Suppliers.memoize(this::readRows);
  }

  @Override
  public Collection<String> getColumnNames()
  {
    return outputColumns == null ? rowSignature.getColumnNames() : outputColumns;
  }

  @Override
  public int numRows()
  {
    return rows.get().numRows();
  }

  @Nullable
  @Override
  public Column findColumn(final String name)
  {
    if (outputColumns != null && !outputColumns.contains(name)) {
      return null;
    }
    return rows.get().findColumn(name);
  }

  @Nullable
  @Override
  @SuppressWarnings("unchecked")
  public <T> T as(final Class<T> clazz)
  {
    final boolean readsEveryRow = filter == null && !offsetLimit.isPresent() && outputColumns == null;
    if (RowsAndColumnsDecorator.class.equals(clazz) && readsEveryRow) {
      return (T) new Decorator();
    } else if (CursorFactory.class.equals(clazz) && readsEveryRow) {
      return (T) (readColumns == null ? cursorFactory : new ColumnRestrictingCursorFactory());
    } else if (RowsAndColumns.class.equals(clazz)) {
      return (T) this;
    } else if (RowsAndColumnsDecorator.class.equals(clazz)) {
      // Rows that are filtered, limited or projected as they're read are decorated like any other rows.
      return null;
    }
    // Rows that are filtered, limited or projected as they're read are read through the cursor factory of what was read.
    return rows.get().as(clazz);
  }

  @Override
  public void close()
  {
    // Nothing to release: the provider's rows are closed once they're read.
  }

  /**
   * Builds the rows that the caller may read and that match the filter, with the columns that the query reads.
   * Reading them through a sequence closes the provider's rows even if reading them fails.
   */
  private RowsAndColumns readRows()
  {
    if (offsetLimit.hasLimit() && offsetLimit.getLimit() == 0) {
      // A limited sequence takes a row before it checks its limit, so a limit of 0 would still return one row.
      // No row is read instead, so the provider has no rows to close.
      return new ArrayListRowsAndColumns<>(new ArrayList<>(), cursorFactory.getRowAdapter(), rowSignature);
    }

    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        rowSignature,
        SystemTableCursorFactory.unmaskedColumns(rowSignature, readColumns, access),
        authorizationColumns
    );
    // These rows are held as they're read, so the values that the caller may not read are replaced in the rows,
    // before the filter reads them, rather than by virtual columns.
    // Filters on the replaced columns aren't pushed down, as for the cursor factory.
    Sequence<Object[]> tableRows = SystemTableCursorFactory.makeAuthorizedRowSequence(
        SystemTableRowGroup.toRows(
            provider.getRowGroups(
                SystemTableCursorFactory.getPushdownFilters(
                    provider,
                    filter,
                    SystemTableCursorFactory.maskingVirtualColumns(access, rowSignature)
                ),
                columns,
                SystemTableCursorFactory.ROW_GROUP_SIZE
            ),
            columns
        ),
        access
    );
    if (access.masksValues()) {
      final int[] maskedColumns = access.maskedColumns(rowSignature);
      final Object[] replacements = access.replacements(rowSignature);
      tableRows = tableRows.map(row -> SystemTableAccess.mask(row, maskedColumns, replacements));
    }

    if (filter != null) {
      final AtomicReference<Object[]> currentRow = new AtomicReference<>();
      final ValueMatcher matcher = filter.makeMatcher(
          RowBasedColumnSelectorFactory.create(cursorFactory.getRowAdapter(), currentRow::get, rowSignature, false)
      );
      tableRows = tableRows.filter(row -> {
        currentRow.set(row);
        return matcher.matches(false);
      });
    }

    if (offsetLimit.getOffset() > 0) {
      tableRows = tableRows.skip(offsetLimit.getOffset());
    }

    if (offsetLimit.hasLimit()) {
      tableRows = tableRows.limit(offsetLimit.getLimit());
    }

    final ArrayList<Object[]> rows = tableRows.accumulate(new ArrayList<>(), Accumulators.list());
    return new ArrayListRowsAndColumns<>(rows, cursorFactory.getRowAdapter(), rowSignature);
  }

  /**
   * Reads the table through its cursor factory, with only the columns that the query reads when the cursor's build
   * spec doesn't say which columns it reads.
   */
  private class ColumnRestrictingCursorFactory implements CursorFactory
  {
    @Override
    public CursorHolder makeCursorHolder(final CursorBuildSpec spec)
    {
      if (spec.getPhysicalColumns() != null) {
        return cursorFactory.makeCursorHolder(spec);
      }

      return cursorFactory.makeCursorHolder(CursorBuildSpec.builder(spec).setPhysicalColumns(readColumns).build());
    }

    @Override
    public RowSignature getRowSignature()
    {
      return cursorFactory.getRowSignature();
    }

    @Nullable
    @Override
    public ColumnCapabilities getColumnCapabilities(final String column)
    {
      return cursorFactory.getColumnCapabilities(column);
    }
  }

  /**
   * Collects the decorations of the leaf operators, so that the rows are read with only the columns that they need.
   */
  private class Decorator implements RowsAndColumnsDecorator
  {
    private final LinkedHashSet<Filter> filters = new LinkedHashSet<>();
    private final List<VirtualColumn> virtualColumns = new ArrayList<>();
    @Nullable
    private Interval interval;
    private OffsetLimit offsetLimit = OffsetLimit.NONE;
    @Nullable
    private List<ColumnWithDirection> ordering;

    @Override
    public void limitTimeRange(final Interval interval)
    {
      this.interval = this.interval == null ? interval : this.interval.overlap(interval);
    }

    @Override
    public void addFilter(final Filter filter)
    {
      filters.add(filter);
    }

    @Override
    public void addVirtualColumns(final VirtualColumns virtualColumns)
    {
      this.virtualColumns.addAll(Arrays.asList(virtualColumns.getVirtualColumns()));
    }

    @Override
    public void setOffsetLimit(final OffsetLimit offsetLimit)
    {
      this.offsetLimit = offsetLimit;
    }

    @Override
    public void setOrdering(final List<ColumnWithDirection> ordering)
    {
      this.ordering = ordering;
    }

    @Override
    public RowsAndColumns restrictColumns(@Nullable final List<String> columns)
    {
      final Filter filter;
      if (filters.isEmpty()) {
        filter = null;
      } else if (filters.size() == 1) {
        filter = filters.getFirst();
      } else {
        filter = new AndFilter(filters);
      }

      @Nullable
      final Set<String> columnsToRead;
      if (columns == null) {
        columnsToRead = readColumns;
      } else {
        // The table's columns that the projected columns, the filter, the virtual columns and the ordering read.
        // Names that aren't columns of the table, such as those of virtual columns, aren't read.
        columnsToRead = new HashSet<>(columns);
        if (filter != null) {
          columnsToRead.addAll(filter.getRequiredColumns());
        }
        for (final VirtualColumn virtualColumn : virtualColumns) {
          columnsToRead.addAll(virtualColumn.requiredColumns());
        }
        if (ordering != null) {
          for (final ColumnWithDirection column : ordering) {
            columnsToRead.add(column.getColumn());
          }
        }
      }

      if (virtualColumns.isEmpty() && interval == null && ordering == null) {
        // The filter, the limit and the projection apply as the rows are read, so nothing is left to decorate.
        // These rows aren't wrapped in a decorated RowsAndColumns, which a window query would copy into a frame.
        return new SystemTableRowsAndColumns(
            provider,
            rowSignature,
            authorizationColumns,
            access,
            columnsToRead,
            filter,
            offsetLimit,
            columns == null ? null : List.copyOf(columns)
        );
      }

      final RowsAndColumns rows = new SystemTableRowsAndColumns(
          provider,
          rowSignature,
          authorizationColumns,
          access,
          columnsToRead
      );
      return new DefaultRowsAndColumnsDecorator(
          rows,
          interval,
          filter,
          virtualColumns.isEmpty() ? null : VirtualColumns.create(virtualColumns),
          offsetLimit,
          ordering
      ).restrictColumns(columns);
    }

    @Override
    public RowsAndColumns toRowsAndColumns()
    {
      return restrictColumns(null);
    }
  }
}
