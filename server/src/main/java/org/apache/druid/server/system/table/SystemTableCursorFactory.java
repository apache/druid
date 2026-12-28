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
import org.apache.druid.java.util.common.guava.BaseSequence;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.Cursors;
import org.apache.druid.segment.ResidentCursorFactory;
import org.apache.druid.segment.RowAdapter;
import org.apache.druid.segment.RowBasedCursorFactory;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reads the rows of a system table from its {@link SystemTableDataProvider}.
 *
 * <p>Each cursor passes the provider the conjuncts of the query filter that read only the provider's
 * {@link SystemTableDataProvider#getPushdownColumns() pushdown columns}, keeps the rows the caller may read according
 * to its {@link SystemTableAccess}, and then applies the whole query filter and the query's virtual columns. Rows are
 * authorized before any virtual column is computed, so a virtual column can't change which rows the caller sees.</p>
 *
 * <p>The values that the caller may not read are replaced by constant virtual columns with the names of their
 * columns, beneath the query's own virtual columns.
 * The query's filter, expressions and aggregators read the replacements, the provider doesn't fill the replaced
 * columns, and filters on them aren't pushed down to it.</p>
 *
 * <p>Queries without a filter whose columns, virtual columns and aggregators can be vectorized read the rows in
 * batches through {@link SystemTableVectorCursor}.</p>
 */
public class SystemTableCursorFactory implements ResidentCursorFactory
{
  /**
   * The number of rows that a row group holds at most when the rows are read one at a time.
   */
  public static final int ROW_GROUP_SIZE = 512;

  private final SystemTableDataProvider dataProvider;
  private final RowSignature rowSignature;
  private final Set<String> authorizationColumns;
  private final SystemTableAccess access;
  @Nullable
  private final Integer rowLimit;
  private final RowAdapter<Object[]> rowAdapter;
  private final RowBasedCursorFactory<Object[]> capabilitiesCursorFactory;

  /**
   * Makes a cursor factory for a query that may need every row.
   */
  public SystemTableCursorFactory(
      final SystemTableDataProvider dataProvider,
      final RowSignature rowSignature,
      final Set<String> authorizationColumns,
      final SystemTableAccess access
  )
  {
    this(dataProvider, rowSignature, authorizationColumns, access, null);
  }

  /**
   * @param authorizationColumns columns that the access reads, which are read whatever columns the query reads
   * @param rowLimit             most rows that the query needs, or null if it may need every row
   */
  public SystemTableCursorFactory(
      final SystemTableDataProvider dataProvider,
      final RowSignature rowSignature,
      final Set<String> authorizationColumns,
      final SystemTableAccess access,
      @Nullable final Integer rowLimit
  )
  {
    this.dataProvider = dataProvider;
    this.rowSignature = rowSignature;
    this.authorizationColumns = authorizationColumns;
    this.access = access;
    this.rowLimit = rowLimit;
    this.rowAdapter = columnName -> {
      final int columnNumber = rowSignature.indexOf(columnName);
      if (columnNumber < 0) {
        return _ -> null;
      }
      return ColumnType.STRING.equals(rowSignature.getColumnType(columnNumber).orElse(null))
             ? row -> readString(row, columnNumber)
             : row -> row[columnNumber];
    };

    // Row-based cursors report the same capabilities whatever their rows.
    this.capabilitiesCursorFactory = new RowBasedCursorFactory<>(Sequences.empty(), rowAdapter, rowSignature);
  }

  @Override
  public CursorHolder makeCursorHolder(final CursorBuildSpec querySpec)
  {
    final CursorBuildSpec spec = access.masksValues()
                                 ? CursorBuildSpec.builder(querySpec)
                                                  .addBaseVirtualColumns(maskingVirtualColumns(access, rowSignature))
                                                  .build()
                                 : querySpec;
    final List<Filter> pushdownFilters = getPushdownFilters(spec);
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        rowSignature,
        unmaskedColumns(rowSignature, spec.getPhysicalColumns(), access),
        authorizationColumns
    );
    final Integer providerRowLimit = getProviderRowLimit(rowLimit, spec.getFilter(), pushdownFilters, access);
    final QueryContext queryContext = spec.getQueryContext();
    final Closer closer = Closer.create();
    // Each kind of cursor asks the provider for its own row groups, only once the cursor is made.
    return new CursorHolder()
    {
      @Override
      public Cursor asCursor()
      {
        final Iterable<Object[]> rows = SystemTableRowGroup.toRows(
            dataProvider.getRowGroups(pushdownFilters, columns, ROW_GROUP_SIZE, providerRowLimit, queryContext),
            columns
        );
        final CursorHolder rowCursorHolder = closer.register(
            new RowBasedCursorFactory<>(makeAuthorizedRowSequence(rows, access), rowAdapter, rowSignature)
                .makeCursorHolder(spec)
        );
        return rowCursorHolder.asCursor();
      }

      @Override
      public boolean canVectorize()
      {
        return SystemTableVectorCursor.canVectorize(spec, rowSignature);
      }

      @Override
      public VectorCursor asVectorCursor()
      {
        if (!canVectorize()) {
          throw DruidException.defensive("This query on a system table can't be vectorized");
        }
        final int vectorSize = queryContext.getVectorSize();
        return closer.register(
            new SystemTableVectorCursor(
                () -> dataProvider.getRowGroups(pushdownFilters, columns, vectorSize, providerRowLimit, queryContext)
                                  .iterator(),
                access,
                authorizationColumns,
                columns,
                spec
            )
        );
      }

      @Nullable
      @Override
      public List<OrderBy> getOrdering()
      {
        // The same ordering as the row-based cursor holder that asCursor makes reports, whichever cursor is made.
        return Cursors.preferDescendingTimeOrdering(spec) ? Cursors.descendingTimeOrder() : Cursors.ascendingTimeOrder();
      }

      @Override
      public void close()
      {
        CloseableUtils.closeAndWrapExceptions(closer);
      }
    };
  }

  /**
   * Returns the provider's rows that the caller may read.
   * Values the caller may not read aren't replaced here: see {@link #maskingVirtualColumns}.
   * The sequence closes the rows' iterator, if it's {@link Closeable}, once the sequence is closed or fully read, even
   * if reading stopped early or failed.
   */
  static Sequence<Object[]> makeAuthorizedRowSequence(final Iterable<Object[]> rows, final SystemTableAccess access)
  {
    final Sequence<Object[]> rowSequence = new BaseSequence<>(
        new BaseSequence.IteratorMaker<>()
        {
          @Override
          public Iterator<Object[]> make()
          {
            return rows.iterator();
          }

          @Override
          public void cleanup(final Iterator<Object[]> iterator)
          {
            if (iterator instanceof Closeable closeable) {
              CloseableUtils.closeAndWrapExceptions(closeable);
            }
          }
        }
    );
    return access.rowPredicate() == null ? rowSequence : rowSequence.filter(access.rowPredicate()::test);
  }

  /**
   * Returns a constant virtual column for each column whose values the caller may not read, with the name of the
   * column and the value that replaces it.
   */
  static VirtualColumns maskingVirtualColumns(final SystemTableAccess access, final RowSignature signature)
  {
    final List<VirtualColumn> virtualColumns = new ArrayList<>();
    for (final Map.Entry<String, Object> masked : access.maskedValues().entrySet()) {
      final ExprEval<?> replacement = SystemTableAccess.replacement(signature, masked.getKey(), masked.getValue());
      virtualColumns.add(
          new ExpressionVirtualColumn(masked.getKey(), replacement.toExpr(), ExpressionType.toColumnType(replacement.type()))
      );
    }
    return VirtualColumns.create(virtualColumns);
  }

  /**
   * Returns the columns that the provider must fill for a query that reads the given columns: the masked columns are
   * replaced, so the provider doesn't fill them, and doesn't compute values that the caller may not read.
   *
   * @param queriedColumns columns the query reads, or null if it may read every column
   * @return the columns to fill, or null if the provider must fill every column
   */
  @Nullable
  public static Set<String> unmaskedColumns(
      final RowSignature signature,
      @Nullable final Set<String> queriedColumns,
      final SystemTableAccess access
  )
  {
    if (!access.masksValues()) {
      return queriedColumns;
    }
    final Set<String> columns = new HashSet<>(queriedColumns == null ? signature.getColumnNames() : queriedColumns);
    columns.removeAll(access.maskedValues().keySet());
    return columns;
  }

  /**
   * Returns a value of a {@code STRING} column as a string, and keeps the string in place of the value, so a value that
   * is read many times, such as by a sort, is converted once.
   */
  @Nullable
  static String readString(final Object[] values, final int index)
  {
    final Object value = values[index];
    if (value == null || value instanceof String) {
      return (String) value;
    }
    final String string = value.toString();
    values[index] = string;
    return string;
  }

  /**
   * Reads the columns of a row of the table by name.
   */
  public RowAdapter<Object[]> getRowAdapter()
  {
    return rowAdapter;
  }

  @Override
  public RowSignature getRowSignature()
  {
    return rowSignature;
  }

  @Nullable
  @Override
  public ColumnCapabilities getColumnCapabilities(final String column)
  {
    final ColumnCapabilities capabilities = capabilitiesCursorFactory.getColumnCapabilities(column);
    if (capabilities != null && capabilities.is(ValueType.STRING)) {
      // String columns of system tables hold single values, which lets vectorized engines group by them.
      return ColumnCapabilitiesImpl.copyOf(capabilities).setHasMultipleValues(false);
    }
    return capabilities;
  }

  /**
   * Returns the row limit the provider gets, or null if it must return every row that matches the pushdown filters.
   * The provider gets the query's row limit only when every one of those rows reaches the caller:
   * when the pushdown filters are the whole filter and the caller may read every row.
   * Otherwise the cursor drops rows the provider returns,
   * so a provider that stopped after the limit could return too few.
   */
  @Nullable
  static Integer getProviderRowLimit(
      @Nullable final Integer rowLimit,
      @Nullable final Filter filter,
      final List<Filter> pushdownFilters,
      final SystemTableAccess access
  )
  {
    final int conjuncts = filter == null ? 0 : filter instanceof AndFilter andFilter ? andFilter.getFilters().size() : 1;
    return access.rowPredicate() == null && pushdownFilters.size() == conjuncts ? rowLimit : null;
  }

  /**
   * Returns the conjuncts of the query filter that read only pushdown columns.
   */
  private List<Filter> getPushdownFilters(final CursorBuildSpec spec)
  {
    return getPushdownFilters(dataProvider, spec.getFilter(), spec.getVirtualColumns());
  }

  /**
   * Returns the conjuncts of a filter that read only the provider's pushdown columns. A column that a virtual column
   * of the query replaces isn't the provider's column, so filters on it aren't pushed down.
   * That includes the masked columns, which the provider would filter on before they're masked.
   */
  static List<Filter> getPushdownFilters(
      final SystemTableDataProvider provider,
      @Nullable final Filter filter,
      final VirtualColumns virtualColumns
  )
  {
    final Set<String> pushdownColumns = provider.getPushdownColumns();
    if (pushdownColumns.isEmpty() || filter == null) {
      return List.of();
    }

    final Collection<Filter> conjuncts = filter instanceof AndFilter andFilter
                                         ? andFilter.getFilters()
                                         : List.of(filter);
    final List<Filter> pushdownFilters = new ArrayList<>();
    for (final Filter conjunct : conjuncts) {
      final Set<String> requiredColumns = conjunct.getRequiredColumns();
      if (!requiredColumns.isEmpty()
          && pushdownColumns.containsAll(requiredColumns)
          && requiredColumns.stream().noneMatch(virtualColumns::exists)) {
        pushdownFilters.add(conjunct);
      }
    }
    return pushdownFilters;
  }
}
