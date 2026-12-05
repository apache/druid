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


package org.apache.druid.server.system.table.query;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.system.table.JsonString;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

public class QueriesTableDataProvider implements SystemTableDataProvider
{
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(
      QueriesTableDescriptor.COL_ID.name,
      QueriesTableDescriptor.COL_ENGINE.name,
      QueriesTableDescriptor.COL_INITIAL_QUERY_ID.name,
      QueriesTableDescriptor.COL_SERVER.name,
      QueriesTableDescriptor.COL_SERVER_TYPE.name
  );

  private final Set<RunningQueryProvider> queryProviders;
  private final ObjectMapper jsonMapper;

  @Inject
  public QueriesTableDataProvider(
      final Set<RunningQueryProvider> queryProviders,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.queryProviders = queryProviders;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Skips rows that can't match the equality and {@code IN} filters on the pushdown columns.
   * Providers of engines that can't match aren't asked for their queries.
   * Fills only the columns the query reads, so the {@code info} column, the only costly one, is built only when read.
   * It is a {@link JsonString}, which is serialized only for the rows that the query reads it of.
   * The row authorizer requires {@code STATE READ} for the whole table and reads no column.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return () -> new RowGroupIterator(getRows(filters).iterator(), columns, maxRows);
  }

  private List<Row> getRows(final List<Filter> filters)
  {
    final Map<String, Set<String>> allowedValues = SystemTableStringFilters.getStringValues(filters);
    final List<Row> rows = new ArrayList<>();
    for (final RunningQueryProvider queryProvider : queryProviders) {
      final String engine = queryProvider.getEngine();
      if (!matches(allowedValues.get(QueriesTableDescriptor.COL_ENGINE.name), engine)) {
        continue;
      }

      for (final RunningQueryProvider.Query query : queryProvider.getQueries()) {
        if (matches(query, allowedValues)) {
          rows.add(new Row(engine, query));
        }
      }
    }
    return rows;
  }

  private static boolean matches(final RunningQueryProvider.Query query, final Map<String, Set<String>> allowedValues)
  {
    return matches(allowedValues.get(QueriesTableDescriptor.COL_ID.name), query.id())
           && matches(allowedValues.get(QueriesTableDescriptor.COL_INITIAL_QUERY_ID.name), query.initialQueryId())
           && matches(allowedValues.get(QueriesTableDescriptor.COL_SERVER.name), query.server())
           && matches(allowedValues.get(QueriesTableDescriptor.COL_SERVER_TYPE.name), query.serverType());
  }

  /**
   * Returns whether the value is allowed, where a null value never matches an equality filter.
   */
  private static boolean matches(@Nullable final Set<String> allowedValues, @Nullable final String value)
  {
    return allowedValues == null || (value != null && allowedValues.contains(value));
  }

  /**
   * Writes a query into the given row of the group.
   * Every column the query reads is set, nulls included, since the group is refilled for each group of rows.
   */
  private void writeRow(
      final SystemTableRowGroup group,
      final int rowIndex,
      final SystemTableColumnSelection columns,
      final Row row
  )
  {
    final RunningQueryProvider.Query query = row.query();
    setString(group, columns, QueriesTableDescriptor.COL_SERVER, rowIndex, query.server());
    setString(group, columns, QueriesTableDescriptor.COL_SERVER_TYPE, rowIndex, query.serverType());
    setString(group, columns, QueriesTableDescriptor.COL_ID, rowIndex, query.id());
    setString(group, columns, QueriesTableDescriptor.COL_ENGINE, rowIndex, row.engine());
    setString(group, columns, QueriesTableDescriptor.COL_STATE, rowIndex, query.state());
    setString(group, columns, QueriesTableDescriptor.COL_INITIAL_QUERY_ID, rowIndex, query.initialQueryId());
    if (columns.isRead(QueriesTableDescriptor.COL_IS_INITIAL_QUERY.index)) {
      group.setLong(QueriesTableDescriptor.COL_IS_INITIAL_QUERY.index, rowIndex, query.initialQuery() ? 1L : 0L);
    }
    if (columns.isRead(QueriesTableDescriptor.COL_INFO.index)) {
      group.setString(QueriesTableDescriptor.COL_INFO.index, rowIndex, JsonString.of(query.info().get(), jsonMapper));
    }
  }

  private static void setString(
      final SystemTableRowGroup group,
      final SystemTableColumnSelection columns,
      final SystemTableColumn column,
      final int rowIndex,
      @Nullable final String value
  )
  {
    if (columns.isRead(column.index)) {
      group.setString(column.index, rowIndex, value);
    }
  }

  private record Row(String engine, RunningQueryProvider.Query query)
  {
  }

  /**
   * Refills one row group with each group of rows.
   */
  private class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final Iterator<Row> rows;
    private final SystemTableColumnSelection columns;
    private final int maxRows;
    private final SystemTableRowGroup group;

    RowGroupIterator(final Iterator<Row> rows, final SystemTableColumnSelection columns, final int maxRows)
    {
      this.rows = rows;
      this.columns = columns;
      this.maxRows = maxRows;
      this.group = new SystemTableRowGroup(columns.getRowSignature(), maxRows);
    }

    @Override
    public boolean hasNext()
    {
      return rows.hasNext();
    }

    @Override
    public SystemTableRowGroup next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      int size = 0;
      for (; size < maxRows && rows.hasNext(); size++) {
        writeRow(group, size, columns, rows.next());
      }
      group.setSize(size);
      return group;
    }
  }
}
