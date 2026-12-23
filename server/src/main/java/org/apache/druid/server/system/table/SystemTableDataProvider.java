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

import org.apache.druid.query.QueryContext;
import org.apache.druid.query.filter.Filter;

import java.util.List;
import java.util.Set;

/**
 * Supplies this server's rows of one system table. Authorization isn't applied here: the caller's
 * {@link org.apache.druid.query.SystemTableAccess} filters and masks the rows wherever they are read.
 *
 * <p>The provider is bound on the services that serve the table. For example, the provider of
 * {@code sys.server_properties} is bound on every service.</p>
 */
public interface SystemTableDataProvider
{
  /**
   * Columns whose filters {@link #getRowGroups} can use to read fewer rows from storage.
   */
  default Set<String> getPushdownColumns()
  {
    return Set.of();
  }

  /**
   * Returns the table's rows as {@link SystemTableRowGroup row groups}, each time it's called.
   * Each iteration of the result is one pass over the rows.
   * A {@code STRING} column holds a single {@link String} or null, and a {@code LONG} column holds a long or null.
   * It's called synchronously on the thread that runs the query.
   *
   * <p>A provider must fill the columns that {@code columns} says are read, and can leave the others null to skip
   * computing them.
   * Each row group holds at least one row and at most {@code maxRows} rows.
   * The provider may refill the same row group for each group of a pass, so a row group is valid only until the
   * iterator is used again, and the query may change it in the meantime, for example to remove rows that the caller
   * may not read.
   * A provider that builds each row as an array can return {@link SystemTableRowGroup#fromRows}.</p>
   *
   * <p>This method must not read any rows: they're read only when the result is iterated, and each iteration reads
   * them again.
   * A query may call this method without iterating the result, and may iterate the result more than once, for example
   * when a cursor is reset.
   * If the iterator of the returned row groups is {@link java.io.Closeable}, it's closed once the query stops
   * reading it, even if the query stops early.</p>
   *
   * @param filters filters that read only {@link #getPushdownColumns() pushdown columns}. The result must include
   *                every row matching all of them, and may include other rows: the query applies its whole filter to
   *                the result.
   * @param columns the columns to fill: the columns the query reads, except those whose values the caller may not read,
   *                and the columns the table's row authorizer reads
   * @param maxRows the number of rows that a row group may hold at most
   */
  Iterable<SystemTableRowGroup> getRowGroups(List<Filter> filters,
                                             SystemTableColumnSelection columns,
                                             int maxRows);

  /**
   * Returns the table's row groups like {@link #getRowGroups(List, SystemTableColumnSelection, int)},
   * for a query with the given context.
   * Providers with options that the query sets through its context override this method;
   * the default ignores the context.
   *
   * @param filters      filters that read only {@link #getPushdownColumns() pushdown columns},
   *                     as for {@link #getRowGroups(List, SystemTableColumnSelection, int)}
   * @param columns      the columns to fill, as for {@link #getRowGroups(List, SystemTableColumnSelection, int)}
   * @param maxRows      the number of rows that a row group may hold at most
   * @param queryContext context of the query that reads the table
   */
  default Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows,
      final QueryContext queryContext
  )
  {
    return getRowGroups(filters, columns, maxRows);
  }
}
