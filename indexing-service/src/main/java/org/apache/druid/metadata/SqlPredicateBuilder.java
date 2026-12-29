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

package org.apache.druid.metadata;

import org.skife.jdbi.v2.Query;

import javax.annotation.Nullable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;

/**
 * Converts a {@link TaskStorageQueryFilter} to a SQL predicate on the task table and its corresponding bindings.
 *
 * <p>SQL generation and parameter binding intentionally happen together so that a generated placeholder cannot get out
 * of sync with the bindings applied to the query.</p>
 */
final class SqlPredicateBuilder
{
  /**
   * Most values bound across all columns. Databases limit the parameters of one statement (SQL Server allows 2100), so
   * columns past this many values are left to the query rather than failing it.
   */
  static final int MAX_BOUND_VALUES = 1000;

  private final StringBuilder sql = new StringBuilder();
  private final Map<String, Object> bindings = new LinkedHashMap<>();

  /**
   * @param dataSource            datasource of the legacy task APIs, or null to read every datasource
   * @param filter                candidate filter on the task table
   * @param mayHaveUnmigratedRows whether rows written before the task migration may have NULL group ID and type.
   *                              The task payload has their values, so the predicate then keeps those rows.
   */
  SqlPredicateBuilder(
      @Nullable final String dataSource,
      final TaskStorageQueryFilter filter,
      final boolean mayHaveUnmigratedRows
  )
  {
    if (dataSource != null) {
      appendStringValues("datasource", "legacy_datasource_filter", List.of(dataSource), false);
    }
    appendCreatedTimeBound(">=", "task_filter_min_created_time", filter.getMinCreatedTime());
    appendCreatedTimeBound("<=", "task_filter_max_created_time", filter.getMaxCreatedTime());
    // The caller applies its whole filter to the rows read from storage, so skipping a column returns more candidate
    // rows but cannot change the result.
    for (final Map.Entry<TaskStorageQueryFilter.Column, SortedSet<String>> entry : filter.getColumnValues().entrySet()) {
      final TaskStorageQueryFilter.Column column = entry.getKey();
      final SortedSet<String> values = entry.getValue();
      if (!values.isEmpty() && bindings.size() + values.size() <= MAX_BOUND_VALUES) {
        appendStringValues(
            column.getMetadataColumnName(),
            "task_filter_" + column.getMetadataColumnName(),
            List.copyOf(values),
            mayHaveUnmigratedRows && column.isNullInUnmigratedRows()
        );
      }
    }
  }

  String getSql()
  {
    return sql.toString();
  }

  <T> Query<T> bind(final Query<T> query)
  {
    Query<T> boundQuery = query;
    for (final Map.Entry<String, Object> binding : bindings.entrySet()) {
      boundQuery = boundQuery.bind(binding.getKey(), binding.getValue());
    }
    return boundQuery;
  }

  private void appendCreatedTimeBound(final String operator, final String parameter, @Nullable final String bound)
  {
    if (bound != null) {
      sql.append(" AND created_date ").append(operator).append(" :").append(parameter).append(' ');
      bindings.put(parameter, bound);
    }
  }

  private void appendStringValues(
      final String column,
      final String parameterPrefix,
      final List<String> values,
      final boolean includeNull
  )
  {
    sql.append(" AND ");
    if (includeNull) {
      sql.append('(');
    }
    sql.append(column);
    if (values.size() == 1) {
      sql.append(" = :").append(parameterPrefix).append("_0");
    } else {
      sql.append(" IN (");
      appendParameters(parameterPrefix, values);
      sql.append(')');
    }
    if (includeNull) {
      sql.append(" OR ").append(column).append(" IS NULL)");
    }
    sql.append(' ');
    addBindings(parameterPrefix, values);
  }

  private void appendParameters(final String parameterPrefix, final List<String> values)
  {
    for (int i = 0; i < values.size(); i++) {
      if (i > 0) {
        sql.append(", ");
      }
      sql.append(':').append(parameterPrefix).append('_').append(i);
    }
  }

  private void addBindings(final String parameterPrefix, final List<String> values)
  {
    for (int i = 0; i < values.size(); i++) {
      bindings.put(parameterPrefix + '_' + i, values.get(i));
    }
  }
}
