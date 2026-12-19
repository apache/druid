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

package org.apache.druid.query;

import com.google.common.collect.Iterables;
import org.apache.druid.error.DruidException;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Predicate;

/**
 * The rows of a system table that a caller may read, and the values in them it may not, decided when the query is
 * authorized.
 * It is attached to a {@link SystemTableDataSource} on the server that authorized the query and is never serialized,
 * so a client can't supply one.
 *
 * @param rowPredicate rows the caller may read, given in the table's row-signature order, or null if the caller may
 *                     read every row
 * @param maskedValues columns whose values the caller may not read, each with the value that replaces it in every row,
 *                     which may be null.
 *                     Queries read the replacement, as a value of the column's type, wherever they read the column,
 *                     filters included.
 *                     A table whose access masks values must be local-only: see {@code SystemTableRowAuthorizer}.
 */
public record SystemTableAccess(@Nullable Predicate<Object[]> rowPredicate, Map<String, Object> maskedValues)
{
  /**
   * Access to every row of the table, and every value in them.
   */
  public static final SystemTableAccess ALL_ROWS = new SystemTableAccess(null, Map.of());

  public SystemTableAccess
  {
    // A copy that allows null replacements, which Map.copyOf doesn't.
    maskedValues = Collections.unmodifiableMap(new LinkedHashMap<>(maskedValues));
  }

  /**
   * Access to the rows that match the predicate, and every value in them.
   */
  public SystemTableAccess(@Nullable final Predicate<Object[]> rowPredicate)
  {
    this(rowPredicate, Map.of());
  }

  /**
   * Returns whether the caller may not read some of the values of the rows it may read.
   */
  public boolean masksValues()
  {
    return !maskedValues.isEmpty();
  }

  /**
   * Returns the rows the caller may read, with the values it may not read replaced.
   * The masked values are replaced in the given row arrays, so each row must be an array that nothing else reads.
   *
   * @param rows      rows of the table
   * @param signature the table's row signature, which gives the rows' column order
   */
  public Iterable<Object[]> apply(final Iterable<Object[]> rows, final RowSignature signature)
  {
    final Iterable<Object[]> readableRows = rowPredicate == null ? rows : Iterables.filter(rows, rowPredicate::test);
    if (!masksValues()) {
      return readableRows;
    }
    final int[] maskedColumns = maskedColumns(signature);
    final Object[] replacements = replacements(signature);
    return Iterables.transform(readableRows, row -> mask(row, maskedColumns, replacements));
  }

  /**
   * Returns the positions of the masked columns in the table's row signature, in the order of {@link #maskedValues}.
   */
  public int[] maskedColumns(final RowSignature signature)
  {
    final int[] positions = new int[maskedValues.size()];
    int i = 0;
    for (final String column : maskedValues.keySet()) {
      positions[i] = signature.indexOf(column);
      if (positions[i] < 0) {
        throw DruidException.defensive("Masked column[%s] is not a column of the table", column);
      }
      i++;
    }
    return positions;
  }

  /**
   * Returns the replacements of the masked columns, in the order of {@link #maskedValues}, each as a value of its
   * column's type, as queries read it.
   */
  public Object[] replacements(final RowSignature signature)
  {
    final Object[] replacements = new Object[maskedValues.size()];
    int i = 0;
    for (final Map.Entry<String, Object> masked : maskedValues.entrySet()) {
      replacements[i++] = replacement(signature, masked.getKey(), masked.getValue()).value();
    }
    return replacements;
  }

  /**
   * Returns the replacement of a masked column as a constant of the column's type.
   */
  public static ExprEval<?> replacement(final RowSignature signature, final String column, @Nullable final Object value)
  {
    final ColumnType type = signature.getColumnType(column).orElseThrow(
        () -> DruidException.defensive("Masked column[%s] is not a typed column of the table", column)
    );
    return ExprEval.ofType(ExpressionType.fromColumnType(type), value);
  }

  /**
   * Replaces the masked values of a row, given the positions from {@link #maskedColumns} and the values from
   * {@link #replacements}.
   */
  public static Object[] mask(final Object[] row, final int[] maskedColumns, final Object[] replacements)
  {
    for (int i = 0; i < maskedColumns.length; i++) {
      row[maskedColumns[i]] = replacements[i];
    }
    return row;
  }
}
