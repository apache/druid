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

import javax.annotation.Nullable;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/**
 * The rows of a system table that a caller may read, and the values in them it may not, decided when the query is
 * authorized. It is attached to a {@link SystemTableDataSource} on the server that authorized the query and is never
 * serialized, so a client can't supply one.
 *
 * @param rowPredicate rows the caller may read, given in the table's row-signature order, or null if the caller may
 *                     read every row
 * @param rowMask      replaces the values of a readable row that the caller may not read, such as with null, and
 *                     returns the row, or is null if the caller may read every value.
 *                     It's given a row in the table's row-signature order, and may change and return that row.
 *                     Filters run on values after they're masked, except on the paths that a table with a mask
 *                     must not use: see {@code SystemTableRowAuthorizer}.
 */
public record SystemTableAccess(@Nullable Predicate<Object[]> rowPredicate, @Nullable UnaryOperator<Object[]> rowMask)
{
  /**
   * Access to every row of the table, and every value in them.
   */
  public static final SystemTableAccess ALL_ROWS = new SystemTableAccess(null, null);

  /**
   * Access to the rows that match the predicate, and every value in them.
   */
  public SystemTableAccess(@Nullable final Predicate<Object[]> rowPredicate)
  {
    this(rowPredicate, null);
  }

  /**
   * Returns the rows the caller may read, with the values it may not read replaced.
   */
  public Iterable<Object[]> apply(final Iterable<Object[]> rows)
  {
    final Iterable<Object[]> readableRows = rowPredicate == null ? rows : Iterables.filter(rows, rowPredicate::test);
    return rowMask == null ? readableRows : Iterables.transform(readableRows, rowMask::apply);
  }
}
