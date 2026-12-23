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
import org.apache.druid.segment.column.RowSignature;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.Set;

/**
 * The columns of a system table that a {@link SystemTableDataProvider} must fill in each row,
 * by their position in the table's row signature.
 * They are the columns the query reads, except those whose values the caller may not read, and the columns that the
 * table's row authorizer reads, which {@link SystemTableDescriptor#getAuthorizationColumns()} names.
 * The provider can leave the other columns null.
 */
public final class SystemTableColumnSelection
{
  private final RowSignature signature;
  private final boolean[] read;

  private SystemTableColumnSelection(final RowSignature signature, final boolean[] read)
  {
    this.signature = signature;
    this.read = read;
  }

  /**
   * Returns every column of the table.
   */
  public static SystemTableColumnSelection all(final RowSignature signature)
  {
    final boolean[] read = new boolean[signature.size()];
    Arrays.fill(read, true);
    return new SystemTableColumnSelection(signature, read);
  }

  /**
   * Returns the columns of the table that a query reads, together with the columns that the table's row authorizer
   * reads.
   * Queried names that aren't columns of the table, such as virtual columns, are ignored.
   *
   * @param signature            the table's row signature
   * @param queriedColumns       columns the query reads, or null if it may read every column
   * @param authorizationColumns columns the table's row authorizer reads
   * @throws DruidException if an authorization column isn't a column of the table, since its rows couldn't be
   *                        authorized.
   */
  public static SystemTableColumnSelection of(
      final RowSignature signature,
      @Nullable final Set<String> queriedColumns,
      final Set<String> authorizationColumns
  )
  {
    for (final String column : authorizationColumns) {
      if (signature.indexOf(column) < 0) {
        throw DruidException.defensive("Authorization column[%s] is not a column of the table", column);
      }
    }
    if (queriedColumns == null) {
      return all(signature);
    }
    final boolean[] read = new boolean[signature.size()];
    for (int column = 0; column < read.length; column++) {
      final String name = signature.getColumnName(column);
      read[column] = queriedColumns.contains(name) || authorizationColumns.contains(name);
    }
    return new SystemTableColumnSelection(signature, read);
  }

  /**
   * Returns the table's row signature, which column positions refer to.
   */
  public RowSignature getRowSignature()
  {
    return signature;
  }

  /**
   * Returns whether the provider must fill the column at the given position of the table's row signature.
   */
  public boolean isRead(final int column)
  {
    return read[column];
  }

  /**
   * Returns whether the provider must fill the column with the given name.
   * A name that isn't a column of the table isn't read.
   */
  public boolean isRead(final String column)
  {
    final int position = signature.indexOf(column);
    return position >= 0 && read[position];
  }

  @Override
  public boolean equals(final Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    final SystemTableColumnSelection that = (SystemTableColumnSelection) o;
    return signature.equals(that.signature) && Arrays.equals(read, that.read);
  }

  @Override
  public int hashCode()
  {
    return 31 * signature.hashCode() + Arrays.hashCode(read);
  }

  @Override
  public String toString()
  {
    final StringBuilder builder = new StringBuilder("SystemTableColumnSelection{");
    String separator = "";
    for (int column = 0; column < read.length; column++) {
      if (read[column]) {
        builder.append(separator).append(signature.getColumnName(column));
        separator = ", ";
      }
    }
    return builder.append('}').toString();
  }
}
