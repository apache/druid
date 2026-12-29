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
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;

/**
 * A column of a system table: its name, its type, and its position in the table's row signature.
 * The fields are public so that providers can read a column's position directly when writing rows.
 */
public final class SystemTableColumn
{
  public final String name;
  public final ColumnType type;
  public final int index;

  public SystemTableColumn(final String name, final ColumnType type, final int index)
  {
    this.name = name;
    this.type = type;
    this.index = index;
  }

  /**
   * Returns the signature of the given columns, in the given order.
   *
   * @throws DruidException if a column's index isn't its position in the signature
   */
  public static RowSignature toRowSignature(final SystemTableColumn... columns)
  {
    final RowSignature.Builder signature = RowSignature.builder();
    for (int i = 0; i < columns.length; i++) {
      if (columns[i].index != i) {
        throw DruidException.defensive(
            "Column[%s] has index[%d] but is at position[%d] of the signature",
            columns[i].name,
            columns[i].index,
            i
        );
      }
      signature.add(columns[i].name, columns[i].type);
    }
    return signature.build();
  }

  @Override
  public String toString()
  {
    return name + ":" + type + "@" + index;
  }
}
