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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Set;

public class SystemTableColumnSelectionTest
{
  private static final RowSignature SIGNATURE = RowSignature.builder()
                                                            .add("datasource", ColumnType.STRING)
                                                            .add("task_id", ColumnType.STRING)
                                                            .add("size", ColumnType.LONG)
                                                            .build();

  /**
   * The columns read are the ones the query reads and the ones the row authorizer reads. Names that aren't columns of
   * the table, such as virtual columns or __time, are ignored.
   */
  @Test
  public void testReadsQueriedAndAuthorizationColumns()
  {
    final SystemTableColumnSelection columns =
        SystemTableColumnSelection.of(SIGNATURE, Set.of("size", "v0", "__time"), Set.of("datasource"));

    Assertions.assertTrue(columns.isRead(0));
    Assertions.assertFalse(columns.isRead(1));
    Assertions.assertTrue(columns.isRead(2));
    Assertions.assertTrue(columns.isRead("datasource"));
    Assertions.assertFalse(columns.isRead("task_id"));
    Assertions.assertFalse(columns.isRead("v0"));
  }

  /**
   * A query that may read every column, as one without a column list does, reads every column.
   */
  @Test
  public void testReadsEveryColumn()
  {
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(SIGNATURE, null, Set.of());

    Assertions.assertEquals(SystemTableColumnSelection.all(SIGNATURE), columns);
    Assertions.assertTrue(columns.isRead("task_id"));
  }

  /**
   * An authorization column must be a column of the table, or its rows couldn't be authorized.
   */
  @Test
  public void testRejectsUnknownAuthorizationColumn()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> SystemTableColumnSelection.of(SIGNATURE, Set.of("size"), Set.of("dataSource"))
    );
    Assertions.assertEquals("Authorization column[dataSource] is not a column of the table", e.getMessage());
  }
}
