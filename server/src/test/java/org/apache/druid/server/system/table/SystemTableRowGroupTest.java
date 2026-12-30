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
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class SystemTableRowGroupTest
{
  private static final RowSignature SIGNATURE = RowSignature
      .builder()
      .add("name", ColumnType.STRING)
      .add("count", ColumnType.LONG)
      .add("ratio", ColumnType.DOUBLE)
      .build();

  /**
   * Values of columns that are neither {@code LONG} nor {@code STRING} are held as they are, so such tables can be read
   * through the row path, though not vectorized.
   */
  @Test
  public void testHoldsValuesOfOtherTypesAsTheyAre()
  {
    final List<Object[]> rows = List.of(
        new Object[]{"a", 1L, 0.5},
        new Object[]{"b", null, null},
        new Object[]{null, 3L, 1.5}
    );

    final List<List<Object>> readRows = new ArrayList<>();
    for (final Object[] row : SystemTableRowGroup.toRows(
        SystemTableRowGroup.fromRows(rows, SystemTableColumnSelection.all(SIGNATURE), 2),
        SystemTableColumnSelection.all(SIGNATURE)
    )) {
      readRows.add(Arrays.asList(row));
    }

    Assertions.assertEquals(
        List.of(Arrays.asList("a", 1L, 0.5), Arrays.asList("b", null, null), Arrays.asList(null, 3L, 1.5)),
        readRows
    );
    Assertions.assertFalse(SystemTableVectorCursor.canVectorize(CursorBuildSpec.FULL_SCAN, SIGNATURE));
  }

  @Test
  public void testRejectsStringColumnValueThatIsNotAString()
  {
    final List<Object[]> rows = List.<Object[]>of(new Object[]{1L, 1L, 0.5});

    Assertions.assertThrows(
        DruidException.class,
        () -> SystemTableRowGroup.fromRows(rows, SystemTableColumnSelection.all(SIGNATURE), 2).iterator().next()
    );
  }

  @Test
  public void testRejectsObjectsInLongAndStringColumns()
  {
    final SystemTableRowGroup rowGroup = new SystemTableRowGroup(SIGNATURE, 1);

    Assertions.assertThrows(DruidException.class, () -> rowGroup.setObject(0, 0, "a"));
    Assertions.assertThrows(DruidException.class, () -> rowGroup.setObject(1, 0, 1L));
    rowGroup.setObject(2, 0, 0.5);
    rowGroup.setSize(1);
    Assertions.assertEquals(0.5, rowGroup.get(2, 0));
  }
}
