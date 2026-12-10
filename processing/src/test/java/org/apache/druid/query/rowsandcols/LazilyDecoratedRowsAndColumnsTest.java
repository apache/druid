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


package org.apache.druid.query.rowsandcols;

import org.apache.druid.query.operator.OffsetLimit;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumnsTest;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;

public class LazilyDecoratedRowsAndColumnsTest
{
  /**
   * Materializing a few rows takes memory for those rows, not the whole default capacity of 200 MiB.
   * A window query materializes its rows this way, for example to apply a LIMIT after a sort, so each such query used
   * to allocate the whole capacity whatever its row count.
   */
  private static final long MAX_ALLOCATED_BYTES = 20 << 20;

  private static final RowSignature SIGNATURE = RowSignature.builder()
                                                            .add("__time", ColumnType.LONG)
                                                            .add("value", ColumnType.STRING)
                                                            .build();

  @Test
  public void testMaterializingRowsWithoutCursorFactoryAllocatesOnlyWhatTheyNeed()
  {
    final RowsAndColumns base = MapOfColumnsRowsAndColumns.fromRowObjects(rows(10), SIGNATURE);
    Assertions.assertNull(base.as(CursorFactory.class));

    assertMaterializesTwoRowsCheaply(base);
  }

  @Test
  public void testMaterializingRowsOfCursorFactoryAllocatesOnlyWhatTheyNeed()
  {
    try (final ColumnBasedFrameRowsAndColumns base = ColumnBasedFrameRowsAndColumnsTest.buildFrame(
        MapOfColumnsRowsAndColumns.fromRowObjects(rows(10), SIGNATURE)
    )) {
      Assertions.assertNotNull(base.as(CursorFactory.class));

      assertMaterializesTwoRowsCheaply(base);
    }
  }

  private static void assertMaterializesTwoRowsCheaply(final RowsAndColumns base)
  {
    final com.sun.management.ThreadMXBean threads =
        (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    final LazilyDecoratedRowsAndColumns rowsAndColumns = new LazilyDecoratedRowsAndColumns(
        base,
        null,
        null,
        null,
        OffsetLimit.limit(2),
        null,
        null,
        null
    );

    final long allocatedBefore = threads.getCurrentThreadAllocatedBytes();
    Assertions.assertEquals(2, rowsAndColumns.numRows());
    final long allocated = threads.getCurrentThreadAllocatedBytes() - allocatedBefore;

    Assertions.assertEquals("value1", rowsAndColumns.findColumn("value").toAccessor().getObject(1));
    Assertions.assertTrue(allocated < MAX_ALLOCATED_BYTES, "allocated " + allocated + " bytes");
  }

  private static Object[][] rows(final int numRows)
  {
    final Object[][] rows = new Object[numRows][];
    for (int i = 0; i < numRows; i++) {
      rows[i] = new Object[]{(long) i, "value" + i};
    }
    return rows;
  }
}
