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

import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.operator.OffsetLimit;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumnsTest;
import org.apache.druid.query.rowsandcols.semantic.DefaultRowsAndColumnsDecorator;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

public class LazilyDecoratedRowsAndColumnsTest
{
  @BeforeAll
  public static void setUpClass()
  {
    ExpressionProcessing.initializeForTests();
  }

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

  /**
   * The rows fail once all their frames together take more bytes than the limit, which names the query context
   * parameter that raises it.
   */
  @Test
  public void testRowsTakingMoreThanTheLimitFail()
  {
    final MapOfColumnsRowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(rows(1_000), SIGNATURE);
    final LazilyDecoratedRowsAndColumns rowsAndColumns = new LazilyDecoratedRowsAndColumns(
        rows,
        null,
        null,
        null,
        OffsetLimit.limit(900),
        null,
        null,
        4_096L,
        10_000L
    );

    final ResourceLimitExceededException exception =
        Assertions.assertThrows(ResourceLimitExceededException.class, rowsAndColumns::numRows);
    Assertions.assertTrue(exception.getMessage().contains("10,000"), exception.getMessage());
    Assertions.assertTrue(exception.getMessage().contains("maxBytesMaterializedInWindow"), exception.getMessage());
  }

  /**
   * When decorations add up, a later limit on the materialized bytes doesn't raise an earlier one.
   */
  @Test
  public void testLaterLimitDoesntRaiseEarlierOne()
  {
    final MapOfColumnsRowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(rows(1_000), SIGNATURE);
    final DefaultRowsAndColumnsDecorator decorator = new DefaultRowsAndColumnsDecorator(rows);
    decorator.setOffsetLimit(OffsetLimit.limit(900));
    decorator.setMaxMaterializedBytes(10_000L);
    decorator.setMaxMaterializedBytes(Long.MAX_VALUE);

    final RowsAndColumns decorated = decorator.toRowsAndColumns();
    Assertions.assertThrows(ResourceLimitExceededException.class, decorated::numRows);
  }

  /**
   * Rows that only restrict the columns of rows materialized into several frames are returned as those frames.
   */
  @Test
  public void testRestrictedRowsAreReturnedAsTheFramesOfTheRowsTheyRestrict()
  {
    final MapOfColumnsRowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(rows(1_000), SIGNATURE);
    final LazilyDecoratedRowsAndColumns inner =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(900), null, null, 4_096L);
    final LazilyDecoratedRowsAndColumns outer = new LazilyDecoratedRowsAndColumns(
        inner,
        null,
        null,
        null,
        OffsetLimit.NONE,
        null,
        new LinkedHashSet<>(List.of("value")),
        4_096L
    );

    final List<RowsAndColumns> frames = outer.toFrames();
    Assertions.assertTrue(frames.size() > 1, "frames: " + frames.size());
    Assertions.assertEquals(900, frames.stream().mapToInt(RowsAndColumns::numRows).sum());
  }

  /**
   * Rows that don't fit in one frame are written into several, whether or not the rows have a cursor factory.
   * The offset, filter and virtual columns apply across those frames.
   * The rows used to fail once one frame was full, which a window query hit when its leaf scan matched many rows.
   */
  @Test
  public void testDecorationsApplyAcrossFrames()
  {
    final MapOfColumnsRowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(rows(1_000), SIGNATURE);
    final Filter filter = new NotDimFilter(new EqualityFilter("value", ColumnType.STRING, "value7", null)).toFilter();

    final List<Object> expected = new ArrayList<>();
    for (int i = 5; i < 1_000 && expected.size() < 800; i++) {
      if (i != 7) {
        expected.add("value" + i);
      }
    }

    final LazilyDecoratedRowsAndColumns withoutCursorFactory = decorate(rows, filter, VirtualColumns.EMPTY);
    Assertions.assertEquals(expected, values(withoutCursorFactory, "value"));
    Assertions.assertTrue(withoutCursorFactory.toFrames().size() > 1);
    try (final ColumnBasedFrameRowsAndColumns frame = ColumnBasedFrameRowsAndColumnsTest.buildFrame(rows)) {
      final VirtualColumns virtualColumns = VirtualColumns.create(
          new ExpressionVirtualColumn("upper_value", "upper(value)", ColumnType.STRING, TestExprMacroTable.INSTANCE)
      );
      final LazilyDecoratedRowsAndColumns decorated = decorate(frame, filter, virtualColumns);
      Assertions.assertEquals(expected, values(decorated, "value"));
      Assertions.assertEquals("VALUE5", decorated.findColumn("upper_value").toAccessor().getObject(0));
      Assertions.assertEquals("VALUE805", decorated.findColumn("upper_value").toAccessor().getObject(799));
      Assertions.assertTrue(decorated.toFrames().size() > 1);
    }
  }

  /**
   * Rows that fit in one frame, or that are none, are returned as one frame.
   */
  @Test
  public void testRowsThatFitInOneFrameAreOneFrame()
  {
    final MapOfColumnsRowsAndColumns rows = MapOfColumnsRowsAndColumns.fromRowObjects(rows(10), SIGNATURE);

    final LazilyDecoratedRowsAndColumns few =
        new LazilyDecoratedRowsAndColumns(rows, null, null, null, OffsetLimit.limit(5), null, null, null);
    Assertions.assertEquals(List.of(few.toFrameRowsAndColumns()), few.toFrames());
    Assertions.assertEquals(5, few.toFrames().get(0).numRows());

    final Filter none = new EqualityFilter("value", ColumnType.STRING, "missing", null).toFilter();
    final LazilyDecoratedRowsAndColumns empty =
        new LazilyDecoratedRowsAndColumns(rows, null, none, null, OffsetLimit.NONE, null, null, null);
    Assertions.assertEquals(1, empty.toFrames().size());
    Assertions.assertEquals(0, empty.toFrames().get(0).numRows());
  }

  private static LazilyDecoratedRowsAndColumns decorate(
      final RowsAndColumns base,
      final Filter filter,
      final VirtualColumns virtualColumns
  )
  {
    return new LazilyDecoratedRowsAndColumns(
        base,
        null,
        filter,
        virtualColumns.isEmpty() ? null : virtualColumns,
        new OffsetLimit(5, 800),
        null,
        null,
        4_096L
    );
  }

  private static List<Object> values(final RowsAndColumns rowsAndColumns, final String column)
  {
    final ColumnAccessor accessor = rowsAndColumns.findColumn(column).toAccessor();
    final List<Object> values = new ArrayList<>();
    for (int i = 0; i < accessor.numRows(); i++) {
      values.add(accessor.getObject(i));
    }
    return values;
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
