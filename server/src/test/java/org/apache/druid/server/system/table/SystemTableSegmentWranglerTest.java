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

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.segment.CloseableShapeshifter;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public class SystemTableSegmentWranglerTest
{
  /**
   * A system table that wasn't authorized on this service can't be read.
   */
  @Test
  public void testRequiresAccess()
  {
    final SystemTableSegmentWrangler wrangler = wrangler();
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> wrangler.getSegmentsForIntervals(new SystemTableDataSource("tasks"), List.of())
    );
    Assertions.assertEquals(DruidException.Category.DEFENSIVE, e.getCategory());
  }

  @Test
  public void testRejectsUnservedTable()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> wrangler().getSegmentsForIntervals(
            new SystemTableDataSource("segments").withAccess(SystemTableAccess.ALL_ROWS),
            List.of()
        )
    );
    Assertions.assertEquals("System table[segments] is not served by this service", e.getMessage());
  }

  /**
   * The segment returns only the rows that the attached access allows.
   */
  @Test
  public void testAppliesAccess()
  {
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));
    final Segment segment = wrangler().getSegmentsForIntervals(
        new SystemTableDataSource("tasks").withAccess(access),
        List.of()
    ).iterator().next();

    Assertions.assertEquals(
        List.of("task1"),
        SystemTableCursorFactoryTest.readTaskIds(segment.as(CursorFactory.class), CursorBuildSpec.FULL_SCAN)
    );
  }

  /**
   * The segment asks its provider for the columns that the table's row authorizer reads, even if the query doesn't
   * read them, so the rows can be authorized.
   */
  @Test
  public void testPassesAuthorizationColumnsToProvider()
  {
    final SystemTableCursorFactoryTest.RecordingProvider provider =
        new SystemTableCursorFactoryTest.RecordingProvider();
    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));
    final Segment segment = wrangler(provider, Set.of("datasource")).getSegmentsForIntervals(
        new SystemTableDataSource("tasks").withAccess(access),
        List.of()
    ).iterator().next();

    final List<Object> taskIds = SystemTableCursorFactoryTest.readTaskIds(
        segment.as(CursorFactory.class),
        CursorBuildSpec.builder().setPhysicalColumns(Set.of("task_id")).build()
    );

    Assertions.assertTrue(provider.columns.isRead("datasource"));
    Assertions.assertEquals(List.of("task1"), taskIds);
  }

  /**
   * The row limit of the datasource reaches the provider, so it can stop reading early.
   */
  @Test
  public void testPassesRowLimitToProvider()
  {
    final SystemTableDataProvider provider = Mockito.spy(new SystemTableCursorFactoryTest.RecordingProvider());
    final Segment segment = wrangler(provider, Set.of()).getSegmentsForIntervals(
        new SystemTableDataSource("tasks").withAccess(SystemTableAccess.ALL_ROWS).withRowLimit(10),
        List.of()
    ).iterator().next();

    SystemTableCursorFactoryTest.readTaskIds(segment.as(CursorFactory.class), CursorBuildSpec.FULL_SCAN);

    Mockito.verify(provider).getRowGroups(
        ArgumentMatchers.any(),
        ArgumentMatchers.any(),
        ArgumentMatchers.anyInt(),
        ArgumentMatchers.eq(10),
        ArgumentMatchers.any()
    );
  }

  /**
   * Window queries read every row of the segment at once, when the rows are first needed.
   * If reading the provider's rows fails, their iterator is still closed.
   */
  @Test
  public void testWindowReadClosesProviderIteratorOnFailure()
  {
    final AtomicBoolean closed = new AtomicBoolean();
    final Iterator<Object[]> failingRows = new Iterator<>()
    {
      @Override
      public boolean hasNext()
      {
        return true;
      }

      @Override
      public Object[] next()
      {
        throw new IllegalStateException("failed to read rows");
      }
    };
    final SystemTableDataProvider provider = (filters, columns, maxRows) -> SystemTableRowGroup.fromRows(
        () -> CloseableIterators.wrap(failingRows, () -> closed.set(true)),
        columns,
        maxRows
    );
    final SystemTableSegment segment = new SystemTableSegment(
        provider,
        SystemTableCursorFactoryTest.SIGNATURE,
        Set.of(),
        SystemTableAccess.ALL_ROWS,
        null
    );

    final RowsAndColumns rowsAndColumns = (RowsAndColumns) segment.as(CloseableShapeshifter.class);
    Assertions.assertThrows(IllegalStateException.class, rowsAndColumns::numRows);
    Assertions.assertTrue(closed.get());
  }

  private static SystemTableSegmentWrangler wrangler()
  {
    return wrangler(new SystemTableCursorFactoryTest.RecordingProvider(), Set.of());
  }

  private static SystemTableSegmentWrangler wrangler(
      final SystemTableDataProvider provider,
      final Set<String> authorizationColumns
  )
  {
    final SystemTableDescriptor descriptor = new SystemTableDescriptor()
    {
      @Override
      public String getTableName()
      {
        return "tasks";
      }

      @Override
      public Set<NodeRole> getNodeRoles()
      {
        return Set.of();
      }

      @Override
      public RowSignature getRowSignature()
      {
        return SystemTableCursorFactoryTest.SIGNATURE;
      }

      @Override
      public SystemTableRowAuthorizer getRowAuthorizer()
      {
        return (authenticationResult, authorizerMapper) -> SystemTableAccess.ALL_ROWS;
      }

      @Override
      public Set<String> getAuthorizationColumns()
      {
        return authorizationColumns;
      }
    };
    return new SystemTableSegmentWrangler(
        Map.of("tasks", provider),
        Map.of("tasks", descriptor)
    );
  }
}
