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

package org.apache.druid.indexing.overlord.supervisor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Optional;
import com.google.common.collect.Lists;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateManager;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public class SupervisorsTableDataProviderTest
{
  private static final int MAX_ROWS = 100;
  private static final SystemTableColumnSelection ALL_COLUMNS =
      SystemTableColumnSelection.all(SupervisorTableDescriptor.ROW_SIGNATURE);

  /**
   * A filter on supervisor_id builds rows for only the matching supervisors, without reading the state of others.
   * When every column is read, every column is filled.
   */
  @Test
  public void testReturnsSystemRowsAndPushesDownSupervisorId() throws Exception
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    // Distinct type and source, and a detailed state that differs from its basic state, catch swapped columns.
    final SupervisorSpec supervisorA = spec("supervisor-a", List.of("datasource-a"), false, "kafka", "topic-a");
    final SupervisorSpec supervisorB = new NoopSupervisorSpec("supervisor-b", List.of("datasource-b"));
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a", "supervisor-b"));
    Mockito.when(manager.getSupervisorState("supervisor-a"))
           .thenReturn(Optional.of(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM));
    Mockito.when(manager.getSupervisorSpec("supervisor-a")).thenReturn(Optional.of(supervisorA));
    Mockito.when(manager.getSupervisorSpec("supervisor-b")).thenReturn(Optional.of(supervisorB));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(
        taskMaster,
        TestHelper.makeJsonMapper()
    );

    final List<Object[]> rows = readRows(
        provider,
        List.of(new SelectorDimFilter("supervisor_id", "supervisor-a", null).toFilter()),
        ALL_COLUMNS
    );

    Assertions.assertEquals(Set.of(SupervisorTableDescriptor.COL_SUPERVISOR_ID.name), provider.getPushdownColumns());
    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(
        new Object[]{
            "supervisor-a",
            "datasource-a",
            "RUNNING",
            "CONNECTING_TO_STREAM",
            1L,
            "kafka",
            "topic-a",
            0L,
            TestHelper.makeJsonMapper().writeValueAsString(supervisorA)
        },
        rows.getFirst()
    );
    Mockito.verify(manager, Mockito.never()).getSupervisorState("supervisor-b");
    Mockito.verify(manager, Mockito.never()).getSupervisorSpec("supervisor-b");
  }

  /**
   * getRowGroups only prepares the read: the leader check and the supervisor lookups happen when the result is
   * iterated.
   * Each iteration is a new pass that reads the supervisors again, so iterating twice gives the same rows.
   */
  @Test
  public void testReadsNothingUntilIterated()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    Mockito.when(manager.getSupervisorState("supervisor-a"))
           .thenReturn(Optional.of(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM));
    final SupervisorsTableDataProvider provider =
        new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper());

    final Iterable<SystemTableRowGroup> rowGroups = provider.getRowGroups(List.of(), ALL_COLUMNS, MAX_ROWS);
    Mockito.verifyNoInteractions(taskMaster, manager);

    final List<Object[]> firstPass = Lists.newArrayList(SystemTableRowGroup.toRows(rowGroups, ALL_COLUMNS));
    final List<Object[]> secondPass = Lists.newArrayList(SystemTableRowGroup.toRows(rowGroups, ALL_COLUMNS));
    Assertions.assertEquals(1, firstPass.size());
    Assertions.assertEquals("supervisor-a", firstPass.getFirst()[0]);
    Assertions.assertEquals(firstPass.size(), secondPass.size());
    Assertions.assertArrayEquals(firstPass.getFirst(), secondPass.getFirst());
    Mockito.verify(taskMaster, Mockito.times(2)).getSupervisorManager();
    Mockito.verify(manager, Mockito.times(2)).getSupervisorIds();
  }

  /**
   * With more supervisors than a row group holds, the provider refills the same row group, so each group is copied
   * before the next one is read.
   * The last supervisor has no datasource, state or type, and is written to the first row of the last group, which
   * held another supervisor's values in the previous group.
   * Its nulls show that no value carries over from that earlier group.
   * Without a state, its state columns are null and it is unhealthy, as in the supervisor status API.
   * healthy and suspended are LONG columns, so they are 0 or 1 rather than booleans.
   */
  @Test
  public void testFillsRowGroupsOfAtMostMaxRows()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    final List<String> supervisorIds = List.of("s1", "s2", "s3", "s4", "s5");
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(new LinkedHashSet<>(supervisorIds));
    for (final String supervisorId : supervisorIds.subList(0, 4)) {
      Mockito.when(manager.getSupervisorSpec(supervisorId))
             .thenReturn(Optional.of(spec(supervisorId, List.of("ds-" + supervisorId), true, "kafka", "topic")));
      Mockito.when(manager.getSupervisorState(supervisorId))
             .thenReturn(Optional.of(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM));
    }
    Mockito.when(manager.getSupervisorSpec("s5")).thenReturn(Optional.of(spec("s5", List.of(), false, null, null)));
    Mockito.when(manager.getSupervisorState("s5")).thenReturn(Optional.absent());
    final SupervisorsTableDataProvider provider =
        new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper());
    final SystemTableColumnSelection columns = queried(
        "supervisor_id",
        "state",
        "detailed_state",
        "healthy",
        "type",
        "source",
        "suspended"
    );

    final List<List<Object[]>> groups = readRowGroups(provider.getRowGroups(List.of(), columns, 2));

    Assertions.assertEquals(List.of(2, 2, 1), groups.stream().map(List::size).toList());
    final List<Object[]> rows = groups.stream().flatMap(List::stream).toList();
    for (int i = 0; i < 4; i++) {
      final String supervisorId = supervisorIds.get(i);
      Assertions.assertArrayEquals(
          new Object[]{
              supervisorId,
              "ds-" + supervisorId,
              "RUNNING",
              "CONNECTING_TO_STREAM",
              1L,
              "kafka",
              "topic",
              1L,
              null
          },
          rows.get(i)
      );
    }
    Assertions.assertArrayEquals(
        new Object[]{"s5", null, null, null, 0L, null, null, 0L, null},
        rows.get(4)
    );
  }

  /**
   * A supervisor whose spec disappears while the table is read is skipped instead of producing a row without a spec.
   * A pass without rows yields no row group at all.
   */
  @Test
  public void testSkipsSupervisorsWithoutSpec()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-gone"));
    Mockito.when(manager.getSupervisorSpec("supervisor-gone")).thenReturn(Optional.absent());

    Assertions.assertFalse(
        new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper())
            .getRowGroups(List.of(), ALL_COLUMNS, MAX_ROWS)
            .iterator()
            .hasNext()
    );
  }

  /**
   * A standby Overlord, or one still becoming leader, has no supervisor manager and rejects {@code sys.supervisors}
   * instead of returning an incorrectly empty table.
   * The check runs when a pass starts, not when the row groups are requested.
   */
  @Test
  public void testRejectsRowsOnStandbyOverlord()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.absent());
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(
        taskMaster,
        TestHelper.makeJsonMapper()
    );

    final Iterable<SystemTableRowGroup> rowGroups =
        provider.getRowGroups(Collections.emptyList(), ALL_COLUMNS, MAX_ROWS);
    assertServiceUnavailable(rowGroups::iterator);
  }

  /**
   * An Overlord that loses leadership while reading supervisors rejects the table instead of returning partial rows.
   * The supervisor manager is present when the pass starts, so this Overlord was the leader then.
   * isFullLeader() is false when the pass ends, so leadership was lost while the rows were read.
   * The in-order verification shows that leadership is checked after the supervisors are read.
   */
  @Test
  public void testRejectsRowsWhenLeadershipIsLostDuringRead()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    Mockito.when(manager.getSupervisorState("supervisor-a")).thenReturn(Optional.absent());
    Mockito.when(taskMaster.isFullLeader()).thenReturn(false);

    assertServiceUnavailable(
        () -> readRows(
            new SupervisorsTableDataProvider(taskMaster, TestHelper.makeJsonMapper()),
            List.of(),
            ALL_COLUMNS
        )
    );
    final InOrder inOrder = Mockito.inOrder(manager, taskMaster);
    inOrder.verify(manager).getSupervisorSpec("supervisor-a");
    inOrder.verify(taskMaster).isFullLeader();
  }

  /**
   * When the query reads only supervisor_id, the spec isn't serialized and the supervisor state isn't looked up, so the
   * columns other than supervisor_id and datasource are null.
   * The columns are selected as the framework selects them, so datasource is read even though the query doesn't read
   * it, since rows are authorized by it.
   * The row is read from the row group directly, since {@link SystemTableRowGroup#toRows} copies only the selected
   * columns.
   */
  @Test
  public void testSkipsColumnsTheQueryDoesNotRead()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    final ObjectMapper objectMapper = Mockito.spy(TestHelper.makeJsonMapper());
    final SupervisorSpec spec = new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"));
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a")).thenReturn(Optional.of(spec));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(taskMaster, objectMapper);

    Assertions.assertArrayEquals(
        new Object[]{"supervisor-a", "datasource-a", null, null, null, null, null, null, null},
        readRowGroups(provider.getRowGroups(List.of(), queried("supervisor_id"), MAX_ROWS)).getFirst().getFirst()
    );
    Mockito.verify(manager, Mockito.never()).getSupervisorState(ArgumentMatchers.anyString());
    Mockito.verifyNoInteractions(objectMapper);
  }

  /**
   * Reading any one of the state columns looks up the state, which fills all three of them.
   * Each column is tested on its own, so dropping any one of them from the columns that trigger the lookup fails a
   * case.
   * The rows are read from the row groups directly, since {@link SystemTableRowGroup#toRows} copies only the selected
   * columns.
   * The spec is still not serialized.
   */
  @ParameterizedTest(name = "column = {0}")
  @ValueSource(strings = {"state", "detailed_state", "healthy"})
  public void testReadsStateForEachStateColumn(final String column)
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final SupervisorManager manager = Mockito.mock(SupervisorManager.class);
    final ObjectMapper objectMapper = Mockito.spy(TestHelper.makeJsonMapper());
    Mockito.when(taskMaster.getSupervisorManager()).thenReturn(Optional.of(manager));
    Mockito.when(taskMaster.isFullLeader()).thenReturn(true);
    Mockito.when(manager.getSupervisorIds()).thenReturn(Set.of("supervisor-a"));
    Mockito.when(manager.getSupervisorSpec("supervisor-a"))
           .thenReturn(Optional.of(new NoopSupervisorSpec("supervisor-a", List.of("datasource-a"))));
    Mockito.when(manager.getSupervisorState("supervisor-a"))
           .thenReturn(Optional.of(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM));
    final SupervisorsTableDataProvider provider = new SupervisorsTableDataProvider(taskMaster, objectMapper);

    Assertions.assertArrayEquals(
        new Object[]{null, "datasource-a", "RUNNING", "CONNECTING_TO_STREAM", 1L, null, null, null, null},
        readRowGroups(provider.getRowGroups(List.of(), queried(column), MAX_ROWS)).getFirst().getFirst()
    );
    Mockito.verify(manager).getSupervisorState("supervisor-a");
    Mockito.verifyNoInteractions(objectMapper);
  }

  /**
   * Returns a spec with the given datasources, suspension, type and source.
   */
  private static SupervisorSpec spec(
      final String supervisorId,
      final List<String> dataSources,
      final boolean suspended,
      final String type,
      final String source
  )
  {
    return new NoopSupervisorSpec(supervisorId, dataSources)
    {
      @Override
      public boolean isSuspended()
      {
        return suspended;
      }

      @Override
      public String getType()
      {
        return type;
      }

      @Override
      public String getSource()
      {
        return source;
      }
    };
  }

  /**
   * Returns the selected columns of the rows that the provider returns.
   */
  private static List<Object[]> readRows(
      final SupervisorsTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns
  )
  {
    return Lists.newArrayList(SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, MAX_ROWS), columns));
  }

  /**
   * Returns every column of the rows of each row group, copied before the next group is read, since the provider may
   * refill the same row group.
   */
  private static List<List<Object[]>> readRowGroups(final Iterable<SystemTableRowGroup> rowGroups)
  {
    final int columnCount = SupervisorTableDescriptor.ROW_SIGNATURE.size();
    final List<List<Object[]>> groups = new ArrayList<>();
    for (final SystemTableRowGroup group : rowGroups) {
      final List<Object[]> rows = new ArrayList<>();
      for (int row = 0; row < group.size(); row++) {
        final Object[] values = new Object[columnCount];
        for (int column = 0; column < columnCount; column++) {
          values[column] = group.get(column, row);
        }
        rows.add(values);
      }
      groups.add(rows);
    }
    return groups;
  }

  /**
   * Returns the columns that the framework selects when a query reads the given columns: they and the authorization
   * columns.
   */
  private static SystemTableColumnSelection queried(final String... columns)
  {
    return SystemTableColumnSelection.of(
        SupervisorTableDescriptor.ROW_SIGNATURE,
        Set.of(columns),
        new SupervisorTableDescriptor().getAuthorizationColumns()
    );
  }

  private static void assertServiceUnavailable(final Executable executable)
  {
    final DruidException e = Assertions.assertThrows(DruidException.class, executable);
    Assertions.assertEquals(DruidException.Category.SERVICE_UNAVAILABLE, e.getCategory());
  }
}
