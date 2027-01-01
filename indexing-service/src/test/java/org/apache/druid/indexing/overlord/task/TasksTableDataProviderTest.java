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

package org.apache.druid.indexing.overlord.task;

import com.google.common.base.Optional;
import com.google.common.collect.Lists;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.overlord.GlobalTaskLockbox;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueryTool;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.http.TaskStateLookup;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TasksTableDataProviderTest
{
  private static final Set<String> ALL_PUSHDOWN_COLUMNS = Set.of("task_id", "group_id", "type", "datasource", "status");
  private static final SystemTableColumnSelection ALL_COLUMNS = SystemTableColumnSelection.all(TaskTableDescriptor.ROW_SIGNATURE);

  /**
   * A standby Overlord rejects {@code sys.tasks} instead of returning an incorrectly empty table.
   */
  @Test
  public void testRejectsRowsOnStandbyOverlord()
  {
    final TasksTableDataProvider provider = new TasksTableDataProvider(
        Mockito.mock(TaskQueryTool.class),
        Mockito.mock(TaskMaster.class)
    );

    assertServiceUnavailable(() -> readRows(provider, Collections.emptyList(), ALL_COLUMNS));
  }

  /**
   * A leadership loss before the task-runner snapshot fails instead of returning an incorrectly empty table.
   */
  @Test
  public void testRejectsRowsWhenTaskRunnerDisappearsDuringLeaderTransition()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    Mockito.when(taskMaster.isHalfOrFullLeader()).thenReturn(true);
    Mockito.when(taskMaster.getTaskRunner()).thenReturn(Optional.absent());
    final TaskQueryTool taskQueryTool = new TaskQueryTool(
        Mockito.mock(TaskStorage.class),
        Mockito.mock(GlobalTaskLockbox.class),
        taskMaster,
        null
    );

    assertServiceUnavailable(() -> readRows(new TasksTableDataProvider(taskQueryTool, taskMaster), List.of(), ALL_COLUMNS));
  }

  /**
   * Losing the selected task runner while reading also fails instead of returning a stale or empty table.
   */
  @Test
  public void testRejectsRowsWhenTaskRunnerDisappearsAfterSnapshot()
  {
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final TaskRunner taskRunner = Mockito.mock(TaskRunner.class);
    final TaskStorage taskStorage = Mockito.mock(TaskStorage.class);
    Mockito.when(taskMaster.isHalfOrFullLeader()).thenReturn(true);
    Mockito.when(taskMaster.getTaskRunner()).thenReturn(Optional.of(taskRunner), Optional.absent());
    Mockito.when(taskRunner.getKnownTasks()).thenReturn(Collections.emptyList());
    Mockito.when(
        taskStorage.getTaskStatusPlusListWithFilter(Mockito.anyMap(), Mockito.any(TaskStorageQueryFilter.class))
    ).thenReturn(Collections.emptyList());
    final TaskQueryTool taskQueryTool = new TaskQueryTool(
        taskStorage,
        Mockito.mock(GlobalTaskLockbox.class),
        taskMaster,
        null
    );

    assertServiceUnavailable(() -> readRows(new TasksTableDataProvider(taskQueryTool, taskMaster), List.of(), ALL_COLUMNS));
  }

  /**
   * Each storage-backed column converts to the matching task storage column, such as {@code task_id} to {@code id}.
   * {@code status} becomes the task lookups to run: {@code SUCCESS} reads only complete tasks.
   */
  @Test
  public void testConvertsEveryStorageBackedColumn()
  {
    final List<Filter> filters = List.of(
        new SelectorDimFilter("status", "SUCCESS", null).toFilter(),
        new SelectorDimFilter("datasource", "native_sys_a", null).toFilter(),
        new SelectorDimFilter("type", "noop", null).toFilter(),
        new SelectorDimFilter("group_id", "group-a", null).toFilter(),
        new SelectorDimFilter("task_id", "task-a", null).toFilter()
    );

    final TaskStorageQueryFilter storageFilter = TasksTableDataProvider.toStorageFilter(filters, ALL_PUSHDOWN_COLUMNS);
    Assertions.assertEquals(
        new TaskStorageQueryFilter(
            Map.of(
                TaskStorageQueryFilter.Column.ID, Set.of("task-a"),
                TaskStorageQueryFilter.Column.GROUP_ID, Set.of("group-a"),
                TaskStorageQueryFilter.Column.TYPE, Set.of("noop"),
                TaskStorageQueryFilter.Column.DATASOURCE, Set.of("native_sys_a")
            ),
            Set.of("SUCCESS")
        ),
        storageFilter
    );
    Assertions.assertFalse(storageFilter.includesActiveTasks());
    Assertions.assertTrue(storageFilter.includesCompleteTasks());
  }

  /**
   * Filters on one column with no value in common match no task, so task storage isn't read.
   * The leader check still runs, so a standby Overlord fails instead of returning an empty table.
   */
  @Test
  public void testFiltersWithNoCommonValueReadNoTasks()
  {
    final TaskQueryTool taskQueryTool = Mockito.mock(TaskQueryTool.class);
    Mockito.when(taskQueryTool.supportsTaskStatusQueryFilter()).thenReturn(true);
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    final TasksTableDataProvider provider = new TasksTableDataProvider(taskQueryTool, taskMaster);
    final List<Filter> filters = List.of(
        new SelectorDimFilter("datasource", "a", null).toFilter(),
        new SelectorDimFilter("datasource", "b", null).toFilter()
    );

    assertServiceUnavailable(() -> readRows(provider, filters, ALL_COLUMNS));

    Mockito.when(taskMaster.isHalfOrFullLeader()).thenReturn(true);
    Assertions.assertEquals(List.of(), readRows(provider, filters, ALL_COLUMNS));
    Mockito.verify(taskQueryTool, Mockito.never())
           .getTaskStatusPlusList(Mockito.any(TaskStateLookup.class), Mockito.any(TaskStorageQueryFilter.class));
  }

  /**
   * Columns the query doesn't read are left null and not computed.
   * {@code datasource} is still filled, since the table's authorization columns are always selected.
   * The mocked task shows that the getters of unread columns, such as the timestamps that would be formatted, aren't
   * called.
   * The {@code task_id} filter also reaches {@link TaskQueryTool} as a storage filter on {@code id}.
   */
  @Test
  public void testComputesOnlyColumnsTheQueryReads()
  {
    final TaskStatusPlus task = Mockito.mock(TaskStatusPlus.class);
    Mockito.when(task.getId()).thenReturn("task-a");
    Mockito.when(task.getDataSource()).thenReturn("native_sys_a");
    final TaskQueryTool taskQueryTool = Mockito.mock(TaskQueryTool.class);
    Mockito.when(taskQueryTool.supportsTaskStatusQueryFilter()).thenReturn(true);
    Mockito.when(
        taskQueryTool.getTaskStatusPlusList(Mockito.eq(TaskStateLookup.ALL), Mockito.any(TaskStorageQueryFilter.class))
    ).thenReturn(List.of(task));
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    Mockito.when(taskMaster.isHalfOrFullLeader()).thenReturn(true);

    final List<Object[]> rows = readRows(
        new TasksTableDataProvider(taskQueryTool, taskMaster),
        List.of(new SelectorDimFilter("task_id", "task-a", null).toFilter()),
        SystemTableColumnSelection.of(
            TaskTableDescriptor.ROW_SIGNATURE,
            Set.of("task_id"),
            new TaskTableDescriptor().getAuthorizationColumns()
        )
    );

    final ArgumentCaptor<TaskStorageQueryFilter> filtersCaptor = ArgumentCaptor.forClass(TaskStorageQueryFilter.class);
    Mockito.verify(taskQueryTool).getTaskStatusPlusList(Mockito.eq(TaskStateLookup.ALL), filtersCaptor.capture());
    Assertions.assertEquals(
        Map.of(TaskStorageQueryFilter.Column.ID, Set.of("task-a")),
        filtersCaptor.getValue().getColumnValues()
    );

    final Object[] expected = new Object[TaskTableDescriptor.ROW_SIGNATURE.size()];
    expected[TaskTableDescriptor.COL_TASK_ID.index] = "task-a";
    expected[TaskTableDescriptor.COL_DATASOURCE.index] = "native_sys_a";
    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(expected, rows.get(0));
    Mockito.verify(task, Mockito.never()).getCreatedTime();
    Mockito.verify(task, Mockito.never()).getQueueInsertionTime();
    Mockito.verify(task, Mockito.never()).getLocation();
    Mockito.verify(task, Mockito.never()).getErrorMsg();
  }

  /**
   * Tasks are written straight into row groups of at most {@code maxRows} rows, and the provider refills one row group
   * for each group of a pass.
   * The tasks are read only when the row groups are iterated, and again for each pass.
   * {@code LONG} columns are written as longs, with a missing duration written as 0.
   */
  @Test
  public void testWritesTasksIntoRowGroups()
  {
    final List<TaskStatusPlus> tasks = List.of(task("task-a", 10L), task("task-b", null), task("task-c", 30L));
    final TaskQueryTool taskQueryTool = Mockito.mock(TaskQueryTool.class);
    Mockito.when(
        taskQueryTool.getTaskStatusPlusList(Mockito.eq(TaskStateLookup.ALL), Mockito.any(TaskStorageQueryFilter.class))
    ).thenReturn(tasks);
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    Mockito.when(taskMaster.isHalfOrFullLeader()).thenReturn(true);
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        TaskTableDescriptor.ROW_SIGNATURE,
        Set.of("task_id", "duration", "plaintext_port"),
        Set.of()
    );
    final int taskId = TaskTableDescriptor.COL_TASK_ID.index;
    final int duration = TaskTableDescriptor.COL_DURATION.index;
    final int port = TaskTableDescriptor.COL_PLAINTEXT_PORT.index;

    final Iterable<SystemTableRowGroup> rowGroups =
        new TasksTableDataProvider(taskQueryTool, taskMaster).getRowGroups(List.of(), columns, 2);
    Mockito.verify(taskQueryTool, Mockito.never())
           .getTaskStatusPlusList(Mockito.any(TaskStateLookup.class), Mockito.any(TaskStorageQueryFilter.class));

    for (int pass = 1; pass <= 2; pass++) {
      final List<List<Object>> groups = new ArrayList<>();
      SystemTableRowGroup previous = null;
      for (final SystemTableRowGroup rowGroup : rowGroups) {
        if (previous != null) {
          Assertions.assertSame(previous, rowGroup);
        }
        previous = rowGroup;
        final List<Object> values = new ArrayList<>();
        for (int row = 0; row < rowGroup.size(); row++) {
          values.add(List.of(rowGroup.get(taskId, row), rowGroup.get(duration, row), rowGroup.get(port, row)));
        }
        groups.add(values);
      }
      Assertions.assertEquals(
          List.of(
              List.of(List.of("task-a", 10L, 8100L), List.of("task-b", 0L, 8100L)),
              List.of(List.of("task-c", 30L, 8100L))
          ),
          groups
      );
      Mockito.verify(taskQueryTool, Mockito.times(pass))
             .getTaskStatusPlusList(Mockito.eq(TaskStateLookup.ALL), Mockito.any(TaskStorageQueryFilter.class));
    }
  }

  private static TaskStatusPlus task(final String id, final Long duration)
  {
    final TaskStatusPlus task = Mockito.mock(TaskStatusPlus.class);
    Mockito.when(task.getId()).thenReturn(id);
    Mockito.when(task.getDuration()).thenReturn(duration);
    Mockito.when(task.getLocation()).thenReturn(TaskLocation.create("host", 8100, -1));
    return task;
  }

  private static List<Object[]> readRows(
      final TasksTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns
  )
  {
    return Lists.newArrayList(SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, 512), columns));
  }

  private static void assertServiceUnavailable(final Executable executable)
  {
    final DruidException e = Assertions.assertThrows(DruidException.class, executable);
    Assertions.assertEquals(DruidException.Category.SERVICE_UNAVAILABLE, e.getCategory());
  }
}
