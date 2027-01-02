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
import org.apache.druid.indexer.RunnerTaskState;
import org.apache.druid.indexer.TaskIdStatus;
import org.apache.druid.indexer.TaskIdentifier;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.overlord.GlobalTaskLockbox;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueryTool;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.indexing.overlord.TaskRunnerWorkItem;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.metadata.TaskRecord;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

public class TasksTableDataProviderTest
{
  private static final Set<String> ALL_PUSHDOWN_COLUMNS = Set.of(
      "task_id",
      "group_id",
      "type",
      "datasource",
      "created_time",
      "status"
  );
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
        taskStorage.getTaskRecords(Mockito.anyMap(), Mockito.any(TaskStorageQueryFilter.class), Mockito.anySet())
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
   * Storage that supports filters gets those on every column it can filter on.
   * Other storage gets only {@code status}, which chooses the task lookups to run.
   */
  @Test
  public void testPushdownColumns()
  {
    final TaskQueryTool taskQueryTool = Mockito.mock(TaskQueryTool.class);
    final TasksTableDataProvider provider = new TasksTableDataProvider(taskQueryTool, Mockito.mock(TaskMaster.class));
    Assertions.assertEquals(Set.of("status"), provider.getPushdownColumns());

    Mockito.when(taskQueryTool.supportsTaskStatusQueryFilter()).thenReturn(true);
    Assertions.assertEquals(ALL_PUSHDOWN_COLUMNS, provider.getPushdownColumns());
  }

  /**
   * Bounds on {@code created_time} become timestamps of the form that task storage holds.
   * They never exclude a stored timestamp that the query's own text comparison allows, but may allow a few more.
   */
  @Test
  public void testConvertsCreatedTimeRanges()
  {
    // Whole timestamps are used as they are, and strict bounds are left to the query.
    assertCreatedTimes(
        "2026-01-01T10:00:00.000Z",
        "2026-01-02T10:00:00.000Z",
        createdTime("2026-01-01T10:00:00.000Z", "2026-01-02T10:00:00.000Z")
    );
    // A prefix of a timestamp sorts before all timestamps that start with it.
    assertCreatedTimes("2026-01-01T00:00:00.000Z", "2026-01-02T00:00:00.000Z", createdTime("2026-01-01", "2026-01-02"));
    // Only the start of these bounds has the form of a stored timestamp.
    // The text "2026-01-02T10:00:00.000Z" is below "2026-01-02T10:00:00Z", so the upper bound has to allow it.
    assertCreatedTimes(
        "2026-01-01T10:00:00.000Z",
        "2026-01-02T10:00:00.999Z",
        createdTime("2026-01-01T10:00:00Z", "2026-01-02T10:00:00Z")
    );
    // Several ranges narrow each other.
    assertCreatedTimes(
        "2026-01-03T00:00:00.000Z",
        "2026-01-05T00:00:00.000Z",
        createdTime("2026-01-01", "2026-01-05"),
        createdTime("2026-01-03", null),
        createdTime(null, "2026-01-09")
    );
    // Text that no timestamp starts with, and ranges that don't compare text, are left to the query.
    assertCreatedTimes(null, null, createdTime("yesterday", ""));
    assertCreatedTimes(null, null, new RangeFilter("created_time", ColumnType.LONG, 2026L, null, false, false, null));
  }

  private static RangeFilter createdTime(final String lower, final String upper)
  {
    return new RangeFilter("created_time", ColumnType.STRING, lower, upper, true, true, null);
  }

  private static void assertCreatedTimes(final String min, final String max, final Filter... filters)
  {
    Assertions.assertEquals(
        new TaskStorageQueryFilter(Map.of(), null, min, max),
        TasksTableDataProvider.toStorageFilter(List.of(filters), ALL_PUSHDOWN_COLUMNS)
    );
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
           .getTaskRecords(Mockito.any(TaskStorageQueryFilter.class), Mockito.anySet());
  }

  /**
   * Columns the query doesn't read are left null, and their fields aren't read from task storage.
   * {@code datasource} is still filled, since the table's authorization columns are always selected.
   * The {@code task_id} filter also reaches {@link TaskQueryTool} as a storage filter on {@code id}.
   */
  @Test
  public void testReadsOnlyFieldsTheQueryNeeds()
  {
    final TaskQueryTool taskQueryTool = Mockito.mock(TaskQueryTool.class);
    Mockito.when(taskQueryTool.supportsTaskStatusQueryFilter()).thenReturn(true);
    Mockito.when(
        taskQueryTool.getTaskRecords(
            new TaskStorageQueryFilter(Map.of(TaskStorageQueryFilter.Column.ID, Set.of("task-a")), null),
            Set.of(TaskRecord.Field.DATASOURCE)
        )
    ).thenReturn(List.of(task("task-a", 10L)));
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

    final Object[] expected = new Object[TaskTableDescriptor.ROW_SIGNATURE.size()];
    expected[TaskTableDescriptor.COL_TASK_ID.index] = "task-a";
    expected[TaskTableDescriptor.COL_DATASOURCE.index] = "native_sys_a";
    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(expected, rows.get(0));
  }

  /**
   * Every row has all of its columns when the query reads them all.
   * A running task takes its location, queue insertion time and state from the task runner.
   * A task that the runner doesn't have is waiting, and shows its last lock failure as its error.
   * A complete task keeps what task storage has, and comes before the active ones.
   */
  @Test
  public void testCombinesStoredTasksWithRunnerState()
  {
    final TaskStorage taskStorage = Mockito.mock(TaskStorage.class);
    Mockito.when(
        taskStorage.getTaskRecords(Mockito.anyMap(), Mockito.any(TaskStorageQueryFilter.class), Mockito.anySet())
    ).thenAnswer(
        invocation -> Stream.of(
            storedTask("running", TaskStatus.running("running")),
            storedTask("waiting", TaskStatus.running("waiting")),
            storedTask("failed", TaskStatus.failure("failed", "oops").withLocation(TaskLocation.create("old", 1, 2)))
        ).map(task -> withOnlyFields(task, invocation.getArgument(2))).toList()
    );
    final TaskRunnerWorkItem workItem = Mockito.mock(TaskRunnerWorkItem.class);
    Mockito.when(workItem.getTaskId()).thenReturn("running");
    Mockito.when(workItem.getQueueInsertionTime()).thenReturn(DateTimes.of("2026-01-02"));
    Mockito.when(workItem.getLocation()).thenReturn(TaskLocation.create("host", 8100, -1));
    final TaskRunner taskRunner = Mockito.mock(TaskRunner.class);
    Mockito.doReturn(List.of(workItem)).when(taskRunner).getKnownTasks();
    Mockito.when(taskRunner.getRunnerTaskState("running")).thenReturn(RunnerTaskState.RUNNING);
    final GlobalTaskLockbox lockbox = Mockito.mock(GlobalTaskLockbox.class);
    Mockito.when(lockbox.getLastLockFailure("ds", "waiting")).thenReturn("locked");
    final TaskMaster taskMaster = Mockito.mock(TaskMaster.class);
    Mockito.when(taskMaster.isHalfOrFullLeader()).thenReturn(true);
    Mockito.when(taskMaster.getTaskRunner()).thenReturn(Optional.of(taskRunner));
    final TasksTableDataProvider provider = new TasksTableDataProvider(
        new TaskQueryTool(taskStorage, lockbox, taskMaster, null),
        taskMaster
    );

    final String created = "2026-01-01T00:00:00.000Z";
    final String epoch = "1970-01-01T00:00:00.000Z";
    final List<Object[]> rows = readRows(provider, List.of(), ALL_COLUMNS);
    Assertions.assertEquals(3, rows.size());
    Assertions.assertArrayEquals(
        new Object[]{
            "running", "group", "noop", "ds", created, "2026-01-02T00:00:00.000Z", "RUNNING", "RUNNING", -1L,
            "host:8100", "host", 8100L, -1L, null
        },
        rows.get(1)
    );
    Assertions.assertArrayEquals(
        new Object[]{
            "waiting", "group", "noop", "ds", created, epoch, "RUNNING", "WAITING", -1L,
            null, null, -1L, -1L, "Last lock attempt failed: locked"
        },
        rows.get(2)
    );
    Assertions.assertArrayEquals(
        new Object[]{
            "failed", "group", "noop", "ds", created, epoch, "FAILED", "NONE", -1L,
            "old:2", "old", 1L, 2L, "oops"
        },
        rows.get(0)
    );

    // Reading a column alone gives the same values, so each column asks for every field that it needs.
    for (int column = 0; column < TaskTableDescriptor.ROW_SIGNATURE.size(); column++) {
      final String name = TaskTableDescriptor.ROW_SIGNATURE.getColumnName(column);
      final List<Object[]> columnRows = readRows(
          provider,
          List.of(),
          SystemTableColumnSelection.of(TaskTableDescriptor.ROW_SIGNATURE, Set.of(name), Set.of())
      );
      for (int row = 0; row < rows.size(); row++) {
        Assertions.assertEquals(rows.get(row)[column], columnRows.get(row)[column], name);
      }
    }

    // A query that needs nothing from the task runner doesn't ask it for its tasks.
    Mockito.clearInvocations(taskRunner);
    readRows(
        provider,
        List.of(),
        SystemTableColumnSelection.of(TaskTableDescriptor.ROW_SIGNATURE, Set.of("task_id", "status"), Set.of())
    );
    Mockito.verify(taskRunner, Mockito.never()).getKnownTasks();
  }

  /**
   * Tasks are written straight into row groups of at most {@code maxRows} rows, and the provider refills one row group
   * for each group of a pass.
   * The tasks are read only when the row groups are iterated, and again for each pass.
   * {@code LONG} columns are written as longs.
   */
  @Test
  public void testWritesTasksIntoRowGroups()
  {
    final List<TaskRecord> tasks = List.of(task("task-a", 10L), task("task-b", 20L), task("task-c", 30L));
    final TaskQueryTool taskQueryTool = Mockito.mock(TaskQueryTool.class);
    Mockito.when(
        taskQueryTool.getTaskRecords(Mockito.any(TaskStorageQueryFilter.class), Mockito.anySet())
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
           .getTaskRecords(Mockito.any(TaskStorageQueryFilter.class), Mockito.anySet());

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
              List.of(List.of("task-a", 10L, 8100L), List.of("task-b", 20L, 8100L)),
              List.of(List.of("task-c", 30L, 8100L))
          ),
          groups
      );
      Mockito.verify(taskQueryTool, Mockito.times(pass))
             .getTaskRecords(Mockito.any(TaskStorageQueryFilter.class), Mockito.anySet());
    }
  }

  private static TaskRecord task(final String id, final long duration)
  {
    return new TaskRecord(
        id,
        "group",
        "noop",
        "native_sys_a",
        "2026-01-01T00:00:00.000Z",
        false,
        TaskState.SUCCESS,
        duration,
        TaskLocation.create("host", 8100, -1),
        null,
        "1970-01-01T00:00:00.000Z",
        RunnerTaskState.NONE
    );
  }

  private static TaskRecord storedTask(final String id, final TaskStatus status)
  {
    return TaskRecord.fromTaskStatusPlus(
        TaskStatusPlus.fromTaskIdentifierInfo(
            new TaskIdStatus(new TaskIdentifier(id, "group", "noop"), status, "ds", DateTimes.of("2026-01-01"))
        )
    );
  }

  /**
   * Returns a task as task storage reads it when asked for the given fields.
   */
  private static TaskRecord withOnlyFields(final TaskRecord task, final Set<TaskRecord.Field> fields)
  {
    final boolean hasStatus = fields.contains(TaskRecord.Field.STATUS);
    return new TaskRecord(
        task.id(),
        fields.contains(TaskRecord.Field.GROUP_ID) ? task.groupId() : null,
        fields.contains(TaskRecord.Field.TYPE) ? task.type() : null,
        fields.contains(TaskRecord.Field.DATASOURCE) ? task.dataSource() : null,
        fields.contains(TaskRecord.Field.CREATED_TIME) ? task.createdTime() : null,
        task.active(),
        hasStatus ? task.status() : null,
        hasStatus ? task.duration() : 0,
        hasStatus ? task.location() : null,
        hasStatus ? task.errorMsg() : null,
        task.queueInsertionTime(),
        task.runnerStatus()
    );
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
