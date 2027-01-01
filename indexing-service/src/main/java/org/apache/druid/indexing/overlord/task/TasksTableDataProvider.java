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

import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueryTool;
import org.apache.druid.indexing.overlord.http.TaskStateLookup;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;

import javax.annotation.Nullable;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Native row supplier for {@code sys.tasks}, served by the leader Overlord.
 */
public class TasksTableDataProvider implements SystemTableDataProvider
{
  /**
   * Task storage column for each {@code sys.tasks} column that task storage can filter on, other than {@code status}.
   */
  private static final Map<String, TaskStorageQueryFilter.Column> STORAGE_COLUMNS = Map.of(
      TaskTableDescriptor.COL_TASK_ID.name, TaskStorageQueryFilter.Column.ID,
      TaskTableDescriptor.COL_GROUP_ID.name, TaskStorageQueryFilter.Column.GROUP_ID,
      TaskTableDescriptor.COL_TYPE.name, TaskStorageQueryFilter.Column.TYPE,
      TaskTableDescriptor.COL_DATASOURCE.name, TaskStorageQueryFilter.Column.DATASOURCE
  );

  /**
   * The {@code sys.tasks} columns that task storage can filter on.
   * The {@code status} column chooses which of the active and complete task lookups run.
   */
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(
      TaskTableDescriptor.COL_TASK_ID.name,
      TaskTableDescriptor.COL_GROUP_ID.name,
      TaskTableDescriptor.COL_TYPE.name,
      TaskTableDescriptor.COL_DATASOURCE.name,
      TaskTableDescriptor.COL_STATUS.name
  );

  private final TaskQueryTool taskQueryTool;
  private final TaskMaster taskMaster;

  @Inject
  public TasksTableDataProvider(
      final TaskQueryTool taskQueryTool,
      final TaskMaster taskMaster
  )
  {
    this.taskQueryTool = taskQueryTool;
    this.taskMaster = taskMaster;
  }

  /**
   * Returns the columns task storage can filter on. Without storage support, only {@code status} is used, to choose
   * which of the active and complete task lookups run.
   */
  @Override
  public Set<String> getPushdownColumns()
  {
    return taskQueryTool.supportsTaskStatusQueryFilter()
           ? PUSHDOWN_COLUMNS
           : Set.of(TaskTableDescriptor.COL_STATUS.name);
  }

  /**
   * Returns the tasks matching the filters as row groups, writing each task's selected columns into the row group.
   * Columns that {@code columns} doesn't select are left null and aren't computed.
   * Each pass over the row groups checks that this Overlord is the leader and reads the tasks again.
   * Filters that no task can match return no row groups without reading task storage.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    final TaskStorageQueryFilter storageFilter = toStorageFilter(filters, getPushdownColumns());
    return () -> new RowGroupIterator(
        readTasks(storageFilter).iterator(),
        new SystemTableRowGroup(columns.getRowSignature(), maxRows),
        columns
    );
  }

  private List<TaskStatusPlus> readTasks(final TaskStorageQueryFilter storageFilter)
  {
    if (!taskMaster.isHalfOrFullLeader()) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                          .build("sys.tasks must be read from the current Overlord leader");
    }
    if (storageFilter.matchesNothing()) {
      return List.of();
    }
    return taskQueryTool.getTaskStatusPlusList(TaskStateLookup.ALL, storageFilter);
  }

  @Nullable
  private static String toStringOrNull(@Nullable final Object value)
  {
    return value == null ? null : value.toString();
  }

  /**
   * Builds the task storage filter from the filters that require a pushdown column to equal one of a set of strings.
   * Other filters are left to the query, which applies its whole filter to the returned rows.
   */
  static TaskStorageQueryFilter toStorageFilter(final List<Filter> filters, final Set<String> pushdownColumns)
  {
    final Map<String, Set<String>> stringValues = SystemTableStringFilters.getStringValues(filters);
    final Map<TaskStorageQueryFilter.Column, Set<String>> columnValues = new EnumMap<>(TaskStorageQueryFilter.Column.class);
    for (final Map.Entry<String, TaskStorageQueryFilter.Column> entry : STORAGE_COLUMNS.entrySet()) {
      final Set<String> values = stringValues.get(entry.getKey());
      if (values != null && pushdownColumns.contains(entry.getKey())) {
        columnValues.put(entry.getValue(), values);
      }
    }
    final Set<String> statusValues = pushdownColumns.contains(TaskTableDescriptor.COL_STATUS.name)
                                     ? stringValues.get(TaskTableDescriptor.COL_STATUS.name)
                                     : null;
    return new TaskStorageQueryFilter(columnValues, statusValues);
  }

  /**
   * Refills one row group with each group of tasks of a pass.
   */
  private static class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final Iterator<TaskStatusPlus> tasks;
    private final SystemTableRowGroup rowGroup;
    private final SystemTableColumnSelection columns;
    private boolean ready;

    RowGroupIterator(
        final Iterator<TaskStatusPlus> tasks,
        final SystemTableRowGroup rowGroup,
        final SystemTableColumnSelection columns
    )
    {
      this.tasks = tasks;
      this.rowGroup = rowGroup;
      this.columns = columns;
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        for (; row < rowGroup.capacity() && tasks.hasNext(); row++) {
          writeTask(tasks.next(), row);
        }
        rowGroup.setSize(row);
        ready = row > 0;
      }
      return ready;
    }

    @Override
    public SystemTableRowGroup next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      ready = false;
      return rowGroup;
    }

    /**
     * Writes the columns of a task that the query reads into a row of the row group.
     */
    private void writeTask(final TaskStatusPlus task, final int row)
    {
      if (columns.isRead(TaskTableDescriptor.COL_TASK_ID.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_TASK_ID.index, row, task.getId());
      }

      if (columns.isRead(TaskTableDescriptor.COL_GROUP_ID.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_GROUP_ID.index, row, task.getGroupId());
      }

      if (columns.isRead(TaskTableDescriptor.COL_TYPE.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_TYPE.index, row, task.getType());
      }

      if (columns.isRead(TaskTableDescriptor.COL_DATASOURCE.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_DATASOURCE.index, row, task.getDataSource());
      }

      if (columns.isRead(TaskTableDescriptor.COL_CREATED_TIME.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_CREATED_TIME.index, row, toStringOrNull(task.getCreatedTime()));
      }

      if (columns.isRead(TaskTableDescriptor.COL_QUEUE_INSERTION_TIME.index)) {
        rowGroup.setString(
            TaskTableDescriptor.COL_QUEUE_INSERTION_TIME.index,
            row,
            toStringOrNull(task.getQueueInsertionTime())
        );
      }

      if (columns.isRead(TaskTableDescriptor.COL_STATUS.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_STATUS.index, row, toStringOrNull(task.getStatusCode()));
      }

      if (columns.isRead(TaskTableDescriptor.COL_RUNNER_STATUS.index)) {
        rowGroup.setString(
            TaskTableDescriptor.COL_RUNNER_STATUS.index,
            row,
            toStringOrNull(task.getRunnerStatusCode())
        );
      }

      if (columns.isRead(TaskTableDescriptor.COL_DURATION.index)) {
        final Long duration = task.getDuration();
        rowGroup.setLong(TaskTableDescriptor.COL_DURATION.index, row, duration == null ? 0L : duration);
      }

      if (columns.isRead(TaskTableDescriptor.COL_LOCATION.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_LOCATION.index, row, task.getLocation().getLocation());
      }

      if (columns.isRead(TaskTableDescriptor.COL_HOST.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_HOST.index, row, task.getLocation().getHost());
      }

      if (columns.isRead(TaskTableDescriptor.COL_PLAINTEXT_PORT.index)) {
        rowGroup.setLong(TaskTableDescriptor.COL_PLAINTEXT_PORT.index, row, task.getLocation().getPort());
      }

      if (columns.isRead(TaskTableDescriptor.COL_TLS_PORT.index)) {
        rowGroup.setLong(TaskTableDescriptor.COL_TLS_PORT.index, row, task.getLocation().getTlsPort());
      }

      if (columns.isRead(TaskTableDescriptor.COL_ERROR_MSG.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_ERROR_MSG.index, row, task.getErrorMsg());
      }
    }
  }
}
