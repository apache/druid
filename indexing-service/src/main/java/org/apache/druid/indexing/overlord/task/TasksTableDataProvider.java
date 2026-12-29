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
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueryTool;
import org.apache.druid.metadata.TaskRecord;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;

import javax.annotation.Nullable;
import java.util.EnumMap;
import java.util.EnumSet;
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
   * The least and the greatest text with the form in which task storage holds created times.
   */
  private static final String MIN_TIMESTAMP = "0000-00-00T00:00:00.000Z";
  private static final String MAX_TIMESTAMP = "9999-99-99T99:99:99.999Z";

  /**
   * The {@code sys.tasks} columns that task storage can filter on.
   * The {@code status} column chooses which of the active and complete task lookups run.
   */
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(
      TaskTableDescriptor.COL_TASK_ID.name,
      TaskTableDescriptor.COL_GROUP_ID.name,
      TaskTableDescriptor.COL_TYPE.name,
      TaskTableDescriptor.COL_DATASOURCE.name,
      TaskTableDescriptor.COL_CREATED_TIME.name,
      TaskTableDescriptor.COL_STATUS.name
  );

  /**
   * Mapping from {@code sys.tasks} columns to the task fields that each is computed from.
   * {@link TaskRecord.Field#RUNNER} is held in the Overlord's memory, and the other fields in metadata storage.
   */
  private static final Map<SystemTableColumn, Set<TaskRecord.Field>> COLUMN_FIELDS = Map.ofEntries(
      Map.entry(TaskTableDescriptor.COL_TASK_ID, Set.of()),      // task_id is always read
      Map.entry(TaskTableDescriptor.COL_GROUP_ID, Set.of(TaskRecord.Field.GROUP_ID)),
      Map.entry(TaskTableDescriptor.COL_TYPE, Set.of(TaskRecord.Field.TYPE)),
      Map.entry(TaskTableDescriptor.COL_DATASOURCE, Set.of(TaskRecord.Field.DATASOURCE)),
      Map.entry(TaskTableDescriptor.COL_CREATED_TIME, Set.of(TaskRecord.Field.CREATED_TIME)),
      Map.entry(TaskTableDescriptor.COL_QUEUE_INSERTION_TIME, Set.of(TaskRecord.Field.RUNNER)),
      Map.entry(TaskTableDescriptor.COL_STATUS, Set.of(TaskRecord.Field.STATUS)),
      Map.entry(TaskTableDescriptor.COL_RUNNER_STATUS, Set.of(TaskRecord.Field.RUNNER)),
      Map.entry(TaskTableDescriptor.COL_DURATION, Set.of(TaskRecord.Field.STATUS)),
      Map.entry(TaskTableDescriptor.COL_LOCATION, Set.of(TaskRecord.Field.STATUS, TaskRecord.Field.RUNNER)),
      Map.entry(TaskTableDescriptor.COL_HOST, Set.of(TaskRecord.Field.STATUS, TaskRecord.Field.RUNNER)),
      Map.entry(TaskTableDescriptor.COL_PLAINTEXT_PORT, Set.of(TaskRecord.Field.STATUS, TaskRecord.Field.RUNNER)),
      Map.entry(TaskTableDescriptor.COL_TLS_PORT, Set.of(TaskRecord.Field.STATUS, TaskRecord.Field.RUNNER)),
      Map.entry(TaskTableDescriptor.COL_ERROR_MSG, Set.of(TaskRecord.Field.STATUS, TaskRecord.Field.RUNNER, TaskRecord.Field.DATASOURCE))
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
   * Columns that {@code columns} doesn't select are left null, and aren't read from task storage or computed.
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
    final Set<TaskRecord.Field> fields = getFields(columns);
    return () -> new RowGroupIterator(
        readTasks(storageFilter, fields).iterator(),
        new SystemTableRowGroup(columns.getRowSignature(), maxRows),
        columns
    );
  }

  private List<TaskRecord> readTasks(
      final TaskStorageQueryFilter storageFilter,
      final Set<TaskRecord.Field> fields
  )
  {
    if (!taskMaster.isHalfOrFullLeader()) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                          .build("sys.tasks must be read from the current Overlord leader");
    }
    if (storageFilter.matchesNothing()) {
      return List.of();
    }
    return taskQueryTool.getTaskRecords(storageFilter, fields);
  }

  /**
   * Returns the fields of the tasks that hold the columns the query reads.
   */
  static Set<TaskRecord.Field> getFields(final SystemTableColumnSelection columns)
  {
    final Set<TaskRecord.Field> fields = EnumSet.noneOf(TaskRecord.Field.class);
    COLUMN_FIELDS.forEach((column, columnFields) -> {
      if (columns.isRead(column.index)) {
        fields.addAll(columnFields);
      }
    });
    return fields;
  }

  @Nullable
  private static String toStringOrNull(@Nullable final Object value)
  {
    return value == null ? null : value.toString();
  }

  /**
   * Builds the task storage filter from the filters that require a pushdown column to equal one of a set of strings,
   * and from the ranges on {@code created_time}.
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
    String minCreatedTime = null;
    String maxCreatedTime = null;
    if (pushdownColumns.contains(TaskTableDescriptor.COL_CREATED_TIME.name)) {
      for (final Filter filter : filters) {
        if (filter instanceof RangeFilter range
            && TaskTableDescriptor.COL_CREATED_TIME.name.equals(range.getColumn())
            && ColumnType.STRING.equals(range.getMatchValueType())) {
          final String min = toMinCreatedTime(range.getLower());
          if (min != null && (minCreatedTime == null || min.compareTo(minCreatedTime) > 0)) {
            minCreatedTime = min;
          }
          final String max = toMaxCreatedTime(range.getUpper());
          if (max != null && (maxCreatedTime == null || max.compareTo(maxCreatedTime) < 0)) {
            maxCreatedTime = max;
          }
        }
      }
    }
    return new TaskStorageQueryFilter(columnValues, statusValues, minCreatedTime, maxCreatedTime);
  }

  /**
   * Returns a stored timestamp that isn't after any stored timestamp at or past the bound, or null if there is none.
   *
   * <p>The query compares created times as text, by code unit, which the collation of the metadata store may not.
   * Every collation orders two stored timestamps the same way, though, since they first differ in a digit.
   * So this completes the part of the bound that has the form of a stored timestamp, such as {@code 2026-01-01}.
   * The result may allow more tasks than the bound, which the query then drops.</p>
   */
  @Nullable
  private static String toMinCreatedTime(@Nullable final Object bound)
  {
    final int length = getTimestampPrefixLength(bound);
    return length == 0 ? null : ((String) bound).substring(0, length) + MIN_TIMESTAMP.substring(length);
  }

  /**
   * Returns a stored timestamp that isn't before any stored timestamp up to the bound, or null if there is none.
   * It works as {@link #toMinCreatedTime} does.
   */
  @Nullable
  private static String toMaxCreatedTime(@Nullable final Object bound)
  {
    final int length = getTimestampPrefixLength(bound);
    if (length == 0) {
      return null;
    }

    // A timestamp sorts after its own prefixes, so none that starts with the whole bound is below it.
    // If only part of the bound is a prefix, though, timestamps that start with that part may be.
    final String rest = length == ((String) bound).length() ? MIN_TIMESTAMP : MAX_TIMESTAMP;
    return ((String) bound).substring(0, length) + rest.substring(length);
  }

  /**
   * Returns the length of the longest prefix of the bound that a stored timestamp can start with.
   */
  private static int getTimestampPrefixLength(@Nullable final Object bound)
  {
    if (!(bound instanceof String text)) {
      return 0;
    }
    int length = 0;
    while (length < text.length() && length < MIN_TIMESTAMP.length()) {
      final char expected = MIN_TIMESTAMP.charAt(length);
      final char actual = text.charAt(length);
      if (expected == '0' ? actual < '0' || actual > '9' : actual != expected) {
        break;
      }
      length++;
    }
    return length;
  }

  /**
   * Refills one row group with each group of tasks of a pass.
   */
  private static class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final Iterator<TaskRecord> tasks;
    private final SystemTableRowGroup rowGroup;
    private final SystemTableColumnSelection columns;
    private boolean ready;

    RowGroupIterator(
        final Iterator<TaskRecord> tasks,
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
    private void writeTask(final TaskRecord task, final int row)
    {
      if (columns.isRead(TaskTableDescriptor.COL_TASK_ID.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_TASK_ID.index, row, task.id());
      }

      if (columns.isRead(TaskTableDescriptor.COL_GROUP_ID.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_GROUP_ID.index, row, task.groupId());
      }

      if (columns.isRead(TaskTableDescriptor.COL_TYPE.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_TYPE.index, row, task.type());
      }

      if (columns.isRead(TaskTableDescriptor.COL_DATASOURCE.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_DATASOURCE.index, row, task.dataSource());
      }

      if (columns.isRead(TaskTableDescriptor.COL_CREATED_TIME.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_CREATED_TIME.index, row, task.createdTime());
      }

      if (columns.isRead(TaskTableDescriptor.COL_QUEUE_INSERTION_TIME.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_QUEUE_INSERTION_TIME.index, row, task.queueInsertionTime());
      }

      if (columns.isRead(TaskTableDescriptor.COL_STATUS.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_STATUS.index, row, toStringOrNull(task.status()));
      }

      if (columns.isRead(TaskTableDescriptor.COL_RUNNER_STATUS.index)) {
        rowGroup.setString(
            TaskTableDescriptor.COL_RUNNER_STATUS.index,
            row,
            toStringOrNull(task.runnerStatus())
        );
      }

      if (columns.isRead(TaskTableDescriptor.COL_DURATION.index)) {
        rowGroup.setLong(TaskTableDescriptor.COL_DURATION.index, row, task.duration());
      }

      if (columns.isRead(TaskTableDescriptor.COL_LOCATION.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_LOCATION.index, row, task.location().getLocation());
      }

      if (columns.isRead(TaskTableDescriptor.COL_HOST.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_HOST.index, row, task.location().getHost());
      }

      if (columns.isRead(TaskTableDescriptor.COL_PLAINTEXT_PORT.index)) {
        rowGroup.setLong(TaskTableDescriptor.COL_PLAINTEXT_PORT.index, row, task.location().getPort());
      }

      if (columns.isRead(TaskTableDescriptor.COL_TLS_PORT.index)) {
        rowGroup.setLong(TaskTableDescriptor.COL_TLS_PORT.index, row, task.location().getTlsPort());
      }

      if (columns.isRead(TaskTableDescriptor.COL_ERROR_MSG.index)) {
        rowGroup.setString(TaskTableDescriptor.COL_ERROR_MSG.index, row, task.errorMsg());
      }
    }
  }
}
