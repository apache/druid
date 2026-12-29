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

package org.apache.druid.metadata;

import org.apache.druid.indexer.TaskState;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * Immutable candidate filter for reading tasks from task storage.
 *
 * <p>For each {@link Column}, it may hold the string values the column must equal one of.
 * It may also hold a range of created times, and says whether active tasks, complete tasks, or both can match.
 * Task storage may return a superset of the matching tasks, since the caller applies its whole filter to the
 * returned tasks.</p>
 */
public final class TaskStorageQueryFilter
{
  /**
   * A filter that allows every task.
   */
  public static final TaskStorageQueryFilter NONE = new TaskStorageQueryFilter(Map.of(), null);

  /**
   * Task table columns that the filter can restrict.
   * Each column's metadata name is written into SQL, so it must come from this enum.
   */
  public enum Column
  {
    ID("id", false),
    GROUP_ID("group_id", true),
    TYPE("type", true),
    DATASOURCE("datasource", false);

    private final String metadataColumnName;
    private final boolean nullInUnmigratedRows;

    Column(final String metadataColumnName, final boolean nullInUnmigratedRows)
    {
      this.metadataColumnName = metadataColumnName;
      this.nullInUnmigratedRows = nullInUnmigratedRows;
    }

    /**
     * Returns the name of the column in the task table.
     */
    public String getMetadataColumnName()
    {
      return metadataColumnName;
    }

    /**
     * Whether the column is NULL in task rows written before the task migration added it.
     * Such rows get the value from the task payload instead.
     */
    public boolean isNullInUnmigratedRows()
    {
      return nullInUnmigratedRows;
    }
  }

  private final Map<Column, SortedSet<String>> columnValues;
  private final boolean includesActiveTasks;
  private final boolean includesCompleteTasks;
  @Nullable
  private final String minCreatedTime;
  @Nullable
  private final String maxCreatedTime;

  /**
   * A filter that doesn't restrict the created time.
   */
  public TaskStorageQueryFilter(
      final Map<Column, ? extends Set<String>> columnValues,
      @Nullable final Set<String> statusValues
  )
  {
    this(columnValues, statusValues, null, null);
  }

  /**
   * @param columnValues   for each restricted column, the values it must equal one of; an empty set allows no task
   * @param statusValues   the task status values allowed, or null if status isn't restricted.
   *                       {@code RUNNING} allows active tasks, and {@code SUCCESS} or {@code FAILED} allow complete
   *                       tasks. Other values match no task, since a task's status is always one of these.
   * @param minCreatedTime earliest created time allowed, or null if there is none.
   *                       Task storage compares created times as text,
   *                       so the bounds must have the form in which it stores them: {@code 2026-01-01T00:00:00.000Z}.
   * @param maxCreatedTime latest created time allowed, or null if there is none
   */
  public TaskStorageQueryFilter(
      final Map<Column, ? extends Set<String>> columnValues,
      @Nullable final Set<String> statusValues,
      @Nullable final String minCreatedTime,
      @Nullable final String maxCreatedTime
  )
  {
    final Map<Column, SortedSet<String>> copy = new EnumMap<>(Column.class);
    for (final Map.Entry<Column, ? extends Set<String>> entry : columnValues.entrySet()) {
      copy.put(entry.getKey(), Collections.unmodifiableSortedSet(new TreeSet<>(entry.getValue())));
    }
    this.columnValues = Collections.unmodifiableMap(copy);
    this.includesActiveTasks = statusValues == null || statusValues.contains(TaskState.RUNNING.name());
    this.includesCompleteTasks = statusValues == null
                                 || statusValues.contains(TaskState.SUCCESS.name())
                                 || statusValues.contains(TaskState.FAILED.name());
    this.minCreatedTime = minCreatedTime;
    this.maxCreatedTime = maxCreatedTime;
  }

  /**
   * Returns, for each restricted column, the sorted values it must equal one of.
   * Columns that aren't restricted are absent.
   */
  public Map<Column, SortedSet<String>> getColumnValues()
  {
    return columnValues;
  }

  public boolean includesActiveTasks()
  {
    return includesActiveTasks;
  }

  public boolean includesCompleteTasks()
  {
    return includesCompleteTasks;
  }

  /**
   * Returns the earliest created time allowed, or null if there is none.
   */
  @Nullable
  public String getMinCreatedTime()
  {
    return minCreatedTime;
  }

  /**
   * Returns the latest created time allowed, or null if there is none.
   */
  @Nullable
  public String getMaxCreatedTime()
  {
    return maxCreatedTime;
  }

  /**
   * Whether no task can match: a column must equal one of no values, or the status allows neither active nor complete
   * tasks.
   */
  public boolean matchesNothing()
  {
    return (!includesActiveTasks && !includesCompleteTasks)
           || columnValues.values().stream().anyMatch(Set::isEmpty);
  }

  @Override
  public boolean equals(final Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final TaskStorageQueryFilter that = (TaskStorageQueryFilter) o;
    return includesActiveTasks == that.includesActiveTasks
           && includesCompleteTasks == that.includesCompleteTasks
           && columnValues.equals(that.columnValues)
           && Objects.equals(minCreatedTime, that.minCreatedTime)
           && Objects.equals(maxCreatedTime, that.maxCreatedTime);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(columnValues, includesActiveTasks, includesCompleteTasks, minCreatedTime, maxCreatedTime);
  }

  @Override
  public String toString()
  {
    return "TaskStorageQueryFilter{" +
           "columnValues=" + columnValues +
           ", includesActiveTasks=" + includesActiveTasks +
           ", includesCompleteTasks=" + includesCompleteTasks +
           ", minCreatedTime=" + minCreatedTime +
           ", maxCreatedTime=" + maxCreatedTime +
           '}';
  }
}
