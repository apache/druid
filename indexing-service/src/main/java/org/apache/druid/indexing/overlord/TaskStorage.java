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

package org.apache.druid.indexing.overlord;

import com.google.common.base.Optional;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.metadata.TaskLookup;
import org.apache.druid.metadata.TaskLookup.TaskLookupType;
import org.apache.druid.metadata.TaskRecord;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public interface TaskStorage
{
  /**
   * Adds a task to the storage facility with a particular status.
   *
   * @param task   task to add
   * @param status task status
   * @return a TaskInfo object representing the task information that was committed to the storage facility
   */
  TaskInfo insert(Task task, TaskStatus status);

  /**
   * Persists task status in the storage facility. This method should throw an exception if the task status lifecycle
   * is not respected (absent -&gt; RUNNING -&gt; SUCCESS/FAILURE).
   *
   * @param status task status
   */
  void setStatus(TaskStatus status);

  /**
   * Persists lock state in the storage facility.
   *
   * @param taskid   task ID
   * @param taskLock lock state
   */
  void addLock(String taskid, TaskLock taskLock);

  /**
   * Replace the old lock with the new lock. This method is not thread-safe.
   *
   * @param taskid  an id of the task holding the old lock and new lock
   * @param oldLock old lock
   * @param newLock new lock
   */
  void replaceLock(String taskid, TaskLock oldLock, TaskLock newLock);

  /**
   * Removes lock state from the storage facility. It is harmless to keep old locks in the storage facility, but
   * this method can help reclaim wasted space.
   *
   * @param taskid   task ID
   * @param taskLock lock state
   */
  void removeLock(String taskid, TaskLock taskLock);

  /**
   * Remove the tasks created older than the given timestamp.
   *
   * @param timestamp timestamp in milliseconds
   */
  void removeTasksOlderThan(long timestamp);

  /**
   * Returns task as stored in the storage facility. If the task ID does not exist, this will return an
   * absentee Optional.
   * <p>
   * NOTE: This method really feels like it should be combined with {@link #getStatus}.  Expect that in the future.
   *
   * @param taskid task ID
   *
   * @return optional task
   */
  Optional<Task> getTask(String taskid);

  /**
   * Returns task status as stored in the storage facility. If the task ID does not exist, this will return
   * an absentee Optional.
   *
   * @param taskid task ID
   *
   * @return task status
   */
  Optional<TaskStatus> getStatus(String taskid);

  /**
   * Returns completed tasks (succeeded or failed) created after the specified time, sorted by
   * creation time descending (most recent first).
   *
   * @param start minimum creation time (exclusive); only tasks created after this time are included
   * @param n     optional limit on number of tasks to return; if null, returns all matching tasks
   * @return list of completed task infos matching the criteria
   */
  List<TaskInfo> getCompletedTasksInfo(DateTime start, @Nullable Integer n);

  @Nullable
  TaskInfo getTaskInfo(String taskId);

  /**
   * Returns a list of currently running or pending tasks as stored in the storage facility. No particular order
   * is guaranteed, but implementations are encouraged to return tasks in ascending order of creation.
   *
   * @return list of active tasks
   */
  List<Task> getActiveTasks();

  /**
   * Returns a list of currently running or pending task infos as stored in the storage facility. No particular order
   * is guaranteed, but implementations are encouraged to return tasks in ascending order of creation.
   *
   * @return list of active task infos
   */
  List<TaskInfo> getActiveTaskInfos();

  /**
   * Returns a list of currently running or pending tasks as stored in the storage facility. No particular order
   * is guaranteed, but implementations are encouraged to return tasks in ascending order of creation.
   *
   * @param datasource datasource
   *
   * @return list of {@link Task}
   */
  List<Task> getActiveTasksByDatasource(String datasource);

  /**
   * Returns the status of tasks in metadata storage as TaskStatusPlus
   * No particular order is guaranteed, but implementations are encouraged to return tasks in ascending order of creation.
   *
   * The returned list can contain active tasks and complete tasks depending on the {@code taskLookups} parameter.
   * See {@link TaskLookup} for more details of active and complete tasks.
   *
   * @param taskLookups lookup types and filters
   * @param datasource  datasource filter
   */
  List<TaskStatusPlus> getTaskStatusPlusList(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String datasource
  );

  /**
   * Returns whether this storage applies {@link TaskStorageQueryFilter} while retrieving task statuses.
   * Implementations returning {@code false} may return a superset because the native query retains the original
   * filter for final evaluation.
   */
  default boolean supportsTaskStatusQueryFilter()
  {
    return false;
  }

  /**
   * Returns the tasks that may match the filter, with at least the given fields.
   * Implementations that don't apply the filter may return a superset, since the caller applies its whole filter to the
   * returned tasks.
   *
   * @param fields fields to read, which must include those that the filter restricts
   */
  default List<TaskRecord> getTaskRecords(
      final Map<TaskLookupType, TaskLookup> taskLookups,
      final TaskStorageQueryFilter filter,
      final Set<TaskRecord.Field> fields
  )
  {
    return getTaskStatusPlusList(taskLookups, null).stream().map(TaskRecord::fromTaskStatusPlus).toList();
  }

  /**
   * Returns a list of tasks stored in the storage facility as {@link TaskInfo}. No
   * particular order is guaranteed, but implementations are encouraged to return tasks in ascending order of creation.
   *
   * The returned list can contain active tasks and complete tasks depending on the {@code taskLookups} parameter.
   * See {@link TaskLookup} for more details of active and complete tasks.
   *
   * @param taskLookups lookup types and filters
   * @param datasource  datasource filter
   */
  List<TaskInfo> getTaskInfos(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String datasource
  );

  default List<TaskInfo> getTaskInfos(
      TaskLookup taskLookup,
      @Nullable String datasource
  )
  {
    return getTaskInfos(Collections.singletonMap(taskLookup.getType(), taskLookup), datasource);
  }

  /**
   * Returns a list of locks for a particular task.
   *
   * @param taskid task ID
   *
   * @return list of TaskLocks for the given task
   */
  List<TaskLock> getLocks(String taskid);
}
