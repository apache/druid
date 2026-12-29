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

import com.google.common.base.Optional;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.guice.annotations.ExtensionPoint;
import org.apache.druid.indexer.TaskIdStatus;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.metadata.TaskLookup.TaskLookupType;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Handles metadata storage of {@link Task}, {@link TaskLock} and {@link TaskStatus} objects.
 */
@ExtensionPoint
public interface MetadataStorageActionHandler
{
  /**
   * Creates a new entry.
   * 
   * @param id entry id
   * @param timestamp timestamp this entry was created
   * @param dataSource datasource associated with this entry
   * @param entry object representing this entry
   * @param active active or inactive flag
   * @param status status object associated wit this object, can be null
   * @param type entry type
   * @param groupId entry group id
   */
  void insert(
      @NotNull String id,
      @NotNull DateTime timestamp,
      @NotNull String dataSource,
      @NotNull Task entry,
      boolean active,
      @Nullable TaskStatus status,
      @NotNull String type,
      @NotNull String groupId
  );

  /**
   * Sets or updates the status for any active entry with the given id.
   * Once an entry has been set inactive, its status cannot be updated anymore.
   *
   * @param entryId entry id
   * @param active active
   * @param status status
   * @return true if the status was updated, false if the entry did not exist of if the entry was inactive
   */
  boolean setStatus(String entryId, boolean active, TaskStatus status);

  /**
   * Retrieves the entry with the given id.
   *
   * @param entryId entry id
   * @return optional entry, absent if the given id does not exist
   */
  Optional<Task> getEntry(String entryId);

  /**
   * Retrieve the status for the entry with the given id.
   *
   * @param entryId entry id
   * @return optional status, absent if entry does not exist or status is not set
   */
  Optional<TaskStatus> getStatus(String entryId);

  @Nullable
  TaskInfo getTaskInfo(String entryId);

  /**
   * Returns tasks from the metadata store matching the given filters.
   * <ul>
   *   <li>{@link TaskLookupType#ACTIVE} returns all active tasks (not yet complete).</li>
   *   <li>{@link TaskLookupType#COMPLETE} returns completed tasks sorted by creation time descending
   *       (most recent first). For complete tasks, {@link TaskLookup.CompleteTaskLookup} provides
   *       optional filters for maximum count and creation time cutoff.</li>
   * </ul>
   * Multiple lookups are processed atomically.
   *
   * @param taskLookups map of task lookup types to their filters
   * @param datasource  optional datasource filter; if null, includes all datasources
   * @return list of {@link TaskInfo} objects (task, status, and creation time) matching the criteria
   */
  List<TaskInfo> getTaskInfos(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String datasource
  );

  /**
   * Returns the statuses of the specified tasks.
   * <p>
   * If {@code taskLookups} includes {@link TaskLookupType#ACTIVE}, it returns all active tasks in the metadata store.
   * If {@code taskLookups} includes {@link TaskLookupType#COMPLETE}, it returns all complete tasks in the metadata
   * store. For complete tasks, additional filters in {@code CompleteTaskLookup} can be applied.
   * All lookups should be processed atomically if more than one lookup is given.
   *
   * @param taskLookups task lookup type and filters.
   * @param datasource  datasource filter
   */
  List<TaskIdStatus> getTaskStatusList(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String datasource
  );

  /**
   * Returns the tasks that may match the filter, with at least the given fields.
   * Implementations that don't apply the filter may return a superset, since the caller applies its whole filter to the returned tasks.
   *
   * @param fields fields to read, which must include those that the filter restricts
   */
  default List<TaskRecord> getTaskRecords(
      final Map<TaskLookupType, TaskLookup> taskLookups,
      final TaskStorageQueryFilter filter,
      final Set<TaskRecord.Field> fields
  )
  {
    return getTaskStatusList(taskLookups, null).stream()
                                               .map(TaskStatusPlus::fromTaskIdentifierInfo)
                                               .map(TaskRecord::fromTaskStatusPlus)
                                               .toList();
  }

  default List<TaskInfo> getTaskInfos(
      TaskLookup taskLookup,
      @Nullable String datasource
  )
  {
    return getTaskInfos(Collections.singletonMap(taskLookup.getType(), taskLookup), datasource);
  }

  /**
   * Add a lock to the given entry
   *
   * @param entryId entry id
   * @param lock lock to add
   * @return true if the lock was added
   */
  boolean addLock(String entryId, TaskLock lock);

  /**
   * Replace an existing lock with a new lock.
   *
   * @param entryId   entry id
   * @param oldLockId lock to be replaced
   * @param newLock   lock to be added
   *
   * @return true if the lock is replaced
   */
  boolean replaceLock(String entryId, long oldLockId, TaskLock newLock);

  /**
   * Remove the lock with the given lock id.
   *
   * @param lockId lock id
   */
  void removeLock(long lockId);

  /**
   * Remove the tasks created older than the given timestamp.
   * 
   * @param timestamp timestamp in milliseconds
   */
  void removeTasksOlderThan(long timestamp);

  /**
   * Returns the locks for the given entry
   *
   * @param entryId entry id
   * @return map of lockId to lock
   */
  Map<Long, TaskLock> getLocks(String entryId);

  /**
   * Returns the lock id for the given entry and the lock.
   *
   * @return lock id if found, otherwise null.
   */
  @Nullable
  Long getLockId(String entryId, TaskLock lock);

  /**
   * Utility to migrate existing tasks to the new schema by populating type and groupId asynchronously
   */
  void populateTaskTypeAndGroupIdAsync();

}
