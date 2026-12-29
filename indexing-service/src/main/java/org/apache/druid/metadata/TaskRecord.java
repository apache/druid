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

import org.apache.druid.indexer.RunnerTaskState;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.java.util.common.DateTimes;

import javax.annotation.Nullable;

/**
 * A task read for {@code sys.tasks}, holding only the {@link Field}s the query needs.
 * The components of the other fields are null, or 0 for the duration.
 * Without {@link Field#RUNNER}, the queue insertion time and runner status are those of a task that the task runner
 * doesn't have, even if it does.
 *
 * @param createdTime        creation time, as the ISO-8601 text that the task table stores
 * @param active             whether the task is active rather than complete, which is known whatever fields are read
 * @param queueInsertionTime time the task runner queued the task as ISO-8601 text, or the epoch if the runner doesn't have it
 */
public record TaskRecord(
    String id,
    @Nullable String groupId,
    @Nullable String type,
    @Nullable String dataSource,
    @Nullable String createdTime,
    boolean active,
    @Nullable TaskState status,
    long duration,
    @Nullable TaskLocation location,
    @Nullable String errorMsg,
    String queueInsertionTime,
    @Nullable RunnerTaskState runnerStatus
)
{
  /**
   * Queue insertion time of a task that the task runner doesn't have, shared by all such tasks.
   */
  private static final String NOT_QUEUED = DateTimes.EPOCH.toString();

  /**
   * The parts of a task that a reader can ask for, besides its ID, which is always read.
   */
  public enum Field
  {
    GROUP_ID,
    TYPE,
    DATASOURCE,
    CREATED_TIME,
    /**
     * The status, duration, location and error message, which the task table stores together as JSON.
     */
    STATUS,
    /**
     * What the Overlord knows of an active task in memory:
     * its state, location and queue insertion time in the task runner, and why it is still waiting for a lock.
     * Task storage doesn't have it.
     */
    RUNNER
  }

  /**
   * Returns a task that isn't in the task runner, as far as task storage knows.
   */
  static TaskRecord fromStorage(
      final String id,
      @Nullable final String groupId,
      @Nullable final String type,
      @Nullable final String dataSource,
      @Nullable final String createdTime,
      final boolean active,
      @Nullable final TaskState status,
      final long duration,
      @Nullable final TaskLocation location,
      @Nullable final String errorMsg
  )
  {
    return new TaskRecord(
        id,
        groupId,
        type,
        dataSource,
        createdTime,
        active,
        status,
        duration,
        location,
        errorMsg,
        NOT_QUEUED,
        active ? RunnerTaskState.WAITING : RunnerTaskState.NONE
    );
  }

  /**
   * Returns the record of a task from storage that can only read whole task statuses.
   */
  public static TaskRecord fromTaskStatusPlus(final TaskStatusPlus task)
  {
    return fromStorage(
        task.getId(),
        task.getGroupId(),
        task.getType(),
        task.getDataSource(),
        task.getCreatedTime().toString(),
        task.getStatusCode().isRunnable(),
        task.getStatusCode(),
        task.getDuration() == null ? 0 : task.getDuration(),
        task.getLocation(),
        task.getErrorMsg()
    );
  }

  /**
   * Returns this task with the state that the task runner has of it.
   */
  public TaskRecord withRunnerState(
      final String queueInsertionTime,
      @Nullable final RunnerTaskState runnerStatus,
      final TaskLocation location
  )
  {
    return new TaskRecord(
        id,
        groupId,
        type,
        dataSource,
        createdTime,
        active,
        status,
        duration,
        location,
        errorMsg,
        queueInsertionTime,
        runnerStatus
    );
  }

  /**
   * Returns this task with another error message.
   */
  public TaskRecord withErrorMsg(final String errorMsg)
  {
    return new TaskRecord(
        id,
        groupId,
        type,
        dataSource,
        createdTime,
        active,
        status,
        duration,
        location,
        errorMsg,
        queueInsertionTime,
        runnerStatus
    );
  }
}
