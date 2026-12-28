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

package org.apache.druid.indexer;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.RE;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.util.Objects;

public class TaskStatusPlus
{
  private final String id;
  @Nullable
  private final String type;
  private final DateTime createdTime;
  private final DateTime queueInsertionTime;
  private final TaskState statusCode;
  private final RunnerTaskState runnerTaskState;
  private final Long duration;
  private final TaskLocation location;
  private final String dataSource;

  @Nullable
  private final String errorMsg;
  @Nullable
  private final String groupId;
  @Nullable
  private final Integer taskGroupId;
  @Nullable
  private final String supervisorId;
  @Nullable
  private final Integer partitionCount;
  @Nullable
  private final Integer serverPriority;

  public TaskStatusPlus(
      String id,
      @Nullable String groupId,
      @Nullable String type, // nullable for backward compatibility
      DateTime createdTime,
      DateTime queueInsertionTime,
      @Nullable TaskState statusCode,
      @Nullable RunnerTaskState runnerStatusCode,
      @Nullable Long duration,
      TaskLocation location,
      @Nullable String dataSource, // nullable for backward compatibility
      @Nullable String errorMsg
  )
  {
    this(
        id,
        groupId,
        type,
        createdTime,
        queueInsertionTime,
        statusCode,
        statusCode,
        runnerStatusCode,
        duration,
        location,
        dataSource,
        errorMsg,
        null,
        null,
        null,
        null
    );
  }

  /**
   * Preserves the pre-{@code taskGroupId} 12-argument public constructor so downstream
   * callers that supplied the legacy {@code status} parameter continue to compile and
   * link against this class. New callers should use the 13-argument form directly.
   */
  public TaskStatusPlus(
      String id,
      @Nullable String groupId,
      @Nullable String type, // nullable for backward compatibility
      DateTime createdTime,
      DateTime queueInsertionTime,
      @Nullable TaskState statusCode,
      @Deprecated @Nullable TaskState status,  // present for backwards compatibility
      @Nullable RunnerTaskState runnerTaskState,
      @Nullable Long duration,
      TaskLocation location,
      @Nullable String dataSource, // nullable for backward compatibility
      @Nullable String errorMsg
  )
  {
    this(
        id,
        groupId,
        type,
        createdTime,
        queueInsertionTime,
        statusCode,
        status,
        runnerTaskState,
        duration,
        location,
        dataSource,
        errorMsg,
        null,
        null,
        null,
        null
    );
  }

  /**
   * Thirteen-argument form that preserves the {@code taskGroupId}-only shape used by callers
   * written before the per-task-type summary fields ({@code supervisorId}, {@code partitionCount},
   * {@code serverPriority}) were added. New callers should prefer the widest constructor.
   */
  public TaskStatusPlus(
      String id,
      @Nullable String groupId,
      @Nullable String type,
      DateTime createdTime,
      DateTime queueInsertionTime,
      @Nullable TaskState statusCode,
      @Deprecated @Nullable TaskState status,
      @Nullable RunnerTaskState runnerTaskState,
      @Nullable Long duration,
      TaskLocation location,
      @Nullable String dataSource,
      @Nullable String errorMsg,
      @Nullable Integer taskGroupId
  )
  {
    this(
        id,
        groupId,
        type,
        createdTime,
        queueInsertionTime,
        statusCode,
        status,
        runnerTaskState,
        duration,
        location,
        dataSource,
        errorMsg,
        taskGroupId,
        null,
        null,
        null
    );
  }

  @JsonCreator
  public TaskStatusPlus(
      @JsonProperty("id") String id,
      @JsonProperty("groupId") @Nullable String groupId,
      @JsonProperty("type") @Nullable String type, // nullable for backward compatibility
      @JsonProperty("createdTime") DateTime createdTime,
      @JsonProperty("queueInsertionTime") DateTime queueInsertionTime,
      @JsonProperty("statusCode") @Nullable TaskState statusCode,
      @Deprecated @JsonProperty("status") @Nullable TaskState status,  // present for backwards compatibility
      @JsonProperty("runnerStatusCode") @Nullable RunnerTaskState runnerTaskState,
      @JsonProperty("duration") @Nullable Long duration,
      @JsonProperty("location") TaskLocation location,
      @JsonProperty("dataSource") @Nullable String dataSource, // nullable for backward compatibility
      @JsonProperty("errorMsg") @Nullable String errorMsg,
      @JsonProperty("taskGroupId") @Nullable Integer taskGroupId,
      @JsonProperty("supervisorId") @Nullable String supervisorId,
      @JsonProperty("partitionCount") @Nullable Integer partitionCount,
      @JsonProperty("serverPriority") @Nullable Integer serverPriority
  )
  {
    if (statusCode != null && statusCode.isComplete()) {
      Preconditions.checkNotNull(duration, "duration");
    }
    this.id = Preconditions.checkNotNull(id, "id");
    this.groupId = groupId;
    this.type = type;
    this.createdTime = Preconditions.checkNotNull(createdTime, "createdTime");
    this.queueInsertionTime = Preconditions.checkNotNull(queueInsertionTime, "queueInsertionTime");
    //checks for deserialization safety
    if (statusCode != null && status == null) {
      this.statusCode = statusCode;
    } else if (statusCode == null && status != null) {
      this.statusCode = status;
    } else {
      if (statusCode != null && status != null && statusCode != status) {
        throw new RE("statusCode[%s] and status[%s] must match", statusCode, status);
      }
      this.statusCode = statusCode;
    }
    this.runnerTaskState = runnerTaskState;
    this.duration = duration;
    this.location = Preconditions.checkNotNull(location, "location");
    this.dataSource = dataSource;
    this.errorMsg = errorMsg;
    this.taskGroupId = taskGroupId;
    this.supervisorId = supervisorId;
    this.partitionCount = partitionCount;
    this.serverPriority = serverPriority;
  }

  @JsonProperty
  public String getId()
  {
    return id;
  }

  @Nullable
  @JsonProperty
  public String getGroupId()
  {
    return groupId;
  }

  @Nullable
  @JsonProperty
  public String getType()
  {
    return type;
  }

  @JsonProperty
  public DateTime getCreatedTime()
  {
    return createdTime;
  }

  @JsonProperty
  public DateTime getQueueInsertionTime()
  {
    return queueInsertionTime;
  }

  @Nullable
  @JsonProperty("statusCode")
  public TaskState getStatusCode()
  {
    return statusCode;
  }

  @Deprecated
  @Nullable
  @JsonProperty("status")
  public TaskState getStatus()
  {
    return statusCode;
  }

  @Nullable
  @JsonProperty("runnerStatusCode")
  public RunnerTaskState getRunnerStatusCode()
  {
    return runnerTaskState;
  }

  @Nullable
  @JsonProperty
  public Long getDuration()
  {
    return duration;
  }

  @JsonProperty
  public TaskLocation getLocation()
  {
    return location;
  }

  @JsonProperty
  public String getDataSource()
  {
    return dataSource;
  }

  @Nullable
  @JsonProperty("errorMsg")
  public String getErrorMsg()
  {
    return errorMsg;
  }

  @Nullable
  @JsonProperty("taskGroupId")
  public Integer getTaskGroupId()
  {
    return taskGroupId;
  }

  @Nullable
  @JsonProperty("supervisorId")
  public String getSupervisorId()
  {
    return supervisorId;
  }

  @Nullable
  @JsonProperty("partitionCount")
  public Integer getPartitionCount()
  {
    return partitionCount;
  }

  @Nullable
  @JsonProperty("serverPriority")
  public Integer getServerPriority()
  {
    return serverPriority;
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    TaskStatusPlus that = (TaskStatusPlus) o;
    return Objects.equals(getId(), that.getId()) &&
           Objects.equals(getGroupId(), that.getGroupId()) &&
           Objects.equals(getType(), that.getType()) &&
           Objects.equals(getCreatedTime(), that.getCreatedTime()) &&
           Objects.equals(getQueueInsertionTime(), that.getQueueInsertionTime()) &&
           getStatusCode() == that.getStatusCode() &&
           Objects.equals(getDuration(), that.getDuration()) &&
           Objects.equals(getLocation(), that.getLocation()) &&
           Objects.equals(getDataSource(), that.getDataSource()) &&
           Objects.equals(getErrorMsg(), that.getErrorMsg()) &&
           Objects.equals(getTaskGroupId(), that.getTaskGroupId()) &&
           Objects.equals(getSupervisorId(), that.getSupervisorId()) &&
           Objects.equals(getPartitionCount(), that.getPartitionCount()) &&
           Objects.equals(getServerPriority(), that.getServerPriority());
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(
        getId(),
        getGroupId(),
        getType(),
        getCreatedTime(),
        getQueueInsertionTime(),
        getStatusCode(),
        getDuration(),
        getLocation(),
        getDataSource(),
        getErrorMsg(),
        getTaskGroupId(),
        getSupervisorId(),
        getPartitionCount(),
        getServerPriority()
    );
  }

  @Override
  public String toString()
  {
    return "TaskStatusPlus{" +
           "id='" + id + '\'' +
           ", groupId='" + groupId + '\'' +
           ", type='" + type + '\'' +
           ", createdTime=" + createdTime +
           ", queueInsertionTime=" + queueInsertionTime +
           ", statusCode=" + statusCode +
           ", duration=" + duration +
           ", location=" + location +
           ", dataSource='" + dataSource + '\'' +
           ", errorMsg='" + errorMsg + '\'' +
           ", taskGroupId=" + taskGroupId +
           ", supervisorId='" + supervisorId + '\'' +
           ", partitionCount=" + partitionCount +
           ", serverPriority=" + serverPriority +
           '}';
  }

  /**
   * Convert a TaskInfo class of TaskIdentifier and TaskStatus to a TaskStatusPlus
   * Applicable only for completed or waiting tasks since a TaskInfo doesn't have the exhaustive info for running tasks
   *
   * @param taskIdentifierInfo TaskInfo pair
   * @return corresponding TaskStatusPlus
   */
  public static TaskStatusPlus fromTaskIdentifierInfo(TaskIdStatus taskIdentifierInfo)
  {
    final TaskStatus status = taskIdentifierInfo.getStatus();
    final TaskTypeSpecificFields fields = taskIdentifierInfo.getTaskTypeSpecificFields();
    return new TaskStatusPlus(
        taskIdentifierInfo.getTaskIdentifier().getId(),
        taskIdentifierInfo.getTaskIdentifier().getGroupId(),
        taskIdentifierInfo.getTaskIdentifier().getType(),
        taskIdentifierInfo.getCreatedTime(),
        DateTimes.EPOCH,
        status.getStatusCode(),
        status.getStatusCode(),
        status.getStatusCode().isComplete() ? RunnerTaskState.NONE : RunnerTaskState.WAITING,
        status.getDuration(),
        status.getLocation(),
        taskIdentifierInfo.getDataSource(),
        status.getErrorMsg(),
        fields == null ? null : fields.getTaskGroupId(),
        fields == null ? null : fields.getSupervisorId(),
        fields == null ? null : fields.getPartitionCount(),
        fields == null ? null : fields.getServerPriority()
    );
  }
}
