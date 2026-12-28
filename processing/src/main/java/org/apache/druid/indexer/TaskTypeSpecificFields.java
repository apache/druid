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
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;
import java.util.Objects;

/**
 * Curated, task-type-aware fields extracted from a {@code Task}'s payload and persisted
 * alongside the payload in the metadata store. Each field is scalar or lightweight so that
 * the serialized form stays small and cheap to read on the GET /tasks hot path, avoiding a
 * full payload deserialization just to surface a handful of properties in the web console
 * or {@code sys.tasks}.
 *
 * <p>All fields are nullable: a field is left unset when the underlying task type does not
 * supply it. {@link JsonInclude.Include#NON_NULL} ensures unset fields do not bloat the
 * stored JSON.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class TaskTypeSpecificFields
{
  @Nullable
  private final Integer taskGroupId;
  @Nullable
  private final String supervisorId;
  @Nullable
  private final Integer partitionCount;
  @Nullable
  private final Integer serverPriority;

  @JsonCreator
  public TaskTypeSpecificFields(
      @JsonProperty("taskGroupId") @Nullable Integer taskGroupId,
      @JsonProperty("supervisorId") @Nullable String supervisorId,
      @JsonProperty("partitionCount") @Nullable Integer partitionCount,
      @JsonProperty("serverPriority") @Nullable Integer serverPriority
  )
  {
    this.taskGroupId = taskGroupId;
    this.supervisorId = supervisorId;
    this.partitionCount = partitionCount;
    this.serverPriority = serverPriority;
  }

  @Nullable
  @JsonProperty
  public Integer getTaskGroupId()
  {
    return taskGroupId;
  }

  @Nullable
  @JsonProperty
  public String getSupervisorId()
  {
    return supervisorId;
  }

  @Nullable
  @JsonProperty
  public Integer getPartitionCount()
  {
    return partitionCount;
  }

  @Nullable
  @JsonProperty
  public Integer getServerPriority()
  {
    return serverPriority;
  }

  /**
   * @return true when every field is null. Used to skip persisting an empty JSON object.
   */
  public boolean isEmpty()
  {
    return taskGroupId == null && supervisorId == null && partitionCount == null && serverPriority == null;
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
    TaskTypeSpecificFields that = (TaskTypeSpecificFields) o;
    return Objects.equals(taskGroupId, that.taskGroupId)
           && Objects.equals(supervisorId, that.supervisorId)
           && Objects.equals(partitionCount, that.partitionCount)
           && Objects.equals(serverPriority, that.serverPriority);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(taskGroupId, supervisorId, partitionCount, serverPriority);
  }

  @Override
  public String toString()
  {
    return "TaskTypeSpecificFields{" +
           "taskGroupId=" + taskGroupId +
           ", supervisorId='" + supervisorId + '\'' +
           ", partitionCount=" + partitionCount +
           ", serverPriority=" + serverPriority +
           '}';
  }
}
