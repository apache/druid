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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.segment.realtime.appenderator.SegmentIdWithShardSpec;

import javax.annotation.Nullable;

/**
 * This class represents the result of {@link GlobalTaskLockbox#tryLock}. If the lock
 * acquisition fails, the callers can tell that it was failed because it was preempted by other locks of higher
 * priorities or not by checking the {@link #revoked} flag.
 *
 * The {@link #revoked} flag means that consecutive lock acquisitions for the same dataSource and interval are
 * returning different locks because another lock of a higher priority preempted your lock at some point. In this case,
 * the lock acquisition must fail.
 */
public class LockResult
{
  @Nullable
  private final TaskLock taskLock;
  private final boolean revoked;
  @Nullable
  private final SegmentIdWithShardSpec newSegmentId;

  /**
   * Reason for the lock acquisition failure, if known. This is used only on the
   * Overlord and is not serialized.
   */
  @Nullable
  private final String failureReason;

  public static LockResult ok(TaskLock taskLock, SegmentIdWithShardSpec newSegmentId)
  {
    return new LockResult(taskLock, newSegmentId, false);
  }

  public static LockResult fail()
  {
    return fail(null);
  }

  public static LockResult fail(@Nullable String failureReason)
  {
    return new LockResult(null, null, false, failureReason);
  }

  public static LockResult revoked(TaskLock taskLock)
  {
    return new LockResult(taskLock, null, true);
  }

  @JsonCreator
  public LockResult(
      @JsonProperty("taskLock") @Nullable TaskLock taskLock,
      @JsonProperty("newSegmentId") @Nullable SegmentIdWithShardSpec newSegmentId,
      @JsonProperty("revoked") boolean revoked
  )
  {
    this(taskLock, newSegmentId, revoked, null);
  }

  private LockResult(
      @Nullable TaskLock taskLock,
      @Nullable SegmentIdWithShardSpec newSegmentId,
      boolean revoked,
      @Nullable String failureReason
  )
  {
    this.taskLock = taskLock;
    this.newSegmentId = newSegmentId;
    this.revoked = revoked;
    this.failureReason = failureReason;
  }

  @JsonProperty("taskLock")
  @Nullable
  public TaskLock getTaskLock()
  {
    return taskLock;
  }

  @JsonProperty("newSegmentId")
  @Nullable
  public SegmentIdWithShardSpec getNewSegmentId()
  {
    return newSegmentId;
  }

  @JsonProperty("revoked")
  public boolean isRevoked()
  {
    return revoked;
  }

  @JsonIgnore
  @Nullable
  public String getFailureReason()
  {
    return failureReason;
  }

  public boolean isOk()
  {
    return taskLock != null && !revoked;
  }
}
