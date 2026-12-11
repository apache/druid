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

package org.apache.druid.indexing.common.task;

import com.google.common.base.Verify;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.server.coordinator.DataSourceCompactionConfig;
import org.apache.druid.server.coordinator.duty.CompactSegments;

import java.util.concurrent.TimeUnit;

public class Tasks
{
  public static final int DEFAULT_REALTIME_TASK_PRIORITY = 75;
  public static final int DEFAULT_BATCH_INDEX_TASK_PRIORITY = 50;
  public static final int DEFAULT_MERGE_TASK_PRIORITY = 25;

  /**
   * Priority of embedded kill tasks. Kept lower than batch and realtime tasks
   * to allow them to preempt embbedded kill tasks.
   */
  public static final int DEFAULT_EMBEDDED_KILL_TASK_PRIORITY = 25;

  static {
    // Keep the independently defined indexing and compaction defaults aligned when either constant changes.
    // codeql[java/constant-comparison]
    Verify.verify(DEFAULT_MERGE_TASK_PRIORITY == DataSourceCompactionConfig.DEFAULT_COMPACTION_TASK_PRIORITY);
  }

  public static final int DEFAULT_TASK_PRIORITY = 0;
  public static final long DEFAULT_LOCK_TIMEOUT_MILLIS = TimeUnit.MINUTES.toMillis(5);
  public static final long DEFAULT_SUB_TASK_TIMEOUT_MILLIS = 0;
  public static final boolean DEFAULT_FORCE_TIME_CHUNK_LOCK = true;
  public static final boolean DEFAULT_STORE_COMPACTION_STATE = false;
  public static final TaskLockType DEFAULT_TASK_LOCK_TYPE = TaskLockType.EXCLUSIVE;
  public static final boolean DEFAULT_USE_CONCURRENT_LOCKS = false;

  public static final String PRIORITY_KEY = "priority";
  public static final String LOCK_TIMEOUT_KEY = "taskLockTimeout";
  public static final String SUB_TASK_TIMEOUT_KEY = "subTaskTimeoutMillis";
  public static final String FORCE_TIME_CHUNK_LOCK_KEY = "forceTimeChunkLock";
  public static final String STORE_EMPTY_COLUMNS_KEY = "storeEmptyColumns";
  public static final String VIRTUAL_STORAGE_PARTIAL_DOWNLOADS_KEY = "virtualStoragePartialDownloadsEnabled";
  /**
   * Context flag to override {@code druid.indexer.task.buildV10} for a single task: whether the task writes segments
   * with {@link org.apache.druid.segment.IndexMergerV10}.
   */
  public static final String BUILD_V10_KEY = "buildV10";
  public static final String USE_SHARED_LOCK = "useSharedLock";
  public static final String TASK_LOCK_TYPE = "taskLockType";
  public static final String USE_CONCURRENT_LOCKS = "useConcurrentLocks";
  public static final String POD_TEMPLATE_SELECTION_KEY = "podTemplateSelectionKey";
  public static final String MIN_POD_IMAGE_TAG_KEY = "minPodImageTag";

  /**
   * Context flag to denote if segments published to metadata by a task should
   * have the {@code lastCompactionState} field set.
   */
  public static final String STORE_COMPACTION_STATE_KEY = "storeCompactionState";

  static {
    Verify.verify(STORE_COMPACTION_STATE_KEY.equals(CompactSegments.STORE_COMPACTION_STATE_KEY));
  }

  /**
   * Context k:v pair that holds the fingerprint of the indexing state to be stored with the segment
   */
  public static final String INDEXING_STATE_FINGERPRINT_KEY = "indexingStateFingerprint";

  static {
    Verify.verify(INDEXING_STATE_FINGERPRINT_KEY.equals(CompactSegments.INDEXING_STATE_FINGERPRINT_KEY));
  }
}
