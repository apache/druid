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

import com.google.common.collect.ImmutableMap;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.config.TaskStorageConfig;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.metadata.TaskLookup;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

public class HeapMemoryTaskStorageTest
{
  private HeapMemoryTaskStorage storage;

  @BeforeEach
  public void setUp()
  {
    storage = new HeapMemoryTaskStorage(new TaskStorageConfig(Period.days(1)));
  }

  @Test
  public void testRemoveTasksOlderThan()
  {
    final NoopTask task1 = NoopTask.create();
    final NoopTask task2 = NoopTask.create();
    storage.insert(task1, TaskStatus.success(task1.getId()));
    storage.insert(task2, TaskStatus.running(task2.getId()));

    storage.removeTasksOlderThan(DateTimes.of("2000").getMillis());
    Assertions.assertNotNull(storage.getTaskInfo(task1.getId()));
    Assertions.assertNotNull(storage.getTaskInfo(task2.getId()));

    storage.removeTasksOlderThan(DateTimes.of("3000").getMillis());
    Assertions.assertNull(storage.getTaskInfo(task1.getId()));
    Assertions.assertNotNull(storage.getTaskInfo(task2.getId()));
  }

  @Test
  public void testGetTaskInfos()
  {
    final NoopTask task1 = NoopTask.create();
    final NoopTask task2 = NoopTask.create();
    storage.insert(task1, TaskStatus.success(task1.getId()));
    storage.insert(task2, TaskStatus.running(task2.getId()));

    // Active statuses
    final List<TaskInfo> taskInfosActive = storage.getTaskInfos(
        ImmutableMap.of(
            TaskLookup.TaskLookupType.ACTIVE,
            TaskLookup.ActiveTaskLookup.getInstance(),
            TaskLookup.TaskLookupType.COMPLETE,
            new TaskLookup.CompleteTaskLookup(0, DateTimes.of("1970"))
        ),
        null
    );

    Assertions.assertEquals(1, taskInfosActive.size());
    Assertions.assertEquals(task2.getId(), taskInfosActive.get(0).getTask().getId());

    // Complete statuses
    final List<TaskInfo> taskInfosComplete = storage.getTaskInfos(
        ImmutableMap.of(
            TaskLookup.TaskLookupType.COMPLETE,
            new TaskLookup.CompleteTaskLookup(null, DateTimes.of("1970"))
        ),
        null
    );

    Assertions.assertEquals(1, taskInfosComplete.size());
    Assertions.assertEquals(task1.getId(), taskInfosComplete.get(0).getTask().getId());
  }

  @Test
  public void testGetTaskInfosWithCreatedTimeInterval()
  {
    final NoopTask task = NoopTask.create();
    storage.insert(task, TaskStatus.success(task.getId()));
    final DateTime createdTime = storage.getTaskInfo(task.getId()).getCreatedTime();

    // Start is inclusive, end is exclusive
    Assertions.assertEquals(1, getCompleteTasks(new Interval(createdTime, createdTime.plus(1))).size());
    Assertions.assertEquals(0, getCompleteTasks(new Interval(createdTime.minus(1), createdTime)).size());
    Assertions.assertEquals(0, getCompleteTasks(new Interval(createdTime.plus(1), createdTime.plus(2))).size());
  }

  private List<TaskInfo> getCompleteTasks(Interval createdTimeInterval)
  {
    return storage.getTaskInfos(
        TaskLookup.CompleteTaskLookup.withCreatedTimeInterval(null, createdTimeInterval),
        null
    );
  }
}
