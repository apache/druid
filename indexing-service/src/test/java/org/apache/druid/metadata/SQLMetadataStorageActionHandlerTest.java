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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Optional;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskIdStatus;
import org.apache.druid.indexer.TaskIdentifier;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.indexing.common.TimeChunkLock;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.metadata.TaskLookup.ActiveTaskLookup;
import org.apache.druid.metadata.TaskLookup.CompleteTaskLookup;
import org.apache.druid.metadata.TaskStorageQueryFilter.Column;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class SQLMetadataStorageActionHandlerTest
{
  @RegisterExtension
  public final TestDerbyConnector.DerbyConnectorRule derbyConnectorRule = new TestDerbyConnector.DerbyConnectorRule();

  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();

  private static final Random RANDOM = new Random(1);

  private SQLMetadataStorageActionHandler handler;

  private final String entryTable = "entries";

  @BeforeEach
  public void setUp()
  {
    TestDerbyConnector connector = derbyConnectorRule.getConnector();

    final String lockTable = "locks";

    connector.prepareTaskEntryTable(entryTable);
    connector.createLockTable(lockTable);

    handler = new DerbyMetadataStorageActionHandler(
        connector,
        JSON_MAPPER,
        entryTable,
        lockTable
    );
  }

  @Test
  public void testEntryAndStatus()
  {
    Task entry = NoopTask.create();
    TaskStatus status1 = TaskStatus.running(entry.getId());
    TaskStatus status2 = TaskStatus.success(entry.getId());

    final String entryId = entry.getId();

    handler.insert(entryId, DateTimes.of("2014-01-02T00:00:00.123"), "testDataSource", entry, true, null, "type", "group");

    Assertions.assertEquals(Optional.of(entry), handler.getEntry(entryId));
    Assertions.assertEquals(Optional.absent(), handler.getEntry("non_exist_entry"));
    Assertions.assertEquals(Optional.absent(), handler.getStatus(entryId));
    Assertions.assertEquals(Optional.absent(), handler.getStatus("non_exist_entry"));
    Assertions.assertTrue(handler.setStatus(entryId, true, status1));

    Assertions.assertEquals(
        ImmutableList.of(Pair.of(entry, status1)),
        handler.getTaskInfos(ActiveTaskLookup.getInstance(), null).stream()
               .map(taskInfo -> Pair.of(taskInfo.getTask(), taskInfo.getStatus()))
               .collect(Collectors.toList())
    );

    Assertions.assertTrue(handler.setStatus(entryId, true, status2));

    Assertions.assertEquals(
        ImmutableList.of(Pair.of(entry, status2)),
        handler.getTaskInfos(ActiveTaskLookup.getInstance(), null).stream()
               .map(taskInfo -> Pair.of(taskInfo.getTask(), taskInfo.getStatus()))
               .collect(Collectors.toList())
    );

    Assertions.assertEquals(
        ImmutableList.of(),
        handler.getTaskInfos(CompleteTaskLookup.withTasksCreatedPriorTo(null, DateTimes.of("2014-01-01")), null)
    );

    Assertions.assertTrue(handler.setStatus(entryId, false, status1));

    Assertions.assertEquals(
        Optional.of(status1),
        handler.getStatus(entryId)
    );

    // inactive statuses cannot be updated, this should fail
    Assertions.assertFalse(handler.setStatus(entryId, false, status2));

    Assertions.assertEquals(Optional.of(status1), handler.getStatus(entryId));
    Assertions.assertEquals(Optional.of(entry), handler.getEntry(entryId));
    Assertions.assertEquals(
        ImmutableList.of(),
        handler.getTaskInfos(CompleteTaskLookup.withTasksCreatedPriorTo(null, DateTimes.of("2014-01-03")), null)
    );
    Assertions.assertEquals(
        ImmutableList.of(status1),
        handler.getTaskInfos(CompleteTaskLookup.withTasksCreatedPriorTo(null, DateTimes.of("2014-01-01")), null)
               .stream()
               .map(TaskInfo::getStatus)
               .collect(Collectors.toList())
    );
  }

  @Test
  public void testGetRecentStatuses()
  {
    for (int i = 1; i < 11; i++) {
      final Task entry = NoopTask.create();
      final String entryId = entry.getId();
      final TaskStatus status = TaskStatus.running(entry.getId());

      handler.insert(entryId, DateTimes.of(StringUtils.format("2014-01-%02d", i)), "test", entry, false, status, "type", "group");
    }

    final List<TaskInfo> statuses = handler.getTaskInfos(
        CompleteTaskLookup.withTasksCreatedPriorTo(7, DateTimes.of("2014-01-01")),
        null
    );
    Assertions.assertEquals(7, statuses.size());
    for (TaskInfo status : statuses) {
      Assertions.assertEquals(TaskState.RUNNING, status.getStatus().getStatusCode());
    }
  }

  @Test
  public void testGetRecentStatuses2()
  {
    for (int i = 1; i < 6; i++) {
      final Task entry = NoopTask.create();
      final String entryId = entry.getId();
      final TaskStatus status = TaskStatus.running(entry.getId());

      handler.insert(entryId, DateTimes.of(StringUtils.format("2014-01-%02d", i)), "test", entry, false, status, "type", "group");
    }

    final List<TaskInfo> statuses = handler.getTaskInfos(
        CompleteTaskLookup.withTasksCreatedPriorTo(10, DateTimes.of("2014-01-01")),
        null
    );
    Assertions.assertEquals(5, statuses.size());
    for (TaskInfo status : statuses) {
      Assertions.assertEquals(TaskState.RUNNING, status.getStatus().getStatusCode());
    }
  }

  @Test
  public void testGetCompleteTasksWithCreatedTimeInterval()
  {
    final List<String> taskIds = new ArrayList<>();
    for (int i = 1; i < 6; i++) {
      final Task entry = NoopTask.create();
      taskIds.add(entry.getId());
      handler.insert(
          entry.getId(),
          DateTimes.of(StringUtils.format("2014-01-%02d", i)),
          i == 3 ? "other" : "test",
          entry,
          false,
          TaskStatus.success(entry.getId()),
          "type",
          "group"
      );
    }

    // Start is inclusive, end is exclusive
    final Interval interval = Intervals.of("2014-01-02/2014-01-05");
    verifyCompleteTasks(
        CompleteTaskLookup.withCreatedTimeInterval(null, interval),
        null,
        List.of(taskIds.get(3), taskIds.get(2), taskIds.get(1))
    );
    verifyCompleteTasks(
        CompleteTaskLookup.withCreatedTimeInterval(null, interval),
        "test",
        List.of(taskIds.get(3), taskIds.get(1))
    );
    // The limit applies only to tasks in the interval
    verifyCompleteTasks(
        CompleteTaskLookup.withCreatedTimeInterval(1, interval),
        "test",
        List.of(taskIds.get(3))
    );
    verifyCompleteTasks(
        CompleteTaskLookup.withCreatedTimeInterval(null, Intervals.of("2013-01-01/2013-02-01")),
        null,
        List.of()
    );
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDuplicateInsertThrowsEntryExistsException()
  {
    Task entry = NoopTask.create();
    final String entryId = entry.getId();
    TaskStatus status = TaskStatus.running(entryId);

    handler.insert(entryId, DateTimes.of("2014-01-01"), "test", entry, true, status, "type", "group");

    DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> handler.insert(entryId, DateTimes.of("2014-01-01"), "test", entry, true, status, "type", "group")
    );
    Assertions.assertEquals("invalidInput", exception.getErrorCode());
    Assertions.assertEquals(StringUtils.format("Task [%s] already exists", entryId), exception.getMessage());
  }

  @Test
  public void testLocks()
  {
    Task entry = NoopTask.create();
    final String entryId = entry.getId();
    TaskStatus status = TaskStatus.running(entryId);

    handler.insert(entryId, DateTimes.of("2014-01-01"), "test", entry, true, status, "type", "group");

    Assertions.assertTrue(handler.getLocks("non_exist_entry").isEmpty());

    Assertions.assertTrue(handler.getLocks(entryId).isEmpty());

    final TaskLock lock1 = createRandomLock(entry);
    final TaskLock lock2 = createRandomLock(entry);

    Assertions.assertTrue(handler.addLock(entryId, lock1));
    Assertions.assertTrue(handler.addLock(entryId, lock2));

    final Map<Long, TaskLock> locks = handler.getLocks(entryId);
    Assertions.assertEquals(2, locks.size());

    Assertions.assertEquals(
        Set.of(lock1, lock2),
        new HashSet<>(locks.values())
    );

    long lockId = locks.keySet().iterator().next();
    handler.removeLock(lockId);
    locks.remove(lockId);

    final Map<Long, TaskLock> updated = handler.getLocks(entryId);
    Assertions.assertEquals(
        new HashSet<>(locks.values()),
        new HashSet<>(updated.values())
    );
    Assertions.assertEquals(updated.keySet(), locks.keySet());
  }

  @Test
  public void testReplaceLock()
  {
    Task entry = NoopTask.create();
    final String entryId = entry.getId();
    TaskStatus status = TaskStatus.running(entryId);

    handler.insert(entryId, DateTimes.of("2014-01-01"), "test", entry, true, status, "type", "group");

    Assertions.assertEquals(
        ImmutableMap.<Long, Map<String, Object>>of(),
        handler.getLocks("non_exist_entry")
    );

    Assertions.assertEquals(
        ImmutableMap.<Long, Map<String, Object>>of(),
        handler.getLocks(entryId)
    );

    final TaskLock lock1 = createRandomLock(entry);
    final TaskLock lock2 = createRandomLock(entry);

    Assertions.assertTrue(handler.addLock(entryId, lock1));

    final Long lockId1 = handler.getLockId(entryId, lock1);
    Assertions.assertNotNull(lockId1);

    Assertions.assertTrue(handler.replaceLock(entryId, lockId1, lock2));
  }

  @Test
  public void testGetLockId()
  {
    Task entry = NoopTask.create();
    final String entryId = entry.getId();
    TaskStatus status = TaskStatus.running(entryId);

    handler.insert(entryId, DateTimes.of("2014-01-01"), "test", entry, true, status, "type", "group");

    Assertions.assertEquals(
        ImmutableMap.<Long, Map<String, Object>>of(),
        handler.getLocks("non_exist_entry")
    );

    Assertions.assertEquals(
        ImmutableMap.<Long, Map<String, Object>>of(),
        handler.getLocks(entryId)
    );

    final TaskLock lock1 = createRandomLock(entry);
    final TaskLock lock2 = createRandomLock(entry);

    Assertions.assertTrue(handler.addLock(entryId, lock1));

    Assertions.assertNotNull(handler.getLockId(entryId, lock1));
    Assertions.assertNull(handler.getLockId(entryId, lock2));
  }

  @Test
  public void testRemoveTasksOlderThan()
  {
    Task entry1 = NoopTask.create();
    final String entryId1 = entry1.getId();
    TaskStatus status1 = TaskStatus.running(entryId1);
    handler.insert(entryId1, DateTimes.of("2014-01-01T00:00:00.123"), "testDataSource", entry1, false, status1, "type", "group");

    Task entry2 = NoopTask.create();
    final String entryId2 = entry2.getId();
    TaskStatus status2 = TaskStatus.running(entryId2);
    handler.insert(entryId2, DateTimes.of("2014-01-01T00:00:00.123"), "test", entry2, true, status2, "type", "group");

    Task entry3 = NoopTask.create();
    final String entryId3 = entry3.getId();
    TaskStatus status3 = TaskStatus.running(entryId2);
    handler.insert(entryId3, DateTimes.of("2014-01-02T12:00:00.123"), "testDataSource", entry3, false, status3, "type", "group");

    Assertions.assertEquals(Optional.of(entry1), handler.getEntry(entryId1));
    Assertions.assertEquals(Optional.of(entry2), handler.getEntry(entryId2));
    Assertions.assertEquals(Optional.of(entry3), handler.getEntry(entryId3));

    Assertions.assertEquals(
        ImmutableList.of(entryId2),
        handler.getTaskInfos(ActiveTaskLookup.getInstance(), null).stream()
               .map(taskInfo -> taskInfo.getId())
               .collect(Collectors.toList())
    );

    Assertions.assertEquals(
        ImmutableList.of(entryId3, entryId1),
        handler.getTaskInfos(CompleteTaskLookup.withTasksCreatedPriorTo(null, DateTimes.of("2014-01-01")), null)
               .stream()
               .map(taskInfo -> taskInfo.getId())
               .collect(Collectors.toList())

    );

    handler.removeTasksOlderThan(DateTimes.of("2014-01-02").getMillis());
    // active task not removed.
    Assertions.assertEquals(
        ImmutableList.of(entryId2),
        handler.getTaskInfos(ActiveTaskLookup.getInstance(), null).stream()
               .map(taskInfo -> taskInfo.getId())
               .collect(Collectors.toList())
    );
    Assertions.assertEquals(
        ImmutableList.of(entryId3),
        handler.getTaskInfos(CompleteTaskLookup.withTasksCreatedPriorTo(null, DateTimes.of("2014-01-01")), null)
               .stream()
               .map(taskInfo -> taskInfo.getId())
               .collect(Collectors.toList())

    );
  }

  @Test
  public void testMigration()
  {
    int numActiveTasks = 123;
    for (int i = 0; i < numActiveTasks; i++) {
      insertTaskInfo(createRandomTaskInfo(TaskState.RUNNING), false);
    }

    int numCompletedTasks = 101;
    for (int i = 0; i < numCompletedTasks; i++) {
      insertTaskInfo(createRandomTaskInfo(TaskState.SUCCESS), false);
    }

    Assertions.assertEquals(numActiveTasks + numCompletedTasks, getUnmigratedTaskCount().intValue());

    handler.populateTaskTypeAndGroupId();

    Assertions.assertEquals(0, getUnmigratedTaskCount().intValue());
  }

  @Test
  public void testGetTaskStatusPlusListInternal()
  {
    // SETUP
    TaskInfo activeUnaltered = createRandomTaskInfo(TaskState.RUNNING);
    insertTaskInfo(activeUnaltered, false);

    TaskInfo completedUnaltered = createRandomTaskInfo(TaskState.SUCCESS);
    insertTaskInfo(completedUnaltered, false);

    TaskInfo activeAltered = createRandomTaskInfo(TaskState.RUNNING);
    insertTaskInfo(activeAltered, true);

    TaskInfo completedAltered = createRandomTaskInfo(TaskState.SUCCESS);
    insertTaskInfo(completedAltered, true);

    Map<TaskLookup.TaskLookupType, TaskLookup> taskLookups = new HashMap<>();
    taskLookups.put(TaskLookup.TaskLookupType.ACTIVE, ActiveTaskLookup.getInstance());
    taskLookups.put(TaskLookup.TaskLookupType.COMPLETE, CompleteTaskLookup.of(null, Duration.millis(86400000)));

    List<TaskIdStatus> taskMetadataInfos;

    // BEFORE MIGRATION

    // Payload based fetch. task type and groupid will be populated
    taskMetadataInfos = handler.getTaskStatusList(taskLookups, null, true);
    Assertions.assertEquals(4, taskMetadataInfos.size());
    verifyTaskInfoToMetadataInfo(completedUnaltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(completedAltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeUnaltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeAltered, taskMetadataInfos, false);

    // New columns based fetch before migration is complete. type and payload are null when altered = false
    taskMetadataInfos = handler.getTaskStatusList(taskLookups, null, false);
    Assertions.assertEquals(4, taskMetadataInfos.size());
    verifyTaskInfoToMetadataInfo(completedUnaltered, taskMetadataInfos, true);
    verifyTaskInfoToMetadataInfo(completedAltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeUnaltered, taskMetadataInfos, true);
    verifyTaskInfoToMetadataInfo(activeAltered, taskMetadataInfos, false);

    // MIGRATION
    handler.populateTaskTypeAndGroupId();

    // Payload based fetch. task type and groupid will still be populated in tasks tab
    taskMetadataInfos = handler.getTaskStatusList(taskLookups, null, true);
    Assertions.assertEquals(4, taskMetadataInfos.size());
    verifyTaskInfoToMetadataInfo(completedUnaltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(completedAltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeUnaltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeAltered, taskMetadataInfos, false);

    // New columns based fetch after migration is complete. All data must be populated in the tasks table
    taskMetadataInfos = handler.getTaskStatusList(taskLookups, null, false);
    Assertions.assertEquals(4, taskMetadataInfos.size());
    verifyTaskInfoToMetadataInfo(completedUnaltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(completedAltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeUnaltered, taskMetadataInfos, false);
    verifyTaskInfoToMetadataInfo(activeAltered, taskMetadataInfos, false);
  }

  /**
   * Verifies the tasks returned by all the queries which can be used to fetch complete tasks.
   */
  private void verifyCompleteTasks(CompleteTaskLookup lookup, String dataSource, List<String> expectedTaskIds)
  {
    Assertions.assertEquals(
        expectedTaskIds,
        handler.getTaskInfos(lookup, dataSource).stream().map(TaskInfo::getId).collect(Collectors.toList())
    );
    for (boolean fetchPayload : new boolean[]{true, false}) {
      Assertions.assertEquals(
          expectedTaskIds,
          handler.getTaskStatusList(Map.of(TaskLookup.TaskLookupType.COMPLETE, lookup), dataSource, fetchPayload)
                 .stream()
                 .map(status -> status.getTaskIdentifier().getId())
                 .collect(Collectors.toList())
      );
    }
  }

  @Test
  public void testGetTaskStatusListWithStorageFilters()
  {
    insertStorageFilterTestTasks();

    assertFilteredTaskIds(Set.of("task-1", "task-3"), filter(Map.of(Column.ID, Set.of("task-1", "task-3"))), false);
    // Rows written before the task migration have NULL group_id and type.
    // When those are read from the payload, the rows are kept as a superset for the query to filter.
    assertFilteredTaskIds(
        Set.of("task-1", "task-3", "task-legacy"),
        filter(Map.of(Column.GROUP_ID, Set.of("group-a"))),
        true
    );
    assertFilteredTaskIds(Set.of("task-1", "task-legacy"), filter(Map.of(Column.TYPE, Set.of("noop"))), true);
    // Without the payload, those rows are reported with NULL group_id, which no filter value matches.
    assertFilteredTaskIds(Set.of("task-1", "task-3"), filter(Map.of(Column.GROUP_ID, Set.of("group-a"))), false);
    assertFilteredTaskIds(Set.of("task-2"), filter(Map.of(Column.DATASOURCE, Set.of("datasource-b"))), false);
    // Each predicate excludes a row the other keeps: the datasource matches task-1, task-3 and task-legacy, and the
    // ids match task-1 and task-2.
    // Only task-1 matches both, which shows both predicates are applied.
    assertFilteredTaskIds(
        Set.of("task-1"),
        filter(Map.of(Column.DATASOURCE, Set.of("datasource-a"), Column.ID, Set.of("task-1", "task-2"))),
        false
    );
    // A column that must equal one of no values matches no task.
    assertFilteredTaskIds(Set.of(), filter(Map.of(Column.DATASOURCE, Set.of())), false);
    assertFilteredTaskIds(
        Set.of("task-1", "task-legacy"),
        new TaskStorageQueryFilter(Map.of(), Set.of(TaskState.RUNNING.name())),
        false
    );
    // Both bounds are inclusive, and apply to active and complete tasks.
    assertFilteredTaskIds(
        Set.of("task-2", "task-legacy"),
        new TaskStorageQueryFilter(Map.of(), null, "2014-01-15T00:00:00.000Z", "2014-01-20T00:00:00.000Z"),
        false
    );
    // The bounds only narrow the lookup, which starts at 2014-01-01.
    insertTask("task-old", "group-a", "noop", "datasource-a", "2013-12-31", TaskState.SUCCESS, true);
    assertFilteredTaskIds(
        Set.of("task-1"),
        new TaskStorageQueryFilter(Map.of(), null, "2013-01-01T00:00:00.000Z", "2014-01-10T00:00:00.000Z"),
        false
    );
    // SUCCESS and FAILED share the completed-task lookup; the query's own filter distinguishes them.
    assertFilteredTaskIds(
        Set.of("task-2", "task-3"),
        new TaskStorageQueryFilter(Map.of(), Set.of(TaskState.SUCCESS.name())),
        false
    );
  }

  /**
   * Each field is read from the columns that hold it, whether or not type and group ID come from the task payload.
   */
  @Test
  public void testGetTaskRecordsReadsEachField()
  {
    insertStorageFilterTestTasks();
    final TaskStorageQueryFilter filter = filter(Map.of(Column.ID, Set.of("task-3")));

    // The stored type of this task differs from the one in its payload, which shows where it's read from.
    for (final boolean mayHaveUnmigratedRows : new boolean[]{true, false}) {
      Assertions.assertEquals(
          List.of(
              TaskRecord.fromStorage(
                  "task-3",
                  "group-a",
                  mayHaveUnmigratedRows ? "noop" : "other",
                  "datasource-a",
                  "2014-01-30T00:00:00.000Z",
                  false,
                  TaskState.FAILED,
                  0,
                  TaskLocation.unknown(),
                  null
              )
          ),
          handler.getTaskRecords(
              taskLookups(),
              filter,
              EnumSet.allOf(TaskRecord.Field.class),
              mayHaveUnmigratedRows
          )
      );
    }
  }

  /**
   * The payloads are neither read nor parsed unless a field needs them, even before the task migration completes.
   * Both payloads hold invalid JSON, so reading a field that needs one fails.
   */
  @Test
  public void testGetTaskRecordsSkipsUnneededPayloads()
  {
    insertStorageFilterTestTasks();
    handler.getConnector().retryWithHandle(
        handle -> handle.createStatement(
                            StringUtils.format("UPDATE %s SET payload = :json, status_payload = :json", entryTable)
                        )
                        .bind("json", StringUtils.toUtf8("invalid"))
                        .execute()
    );

    final Set<TaskRecord.Field> fields =
        Set.of(TaskRecord.Field.DATASOURCE, TaskRecord.Field.CREATED_TIME, TaskRecord.Field.RUNNER);
    final Map<String, Boolean> activeByDataSourceAndTime = new HashMap<>();
    for (final TaskRecord task : handler.getTaskRecords(taskLookups(), TaskStorageQueryFilter.NONE, fields, true)) {
      activeByDataSourceAndTime.put(task.dataSource() + "/" + task.createdTime(), task.active());
    }
    Assertions.assertEquals(
        Map.of(
            "datasource-a/2014-01-10T00:00:00.000Z", true,
            "datasource-b/2014-01-20T00:00:00.000Z", false,
            "datasource-a/2014-01-30T00:00:00.000Z", false,
            "datasource-a/2014-01-15T00:00:00.000Z", true
        ),
        activeByDataSourceAndTime
    );

    // The rows can be read without created_date too, although the query sorts by it.
    Assertions.assertEquals(
        4,
        handler.getTaskRecords(taskLookups(), TaskStorageQueryFilter.NONE, Set.of(), true).size()
    );

    for (final TaskRecord.Field field : List.of(TaskRecord.Field.TYPE, TaskRecord.Field.STATUS)) {
      final Exception e = Assertions.assertThrows(
          Exception.class,
          () -> handler.getTaskRecords(taskLookups(), TaskStorageQueryFilter.NONE, Set.of(field), true)
      );
      Assertions.assertInstanceOf(JsonProcessingException.class, Throwables.getRootCause(e));
    }
  }

  /**
   * Columns past {@link SqlPredicateBuilder#MAX_BOUND_VALUES} bound values in total are left to the query, so long
   * value lists read more rows instead of exceeding the database's parameter limit.
   * The id values fit and are filtered in SQL, but the datasource values would exceed the cap and are skipped.
   * The result is a superset: task-2 is kept although its datasource isn't in the list.
   */
  @Test
  public void testColumnsPastBoundValueCapAreNotFilteredInSql()
  {
    insertStorageFilterTestTasks();
    final int valuesPerColumn = SqlPredicateBuilder.MAX_BOUND_VALUES / 2 + 1;
    final Set<String> taskIds = new HashSet<>(Set.of("task-1", "task-2"));
    final Set<String> dataSources = new HashSet<>(Set.of("datasource-a"));
    for (int i = 0; taskIds.size() < valuesPerColumn; i++) {
      taskIds.add("missing-task-" + i);
      dataSources.add("missing-datasource-" + i);
    }

    assertFilteredTaskIds(
        Set.of("task-1", "task-2"),
        filter(Map.of(Column.ID, taskIds, Column.DATASOURCE, dataSources)),
        false
    );
  }

  /**
   * The legacy datasource argument of {@code getTaskStatusList}, a separate call from the storage filters, keeps only
   * the tasks of that datasource.
   */
  @Test
  public void testGetTaskStatusListWithLegacyDatasource()
  {
    insertStorageFilterTestTasks();

    assertFilteredTaskIds(Set.of("task-1", "task-3", "task-legacy"), "datasource-a");
  }

  private static TaskStorageQueryFilter filter(final Map<Column, Set<String>> columnValues)
  {
    return new TaskStorageQueryFilter(columnValues, null);
  }

  private void assertFilteredTaskIds(
      final Set<String> expectedTaskIds,
      final TaskStorageQueryFilter filter,
      final boolean mayHaveUnmigratedRows
  )
  {
    final Set<String> actualTaskIds = handler
        .getTaskRecords(taskLookups(), filter, EnumSet.allOf(TaskRecord.Field.class), mayHaveUnmigratedRows)
        .stream()
        .map(TaskRecord::id)
        .collect(Collectors.toSet());
    Assertions.assertEquals(expectedTaskIds, actualTaskIds);
  }

  private void assertFilteredTaskIds(final Set<String> expectedTaskIds, final String dataSource)
  {
    final Set<String> actualTaskIds = handler.getTaskStatusList(taskLookups(), dataSource, false)
                                                 .stream()
                                                 .map(taskStatus -> taskStatus.getTaskIdentifier().getId())
                                                 .collect(Collectors.toSet());
    Assertions.assertEquals(expectedTaskIds, actualTaskIds);
  }

  private static Map<TaskLookup.TaskLookupType, TaskLookup> taskLookups()
  {
    final Map<TaskLookup.TaskLookupType, TaskLookup> taskLookups = new HashMap<>();
    taskLookups.put(TaskLookup.TaskLookupType.ACTIVE, ActiveTaskLookup.getInstance());
    taskLookups.put(
        TaskLookup.TaskLookupType.COMPLETE,
        CompleteTaskLookup.withTasksCreatedPriorTo(null, DateTimes.of("2014-01-01"))
    );
    return taskLookups;
  }

  private void insertStorageFilterTestTasks()
  {
    insertTask("task-1", "group-a", "noop", "datasource-a", "2014-01-10", TaskState.RUNNING, true);
    insertTask("task-2", "group-b", "other", "datasource-b", "2014-01-20", TaskState.SUCCESS, true);
    insertTask("task-3", "group-a", "other", "datasource-a", "2014-01-30", TaskState.FAILED, true);
    insertTask("task-legacy", "group-a", "noop", "datasource-a", "2014-01-15", TaskState.RUNNING, false);
  }

  private void insertTask(
      final String id,
      final String groupId,
      final String storedType,
      final String dataSource,
      final String createdTime,
      final TaskState taskState,
      final boolean migrated
  )
  {
    final Task task = new NoopTask(id, groupId, dataSource, 1L, 0L, null);
    final TaskStatus status = new TaskStatus(id, taskState, 0L, null, TaskLocation.unknown());
    handler.insert(
        id,
        DateTimes.of(createdTime),
        dataSource,
        task,
        TaskState.RUNNING.equals(taskState),
        status,
        migrated ? storedType : null,
        migrated ? groupId : null
    );
  }

  private Integer getUnmigratedTaskCount()
  {
    return handler.getConnector().retryWithHandle(
        handle -> {
          String sql = StringUtils.format(
              "SELECT COUNT(*) FROM %s WHERE type is NULL or group_id is NULL",
              entryTable
          );
          try (final Statement statement = handle.getConnection().createStatement();
               final ResultSet resultSet = statement.executeQuery(sql)) {
            resultSet.next();
            return resultSet.getInt(1);
          }
        }
    );
  }

  private TaskLock createRandomLock(Task task)
  {
    final long intervalStart = RANDOM.nextLong();
    return new TimeChunkLock(
        TaskLockType.APPEND,
        task.getGroupId(),
        task.getDataSource(),
        Intervals.utc(intervalStart, intervalStart + 100),
        "v1",
        1
    );
  }

  private TaskInfo createRandomTaskInfo(TaskState taskState)
  {
    String id = UUID.randomUUID().toString();
    DateTime createdTime = DateTime.now(DateTimeZone.UTC);
    String datasource = UUID.randomUUID().toString();
    String groupId = UUID.randomUUID().toString();

    Task payload = new NoopTask(id, groupId, datasource, 1L, 0L, null);

    TaskStatus status = new TaskStatus(
        id,
        taskState,
        RANDOM.nextLong(),
        UUID.randomUUID().toString(),
        TaskLocation.create(UUID.randomUUID().toString(), 8080, 995)
    );

    return new TaskInfo(
        createdTime,
        status,
        payload
    );
  }

  private void insertTaskInfo(TaskInfo taskInfo, boolean altered)
  {
    try {
      handler.insert(
          taskInfo.getId(),
          taskInfo.getCreatedTime(),
          taskInfo.getDataSource(),
          taskInfo.getTask(),
          TaskState.RUNNING.equals(taskInfo.getStatus().getStatusCode()),
          taskInfo.getStatus(),
          altered ? taskInfo.getTask().getType() : null,
          altered ? taskInfo.getTask().getGroupId() : null
      );
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private void verifyTaskInfoToMetadataInfo(TaskInfo taskInfo,
                                            List<TaskIdStatus> taskMetadataInfos,
                                            boolean nullNewColumns)
  {
    for (TaskIdStatus taskMetadataInfo : taskMetadataInfos) {
      if (taskMetadataInfo.getTaskIdentifier().getId().equals(taskInfo.getId())) {
        verifyTaskInfoToMetadataInfo(taskInfo, taskMetadataInfo, nullNewColumns);
      }
      return;
    }
    Assertions.fail();
  }

  private void verifyTaskInfoToMetadataInfo(TaskInfo taskInfo,
                                            TaskIdStatus taskMetadataInfo,
                                            boolean nullNewColumns)
  {
    Assertions.assertEquals(taskInfo.getId(), taskMetadataInfo.getTaskIdentifier().getId());
    Assertions.assertEquals(taskInfo.getCreatedTime(), taskMetadataInfo.getCreatedTime());
    Assertions.assertEquals(taskInfo.getDataSource(), taskMetadataInfo.getDataSource());

    verifyTaskStatus(taskInfo.getStatus(), taskMetadataInfo.getStatus());

    Task task = taskInfo.getTask();
    TaskIdentifier taskIdentifier = taskMetadataInfo.getTaskIdentifier();
    Assertions.assertEquals(task.getId(), taskIdentifier.getId());
    if (nullNewColumns) {
      Assertions.assertNull(taskIdentifier.getGroupId());
      Assertions.assertNull(taskIdentifier.getType());
    } else {
      Assertions.assertEquals(task.getGroupId(), taskIdentifier.getGroupId());
      Assertions.assertEquals(task.getType(), taskIdentifier.getType());
    }
  }

  private void verifyTaskStatus(TaskStatus expected, TaskStatus actual)
  {
    Assertions.assertEquals(expected, actual);
  }
}
