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
import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.inject.Inject;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexer.TaskTypeSpecificFields;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.overlord.http.TaskStateLookup;
import org.apache.druid.indexing.overlord.http.TotalWorkerCapacityResponse;
import org.apache.druid.indexing.overlord.setup.WorkerBehaviorConfig;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.metadata.LockFilterPolicy;
import org.apache.druid.metadata.TaskLookup;
import org.apache.druid.metadata.TaskLookup.TaskLookupType;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Provides read-only methods to fetch information related to tasks.
 * This class may serve information that is cached in memory in {@link TaskQueue}
 * or {@link GlobalTaskLockbox}. If not present in memory, then the underlying
 * {@link TaskStorage} is queried.
 */
public class TaskQueryTool
{
  private final TaskStorage storage;
  private final GlobalTaskLockbox taskLockbox;
  private final TaskMaster taskMaster;
  private final Supplier<WorkerBehaviorConfig> workerBehaviorConfigSupplier;

  @Inject
  public TaskQueryTool(
      TaskStorage storage,
      GlobalTaskLockbox taskLockbox,
      TaskMaster taskMaster,
      Supplier<WorkerBehaviorConfig> workerBehaviorConfigSupplier
  )
  {
    this.storage = storage;
    this.taskLockbox = taskLockbox;
    this.taskMaster = taskMaster;
    this.workerBehaviorConfigSupplier = workerBehaviorConfigSupplier;
  }

  /**
   * @param lockFilterPolicies Requests for conflicing lock intervals for various datasources
   * @return Map from datasource to intervals locked by tasks that have a conflicting lock type that cannot be revoked
   */
  public Map<String, List<Interval>> getLockedIntervals(List<LockFilterPolicy> lockFilterPolicies)
  {
    return taskLockbox.getLockedIntervals(lockFilterPolicies);
  }

  /**
   * @param lockFilterPolicies Requests for active locks for various datasources
   * @return Map from datasource to conflicting lock infos
   */
  public Map<String, List<TaskLock>> getActiveLocks(List<LockFilterPolicy> lockFilterPolicies)
  {
    return taskLockbox.getActiveLocks(lockFilterPolicies);
  }

  public List<TaskInfo> getActiveTaskInfo(@Nullable String dataSource)
  {
    return storage.getTaskInfos(TaskLookup.activeTasksOnly(), dataSource);
  }

  public Map<String, TaskStatus> getMultipleTaskStatuses(Set<String> taskIds)
  {
    final Map<String, TaskStatus> result = Maps.newHashMapWithExpectedSize(taskIds.size());
    for (String taskId : taskIds) {
      final Optional<TaskStatus> optional = getTaskStatus(taskId);
      if (optional.isPresent()) {
        result.put(taskId, optional.get());
      }
    }

    return result;
  }

  public Optional<Task> getTask(final String taskId)
  {
    final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      Optional<Task> activeTask = taskQueue.get().getActiveTask(taskId);
      if (activeTask.isPresent()) {
        return activeTask;
      }
    }
    return storage.getTask(taskId);
  }

  public Optional<TaskStatus> getTaskStatus(final String taskId)
  {
    final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      return taskQueue.get().getTaskStatus(taskId);
    } else {
      return storage.getStatus(taskId);
    }
  }

  @Nullable
  public TaskInfo getTaskInfo(String taskId)
  {
    final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      final Optional<TaskInfo> taskStatus = taskQueue.get().getActiveTaskInfo(taskId);
      if (taskStatus.isPresent()) {
        return taskStatus.get();
      }
    }
    return storage.getTaskInfo(taskId);
  }

  /**
   * Retrieves all active tasks from the {@link TaskQueue} if available,
   * otherwise from the metadata store.
   */
  public List<TaskStatusPlus> getAllActiveTasks()
  {
    final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      // Serve active task statuses from the TaskQueue memory
      final List<TaskStatusPlus> taskStatusPlusList = new ArrayList<>();
      final List<TaskInfo> activeTasks = taskQueue.get().getTaskInfos();

      for (TaskInfo taskInfo : activeTasks) {
        final Task task = taskInfo.getTask();
        final TaskStatus status = taskInfo.getStatus();
        if (status.isRunnable()) {
          final TaskTypeSpecificFields fields = extractTaskTypeSpecificFields(task);
          taskStatusPlusList.add(
              new TaskStatusPlus(
                  task.getId(),
                  task.getGroupId(),
                  task.getType(),
                  taskInfo.getCreatedTime(),
                  taskInfo.getCreatedTime(),
                  status.getStatusCode(),
                  status.getStatusCode(),
                  null,
                  status.getDuration(),
                  status.getLocation(),
                  task.getDataSource(),
                  status.getErrorMsg(),
                  fields == null ? null : fields.getTaskGroupId(),
                  fields == null ? null : fields.getSupervisorId(),
                  fields == null ? null : fields.getPartitionCount(),
                  fields == null ? null : fields.getServerPriority()
              )
          );
        }
      }

      return taskStatusPlusList;
    } else {
      return getTaskStatusPlusList(TaskStateLookup.ALL, null, null, 0, null);
    }
  }

  /**
   * Returns the full curated summary (see {@link TaskTypeSpecificFields}) for a live
   * {@link Task}, or {@code null} when the task contributes nothing. Seekable-stream tasks
   * override {@link Task#getTaskTypeSpecificFields()} to populate all four fields; other
   * task types inherit the default (server priority only).
   */
  @Nullable
  private static TaskTypeSpecificFields extractTaskTypeSpecificFields(Task task)
  {
    final TaskTypeSpecificFields fields = task.getTaskTypeSpecificFields();
    return (fields == null || fields.isEmpty()) ? null : fields;
  }

  /**
   * Retrieves the statuses of tasks matching all of the given filters.
   *
   * @param createdTimeInterval ISO-8601 interval delimited by '_' instead of '/'. Only the tasks created within this
   *                            interval (start inclusive, end exclusive) are returned, whatever their state. If null,
   *                            active tasks are not filtered by created time, and complete tasks are limited to those
   *                            created within the recently finished threshold of the {@link TaskStorage}.
   *
   * @throws org.apache.druid.error.DruidException if the start or end of the interval is not between years 0 and 9999
   */
  public List<TaskStatusPlus> getTaskStatusPlusList(
      TaskStateLookup state,
      @Nullable String dataSource,
      @Nullable String createdTimeInterval,
      @Nullable Integer maxCompletedTasks,
      @Nullable String type
  )
  {
    Optional<TaskRunner> taskRunnerOptional = taskMaster.getTaskRunner();
    if (!taskRunnerOptional.isPresent()) {
      return Collections.emptyList();
    }
    final TaskRunner taskRunner = taskRunnerOptional.get();

    final Interval theInterval =
        createdTimeInterval == null ? null : Intervals.of(StringUtils.replace(createdTimeInterval, "_", "/"));
    if (theInterval != null && !Intervals.canCompareEndpointsAsStrings(theInterval)) {
      // Created times are stored and compared as strings in the metadata store
      throw InvalidInput.exception(
          "Invalid createdTimeInterval[%s]. The start and end must be between years 0 and 9999.",
          createdTimeInterval
      );
    }

    // Ideally, snapshotting in taskStorage and taskRunner should be done atomically,
    // but there is no way to do it today.
    // Instead, we first gets a snapshot from taskStorage and then one from taskRunner.
    // This way, we can use the snapshot from taskStorage as the source of truth for the set of tasks to process
    // and use the snapshot from taskRunner as a reference for potential task state updates happened
    // after the first snapshotting.
    Stream<TaskStatusPlus> taskStatusPlusStream = retrieveTaskStatusesFromMetadataStore(
        state,
        dataSource,
        theInterval,
        maxCompletedTasks,
        type
    );
    if (theInterval != null) {
      // Complete tasks have already been filtered by the CompleteTaskLookup.
      // The ActiveTaskLookup does not support any filter, so apply the interval to active tasks here.
      taskStatusPlusStream = taskStatusPlusStream.filter(
          statusPlus -> statusPlus.getStatusCode().isComplete() || theInterval.contains(statusPlus.getCreatedTime())
      );
    }
    final Map<String, ? extends TaskRunnerWorkItem> runnerWorkItems = getTaskRunnerWorkItems(
        taskRunner,
        state,
        dataSource,
        type
    );

    if (state == TaskStateLookup.PENDING || state == TaskStateLookup.RUNNING) {
      // We are interested in only those tasks which are in taskRunner.
      taskStatusPlusStream = taskStatusPlusStream
          .filter(statusPlus -> runnerWorkItems.containsKey(statusPlus.getId()));
    }
    final List<TaskStatusPlus> taskStatusPlusList = taskStatusPlusStream.collect(Collectors.toList());

    final Map<String, TaskTypeSpecificFields> taskTypeSpecificFieldsByTaskId = getActiveTaskTypeSpecificFields();

    // Separate complete and active tasks from taskStorage.
    // Note that taskStorage can return only either complete tasks or active tasks per TaskLookupType.
    final List<TaskStatusPlus> completeTaskStatusPlusList = new ArrayList<>();
    final List<TaskStatusPlus> activeTaskStatusPlusList = new ArrayList<>();
    for (TaskStatusPlus statusPlus : taskStatusPlusList) {
      if (statusPlus.getStatusCode().isComplete()) {
        completeTaskStatusPlusList.add(statusPlus);
      } else {
        activeTaskStatusPlusList.add(statusPlus);
      }
    }

    final List<TaskStatusPlus> taskStatuses = new ArrayList<>(completeTaskStatusPlusList);

    activeTaskStatusPlusList.forEach(statusPlus -> {
      final TaskRunnerWorkItem runnerWorkItem = runnerWorkItems.get(statusPlus.getId());
      // Prefer the live Task's full summary (taskGroupId, supervisorId, partitionCount,
      // serverPriority) over the metadata-store copy, so a running task reflects its
      // current ioConfig even if the persisted row is stale or pre-dates the summary column.
      final TaskTypeSpecificFields fields = resolveTaskTypeSpecificFields(statusPlus, taskTypeSpecificFieldsByTaskId);
      if (runnerWorkItem == null) {
        // a task is assumed to be a waiting task if it exists in taskStorage but not in taskRunner.
        if (state == TaskStateLookup.WAITING || state == TaskStateLookup.ALL) {
          taskStatuses.add(withLastLockFailure(statusPlus, fields));
        }
      } else {
        if (state == TaskStateLookup.PENDING || state == TaskStateLookup.RUNNING || state == TaskStateLookup.ALL) {
          taskStatuses.add(
              new TaskStatusPlus(
                  statusPlus.getId(),
                  statusPlus.getGroupId(),
                  statusPlus.getType(),
                  statusPlus.getCreatedTime(),
                  runnerWorkItem.getQueueInsertionTime(),
                  statusPlus.getStatusCode(),
                  statusPlus.getStatusCode(),
                  taskRunner.getRunnerTaskState(statusPlus.getId()), // this is racy for remoteTaskRunner
                  statusPlus.getDuration(),
                  runnerWorkItem.getLocation(), // location in taskInfo is only updated after the task is done.
                  statusPlus.getDataSource(),
                  statusPlus.getErrorMsg(),
                  fields.getTaskGroupId(),
                  fields.getSupervisorId(),
                  fields.getPartitionCount(),
                  fields.getServerPriority()
              )
          );
        }
      }
    });

    return taskStatuses;
  }

  /**
   * Snapshots the in-memory {@link TaskQueue} and returns, for each active task that
   * contributes a non-empty curated summary, the summary keyed by task id. Returns an
   * empty map on non-leader overlords (where the queue is absent).
   */
  private Map<String, TaskTypeSpecificFields> getActiveTaskTypeSpecificFields()
  {
    final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (!taskQueue.isPresent()) {
      return Collections.emptyMap();
    }
    final Map<String, TaskTypeSpecificFields> result = new HashMap<>();
    for (TaskInfo taskInfo : taskQueue.get().getTaskInfos()) {
      final TaskTypeSpecificFields fields = extractTaskTypeSpecificFields(taskInfo.getTask());
      if (fields != null) {
        result.put(taskInfo.getTask().getId(), fields);
      }
    }
    return result;
  }

  /**
   * Resolves the summary for an active task: the live {@link TaskQueue}-sourced value wins
   * when present (the running task is the source of truth for its ioConfig); otherwise we
   * fall back to whatever the metadata store already has on {@code statusPlus}. Never
   * returns {@code null} — the fallback is a summary built from {@code statusPlus} getters,
   * which are themselves nullable.
   */
  private static TaskTypeSpecificFields resolveTaskTypeSpecificFields(
      TaskStatusPlus statusPlus,
      Map<String, TaskTypeSpecificFields> byTaskId
  )
  {
    final TaskTypeSpecificFields fromLive = byTaskId.get(statusPlus.getId());
    if (fromLive != null) {
      return fromLive;
    }
    return new TaskTypeSpecificFields(
        statusPlus.getTaskGroupId(),
        statusPlus.getSupervisorId(),
        statusPlus.getPartitionCount(),
        statusPlus.getServerPriority()
    );
  }

  /**
   * Returns a copy of the given status of a WAITING task with:
   *   - the error message set to the reason for its most recent failed lock attempt, if any, and
   *   - the curated {@link TaskTypeSpecificFields} (taskGroupId, supervisorId, partitionCount,
   *     serverPriority) replaced with the resolved summary, so waiting seekable-stream tasks
   *     carry the supervisor-assigned values from the in-memory {@link TaskQueue} rather than
   *     the {@code null}s they inherit from the metadata store.
   * The original instance is returned unchanged when neither the error message nor any summary
   * field needs updating.
   */
  private TaskStatusPlus withLastLockFailure(TaskStatusPlus statusPlus, TaskTypeSpecificFields fields)
  {
    String errorMsg = statusPlus.getErrorMsg();
    if (errorMsg == null && statusPlus.getDataSource() != null) {
      final String lockFailure = taskLockbox.getLastLockFailure(statusPlus.getDataSource(), statusPlus.getId());
      if (lockFailure != null) {
        errorMsg = StringUtils.format("Last lock attempt failed: %s", lockFailure);
      }
    }

    if (Objects.equals(errorMsg, statusPlus.getErrorMsg())
        && Objects.equals(fields.getTaskGroupId(), statusPlus.getTaskGroupId())
        && Objects.equals(fields.getSupervisorId(), statusPlus.getSupervisorId())
        && Objects.equals(fields.getPartitionCount(), statusPlus.getPartitionCount())
        && Objects.equals(fields.getServerPriority(), statusPlus.getServerPriority())) {
      return statusPlus;
    }

    return new TaskStatusPlus(
        statusPlus.getId(),
        statusPlus.getGroupId(),
        statusPlus.getType(),
        statusPlus.getCreatedTime(),
        statusPlus.getQueueInsertionTime(),
        statusPlus.getStatusCode(),
        statusPlus.getStatusCode(),
        statusPlus.getRunnerStatusCode(),
        statusPlus.getDuration(),
        statusPlus.getLocation(),
        statusPlus.getDataSource(),
        errorMsg,
        fields.getTaskGroupId(),
        fields.getSupervisorId(),
        fields.getPartitionCount(),
        fields.getServerPriority()
    );
  }

  private Stream<TaskStatusPlus> retrieveTaskStatusesFromMetadataStore(
      TaskStateLookup state,
      @Nullable String dataSource,
      @Nullable Interval createdTimeInterval,
      @Nullable Integer maxCompletedTasks,
      @Nullable String type
  )
  {
    final Map<TaskLookupType, TaskLookup> taskLookups;
    switch (state) {
      case ALL:
        taskLookups = ImmutableMap.of(
            TaskLookupType.ACTIVE,
            TaskLookup.ActiveTaskLookup.getInstance(),
            TaskLookupType.COMPLETE,
            TaskLookup.CompleteTaskLookup.withCreatedTimeInterval(maxCompletedTasks, createdTimeInterval)
        );
        break;
      case COMPLETE:
        taskLookups = ImmutableMap.of(
            TaskLookupType.COMPLETE,
            TaskLookup.CompleteTaskLookup.withCreatedTimeInterval(maxCompletedTasks, createdTimeInterval)
        );
        break;
      case WAITING:
      case PENDING:
      case RUNNING:
        taskLookups = ImmutableMap.of(
            TaskLookupType.ACTIVE,
            TaskLookup.ActiveTaskLookup.getInstance()
        );
        break;
      default:
        throw new IAE("Unknown state: [%s]", state);
    }

    final Stream<TaskStatusPlus> taskStatusPlusStream
        = storage.getTaskStatusPlusList(taskLookups, dataSource).stream();
    if (type != null) {
      return taskStatusPlusStream.filter(
          statusPlus -> type.equals(statusPlus == null ? null : statusPlus.getType())
      );
    } else {
      return taskStatusPlusStream;
    }
  }

  private Map<String, ? extends TaskRunnerWorkItem> getTaskRunnerWorkItems(
      TaskRunner taskRunner,
      TaskStateLookup state,
      @Nullable String dataSource,
      @Nullable String type
  )
  {
    Stream<? extends TaskRunnerWorkItem> runnerWorkItemsStream;
    switch (state) {
      case ALL:
      case WAITING:
        // waiting tasks can be found by (all tasks in taskStorage - all tasks in taskRunner)
        runnerWorkItemsStream = taskRunner.getKnownTasks().stream();
        break;
      case PENDING:
        runnerWorkItemsStream = taskRunner.getPendingTasks().stream();
        break;
      case RUNNING:
        runnerWorkItemsStream = taskRunner.getRunningTasks().stream();
        break;
      case COMPLETE:
        runnerWorkItemsStream = Stream.empty();
        break;
      default:
        throw new IAE("Unknown state: [%s]", state);
    }
    if (dataSource != null) {
      runnerWorkItemsStream = runnerWorkItemsStream.filter(item -> dataSource.equals(item.getDataSource()));
    }
    if (type != null) {
      runnerWorkItemsStream = runnerWorkItemsStream.filter(item -> type.equals(item.getTaskType()));
    }
    return runnerWorkItemsStream
        .collect(Collectors.toMap(TaskRunnerWorkItem::getTaskId, item -> item));
  }

  public TotalWorkerCapacityResponse getTotalWorkerCapacity()
  {
    Optional<TaskRunner> taskRunnerOptional = taskMaster.getTaskRunner();
    if (!taskRunnerOptional.isPresent()) {
      return null;
    }
    TaskRunner taskRunner = taskRunnerOptional.get();

    return new TotalWorkerCapacityResponse(
        taskRunner.getTotalCapacity(),
        taskRunner.getMaximumCapacityWithAutoscale(),
        taskRunner.getUsedCapacity()
    );
  }

  public WorkerBehaviorConfig getLatestWorkerConfig()
  {
    return workerBehaviorConfigSupplier.get();
  }

}
