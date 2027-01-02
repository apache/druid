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
import com.google.common.collect.Maps;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.TaskStatusPlus;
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
import org.apache.druid.metadata.TaskRecord;
import org.apache.druid.metadata.TaskStorageQueryFilter;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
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
          taskStatusPlusList.add(
              new TaskStatusPlus(
                  task.getId(),
                  task.getGroupId(),
                  task.getType(),
                  taskInfo.getCreatedTime(),
                  taskInfo.getCreatedTime(),
                  status.getStatusCode(),
                  null,
                  status.getDuration(),
                  status.getLocation(),
                  task.getDataSource(),
                  status.getErrorMsg()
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
    final Map<TaskLookupType, TaskLookup> taskLookups = createTaskLookups(
        state,
        theInterval,
        maxCompletedTasks,
        null
    );
    Stream<TaskStatusPlus> taskStatusPlusStream = storage.getTaskStatusPlusList(taskLookups, dataSource).stream();
    if (type != null) {
      taskStatusPlusStream = taskStatusPlusStream.filter(
          statusPlus -> type.equals(statusPlus == null ? null : statusPlus.getType())
      );
    }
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
    final List<TaskStatusPlus> taskStatusPlusList = taskStatusPlusStream.toList();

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
      if (runnerWorkItem == null) {
        // a task is assumed to be a waiting task if it exists in taskStorage but not in taskRunner.
        if (state == TaskStateLookup.WAITING || state == TaskStateLookup.ALL) {
          taskStatuses.add(withLastLockFailure(statusPlus));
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
                  taskRunner.getRunnerTaskState(statusPlus.getId()), // this is racy for remoteTaskRunner
                  statusPlus.getDuration(),
                  runnerWorkItem.getLocation(), // location in taskInfo is only updated after the task is done.
                  statusPlus.getDataSource(),
                  statusPlus.getErrorMsg()
              )
          );
        }
      }
    });

    return taskStatuses;
  }

  public boolean supportsTaskStatusQueryFilter()
  {
    return storage.supportsTaskStatusQueryFilter();
  }

  /**
   * Returns the recently completed and active tasks that may match the filter, with at least the given fields.
   * Complete tasks come first, as in {@link #getTaskStatusPlusList}.
   *
   * @param fields fields to read, which must include those that the filter restricts
   * @throws DruidException if this Overlord isn't the leader throughout the read
   */
  public List<TaskRecord> getTaskRecords(final TaskStorageQueryFilter filter, final Set<TaskRecord.Field> fields)
  {
    final Optional<TaskRunner> taskRunner = taskMaster.getTaskRunner();
    if (!taskRunner.isPresent()) {
      throw notLeader();
    }

    // Read storage before the task runner, as getTaskStatusPlusList does.
    final List<TaskRecord> storedTasks = storage.getTaskRecords(createTaskLookups(TaskStateLookup.ALL, null, null, filter),
                                                                filter,
                                                                fields);

    final List<TaskRecord> tasks = new ArrayList<>(storedTasks.size());
    final List<TaskRecord> activeTasks = new ArrayList<>();
    for (final TaskRecord task : storedTasks) {
      (task.active() ? activeTasks : tasks).add(task);
    }

    final TaskRunner selectedTaskRunner = taskRunner.get();
    if (fields.contains(TaskRecord.Field.RUNNER) && !activeTasks.isEmpty()) {
      final Map<String, ? extends TaskRunnerWorkItem> workItems = getTaskRunnerWorkItems(selectedTaskRunner,
                                                                                         TaskStateLookup.ALL,
                                                                                         null,
                                                                                         null);
      activeTasks.replaceAll(task -> withRunnerState(task, workItems.get(task.id()), selectedTaskRunner));
    }
    tasks.addAll(activeTasks);

    final Optional<TaskRunner> currentTaskRunner = taskMaster.getTaskRunner();
    if (!taskMaster.isHalfOrFullLeader()
        || !currentTaskRunner.isPresent()
        || currentTaskRunner.get() != selectedTaskRunner) {
      throw notLeader();
    }

    return tasks;
  }

  /**
   * Returns an active task with what the task runner knows of it.
   * A task that the runner doesn't have is waiting, so its error message is the last failure to get its locks, if any.
   */
  private TaskRecord withRunnerState(
      final TaskRecord task,
      @Nullable final TaskRunnerWorkItem workItem,
      final TaskRunner taskRunner
  )
  {
    if (workItem == null) {
      final String lockFailure = task.errorMsg() == null ? getLastLockFailure(task.dataSource(), task.id()) : null;
      return lockFailure == null ? task : task.withErrorMsg(lockFailure);
    }
    return task.withRunnerState(
        workItem.getQueueInsertionTime().toString(),
        taskRunner.getRunnerTaskState(task.id()), // this is racy for remoteTaskRunner
        workItem.getLocation() // location in storage is only updated after the task is done.
    );
  }

  /**
   * The task runner exists only on the leader, and the task list mixes stored and running tasks, so a read that
   * doesn't run entirely on the leader can't return a consistent list.
   */
  private static DruidException notLeader()
  {
    return DruidException.forPersona(DruidException.Persona.OPERATOR)
                         .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                         .build("Overlord leadership changed while reading sys.tasks; retry the query");
  }

  /**
   * Returns a copy of the given status of a WAITING task with the error message
   * set to the reason for its most recent failed lock attempt, if any.
   */
  private TaskStatusPlus withLastLockFailure(TaskStatusPlus statusPlus)
  {
    final String lockFailure = statusPlus.getErrorMsg() == null
                               ? getLastLockFailure(statusPlus.getDataSource(), statusPlus.getId())
                               : null;
    if (lockFailure == null) {
      return statusPlus;
    }

    return new TaskStatusPlus(
        statusPlus.getId(),
        statusPlus.getGroupId(),
        statusPlus.getType(),
        statusPlus.getCreatedTime(),
        statusPlus.getQueueInsertionTime(),
        statusPlus.getStatusCode(),
        statusPlus.getRunnerStatusCode(),
        statusPlus.getDuration(),
        statusPlus.getLocation(),
        statusPlus.getDataSource(),
        lockFailure
    );
  }

  /**
   * Returns a message with the reason for the most recent failed lock attempt of a WAITING task, or null if none.
   */
  @Nullable
  private String getLastLockFailure(@Nullable final String dataSource, final String taskId)
  {
    final String lockFailure = dataSource == null ? null : taskLockbox.getLastLockFailure(dataSource, taskId);
    return lockFailure == null ? null : StringUtils.format("Last lock attempt failed: %s", lockFailure);
  }

  private static Map<TaskLookupType, TaskLookup> createTaskLookups(
      final TaskStateLookup state,
      @Nullable final Interval createdTimeInterval,
      @Nullable final Integer maxCompletedTasks,
      @Nullable final TaskStorageQueryFilter filter
  )
  {
    final Map<TaskLookupType, TaskLookup> taskLookups = new EnumMap<>(TaskLookupType.class);
    switch (state) {
      case ALL:
        taskLookups.put(TaskLookupType.ACTIVE, TaskLookup.ActiveTaskLookup.getInstance());
        taskLookups.put(
            TaskLookupType.COMPLETE,
            TaskLookup.CompleteTaskLookup.withCreatedTimeInterval(maxCompletedTasks, createdTimeInterval)
        );
        break;
      case COMPLETE:
        taskLookups.put(
            TaskLookupType.COMPLETE,
            TaskLookup.CompleteTaskLookup.withCreatedTimeInterval(maxCompletedTasks, createdTimeInterval)
        );
        break;
      case WAITING:
      case PENDING:
      case RUNNING:
        taskLookups.put(TaskLookupType.ACTIVE, TaskLookup.ActiveTaskLookup.getInstance());
        break;
      default:
        throw DruidException.defensive("Unknown state: [%s]", state);
    }

    if (filter != null) {
      if (!filter.includesActiveTasks()) {
        taskLookups.remove(TaskLookupType.ACTIVE);
      }
      if (!filter.includesCompleteTasks()) {
        taskLookups.remove(TaskLookupType.COMPLETE);
      }
    }

    return taskLookups;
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
