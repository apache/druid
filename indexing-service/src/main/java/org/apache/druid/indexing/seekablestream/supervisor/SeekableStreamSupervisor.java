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

package org.apache.druid.indexing.seekablestream.supervisor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Joiner;
import com.google.common.base.Optional;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.AsyncFunction;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import it.unimi.dsi.fastutil.ints.Int2ObjectLinkedOpenHashMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import jakarta.validation.constraints.NotNull;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.SegmentUpgradeMetrics;
import org.apache.druid.indexing.common.TaskInfoProvider;
import org.apache.druid.indexing.common.task.IndexTaskUtils;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.overlord.DataSourceMetadata;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueue;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.indexing.overlord.TaskRunnerListener;
import org.apache.druid.indexing.overlord.TaskRunnerWorkItem;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.supervisor.StreamSupervisor;
import org.apache.druid.indexing.overlord.supervisor.SupervisorManager;
import org.apache.druid.indexing.overlord.supervisor.SupervisorReport;
import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManager;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.LagStats;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.ScaleDirection;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.SupervisorTaskAutoScaler;
import org.apache.druid.indexing.seekablestream.SeekableStreamDataSourceMetadata;
import org.apache.druid.indexing.seekablestream.SeekableStreamEndSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTask;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskClient;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskClientFactory;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskIOConfig;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskRunner;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskTuningConfig;
import org.apache.druid.indexing.seekablestream.SeekableStreamSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SeekableStreamStartSequenceNumbers;
import org.apache.druid.indexing.seekablestream.TaskPublishingException;
import org.apache.druid.indexing.seekablestream.common.OrderedSequenceNumber;
import org.apache.druid.indexing.seekablestream.common.RecordSupplier;
import org.apache.druid.indexing.seekablestream.common.StreamException;
import org.apache.druid.indexing.seekablestream.common.StreamPartition;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.AutoScalerConfig;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Either;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.RetryUtils;
import org.apache.druid.java.util.common.Stopwatch;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.metadata.MetadataSupervisorManager;
import org.apache.druid.metadata.PendingSegmentRecord;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.incremental.ParseExceptionReport;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.utils.CollectionUtils;
import org.joda.time.DateTime;
import org.joda.time.Duration;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * This class is the parent class of both the Kafka and Kinesis supervisor. All the main run loop
 * logic is similar enough, so they're grouped together into this class.
 * <p>
 * Supervisor responsible for managing the SeekableStreamIndexTasks (Kafka/Kinesis) for a single dataSource. At a high level, the class accepts a
 * {@link SeekableStreamSupervisorSpec} which includes the stream name (topic / stream) and configuration as well as an ingestion spec which will
 * be used to generate the indexing tasks. The run loop periodically refreshes its view of the stream's partitions
 * and the list of running indexing tasks and ensures that all partitions are being read from and that there are enough
 * tasks to satisfy the desired number of replicas. As tasks complete, new tasks are queued to process the next range of
 * stream sequences.
 * <p>
 *
 * @param <PartitionIdType>    the type of the partition id, for example, partitions in Kafka are int type while partitions in Kinesis are String type
 * @param <SequenceOffsetType> the type of the sequence number or offsets, for example, Kafka uses long offsets while Kinesis uses String sequence numbers
 */
public abstract class SeekableStreamSupervisor<PartitionIdType, SequenceOffsetType, RecordType extends ByteEntity>
    implements StreamSupervisor
{
  public static final String CHECKPOINTS_CTX_KEY = "checkpoints";
  public static final String AUTOSCALER_SKIP_REASON_DIMENSION = "scalingSkipReason";
  public static final String AUTOSCALER_REQUIRED_TASKS_METRIC = "task/autoScaler/requiredCount";
  public static final String AUTOSCALER_UPDATED_TASK_METRIC = "task/autoScaler/updatedCount";
  public static final String AUTOSCALER_SCALING_TIME_METRIC = "task/autoScaler/scaleActionTime";

  private static final long MINIMUM_GET_OFFSET_PERIOD_MILLIS = 5000;
  private static final long INITIAL_GET_OFFSET_DELAY_MILLIS = 15000;
  private static final long INITIAL_EMIT_LAG_METRIC_DELAY_MILLIS = 25000;

  private static final long MAX_RUN_FREQUENCY_MILLIS = 1000;
  private static final int MAX_INITIALIZATION_RETRIES = 20;
  private static final int MIN_WORKER_CORE_THREADS = 2;
  private static final int DEFAULT_TASKS_PER_WORKER_THREAD = 4;
  private static final int WORKER_THREAD_KEEPALIVE_TIME_MILLIS = 2000;

  private static final EmittingLogger log = new EmittingLogger(SeekableStreamSupervisor.class);

  private static final Comparator<ParseExceptionReport> PARSE_EXCEPTION_REPORT_COMPARATOR
      = Comparator.comparingLong(ParseExceptionReport::getTimeOfExceptionMillis)
                  .thenComparing(ParseExceptionReport::getErrorType, StringComparators.LEXICOGRAPHIC)
                  .thenComparing(ParseExceptionReport::getInput, StringComparators.LEXICOGRAPHIC);

  // Internal data structures
  // --------------------------------------------------------

  /**
   * A TaskGroup is the main data structure used by SeekableStreamSupervisor to organize and monitor stream partitions and
   * indexing tasks. All the tasks in a TaskGroup should always be doing the same thing (reading the same partitions and
   * starting from the same sequences) and if [replicas] is configured to be 1, a TaskGroup will contain a single task (the
   * exception being if the supervisor started up and discovered and adopted some already running tasks). At any given
   * time, there should only be up to a maximum of [taskCount] actively-reading task groups (tracked in the [activelyReadingTaskGroups]
   * map) + zero or more pending-completion task groups (tracked in [pendingCompletionTaskGroups]).
   */
  @VisibleForTesting
  public class TaskGroup
  {
    final int groupId;

    // This specifies the partitions and starting sequences for this task group. It is set on group creation from the data
    // in [partitionGroups] and never changes during the lifetime of this task group, which will live until a task in
    // this task group has completed successfully, at which point this will be destroyed and a new task group will be
    // created with new starting sequences. This allows us to create replacement tasks for failed tasks that process the
    // same sequences, even if the values in [partitionGroups] has been changed.
    final ImmutableMap<PartitionIdType, SequenceOffsetType> startingSequences;

    // We don't include closed partitions in the starting offsets. However, we keep the full unfiltered map of
    // partitions, only used for generating the sequence name, to avoid ambiguity in sequence names if mulitple
    // task groups have nothing but closed partitions in their assignments.
    final ImmutableMap<PartitionIdType, SequenceOffsetType> unfilteredStartingSequencesForSequenceName;

    // End sequences for bounded mode - null for streaming mode
    @Nullable
    final ImmutableMap<PartitionIdType, SequenceOffsetType> endSequences;

    final ConcurrentHashMap<String, TaskData> tasks = new ConcurrentHashMap<>();
    final ConcurrentHashMap<String, Integer> taskIdToServerPriority = new ConcurrentHashMap<>();
    final DateTime minimumMessageTime;
    final DateTime maximumMessageTime;
    final Set<PartitionIdType> exclusiveStartSequenceNumberPartitions;
    final TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>> checkpointSequences = new TreeMap<>();
    final String baseSequenceName;
    DateTime completionTimeout; // is set after signalTasksToFinish(); if not done by timeout, take corrective action

    boolean handoffEarly = false; // set by SupervisorManager.stopTaskGroupEarly

    final AtomicBoolean completed = new AtomicBoolean(false);
    final List<Runnable> completionListeners = new ArrayList<>();

    TaskGroup(
        int groupId,
        ImmutableMap<PartitionIdType, SequenceOffsetType> startingSequences,
        @Nullable ImmutableMap<PartitionIdType, SequenceOffsetType> unfilteredStartingSequencesForSequenceName,
        @Nullable DateTime minimumMessageTime,
        @Nullable DateTime maximumMessageTime,
        @Nullable Set<PartitionIdType> exclusiveStartSequenceNumberPartitions
    )
    {
      this(
          groupId,
          startingSequences,
          unfilteredStartingSequencesForSequenceName,
          null, // endSequences - null for streaming mode
          minimumMessageTime,
          maximumMessageTime,
          exclusiveStartSequenceNumberPartitions,
          generateSequenceName(
              unfilteredStartingSequencesForSequenceName == null
              ? startingSequences
              : unfilteredStartingSequencesForSequenceName,
              minimumMessageTime,
              maximumMessageTime,
              spec.getSpec().getDataSchema(),
              taskTuningConfig,
              exclusiveStartSequenceNumberPartitions
          )
      );
    }

    TaskGroup(
        int groupId,
        ImmutableMap<PartitionIdType, SequenceOffsetType> startingSequences,
        @Nullable ImmutableMap<PartitionIdType, SequenceOffsetType> unfilteredStartingSequencesForSequenceName,
        @Nullable ImmutableMap<PartitionIdType, SequenceOffsetType> endSequences,
        @Nullable DateTime minimumMessageTime,
        @Nullable DateTime maximumMessageTime,
        @Nullable Set<PartitionIdType> exclusiveStartSequenceNumberPartitions
    )
    {
      this(
          groupId,
          startingSequences,
          unfilteredStartingSequencesForSequenceName,
          endSequences,
          minimumMessageTime,
          maximumMessageTime,
          exclusiveStartSequenceNumberPartitions,
          generateSequenceName(
              unfilteredStartingSequencesForSequenceName == null
              ? startingSequences
              : unfilteredStartingSequencesForSequenceName,
              minimumMessageTime,
              maximumMessageTime,
              spec.getSpec().getDataSchema(),
              taskTuningConfig,
              exclusiveStartSequenceNumberPartitions
          )
      );
    }

    TaskGroup(
        int groupId,
        ImmutableMap<PartitionIdType, SequenceOffsetType> startingSequences,
        @Nullable ImmutableMap<PartitionIdType, SequenceOffsetType> unfilteredStartingSequencesForSequenceName,
        @Nullable ImmutableMap<PartitionIdType, SequenceOffsetType> endSequences,
        DateTime minimumMessageTime,
        DateTime maximumMessageTime,
        Set<PartitionIdType> exclusiveStartSequenceNumberPartitions,
        String baseSequenceName
    )
    {
      this.groupId = groupId;
      this.startingSequences = startingSequences;
      this.unfilteredStartingSequencesForSequenceName = unfilteredStartingSequencesForSequenceName == null
                                                        ? startingSequences
                                                        : unfilteredStartingSequencesForSequenceName;
      this.endSequences = endSequences;
      this.minimumMessageTime = minimumMessageTime;
      this.maximumMessageTime = maximumMessageTime;
      this.checkpointSequences.put(0, startingSequences);
      this.exclusiveStartSequenceNumberPartitions = exclusiveStartSequenceNumberPartitions != null
                                                    ? exclusiveStartSequenceNumberPartitions
                                                    : Collections.emptySet();
      this.baseSequenceName = baseSequenceName;
    }

    void addNewCheckpoint(Map<PartitionIdType, SequenceOffsetType> checkpoint)
    {
      checkpointSequences.put(checkpointSequences.lastKey() + 1, checkpoint);
    }

    Set<String> taskIds()
    {
      return tasks.keySet();
    }

    /**
     * Removes a task from {@link #tasks} and {@link #taskIdToServerPriority}.
     */
    void removeTask(String taskId)
    {
      tasks.remove(taskId);
      taskIdToServerPriority.remove(taskId);
    }

    /**
     * Removes the current task entry from {@link #tasks} using the provided iterator,
     * and also removes the corresponding entry from {@link #taskIdToServerPriority}.
     * <p>
     * Must be called while iterating over {@link #tasks} and relies on
     * {@link Iterator#remove()} to safely avoid {@link java.util.ConcurrentModificationException}.
     */
    void removeTask(Iterator<Entry<String, TaskData>> taskDataIterator, String taskId)
    {
      taskDataIterator.remove();
      taskIdToServerPriority.remove(taskId);
    }

    void setHandoffEarly()
    {
      handoffEarly = true;
    }

    Boolean getHandoffEarly()
    {
      return handoffEarly;
    }

    @VisibleForTesting
    public String getBaseSequenceName()
    {
      return baseSequenceName;
    }

    /**
     * Called when this TaskGroup is removed from {@link #pendingCompletionTaskGroups}.
     */
    public void onCompleted()
    {
      if (completed.compareAndSet(false, true)) {
        runCompletionListeners();
      }
    }

    private synchronized void addCompletionListener(Runnable runnable)
    {
      if (completed.get()) {
        runnable.run();
      } else {
        completionListeners.add(runnable);
      }
    }

    private synchronized void runCompletionListeners()
    {
      for (Runnable runnable : completionListeners) {
        runnable.run();
      }
      completionListeners.clear();
    }

    @Override
    public String toString()
    {
      return "TaskGroup{" +
             "groupId=" + groupId +
             ", tasks=" + tasks +
             '}';
    }
  }

  private class TaskData
  {
    volatile TaskStatus status;
    volatile DateTime startTime;
    volatile Map<PartitionIdType, SequenceOffsetType> currentSequences = new HashMap<>();

    @Override
    public String toString()
    {
      return "TaskData{" +
             "status=" + status +
             ", startTime=" + startTime +
             ", checkpointSequences=" + currentSequences +
             '}';
    }
  }

  /**
   * Represents a task that waits until all prior task groups that were publishing
   * to overlapping partitions have completed.
   */
  private class TaskWaitingToPublish
  {
    final CountDownLatch latch;
    final SettableFuture<Boolean> readyToPublish = SettableFuture.create();
    final ConcurrentHashMap<TaskGroup, Set<PartitionIdType>> blockingTaskGroups;

    TaskWaitingToPublish(String taskId, Map<TaskGroup, Set<PartitionIdType>> blockingTaskGroups)
    {
      this.latch = new CountDownLatch(blockingTaskGroups.size());
      this.blockingTaskGroups = new ConcurrentHashMap<>(blockingTaskGroups);

      tasksWaitingToPublish.put(taskId, this);

      for (TaskGroup group : blockingTaskGroups.keySet()) {
        group.addCompletionListener(() -> {
          latch.countDown();
          this.blockingTaskGroups.remove(group);

          if (latch.getCount() == 0) {
            readyToPublish.set(true);
            tasksWaitingToPublish.remove(taskId);
          }
        });
      }
    }
  }

  /**
   * Notice is used to queue tasks that are internal to the supervisor
   */
  private interface Notice
  {
    /**
     * Returns a descriptive label for this notice type. Used for metrics emission and logging.
     *
     * @return task type label
     */
    String getType();

    void handle() throws ExecutionException, InterruptedException;
  }

  private static class StatsFromTaskResult
  {
    private final String groupId;
    private final String taskId;
    private final Map<String, Object> stats;

    public StatsFromTaskResult(
        int groupId,
        String taskId,
        Map<String, Object> stats
    )
    {
      this.groupId = String.valueOf(groupId);
      this.taskId = taskId;
      this.stats = stats;
    }

    public String getGroupId()
    {
      return groupId;
    }

    public String getTaskId()
    {
      return taskId;
    }

    public Map<String, Object> getStats()
    {
      return stats;
    }
  }

  private static class ErrorsFromTaskResult
  {
    private final String groupId;
    private final String taskId;
    private final List<ParseExceptionReport> errors;

    public ErrorsFromTaskResult(
        int groupId,
        String taskId,
        List<ParseExceptionReport> errors
    )
    {
      this.groupId = String.valueOf(groupId);
      this.taskId = taskId;
      this.errors = errors;
    }

    public List<ParseExceptionReport> getErrors()
    {
      return errors;
    }
  }

  private final class RunNotice implements Notice
  {
    private static final String TYPE = "run_notice";

    @Override
    public void handle()
    {
      long nowTime = System.currentTimeMillis();
      if (nowTime - lastRunTime < MAX_RUN_FREQUENCY_MILLIS) {
        return;
      }
      lastRunTime = nowTime;

      runInternal();
    }

    @Override
    public String getType()
    {
      return TYPE;
    }

    @Override
    public int hashCode()
    {
      return 0;
    }

    @Override
    public boolean equals(Object obj)
    {
      // All RunNotices are the same. They are de-duplicated on insertion into the NoticesQueue "notices".
      return obj != null && obj.getClass().equals(RunNotice.class);
    }
  }

  /**
   * Notice to scale up or down the number of tasks as dictated by the auto-scaler.
   * Scaling takes effect only if there is no task currently pending completion
   * and the respective scaling cooldown has elapsed. But these restrictions do
   * not apply if task rollover (i.e. task restart after completion of taskDuration)
   * is already in progress.
   */
  private class DynamicAllocationTasksNotice implements Notice
  {
    final Callable<Integer> computeDesiredTaskCount;
    final Runnable onSuccessfulScale;
    final boolean isRolloverInProgress;

    private static final String TYPE = "dynamic_allocation_tasks_notice";

    DynamicAllocationTasksNotice(
        Callable<Integer> computeDesiredTaskCount,
        Runnable onSuccessfulScale,
        boolean isRolloverInProgress
    )
    {
      this.computeDesiredTaskCount = computeDesiredTaskCount;
      this.onSuccessfulScale = onSuccessfulScale;
      this.isRolloverInProgress = isRolloverInProgress;
    }

    /**
     * This method will do lag points collection and check dynamic scale action is necessary or not.
     */
    @Override
    public void handle()
    {
      if (autoScalerConfig == null) {
        log.warn("autoScalerConfig is null but dynamic allocation notice is submitted, how can it be ?");
      } else {
        try {
          long nowTime = System.currentTimeMillis();
          if (spec.isSuspended()) {
            log.info(
                "Skipping DynamicAllocationTasksNotice execution because supervisor[%s] is suspended",
                supervisorId
            );
            return;
          }
          if (SupervisorStateManager.BasicState.IDLE == getState()) {
            log.info(
                "Skipping DynamicAllocationTasksNotice execution because supervisor[%s] is idle",
                supervisorId
            );
            return;
          }
          log.debug(
              "PendingCompletionTaskGroups is [%s] for supervisor[%s] for dataSource[%s]",
              pendingCompletionTaskGroups, supervisorId, dataSource
          );
          final int desiredTaskCount = computeDesiredTaskCount.call();
          final int currentTaskCount = getCurrentTaskCount();

          if (desiredTaskCount <= 0) {
            log.warn(
                "Auto-scaler returned invalid taskCount[%d] for supervisor[%s], dataSource[%s]; skipping scale.",
                desiredTaskCount,
                supervisorId,
                dataSource
            );
            emitRequiredTaskCountMetric(desiredTaskCount, "Auto-scaler failed to compute a task count");
            return;
          }

          final int partitionCount = getPartitionCount();
          final int rawMin = autoScalerConfig.getTaskCountMin();
          final int rawMax = autoScalerConfig.getTaskCountMax();
          final int taskCountMin = partitionCount > 0 ? Math.min(rawMin, partitionCount) : rawMin;
          final int taskCountMax = partitionCount > 0 ? Math.min(rawMax, partitionCount) : rawMax;
          final int clampedTaskCount = Math.min(taskCountMax, Math.max(taskCountMin, desiredTaskCount));

          if (clampedTaskCount == currentTaskCount) {
            // Don't emit on the steady-state no-op.
            if (desiredTaskCount == currentTaskCount) {
              log.debug(
                  "No scale action for supervisor[%s] for dataSource[%s]: scaler wants [%d], current [%d].",
                  supervisorId,
                  dataSource,
                  desiredTaskCount,
                  currentTaskCount
              );
              return;
            }

            final String skipReason;
            if (desiredTaskCount > taskCountMax) {
              skipReason = "Already at max task count";
            } else {
              skipReason = "Already at min task count";
            }
            log.info(
                "Skipping scaling for supervisor[%s] for dataSource[%s]: [%s] (scaler wants [%d], current [%d], bounds [%d,%d])",
                supervisorId,
                dataSource,
                skipReason,
                desiredTaskCount,
                currentTaskCount,
                taskCountMin,
                taskCountMax
            );
            emitRequiredTaskCountMetric(desiredTaskCount, skipReason);
            return;
          }

          // Make sure we wait for any pending completion tasks to finish.
          // At this point there could be 3 generations of tasks: pending completion tasks (old generation), running tasks (current generation), and (after our scale) pending tasks (new generation).
          // We want to avoid killing any old generation tasks preemptively, as that might cause the current generation tasks' offsets to become invalid.
          for (CopyOnWriteArrayList<TaskGroup> list : pendingCompletionTaskGroups.values()) {
            // There are expected to be pending tasks if this scaling is happening on task rollover
            if (!list.isEmpty() && !isRolloverInProgress) {
              log.info(
                  "Skipping DynamicAllocationTasksNotice execution for supervisor[%s] for datasource[%s] because following tasks are pending [%s]",
                  supervisorId,
                  dataSource,
                  list
              );
              emitRequiredTaskCountMetric(desiredTaskCount, "There are tasks pending completion");
              return;
            }
          }

          // Make sure we are not breaching any scaling cooldown limits.
          // Scaling operations are disruptive — scale-down in particular can leave the supervisor
          // under-resourced while it recovers from lag induced by the scale event, so callers may
          // configure a longer cooldown for scale-down than for scale-up. Both directions are measured against the same
          // last-scale timestamp so that a rapid up/down oscillation is still subject to the appropriate cooldown,
          // regardless of which direction triggered last.
          final ScaleDirection scaleDirection;
          final long cooldownMillis;

          if (clampedTaskCount > currentTaskCount) {
            scaleDirection = ScaleDirection.SCALE_UP;
            cooldownMillis = autoScalerConfig.getMinScaleUpDelay().getMillis();
          } else { // clampedTaskCount < currentTaskCount
            scaleDirection = ScaleDirection.SCALE_DOWN;
            cooldownMillis = autoScalerConfig.getMinScaleDownDelay().getMillis();
          }

          // Ignore scaling cooldown on task rollover. Since tasks are being
          // restarted anyway, we might as well consider changing the taskCount.
          if (!isRolloverInProgress && (nowTime - dynamicTriggerLastScaleRunTime) < cooldownMillis) {
            log.info(
                "DynamicAllocationTasksNotice submitted again in [%d]ms, [%s] cooldown is [%d]ms for supervisor[%s] for dataSource[%s], skipping it! scaler wants [%d] (clamped [%d]), current task count is [%d]",
                nowTime - dynamicTriggerLastScaleRunTime,
                scaleDirection,
                cooldownMillis,
                supervisorId,
                dataSource,
                desiredTaskCount,
                clampedTaskCount,
                currentTaskCount
            );

            emitRequiredTaskCountMetric(desiredTaskCount, "Scale cooldown not elapsed yet");
            return;
          }

          // Emit the scaler's unclamped preferred count so operators see what it wants.
          emitRequiredTaskCountMetric(desiredTaskCount, null);

          boolean allocationSuccess = changeTaskCount(clampedTaskCount);
          if (allocationSuccess) {
            onSuccessfulScale.run();
            dynamicTriggerLastScaleRunTime = nowTime;
          }
        }
        catch (Exception ex) {
          log.warn(ex, "Error parsing DynamicAllocationTasksNotice");
        }
      }
    }

    private void emitRequiredTaskCountMetric(int desiredTaskCount, @Nullable String skipReason)
    {
      final ServiceMetricEvent.Builder event = ServiceMetricEvent
          .builder()
          .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
          .setDimension(DruidMetrics.DATASOURCE, dataSource)
          .setDimension(DruidMetrics.STREAM, getIoConfig().getStream());
      if (skipReason != null) {
        event.setDimension(AUTOSCALER_SKIP_REASON_DIMENSION, skipReason);
      }
      event.setMetric(AUTOSCALER_REQUIRED_TASKS_METRIC, desiredTaskCount);
      emitter.emit(event);
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  /**
   * This method determines how to do scale actions based on collected lag points.
   * If scale action is triggered:
   * <ul>
   * <li>First, call <code>gracefulShutdownInternal()</code> which will change the state of current datasource ingest tasks from reading to publishing.
   * <li>Secondly, clear all the stateful data structures:
   * <ul>
   *  <li><code>activelyReadingTaskGroups</code>,
   *  <li><code>partitionGroups</code>,
   *  <li><code>partitionOffsets</code>,
   *  <li><code>pendingCompletionTaskGroups</code>,
   *  <li><code>partitionIds</code>.
   * </ul>
   * These structures will be rebuiled in the next 'RunNotice'.
   * <li>Finally, change the <code>taskCount</code> in <code>SeekableStreamSupervisorIOConfig</code> and sync it to <code>MetadataStorage</code>.
   * </ul>
   * After the taskCount is changed in SeekableStreamSupervisorIOConfig, next RunNotice will create scaled number of ingest tasks without resubmitting the supervisor.
   *
   * @param desiredActiveTaskCount desired taskCount computed from AutoScaler
   * @return Boolean flag indicating if scale action was executed or not. If true, it will wait at least the configured
   *         'minScaleUpDelay' or 'minScaleDownDelay' (whichever matches the direction of the next scale) before the
   *         next 'changeTaskCount'. If false, it will do 'changeTaskCount' again after 'scaleActionPeriodMillis' millis.
   * @throws InterruptedException
   * @throws ExecutionException
   */
  private boolean changeTaskCount(int desiredActiveTaskCount)
      throws InterruptedException, ExecutionException
  {
    final int currentActiveTaskCount = getCurrentTaskCount();

    if (desiredActiveTaskCount <= 0 || desiredActiveTaskCount == currentActiveTaskCount) {
      return false;
    } else {
      log.info(
          "Starting scale action, current active task count is [%d] and desired task count is [%d] for supervisor[%s] for dataSource[%s].",
          currentActiveTaskCount,
          desiredActiveTaskCount,
          supervisorId,
          dataSource
      );
      final Stopwatch scaleActionStopwatch = Stopwatch.createStarted();
      gracefulShutdownInternal();
      if (!changeTaskCountInIOConfig(desiredActiveTaskCount)) {
        return false;
      }
      clearPartitionAssignmentsForScaling();


      final ServiceMetricEvent.Builder metricBuilder = getMetricBuilder();
      emitter.emit(metricBuilder.setMetric(AUTOSCALER_SCALING_TIME_METRIC, scaleActionStopwatch.millisElapsed()));
      emitter.emit(metricBuilder.setMetric(AUTOSCALER_UPDATED_TASK_METRIC, (long) desiredActiveTaskCount));
      log.info(
          "Updated taskCount from [%s] to [%s] for supervisor[%s] for dataSource[%s].",
          currentActiveTaskCount, desiredActiveTaskCount, supervisorId, dataSource
      );
      return true;
    }
  }

  /**
   * Serialize the replacement spec insert with autoscaler writes from this supervisor.
   * A failed insert leaves the current supervisor free to scale.
   */
  public synchronized void persistSpecBeforeStop(
      final MetadataSupervisorManager metadataSupervisorManager,
      final SupervisorSpec nextSpec
  )
  {
    metadataSupervisorManager.insert(nextSpec.getId(), nextSpec);
    stateManager.maybeSetState(SupervisorStateManager.BasicState.STOPPING);
  }

  private synchronized boolean changeTaskCountInIOConfig(final int desiredActiveTaskCount)
  {
    if (isStopping()) {
      return false;
    }
    ioConfig.setTaskCount(desiredActiveTaskCount);
    try {
      Optional<SupervisorManager> supervisorManager = taskMaster.getSupervisorManager();
      if (supervisorManager.isPresent()) {
        MetadataSupervisorManager metadataSupervisorManager = supervisorManager.get().getMetadataSupervisorManager();
        metadataSupervisorManager.insert(supervisorId, spec);
      } else {
        log.error("supervisorManager is null in taskMaster, skipping scale action for supervisor[%s] for dataSource[%s].", supervisorId, dataSource);
      }
    }
    catch (Exception e) {
      log.error(e, "Failed to sync taskCount to MetaStorage for supervisor[%s] for dataSource[%s].", supervisorId, dataSource);
    }
    return true;
  }

  /**
   * @return Current task count for this supervisor.
   */
  private int getCurrentTaskCount()
  {
    return getIoConfig().getTaskCount();
  }

  /**
   * Clears previous partition assignments in preparation for an upcoming scaling event.
   * <p>
   * Note: Does not clear {@link #pendingCompletionTaskGroups} so that the supervisor remembers that these
   * tasks are publishing and auto-scaler does not repeatedly attempt a scale down until these tasks
   * complete. If this is cleared, the next {@link #discoverTasks()} might add these tasks to
   * {@link #activelyReadingTaskGroups}.
   * <p>
   * Also does not clear {@link #partitionOffsets} so that the new tasks remember
   * where the previous tasks had left off.
   * <p>
   * Since both of these are in-memory structures, a change in Overlord leadership
   * might cause duplicate scaling actions and/or intermittent task failures if
   * the new generation tasks start with stale offsets.
   */
  @VisibleForTesting
  public void clearPartitionAssignmentsForScaling()
  {
    // All previous tasks should now be publishing and not actively reading anymore
    activelyReadingTaskGroups.clear();

    // partitionGroups will change as taskCount has changed due to scaling
    partitionGroups.clear();

    // partitionIds will be rediscovered from the stream and assigned to respective taskGroups
    partitionIds.clear();
  }

  private class GracefulShutdownNotice extends ShutdownNotice
  {
    private static final String TYPE = "graceful_shutdown_notice";

    @Override
    public void handle() throws InterruptedException, ExecutionException
    {
      gracefulShutdownInternal();
      super.handle();
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  private class ShutdownNotice implements Notice
  {
    private static final String TYPE = "shutdown_notice";

    @Override
    public void handle() throws InterruptedException, ExecutionException
    {
      recordSupplier.close();

      synchronized (stopLock) {
        stopped = true;
        stopLock.notifyAll();
      }
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  private class ResetNotice implements Notice
  {
    final DataSourceMetadata dataSourceMetadata;
    private static final String TYPE = "reset_notice";

    ResetNotice(DataSourceMetadata dataSourceMetadata)
    {
      this.dataSourceMetadata = dataSourceMetadata;
    }

    @Override
    public void handle()
    {
      resetInternal(dataSourceMetadata);
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  private class ResetOffsetsNotice implements Notice
  {
    final DataSourceMetadata dataSourceMetadata;
    private static final String TYPE = "reset_offsets_notice";

    ResetOffsetsNotice(
        final DataSourceMetadata dataSourceMetadata
    )
    {
      this.dataSourceMetadata = dataSourceMetadata;
    }

    @Override
    public void handle()
    {
      resetOffsetsInternal(dataSourceMetadata);
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  private class HandoffTaskGroupsNotice implements Notice
  {
    final List<Integer> taskGroupIds;
    private static final String TYPE = "handoff_task_group_notice";

    HandoffTaskGroupsNotice(
        @Nonnull final List<Integer> taskGroupIds
    )
    {
      this.taskGroupIds = taskGroupIds;
    }

    @Override
    public void handle()
    {
      for (Integer taskGroupId : taskGroupIds) {
        TaskGroup taskGroup = activelyReadingTaskGroups.getOrDefault(taskGroupId, null);
        if (taskGroup == null) {
          log.info("Tried to stop task group [%d] for supervisor [%s] that wasn't actively reading.", taskGroupId, supervisorId);
          continue;
        }
        log.info("Task group [%d] for supervisor [%s] will handoff early.", taskGroupId, supervisorId);
        taskGroup.setHandoffEarly();
      }
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  /**
   * Early-handoffs actively-reading groups that currently contain any of {@code taskIds}.
   * Publishing leftovers live only in {@link #pendingCompletionTaskGroups} and are ignored, so a reused
   * group id after rollover is not targeted by leftover task ids from the previous generation.
   */
  private class HandoffTasksNotice implements Notice
  {
    private final Set<String> taskIds;
    private static final String TYPE = "handoff_task_group_notice";

    HandoffTasksNotice(@Nonnull final Set<String> taskIds)
    {
      this.taskIds = taskIds;
    }

    @Override
    public void handle()
    {
      boolean matched = false;
      for (TaskGroup taskGroup : activelyReadingTaskGroups.values()) {
        if (Collections.disjoint(taskGroup.taskIds(), taskIds)) {
          continue;
        }
        log.info(
            "Task group [%d] for supervisor [%s] will handoff early (matched task ids %s).",
            taskGroup.groupId,
            supervisorId,
            taskIds
        );
        taskGroup.setHandoffEarly();
        matched = true;
      }
      if (!matched) {
        log.info(
            "Tried to stop tasks %s for supervisor [%s] that weren't actively reading.",
            taskIds,
            supervisorId
        );
      }
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  protected class CheckpointNotice implements Notice
  {
    private final int taskGroupId;
    private final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> checkpointMetadata;
    private static final String TYPE = "checkpoint_notice";

    CheckpointNotice(
        int taskGroupId,
        SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> checkpointMetadata
    )
    {
      this.taskGroupId = taskGroupId;
      this.checkpointMetadata = checkpointMetadata;
    }

    @Override
    public void handle() throws ExecutionException, InterruptedException
    {
      // check for consistency
      // if already received request for this sequenceName and dataSourceMetadata combination then return
      final TaskGroup taskGroup = activelyReadingTaskGroups.get(taskGroupId);

      if (isValidTaskGroup(taskGroupId, taskGroup)) {
        final TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>> checkpoints = taskGroup.checkpointSequences;

        // check validity of previousCheckpoint
        int index = checkpoints.size();
        for (int sequenceId : checkpoints.descendingKeySet()) {
          Map<PartitionIdType, SequenceOffsetType> checkpoint = checkpoints.get(sequenceId);
          // We have already verified the stream of the current checkpoint is same with that in ioConfig.
          // See checkpoint().
          if (checkpoint.equals(checkpointMetadata.getSeekableStreamSequenceNumbers()
                                                  .getPartitionSequenceNumberMap()
          )) {
            break;
          }
          index--;
        }
        if (index == 0) {
          throw new ISE("No such previous checkpoint [%s] found", checkpointMetadata);
        } else if (index < checkpoints.size()) {
          // if the found checkpoint is not the latest one then already checkpointed by a replica
          Preconditions.checkState(index == checkpoints.size() - 1, "checkpoint consistency failure");
          log.info("Already checkpointed with sequences [%s]", checkpoints.lastEntry().getValue());
          return;
        }
        final Map<PartitionIdType, SequenceOffsetType> newCheckpoint = checkpointTaskGroup(taskGroup, false).get();
        if (MapUtils.isNotEmpty(newCheckpoint)) {
          taskGroup.addNewCheckpoint(newCheckpoint);
          log.info("Handled checkpoint notice, new checkpoint is [%s] for taskGroup [%s]", newCheckpoint, taskGroupId);
        } else {
          log.warn("New checkpoint is null for taskGroup [%s]", taskGroupId);
        }
      }
    }

    boolean isValidTaskGroup(int taskGroupId, @Nullable TaskGroup taskGroup)
    {
      if (taskGroup == null) {
        // taskGroup might be in pendingCompletionTaskGroups or partitionGroups
        if (pendingCompletionTaskGroups.containsKey(taskGroupId)) {
          log.warn(
              "Ignoring checkpoint request because taskGroup[%d] has already stopped indexing and is waiting for "
              + "publishing segments",
              taskGroupId
          );
          return false;
        } else if (partitionGroups.containsKey(taskGroupId)) {
          log.warn("Ignoring checkpoint request because taskGroup[%d] is inactive", taskGroupId);
          return false;
        } else {
          throw new ISE("Cannot find taskGroup [%s] among all activelyReadingTaskGroups [%s]", taskGroupId,
                        activelyReadingTaskGroups
          );
        }
      }

      return true;
    }

    @Override
    public String getType()
    {
      return TYPE;
    }
  }

  // Map<{group id}, {actively reading task group}>; see documentation for TaskGroup class
  private final ConcurrentHashMap<Integer, TaskGroup> activelyReadingTaskGroups = new ConcurrentHashMap<>();

  // After telling a taskGroup to stop reading and begin publishing a segment, it is moved from [activelyReadingTaskGroups] to here so
  // we can monitor its status while we queue new tasks to read the next range of sequences. This is a list since we could
  // have multiple sets of tasks publishing at once if time-to-publish > taskDuration.
  // Map<{group id}, List<{pending completion task groups}>>
  private final ConcurrentHashMap<Integer, CopyOnWriteArrayList<TaskGroup>> pendingCompletionTaskGroups = new ConcurrentHashMap<>();

  /**
   * Tasks waiting on other task groups to finish publishing to overlapping partitions.
   * Map from taskId to {@link TaskWaitingToPublish}.
   */
  private final ConcurrentHashMap<String, TaskWaitingToPublish> tasksWaitingToPublish = new ConcurrentHashMap<>();

  // We keep two separate maps for tracking the current state of partition->task group mappings [partitionGroups] and partition->offset
  // mappings [partitionOffsets]. The starting offset for a new partition in [partitionOffsets] is initially set to getNotSetMarker(). When a new task group
  // is created and is assigned partitions, if the offset for an assigned partition in [partitionOffsets] is getNotSetMarker() it will take the starting
  // offset value from the metadata store, and if it can't find it there, from stream. Once a task begins
  // publishing, the offset in [partitionOffsets] will be updated to the ending offset of the publishing-but-not-yet-
  // completed task, which will cause the next set of tasks to begin reading from where the previous task left
  // off. If that previous task now fails, we will set the offset in [partitionOffsets] back to getNotSetMarker() which will
  // cause successive tasks to again grab their starting offset from metadata store. This mechanism allows us to
  // start up successive tasks without waiting for the previous tasks to succeed and still be able to handle task
  // failures during publishing.
  protected final ConcurrentHashMap<PartitionIdType, SequenceOffsetType> partitionOffsets = new ConcurrentHashMap<>();
  protected final ConcurrentHashMap<Integer, Set<PartitionIdType>> partitionGroups = new ConcurrentHashMap<>();

  protected final ObjectMapper sortingMapper;
  protected final List<PartitionIdType> partitionIds = new CopyOnWriteArrayList<>();
  protected final SeekableStreamSupervisorStateManager stateManager;
  protected volatile DateTime sequenceLastUpdated;

  private final IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator;
  protected final String dataSource;

  private final Set<PartitionIdType> subsequentlyDiscoveredPartitions = new HashSet<>();
  private final TaskStorage taskStorage;
  private final TaskMaster taskMaster;
  private final SeekableStreamIndexTaskClient<PartitionIdType, SequenceOffsetType> taskClient;
  private final SeekableStreamSupervisorSpec spec;
  private final SeekableStreamSupervisorIOConfig ioConfig;
  private final AutoScalerConfig autoScalerConfig;
  private final SeekableStreamSupervisorTuningConfig tuningConfig;
  private final SeekableStreamIndexTaskTuningConfig taskTuningConfig;
  private final String supervisorId;

  /**
   * Tag for identifying this supervisor in thread-names, listeners, etc. tag = (type + supervisorId).
   */
  private final String supervisorTag;
  private final TaskInfoProvider taskInfoProvider;
  private final RowIngestionMetersFactory rowIngestionMetersFactory;
  /**
   * Single-threaded executor for running {@link Notice#handle()} from {@link #notices}.
   */
  private final ExecutorService exec;
  /**
   * Single-threaded scheduled executor for adding periodic {@link RunNotice} to {@link #notices}.
   */
  private final ScheduledExecutorService scheduledExec;
  /**
   * Single-threaded scheduled executor for reporting metircs on notice queue size, lag, etc.
   * See {@link #scheduleReporting}.
   */
  private final ScheduledExecutorService reportingExec;
  /**
   * Multi-threaded executor for callbacks from worker RPCs.
   * Also serves as the connectExec for {@link #taskClient}.
   */
  private final ListeningScheduledExecutorService workerExec;
  private final NoticesQueue<Notice> notices = new NoticesQueue<>();
  private final Object stopLock = new Object();
  private final Object stateChangeLock = new Object();
  private final ReentrantLock recordSupplierLock = new ReentrantLock();
  private List<ParseExceptionReport> lastKnownParseErrors = new ArrayList<>();

  private final boolean useExclusiveStartingSequence;
  private boolean listenerRegistered = false;
  private long lastRunTime;
  private long dynamicTriggerLastScaleRunTime;
  private int initRetryCounter = 0;
  private volatile DateTime firstRunTime;
  private volatile DateTime earlyStopTime = null;
  protected volatile RecordSupplier<PartitionIdType, SequenceOffsetType, RecordType> recordSupplier;
  private volatile boolean started = false;
  private volatile boolean stopped = false;
  private volatile boolean lifecycleStarted = false;
  private final ServiceEmitter emitter;

  /**
   * Reference to the autoscaler, used for rollover-based scale-down decisions.
   * Wired by {@link SupervisorManager} after supervisor creation.
   */
  private volatile SupervisorTaskAutoScaler taskAutoScaler;

  // snapshots latest sequences from the stream to be verified in the next run cycle of inactive stream check
  private final Map<PartitionIdType, SequenceOffsetType> previousSequencesFromStream = new HashMap<>();
  private long lastActiveTimeMillis;
  private final IdleConfig idleConfig;

  public SeekableStreamSupervisor(
      final String supervisorTag,
      final TaskStorage taskStorage,
      final TaskMaster taskMaster,
      final IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator,
      final SeekableStreamIndexTaskClientFactory<PartitionIdType, SequenceOffsetType> taskClientFactory,
      final JsonMapper mapper,
      final SeekableStreamSupervisorSpec spec,
      final RowIngestionMetersFactory rowIngestionMetersFactory,
      final boolean useExclusiveStartingSequence
  )
  {
    this.supervisorTag = Preconditions.checkNotNull(supervisorTag, "supervisorTag");
    this.taskStorage = taskStorage;
    this.taskMaster = taskMaster;
    this.indexerMetadataStorageCoordinator = indexerMetadataStorageCoordinator;
    this.sortingMapper = mapper.rebuild()
        .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
        .build();
    this.spec = spec;
    this.emitter = spec.getEmitter();
    this.rowIngestionMetersFactory = rowIngestionMetersFactory;
    this.useExclusiveStartingSequence = useExclusiveStartingSequence;
    this.dataSource = spec.getSpec().getDataSchema().getDataSource();
    this.ioConfig = spec.getSpec().getIOConfig();
    this.autoScalerConfig = ioConfig.getAutoScalerConfig();
    this.tuningConfig = spec.getSpec().getTuningConfig();
    this.taskTuningConfig = this.tuningConfig.convertToTaskTuningConfig();
    this.supervisorId = spec.getId();
    this.exec = Execs.singleThreaded(StringUtils.encodeForFormat(supervisorTag));
    this.scheduledExec = Execs.scheduledSingleThreaded(StringUtils.encodeForFormat(supervisorTag) + "-Scheduler-%d");
    final Map<String, Object> reportingDimensions = new HashMap<>();
    reportingDimensions.put(DruidMetrics.SUPERVISOR_ID, supervisorId);
    reportingDimensions.put(DruidMetrics.DATASOURCE, dataSource);
    reportingDimensions.put(DruidMetrics.STREAM, ioConfig.getStream());
    reportingDimensions.put(DruidMetrics.TAGS, spec.getContextValue(DruidMetrics.TAGS));
    this.reportingExec = ScheduledExecutors.emittingDelayMetric(
        Execs.scheduledSingleThreaded(StringUtils.encodeForFormat(supervisorTag) + "-Reporting-%d"),
        spec.getEmitter(),
        "ingest/reporting/wait/millis",
        reportingDimensions
    );

    this.stateManager = new SeekableStreamSupervisorStateManager(
        spec.getSupervisorStateManagerConfig(),
        spec.isSuspended()
    );

    if (autoScalerConfig != null && autoScalerConfig.getEnableTaskAutoScaler()) {
      log.info("Running Task autoscaler for supervisor[%s] for datasource[%s]", supervisorId, dataSource);
    }

    final IdleConfig specIdleConfig = spec.getSpec().getIOConfig().getIdleConfig();
    if (specIdleConfig != null) {
      if (specIdleConfig.getInactiveAfterMillis() != null) {
        idleConfig = specIdleConfig;
      } else {
        idleConfig = new IdleConfig(
            specIdleConfig.isEnabled(),
            spec.getSupervisorStateManagerConfig().getInactiveAfterMillis()
        );
      }
    } else {
      idleConfig = new IdleConfig(
          spec.getSupervisorStateManagerConfig().isIdleConfigEnabled(),
          spec.getSupervisorStateManagerConfig().getInactiveAfterMillis()
      );
    }

    final int workerThreads = calculateWorkerThreads(tuningConfig, ioConfig);
    ScheduledThreadPoolExecutor executor = ScheduledExecutors.fixedWithKeepAliveTime(
        workerThreads,
        StringUtils.encodeForFormat(supervisorTag) + "-Worker-%d",
        WORKER_THREAD_KEEPALIVE_TIME_MILLIS
    );

    this.workerExec = MoreExecutors.listeningDecorator(executor);
    log.info(
        "Created worker pool with [%d] threads for supervisor[%s], dataSource[%s]",
        workerThreads, this.supervisorId, this.dataSource
    );

    this.taskInfoProvider = new TaskInfoProvider()
    {
      @Override
      public TaskLocation getTaskLocation(final String id)
      {
        Preconditions.checkNotNull(id, "id");
        Optional<TaskRunner> taskRunner = taskMaster.getTaskRunner();
        if (taskRunner.isPresent()) {
          return taskRunner.get().getTaskLocation(id);
        } else {
          log.error("Failed to get task runner because I'm not the leader!");
        }

        return TaskLocation.unknown();
      }

      @Override
      public Optional<TaskStatus> getTaskStatus(String id)
      {
        final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
        if (taskQueue.isPresent()) {
          return taskQueue.get().getTaskStatus(id);
        } else {
          return taskStorage.getStatus(id);
        }
      }
    };

    this.taskClient = taskClientFactory.build(dataSource, taskInfoProvider, this.tuningConfig, workerExec);
  }

  /**
   * Calculates the number of worker threads to use in a {@link SeekableStreamSupervisor}.
   * These threads are used to interact with tasks in {@link SeekableStreamIndexTaskClient}
   * and handle task interactions (discovery, updates etc.) in {@link SeekableStreamSupervisor}
   * <p>
   * If the tuning config explicitly specifies the field {@code workerThreads}, that value is used.
   * Otherwise, the value is derived from either the auto-scaler config (if enabled) or the ioConfig task count,
   * divided by the {@link DEFAULT_TASKS_PER_WORKER_THREAD}, with a minimum of {@link MIN_WORKER_CORE_THREADS}.
   */
  public static int calculateWorkerThreads(
      SeekableStreamSupervisorTuningConfig tuningConfig,
      SeekableStreamSupervisorIOConfig ioConfig
  )
  {
    if (tuningConfig.getWorkerThreads() != null) {
      return tuningConfig.getWorkerThreads();
    }
    final AutoScalerConfig autoScalerConfig = ioConfig.getAutoScalerConfig();
    if (autoScalerConfig != null && autoScalerConfig.getEnableTaskAutoScaler()) {
      return Math.max(MIN_WORKER_CORE_THREADS, autoScalerConfig.getTaskCountMax() / DEFAULT_TASKS_PER_WORKER_THREAD);
    } else {
      return Math.max(MIN_WORKER_CORE_THREADS, ioConfig.getTaskCount() / DEFAULT_TASKS_PER_WORKER_THREAD);
    }
  }

  @Override
  public int getActiveTaskGroupsCount()
  {
    return activelyReadingTaskGroups.size();
  }

  @Override
  public void start()
  {
    synchronized (stateChangeLock) {
      Preconditions.checkState(!lifecycleStarted, "already started");
      Preconditions.checkState(!exec.isShutdown(), "already stopped");

      // Try normal initialization first, if that fails then schedule periodic initialization retries
      try {
        tryInit();
      }
      catch (Exception e) {
        if (!started) {
          log.warn(
              "First initialization attempt failed for supervisor[%s], dataSource[%s], starting retries...",
              supervisorId,
              dataSource
          );

          exec.submit(
              () -> {
                try {
                  RetryUtils.retry(
                      () -> {
                        tryInit();
                        return 0;
                      },
                      (throwable) -> !started,
                      0,
                      MAX_INITIALIZATION_RETRIES,
                      null,
                      StringUtils.format("Failed to initialize supervisor[%s]", supervisorId)
                  );
                }
                catch (Exception e2) {
                  log.makeAlert(
                      "Failed to initialize after %s retries, aborting. Please resubmit the supervisor spec to restart this supervisor [%s]",
                      MAX_INITIALIZATION_RETRIES,
                      supervisorId
                  ).emit();
                  throw new RuntimeException(e2);
                }
              }
          );
        }
      }
      lifecycleStarted = true;
    }
  }

  @Override
  public void stop(boolean stopGracefully)
  {
    synchronized (stateChangeLock) {
      Preconditions.checkState(lifecycleStarted, "lifecycle not started");

      log.info("Beginning shutdown of [%s]", supervisorId);
      stateManager.maybeSetState(SupervisorStateManager.BasicState.STOPPING);

      try {
        scheduledExec.shutdownNow(); // stop recurring executions
        reportingExec.shutdownNow();


        if (started) {
          Optional<TaskRunner> taskRunner = taskMaster.getTaskRunner();
          if (taskRunner.isPresent()) {
            taskRunner.get().unregisterListener(supervisorTag);
          }

          // Stopping gracefully will synchronize the end sequences of the tasks and signal them to publish, and will block
          // until the tasks have acknowledged or timed out. We want this behavior when we're explicitly shut down through
          // the API, but if we shut down for other reasons (e.g. we lose leadership) we want to just stop and leave the
          // tasks as they are.
          synchronized (stopLock) {
            if (stopGracefully) {
              log.info("Posting GracefulShutdownNotice, signalling managed tasks to complete and publish");
              addNotice(new GracefulShutdownNotice());
            } else {
              log.info("Posting ShutdownNotice");
              addNotice(new ShutdownNotice());
            }

            long shutdownTimeoutMillis = tuningConfig.getShutdownTimeout().getMillis();
            long endTime = System.currentTimeMillis() + shutdownTimeoutMillis;
            while (!stopped) {
              long sleepTime = endTime - System.currentTimeMillis();
              if (sleepTime <= 0) {
                log.info("Timed out while waiting for shutdown (timeout [%,dms])", shutdownTimeoutMillis);
                stopped = true;
                break;
              }
              stopLock.wait(sleepTime);
            }
          }
          log.info("Shutdown notice handled");
        }

        taskClient.close();
        workerExec.shutdownNow();
        exec.shutdownNow();
        started = false;

        log.info("[%s] has stopped", supervisorId);
      }
      catch (Exception e) {
        stateManager.recordThrowableEvent(e);
        log.makeAlert(e, "Exception stopping [%s]", supervisorId)
           .emit();
      }
    }
  }

  @Override
  public ListenableFuture<Void> stopAsync()
  {
    ListeningExecutorService shutdownExec = MoreExecutors.listeningDecorator(
        Execs.singleThreaded("supervisor-shutdown-" + StringUtils.encodeForFormat(supervisorTag) + "--%d")
    );
    return shutdownExec.submit(() -> {
      stop(false);
      shutdownExec.shutdown();
      return null;
    });
  }

  protected void validatePartitionReset(@Nullable DataSourceMetadata metadata)
  {
    // Stream implementations may restrict which partitions can be reset.
  }

  @Override
  public void reset(@Nullable final DataSourceMetadata dataSourceMetadata)
  {
    validatePartitionReset(dataSourceMetadata);
    log.info("Posting ResetNotice with datasource metadata [%s]", dataSourceMetadata);
    addNotice(new ResetNotice(dataSourceMetadata));
  }

  /**
   * Reset offsets with provided dataSource metadata. Validates {@code resetDataSourceMetadata},
   * creates a {@code ResetOffsetsNotice} with the metadata and adds it to the notice queue. The resulting stored offsets
   * is a union of existing checkpointed offsets and provided offsets.
   * @param resetDataSourceMetadata required datasource metadata with offsets to reset.
   * @throws DruidException if any metadata attribute doesn't match the supervisor's.
   */
  @Override
  public void resetOffsets(@Nonnull DataSourceMetadata resetDataSourceMetadata)
  {
    validatePartitionReset(resetDataSourceMetadata);
    if (resetDataSourceMetadata == null) {
      throw InvalidInput.exception("Reset dataSourceMetadata is required for resetOffsets.");
    }

    if (!checkSourceMetadataMatch(resetDataSourceMetadata)) {
      throw InvalidInput.exception(
          "Datasource metadata instance does not match required, found instance of [%s].",
          resetDataSourceMetadata.getClass()
      );
    }
    @SuppressWarnings("unchecked")
    final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> resetMetadata =
        (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) resetDataSourceMetadata;

    final SeekableStreamSequenceNumbers<PartitionIdType, SequenceOffsetType> streamSequenceNumbers = resetMetadata.getSeekableStreamSequenceNumbers();
    if (!(streamSequenceNumbers instanceof SeekableStreamEndSequenceNumbers)) {
      throw InvalidInput.exception(
          "Provided datasourceMetadata[%s] is invalid. Sequence numbers can only be of type[%s], but found[%s].",
          resetMetadata,
          SeekableStreamEndSequenceNumbers.class.getSimpleName(),
          streamSequenceNumbers.getClass().getSimpleName()
      );
    }

    final String resetStream = streamSequenceNumbers.getStream();
    if (!ioConfig.getStream().equals(resetStream)) {
      throw InvalidInput.exception(
          "Stream[%s] doesn't exist in the supervisor[%s]. Supervisor is consuming stream[%s].",
          resetStream,
          supervisorId,
          ioConfig.getStream()
      );
    }
    log.info("Posting ResetOffsetsNotice with reset dataSource metadata[%s]", resetDataSourceMetadata);
    addNotice(new ResetOffsetsNotice(resetDataSourceMetadata));
  }

  /**
   * Notifies every running task in the matching task group(s) of an upgraded pending segment.
   *
   * @return the number of tasks notified
   */
  public int registerNewVersionOfPendingSegment(
      PendingSegmentRecord pendingSegmentRecord
  )
  {
    final String taskAllocatorId = pendingSegmentRecord.getTaskAllocatorId();
    int notifiedTasks = 0;

    for (TaskGroup taskGroup : activelyReadingTaskGroups.values()) {
      if (taskGroup.baseSequenceName.equals(taskAllocatorId)) {
        for (String taskId : taskGroup.taskIds()) {
          notifyTaskOfUpgradedPendingSegment(taskId, pendingSegmentRecord);
          notifiedTasks++;
        }
      }
    }
    for (List<TaskGroup> taskGroupList : pendingCompletionTaskGroups.values()) {
      for (TaskGroup taskGroup : taskGroupList) {
        if (taskGroup.baseSequenceName.equals(taskAllocatorId)) {
          for (String taskId : taskGroup.taskIds()) {
            notifyTaskOfUpgradedPendingSegment(taskId, pendingSegmentRecord);
            notifiedTasks++;
          }
        }
      }
    }

    if (notifiedTasks == 0) {
      // No running task matched: the segment will not be re-announced until handoff.
      // This may happen if there are multiple supervisors for the same datasource
      // or due to race conditions while events such as changing the state of a TaskGroup
      // from actively reading to pending completion, etc.
      // This is a potential silent-loss window where data will not be queryable until handoff.
      log.info(
              "Could not find any task matching taskAllocatorId[%s] in supervisor[%s] for upgraded pending segment[%s]"
                      + " (upgradedFrom[%s]); it will not be re-announced until handoff.",
              taskAllocatorId,
              supervisorId,
              pendingSegmentRecord.getId(),
              pendingSegmentRecord.getUpgradedFromSegmentId()
      );
      emitter.emit(
          IndexTaskUtils.setPendingSegmentDimensions(getMetricBuilder(), pendingSegmentRecord)
                        .setMetric(SegmentUpgradeMetrics.UNMATCHED, 1)
      );
    }
    return notifiedTasks;
  }

  /**
   * Sends an upgraded pending segment to a single task, emitting {@link SegmentUpgradeMetrics#NOTIFIED} for the
   * notification attempt and {@link SegmentUpgradeMetrics#SEND_FAILED} if the request fails to reach the task. Both
   * are per-task (keyed by {@code taskId}), so {@code notified} can be reconciled against the per-task
   * {@code announced}, {@code skipped} and {@code sendFailed} outcomes.
   */
  private void notifyTaskOfUpgradedPendingSegment(String taskId, PendingSegmentRecord pendingSegmentRecord)
  {
    emitter.emit(
        IndexTaskUtils.setPendingSegmentDimensions(getMetricBuilder(), pendingSegmentRecord)
                      .setDimension(DruidMetrics.TASK_ID, taskId)
                      .setMetric(SegmentUpgradeMetrics.NOTIFIED, 1)
    );
    Futures.addCallback(
        taskClient.registerNewVersionOfPendingSegmentAsync(taskId, pendingSegmentRecord),
        new FutureCallback<>()
        {
          @Override
          public void onSuccess(Boolean result)
          {
            // The request reached the task; what the task does with it (announce or skip) is reported by the task's
            // own announced/skipped metrics, so there is nothing to record here.
          }

          @Override
          public void onFailure(Throwable t)
          {
            log.warn(
                t,
                "Failed to register upgraded pending segment[%s] on task[%s] of supervisor[%s].",
                pendingSegmentRecord.getId(), taskId, supervisorId
            );
            emitter.emit(
                IndexTaskUtils.setPendingSegmentDimensions(getMetricBuilder(), pendingSegmentRecord)
                              .setDimension(DruidMetrics.TASK_ID, taskId)
                              .setMetric(SegmentUpgradeMetrics.SEND_FAILED, 1)
            );
          }
        },
        MoreExecutors.directExecutor()
    );
  }

  public ReentrantLock getRecordSupplierLock()
  {
    return recordSupplierLock;
  }


  @VisibleForTesting
  public void tryInit()
  {
    synchronized (stateChangeLock) {
      if (started) {
        log.warn("Supervisor[%s] was already started, skipping init", supervisorId);
        return;
      }

      if (stopped) {
        log.warn("Supervisor[%s] was already stopped, skipping init.", supervisorId);
        return;
      }

      try {
        recordSupplier = setupRecordSupplier();

        // Initialize bounded partitions BEFORE first run
        if (ioConfig.isBounded()) {
          initializeBoundedPartitionGroups();
        }

        exec.submit(
            () -> {
              try {
                long pollTimeout = Math.max(ioConfig.getPeriod().getMillis(), MAX_RUN_FREQUENCY_MILLIS);
                while (!Thread.currentThread().isInterrupted() && !stopped) {
                  final Notice notice = notices.poll(pollTimeout);
                  if (notice == null) {
                    continue;
                  }

                  try {
                    final Stopwatch noticeHandleTime = Stopwatch.createStarted();
                    notice.handle();
                    String noticeType = notice.getType();
                    emitNoticeProcessTime(noticeType, noticeHandleTime.millisElapsed());
                    if (log.isDebugEnabled()) {
                      log.debug(
                          "Handled notice[%s] from notices queue in [%d] ms, "
                          + "current notices queue size [%d] for supervisor[%s] for datasource[%s].",
                          noticeType, noticeHandleTime.millisElapsed(), getNoticesQueueSize(), supervisorId, dataSource
                      );
                    }
                  }
                  catch (Throwable e) {
                    stateManager.recordThrowableEvent(e);
                    log.makeAlert(e, "Supervisor[%s] for datasource[%s] failed to handle notice", supervisorId, dataSource)
                       .addData("noticeClass", notice.getClass().getSimpleName())
                       .emit();
                  }
                }
              }
              catch (InterruptedException e) {
                stateManager.recordThrowableEvent(e);
                log.info("SeekableStreamSupervisor[%s] interrupted, exiting", supervisorId);
              }
            }
        );
        firstRunTime = DateTimes.nowUtc().plus(ioConfig.getStartDelay());
        scheduledExec.scheduleAtFixedRate(
            buildRunTask(),
            ioConfig.getStartDelay().getMillis(),
            Math.max(ioConfig.getPeriod().getMillis(), MAX_RUN_FREQUENCY_MILLIS),
            TimeUnit.MILLISECONDS
        );

        scheduleReporting(reportingExec);
        started = true;
        log.info(
            "Started SeekableStreamSupervisor[%s], first run in [%s], with spec: [%s]",
            supervisorId,
            ioConfig.getStartDelay(),
            spec.toString()
        );
      }
      catch (Exception e) {
        stateManager.recordThrowableEvent(e);
        if (recordSupplier != null) {
          recordSupplier.close();
        }
        initRetryCounter++;
        log.makeAlert(e, "Exception starting SeekableStreamSupervisor[%s]", supervisorId)
           .emit();

        throw new RuntimeException(e);
      }
    }
  }

  /**
   * Submits a {@link DynamicAllocationTasksNotice} to the notice queue of this supervisor.
   * The {@code scaleAction} is invoked later on the notice thread and must not block.
   */
  public void submitScalingNotice(
      Callable<Integer> scaleAction,
      Runnable onSuccessfulScale
  )
  {
    addNotice(new DynamicAllocationTasksNotice(scaleAction, onSuccessfulScale, false));
  }

  @VisibleForTesting
  void handleDynamicAllocationTasksNotice(
      Callable<Integer> scaleAction,
      Runnable onSuccessfulScale,
      boolean isRolloverInProgress
  )
  {
    new DynamicAllocationTasksNotice(scaleAction, onSuccessfulScale, isRolloverInProgress).handle();
  }

  private Runnable buildRunTask()
  {
    return () -> addNotice(new RunNotice());
  }

  @Override
  public SupervisorReport getStatus()
  {
    return generateReport(true);
  }


  @Override
  public SupervisorStateManager.State getState()
  {
    return stateManager.getSupervisorState();
  }

  @Override
  public Boolean isHealthy()
  {
    return stateManager.isHealthy();
  }

  private SupervisorReport<? extends SeekableStreamSupervisorReportPayload<PartitionIdType, SequenceOffsetType>> generateReport(
      boolean includeOffsets
  )
  {
    final int numPartitions = getKnownPartitionCount();

    final SeekableStreamSupervisorReportPayload<PartitionIdType, SequenceOffsetType> payload = createReportPayload(
        numPartitions,
        includeOffsets
    );

    SupervisorReport<SeekableStreamSupervisorReportPayload<PartitionIdType, SequenceOffsetType>> report = new SupervisorReport<>(
        supervisorId,
        DateTimes.nowUtc(),
        payload
    );

    List<TaskReportData<PartitionIdType, SequenceOffsetType>> taskReports = new ArrayList<>();

    try {
      for (TaskGroup taskGroup : activelyReadingTaskGroups.values()) {
        for (Entry<String, TaskData> entry : taskGroup.tasks.entrySet()) {
          String taskId = entry.getKey();
          @Nullable
          DateTime startTime = entry.getValue().startTime;
          Map<PartitionIdType, SequenceOffsetType> currentOffsets = entry.getValue().currentSequences;
          Long remainingSeconds = null;
          if (startTime != null) {
            long elapsedMillis = System.currentTimeMillis() - startTime.getMillis();
            long remainingMillis = Math.max(0, ioConfig.getTaskDuration().getMillis() - elapsedMillis);
            remainingSeconds = TimeUnit.MILLISECONDS.toSeconds(remainingMillis);
          }

          taskReports.add(
              new TaskReportData<>(
                  taskId,
                  includeOffsets ? taskGroup.startingSequences : null,
                  includeOffsets ? currentOffsets : null,
                  startTime,
                  remainingSeconds,
                  TaskReportData.TaskType.ACTIVE,
                  includeOffsets ? getRecordLagPerPartition(currentOffsets) : null,
                  includeOffsets ? getTimeLagPerPartition(currentOffsets) : null
              )
          );
        }
      }

      for (List<TaskGroup> taskGroups : pendingCompletionTaskGroups.values()) {
        for (TaskGroup taskGroup : taskGroups) {
          for (Entry<String, TaskData> entry : taskGroup.tasks.entrySet()) {
            String taskId = entry.getKey();
            @Nullable
            DateTime startTime = entry.getValue().startTime;
            Map<PartitionIdType, SequenceOffsetType> currentOffsets = entry.getValue().currentSequences;
            Long remainingSeconds = null;
            if (taskGroup.completionTimeout != null) {
              remainingSeconds = Math.max(0, taskGroup.completionTimeout.getMillis() - System.currentTimeMillis())
                                 / 1000;
            }

            taskReports.add(
                new TaskReportData<>(
                    taskId,
                    includeOffsets ? taskGroup.startingSequences : null,
                    includeOffsets ? currentOffsets : null,
                    startTime,
                    remainingSeconds,
                    TaskReportData.TaskType.PUBLISHING,
                    null,
                    null
                )
            );
          }
        }
      }

      taskReports.forEach(payload::addTask);
    }
    catch (Exception e) {
      log.warn(e, "Failed to generate status report");
    }

    return report;
  }

  @Override
  public Map<String, Map<String, Object>> getStats()
  {
    try {
      return getCurrentStats();
    }
    catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      log.warn(ie, "getStats() interrupted.");
      throw new RuntimeException(ie);
    }
    catch (ExecutionException ee) {
      throw new RuntimeException(ee);
    }
  }

  @Override
  public List<ParseExceptionReport> getParseErrors()
  {
    try {
      if (spec.getSpec().getTuningConfig().convertToTaskTuningConfig().getMaxParseExceptions() <= 0) {
        return ImmutableList.of();
      }
      lastKnownParseErrors = getCurrentParseErrors();
      return lastKnownParseErrors;
    }
    catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      log.warn(ie, "getCurrentParseErrors() interrupted.");
      throw new RuntimeException(ie);
    }
    catch (ExecutionException ee) {
      throw new RuntimeException(ee);
    }
  }

  /**
   * Collect row ingestion stats from all tasks managed by this supervisor.
   *
   * @return A map of groupId->taskId->task row stats
   * @throws InterruptedException
   * @throws ExecutionException
   */
  private Map<String, Map<String, Object>> getCurrentStats()
      throws InterruptedException, ExecutionException
  {
    Map<String, Map<String, Object>> allStats = new HashMap<>();
    final List<ListenableFuture<StatsFromTaskResult>> futures = new ArrayList<>();
    final List<Pair<Integer, String>> groupAndTaskIds = new ArrayList<>();

    for (int groupId : activelyReadingTaskGroups.keySet()) {
      TaskGroup group = activelyReadingTaskGroups.get(groupId);
      for (String taskId : group.taskIds()) {
        futures.add(
            Futures.transform(
                taskClient.getMovingAveragesAsync(taskId),
                (Function<Map<String, Object>, StatsFromTaskResult>) (currentStats) -> new StatsFromTaskResult(
                    groupId,
                    taskId,
                    currentStats
                ),
                MoreExecutors.directExecutor()
            )
        );
        groupAndTaskIds.add(new Pair<>(groupId, taskId));
      }
    }

    for (int groupId : pendingCompletionTaskGroups.keySet()) {
      List<TaskGroup> pendingGroups = pendingCompletionTaskGroups.get(groupId);
      for (TaskGroup pendingGroup : pendingGroups) {
        for (String taskId : pendingGroup.taskIds()) {
          futures.add(
              Futures.transform(
                  taskClient.getMovingAveragesAsync(taskId),
                  (Function<Map<String, Object>, StatsFromTaskResult>) (currentStats) -> new StatsFromTaskResult(
                      groupId,
                      taskId,
                      currentStats
                  ),
                  MoreExecutors.directExecutor()
              )
          );
          groupAndTaskIds.add(new Pair<>(groupId, taskId));
        }
      }
    }

    List<Either<Throwable, StatsFromTaskResult>> results = coalesceAndAwait(futures);
    for (int i = 0; i < results.size(); i++) {
      if (results.get(i).isValue()) {
        StatsFromTaskResult result = results.get(i).valueOrThrow();

        if (result != null) {
          Map<String, Object> groupMap = allStats.computeIfAbsent(result.getGroupId(), k -> new HashMap<>());
          groupMap.put(result.getTaskId(), result.getStats());
        }
      } else {
        Pair<Integer, String> groupAndTaskId = groupAndTaskIds.get(i);
        log.noStackTrace().warn(
            results.get(i).error(),
            "Failed to get stats for group[%d]-task[%s]",
            groupAndTaskId.lhs,
            groupAndTaskId.rhs
        );
      }
    }

    return allStats;
  }

  /**
   * Collect parse errors from all tasks managed by this supervisor.
   *
   * @return A list of parse error strings
   * @throws InterruptedException
   * @throws ExecutionException
   */
  private List<ParseExceptionReport> getCurrentParseErrors()
      throws InterruptedException, ExecutionException
  {
    final List<ListenableFuture<ErrorsFromTaskResult>> futures = new ArrayList<>();
    final List<Pair<Integer, String>> groupAndTaskIds = new ArrayList<>();

    for (int groupId : activelyReadingTaskGroups.keySet()) {
      TaskGroup group = activelyReadingTaskGroups.get(groupId);
      for (String taskId : group.taskIds()) {
        futures.add(
            Futures.transform(
                taskClient.getParseErrorsAsync(taskId),
                (Function<List<ParseExceptionReport>, ErrorsFromTaskResult>) (taskErrors) -> new ErrorsFromTaskResult(
                    groupId,
                    taskId,
                    taskErrors
                ),
                MoreExecutors.directExecutor()
            )
        );
        groupAndTaskIds.add(new Pair<>(groupId, taskId));
      }
    }

    for (int groupId : pendingCompletionTaskGroups.keySet()) {
      List<TaskGroup> pendingGroups = pendingCompletionTaskGroups.get(groupId);
      for (TaskGroup pendingGroup : pendingGroups) {
        for (String taskId : pendingGroup.taskIds()) {
          futures.add(
              Futures.transform(
                  taskClient.getParseErrorsAsync(taskId),
                  (Function<List<ParseExceptionReport>, ErrorsFromTaskResult>) (taskErrors) -> new ErrorsFromTaskResult(
                      groupId,
                      taskId,
                      taskErrors
                  ),
                  MoreExecutors.directExecutor()
              )
          );
          groupAndTaskIds.add(new Pair<>(groupId, taskId));
        }
      }
    }

    // We use a tree set to sort the parse errors by time, and eliminate duplicates across calls to this method
    TreeSet<ParseExceptionReport> parseErrorsTreeSet = new TreeSet<>(PARSE_EXCEPTION_REPORT_COMPARATOR);
    parseErrorsTreeSet.addAll(lastKnownParseErrors);

    List<Either<Throwable, ErrorsFromTaskResult>> results = coalesceAndAwait(futures);
    for (int i = 0; i < results.size(); i++) {
      if (results.get(i).isValue()) {
        ErrorsFromTaskResult result = results.get(i).valueOrThrow();

        if (result != null) {
          parseErrorsTreeSet.addAll(result.getErrors());
        }
      } else {
        Pair<Integer, String> groupAndTaskId = groupAndTaskIds.get(i);
        log.noStackTrace().warn(
            results.get(i).error(),
            "Failed to get errors for group[%d]-task[%s]",
            groupAndTaskId.lhs,
            groupAndTaskId.rhs
        );
      }
    }

    // store a limited number of parse exceptions, keeping the most recent ones
    int parseErrorLimit = spec.getSpec().getTuningConfig().convertToTaskTuningConfig().getMaxSavedParseExceptions() *
                          spec.getSpec().getIOConfig().getTaskCount();
    parseErrorLimit = Math.min(parseErrorLimit, parseErrorsTreeSet.size());

    final List<ParseExceptionReport> limitedParseErrors = new ArrayList<>();
    Iterator<ParseExceptionReport> descendingIterator = parseErrorsTreeSet.descendingIterator();
    for (int i = 0; i < parseErrorLimit; i++) {
      limitedParseErrors.add(descendingIterator.next());
    }

    return limitedParseErrors;
  }

  @Override
  public SupervisorTaskAutoScaler createAutoscaler(SupervisorSpec spec)
  {
    this.taskAutoScaler = spec.createAutoscaler(this);
    return this.taskAutoScaler;
  }

  @VisibleForTesting
  public TaskGroup addTaskGroupToActivelyReadingTaskGroup(
      int taskGroupId,
      ImmutableMap<PartitionIdType, SequenceOffsetType> partitionOffsets,
      @Nullable DateTime minMsgTime,
      @Nullable DateTime maxMsgTime,
      Set<String> tasks,
      Set<PartitionIdType> exclusiveStartingSequencePartitions,
      @Nullable Map<String, Integer> taskIdToServerPriority
  )
  {
    TaskGroup group = new TaskGroup(
        taskGroupId,
        partitionOffsets,
        null,
        minMsgTime,
        maxMsgTime,
        exclusiveStartingSequencePartitions
    );
    group.tasks.putAll(tasks.stream().collect(Collectors.toMap(x -> x, x -> new TaskData())));
    if (taskIdToServerPriority != null) {
      group.taskIdToServerPriority.putAll(taskIdToServerPriority);
    }
    if (activelyReadingTaskGroups.putIfAbsent(taskGroupId, group) != null) {
      throw new ISE(
          "trying to add taskGroup with id [%s] to actively reading task groups, but group already exists.",
          taskGroupId
      );
    }
    return group;
  }

  @VisibleForTesting
  public TaskGroup addTaskGroupToPendingCompletionTaskGroup(
      int taskGroupId,
      ImmutableMap<PartitionIdType, SequenceOffsetType> partitionOffsets,
      @Nullable DateTime minMsgTime,
      @Nullable DateTime maxMsgTime,
      Set<String> tasks,
      Set<PartitionIdType> exclusiveStartingSequencePartitions,
      @Nullable Map<String, Integer> taskIdToServerPriority
  )
  {
    TaskGroup group = new TaskGroup(
        taskGroupId,
        partitionOffsets,
        null,
        minMsgTime,
        maxMsgTime,
        exclusiveStartingSequencePartitions
    );
    group.tasks.putAll(tasks.stream().collect(Collectors.toMap(x -> x, x -> new TaskData())));
    if (taskIdToServerPriority != null) {
      group.taskIdToServerPriority.putAll(taskIdToServerPriority);
    }
    pendingCompletionTaskGroups.computeIfAbsent(taskGroupId, x -> new CopyOnWriteArrayList<>())
                               .add(group);
    return group;
  }

  @VisibleForTesting
  public void runInternal()
  {
    try {
      if (isBoundedWorkComplete()) {
        handleBoundedCompletion();
        return;
      }
      possiblyRegisterListener();

      stateManager.maybeSetState(SeekableStreamSupervisorStateManager.SeekableStreamState.CONNECTING_TO_STREAM);
      if (!updatePartitionDataFromStream() && !stateManager.isAtLeastOneSuccessfulRun()) {
        return; // if we can't connect to the stream and this is the first run, stop and wait to retry the connection
      }

      stateManager.maybeSetState(SeekableStreamSupervisorStateManager.SeekableStreamState.DISCOVERING_INITIAL_TASKS);
      discoverTasks();

      updateTaskStatus();

      checkTaskDuration();

      checkPendingCompletionTasks();

      checkCurrentTaskState();

      checkIfStreamInactiveAndTurnSupervisorIdle();

      // If supervisor is already stopping, don't contend for stateChangeLock since the block can be skipped
      if (isStopping()) {
        logDebugReport();
        return;
      }

      synchronized (stateChangeLock) {
        // if supervisor is not suspended, ensure required tasks are running
        // if suspended, ensure tasks have been requested to gracefully stop
        if (isStopping()) {
          // if we're already terminating, don't do anything here, the terminate already handles shutdown
          log.debug("Supervisor[%s] for datasource[%s] is already stopping.", supervisorId, dataSource);
        } else if (stateManager.isIdle()) {
          log.debug("Supervisor[%s] for datasource[%s] is idle.", supervisorId, dataSource);
        } else if (!spec.isSuspended()) {
          log.debug("Supervisor[%s] for datasource[%s] is running.", supervisorId, dataSource);
          stateManager.maybeSetState(SeekableStreamSupervisorStateManager.SeekableStreamState.CREATING_TASKS);
          createNewTasks();
        } else {
          log.debug("Supervisor[%s] for datasource[%s] is suspended.", supervisorId, dataSource);
          gracefulShutdownInternal();
        }
      }

      logDebugReport();
    }
    catch (Exception e) {
      stateManager.recordThrowableEvent(e);
      if (e instanceof StreamException) {
        // When a StreamException is thrown, the error message is more useful than the stack trace in telling what's wrong.
        log.makeAlert("Exception in supervisor run loop for supervisor[%s] for dataSource[%s]: [%s]",
            supervisorId, dataSource, e.getMessage()).emit();
      } else {
        log.makeAlert(e, "Exception in supervisor run loop for supervisor[%s] for dataSource[%s]", supervisorId, dataSource).emit();
      }
    }
    finally {
      stateManager.markRunFinished();
    }
  }

  private void logDebugReport()
  {
    if (log.isDebugEnabled()) {
      log.debug("%s", generateReport(true));
    }
  }

  private void possiblyRegisterListener()
  {
    if (listenerRegistered) {
      return;
    }

    Optional<TaskRunner> taskRunner = taskMaster.getTaskRunner();
    if (taskRunner.isPresent()) {
      taskRunner.get().registerListener(
          new TaskRunnerListener()
          {
            @Override
            public String getListenerId()
            {
              return supervisorTag;
            }

            @Override
            public void locationChanged(final Task task, final TaskLocation newLocation)
            {
              // do nothing
            }

            @Override
            public void statusChanged(Task task, TaskStatus status)
            {
              addNotice(new RunNotice());
            }
          }, Execs.directExecutor()
      );
      listenerRegistered = true;
    }
  }

  @VisibleForTesting
  public void gracefulShutdownInternal() throws ExecutionException, InterruptedException
  {
    for (TaskGroup taskGroup : activelyReadingTaskGroups.values()) {
      for (Entry<String, TaskData> entry : taskGroup.tasks.entrySet()) {
        if (taskInfoProvider.getTaskLocation(entry.getKey()).equals(TaskLocation.unknown())) {
          killTask(entry.getKey(), "Killing task for graceful shutdown");
        } else {
          entry.getValue().startTime = DateTimes.EPOCH;
        }
      }
    }
    earlyStopTime = DateTimes.EPOCH;

    checkTaskDuration();
  }

  @VisibleForTesting
  public void resetInternal(DataSourceMetadata dataSourceMetadata)
  {
    validatePartitionReset(dataSourceMetadata);
    if (dataSourceMetadata == null) {
      // Reset everything
      boolean result = indexerMetadataStorageCoordinator.deleteDataSourceMetadata(supervisorId);
      log.info("Reset supervisor[%s] for dataSource[%s] - dataSource metadata entry deleted? [%s]", supervisorId, dataSource, result);
      activelyReadingTaskGroups.values()
                               .forEach(group -> killTasksInGroup(
                                   group,
                                   "DataSourceMetadata is not found while reset"
                               ));
      activelyReadingTaskGroups.clear();
      partitionGroups.clear();
      partitionOffsets.clear();
      if (ioConfig.isBounded()) {
        initializeBoundedPartitionGroups();
        stateManager.maybeSetState(SupervisorStateManager.BasicState.RUNNING);
      }
    } else {
      if (!checkSourceMetadataMatch(dataSourceMetadata)) {
        throw new IAE(
            "Datasource metadata instance does not match required, found instance of [%s]",
            dataSourceMetadata.getClass()
        );
      }
      log.info("Reset supervisor[%s] for dataSource[%s] with metadata[%s]", supervisorId, dataSource, dataSourceMetadata);
      // Reset only the partitions in dataSourceMetadata if it has not been reset yet
      @SuppressWarnings("unchecked")
      final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> resetMetadata =
          (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) dataSourceMetadata;

      if (resetMetadata.getSeekableStreamSequenceNumbers().getStream().equals(ioConfig.getStream())) {
        // metadata can be null
        final DataSourceMetadata metadata = indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(supervisorId);
        if (metadata != null && !checkSourceMetadataMatch(metadata)) {
          throw new IAE(
              "Datasource metadata instance does not match required, found instance of [%s]",
              metadata.getClass()
          );
        }

        @SuppressWarnings("unchecked")
        final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> currentMetadata =
            (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) metadata;

        // defend against consecutive reset requests from replicas
        // as well as the case where the metadata store do not have an entry for the reset partitions
        boolean doReset = false;
        for (Entry<PartitionIdType, SequenceOffsetType> resetPartitionOffset : resetMetadata
            .getSeekableStreamSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .entrySet()) {
          final SequenceOffsetType partitionOffsetInMetadataStore = currentMetadata == null
                                                                    ? null
                                                                    : currentMetadata
                                                                        .getSeekableStreamSequenceNumbers()
                                                                        .getPartitionSequenceNumberMap()
                                                                        .get(resetPartitionOffset.getKey());
          final TaskGroup partitionTaskGroup = activelyReadingTaskGroups.get(
              getTaskGroupIdForPartition(resetPartitionOffset.getKey())
          );
          final boolean isSameOffset = partitionTaskGroup != null
                                       && partitionTaskGroup.startingSequences.containsKey(resetPartitionOffset.getKey())
                                       && partitionTaskGroup.startingSequences.get(resetPartitionOffset.getKey())
                                                                              .equals(resetPartitionOffset.getValue());
          if (partitionOffsetInMetadataStore != null || isSameOffset) {
            doReset = true;
            break;
          }
        }

        if (!doReset) {
          log.info("Ignoring duplicate reset request [%s]", dataSourceMetadata);
          return;
        }

        boolean metadataUpdateSuccess;
        if (currentMetadata == null) {
          metadataUpdateSuccess = true;
        } else {
          final DataSourceMetadata newMetadata = currentMetadata.minus(resetMetadata);
          try {
            metadataUpdateSuccess = indexerMetadataStorageCoordinator.resetDataSourceMetadata(supervisorId, newMetadata);
          }
          catch (IOException e) {
            log.error("Resetting DataSourceMetadata failed [%s]", e.getMessage());
            throw new RuntimeException(e);
          }
        }
        if (metadataUpdateSuccess) {
          resetMetadata.getSeekableStreamSequenceNumbers()
                       .getPartitionSequenceNumberMap()
                       .keySet()
                       .forEach(partition -> {
                         final int groupId = getTaskGroupIdForPartition(partition);
                         killTaskGroupForPartitions(
                             ImmutableSet.of(partition),
                             "DataSourceMetadata is updated while reset"
                         );
                         activelyReadingTaskGroups.remove(groupId);
                         // killTaskGroupForPartitions() cleans up partitionGroups.
                         // Add the removed groups back.
                         partitionGroups.computeIfAbsent(groupId, k -> new HashSet<>());
                         partitionOffsets.put(partition, getNotSetMarker());
                       });
        } else {
          throw new ISE("Unable to reset metadata");
        }
      } else {
        log.warn(
            "Reset metadata stream [%s] and supervisor's stream name [%s] do not match",
            resetMetadata.getSeekableStreamSequenceNumbers().getStream(),
            ioConfig.getStream()
        );
      }
    }
  }

  /**
   * Reset offsets with the data source metadata. If checkpoints exist, the resulting stored offsets will be a union of
   * existing checkpointed offsets and provided offsets; any checkpointed offsets not specified in the metadata will be
   * preserved as-is. If checkpoints don't exist, the provided reset datasource metadata will be inserted into
   * the metadata storage. Once the offsets are reset, any active tasks serving the partition offsets will be restarted.
   * @param dataSourceMetadata Required reset data source metadata. Assumed that the metadata is validated.
   */
  public void resetOffsetsInternal(@Nonnull final DataSourceMetadata dataSourceMetadata)
  {
    validatePartitionReset(dataSourceMetadata);
    log.info("Reset offsets for supervisor[%s] for dataSource[%s] with metadata[%s]", supervisorId, dataSource, dataSourceMetadata);

    @SuppressWarnings("unchecked")
    final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> resetMetadata =
        (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) dataSourceMetadata;

    final boolean metadataUpdateSuccess;
    final DataSourceMetadata metadata = indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(supervisorId);
    if (metadata == null) {
      log.info("Checkpointed metadata is null for supervisor[%s] for dataSource[%s] - inserting metadata[%s]", supervisorId, dataSource, resetMetadata);
      metadataUpdateSuccess = indexerMetadataStorageCoordinator.insertDataSourceMetadata(supervisorId, resetMetadata);
    } else {
      if (!checkSourceMetadataMatch(metadata)) {
        throw InvalidInput.exception(
            "Datasource metadata instance does not match required, found instance of [%s]",
            metadata.getClass()
        );
      }
      @SuppressWarnings("unchecked")
      final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> currentMetadata =
          (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) metadata;
      final DataSourceMetadata newMetadata = currentMetadata.plus(resetMetadata);
      log.info("Current checkpointed metadata[%s], new metadata[%s] for supervisor[%s] for dataSource[%s]", currentMetadata, newMetadata, supervisorId, dataSource);
      try {
        metadataUpdateSuccess = indexerMetadataStorageCoordinator.resetDataSourceMetadata(supervisorId, newMetadata);
      }
      catch (IOException e) {
        log.error("Reset offsets for supervisor[%s] for dataSource[%s] with metadata[%s] failed [%s]", supervisorId, dataSource, newMetadata, e.getMessage());
        throw new RuntimeException(e);
      }
    }

    if (!metadataUpdateSuccess) {
      throw new ISE("Unable to reset metadata[%s] for supervisor[%s] for dataSource[%s]", supervisorId, dataSource, dataSourceMetadata);
    }

    resetMetadata.getSeekableStreamSequenceNumbers()
                 .getPartitionSequenceNumberMap()
                 .keySet()
                 .forEach(partition -> {
                   final int groupId = getTaskGroupIdForPartition(partition);
                   killTaskGroupForPartitions(
                       ImmutableSet.of(partition),
                       "DataSourceMetadata is updated while reset offsets is called"
                   );
                   activelyReadingTaskGroups.remove(groupId);
                   // killTaskGroupForPartitions() cleans up partitionGroups.
                   // Add the removed groups back.
                   partitionGroups.computeIfAbsent(groupId, k -> new HashSet<>());
                   partitionOffsets.put(partition, getNotSetMarker());
                 });

  }

  private void killTask(final String id, String reasonFormat, Object... args)
  {
    Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      if (isStopping()) {
        log.debug(
            "Not shutting down task[%s] because the supervisor[%s] has been stopped. Reason was[%s]",
            id,
            supervisorId,
            StringUtils.format(reasonFormat, args)
        );
      } else {
        unblockPublishAsNotReady(id);
        taskQueue.get().shutdown(id, reasonFormat, args);
      }
    } else {
      log.error("Failed to get task queue because I'm not the leader!");
    }
  }

  /**
   * Completes the pending publish wait of the given task, if any, with a "not ready"
   * response so that a task which is being stopped or killed does not commit its offsets.
   */
  private void unblockPublishAsNotReady(String taskId)
  {
    final TaskWaitingToPublish waitingTask = tasksWaitingToPublish.remove(taskId);
    if (waitingTask != null) {
      waitingTask.readyToPublish.set(false);
    }
  }

  private void killTaskWithSuccess(final String id, String reasonFormat, Object... args)
  {
    Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      if (isStopping()) {
        log.debug(
            "Not shutting down task[%s] because the supervisor[%s] has been stopped. Reason was[%s]",
            id,
            supervisorId,
            StringUtils.format(reasonFormat, args)
        );
      } else {
        unblockPublishAsNotReady(id);
        taskQueue.get().shutdownWithSuccess(id, reasonFormat, args);
      }
    } else {
      log.error("Failed to get task queue because I'm not the leader!");
    }
  }

  private void killTasksInGroup(TaskGroup taskGroup, String reasonFormat, Object... args)
  {
    if (taskGroup != null) {
      for (String taskId : taskGroup.tasks.keySet()) {
        killTask(taskId, reasonFormat, args);
      }
    }
  }

  /**
   * Resets the offsets of the given partitions so that they are re-read from metadata storage, and kills the actively
   * reading task groups that would otherwise not re-read them from the committed offsets:
   * <ul>
   *   <li>Task groups reading any of these partitions from an offset other than the committed offset. These task
   *   groups started from the end offsets of a task group that did not publish its segments. After a scale action,
   *   they are not necessarily the task groups with the same groupId as that task group, since the partitions in
   *   each task group depend on the taskCount.</li>
   *   <li>Task groups that are assigned any of these partitions but are not reading them, such as a closed Kinesis
   *   shard whose end offset was never published. Otherwise, the partition would not be re-read until the task group
   *   rolls over.</li>
   * </ul>
   * The other partitions of a killed task group are not reset, since {@link #partitionOffsets} still holds the offsets
   * that the task group started from, which may be the end offsets of a task group that has not published yet.
   */
  private void resetPartitionsAndKillReadingTaskGroups(Set<PartitionIdType> partitions, Set<Integer> failedGroupIds)
  {
    for (PartitionIdType partitionId : partitions) {
      partitionOffsets.put(partitionId, getNotSetMarker());
    }

    final Map<PartitionIdType, SequenceOffsetType> committedOffsets = getOffsetsFromMetadataStorage();
    final Iterator<TaskGroup> iTaskGroups = activelyReadingTaskGroups.values().iterator();
    while (iTaskGroups.hasNext()) {
      final TaskGroup taskGroup = iTaskGroups.next();
      final Set<PartitionIdType> assignedPartitions = partitionGroups.getOrDefault(taskGroup.groupId, Set.of());
      final Set<PartitionIdType> partitionsToReread = partitions.stream().filter(partitionId -> {
        final SequenceOffsetType startingOffset = taskGroup.startingSequences.get(partitionId);
        return startingOffset == null
               ? assignedPartitions.contains(partitionId)
               : !startingOffset.equals(committedOffsets.get(partitionId));
      }).collect(Collectors.toSet());
      if (!partitionsToReread.isEmpty()) {
        log.info(
            "Killing actively reading taskGroup[%d] with partitions%s so that partitions%s are re-read from"
            + " the committed offsets.",
            taskGroup.groupId,
            taskGroup.startingSequences.keySet(),
            partitionsToReread
        );
        killTasksInGroup(
            taskGroup,
            "Earlier taskGroups%s did not publish segments for overlapping partitions%s",
            failedGroupIds,
            partitionsToReread
        );
        iTaskGroups.remove();
      }
    }
  }

  /**
   * Stops the pending completion task groups that started reading a partition of any of the given failed task groups
   * from a later offset. These are the task groups that {@link #isTaskReadyToPublishSegments} makes wait for a failed
   * task group to publish, so they cannot publish either. After a scale action, they are not necessarily in the same
   * list of {@link #pendingCompletionTaskGroups} as the failed task group, since the partitions in each task group
   * depend on the taskCount.
   * <p>
   * The stopped task groups are added to {@code failedGroups} and {@code toRemove}, so that the task groups that
   * started after them are stopped as well.
   */
  private void stopPendingCompletionTaskGroupsStartedAfter(
      List<TaskGroup> failedGroups,
      Set<TaskGroup> toRemove,
      List<ListenableFuture<Void>> futures
  )
  {
    // failedGroups grows as the task groups that started after a failed task group are stopped
    for (int i = 0; i < failedGroups.size(); i++) {
      final TaskGroup failedGroup = failedGroups.get(i);
      for (List<TaskGroup> taskGroupList : pendingCompletionTaskGroups.values()) {
        for (TaskGroup group : taskGroupList) {
          if (toRemove.contains(group)) {
            continue;
          }
          final Set<PartitionIdType> overlappingPartitions = getPartitionsStartedAfter(group, failedGroup);
          if (!overlappingPartitions.isEmpty()) {
            futures.add(
                stopTasksInGroup(
                    group,
                    "earlier taskGroup[%d] did not publish segments for overlapping partitions%s",
                    failedGroup.groupId,
                    overlappingPartitions
                )
            );
            failedGroups.add(group);
            toRemove.add(group);
          }
        }
      }
    }
  }

  /**
   * Returns the partitions of the other task group that the given task group started reading from a later offset.
   * If there are any, the given task group can only publish its segments after the other task group has published its
   * segments. This is the same condition as in {@link #getOlderTaskGroupsPublishingToPartitions}.
   */
  private Set<PartitionIdType> getPartitionsStartedAfter(TaskGroup taskGroup, TaskGroup otherTaskGroup)
  {
    return otherTaskGroup.startingSequences.entrySet().stream().filter(entry -> {
      final SequenceOffsetType startingOffset = taskGroup.startingSequences.get(entry.getKey());
      return startingOffset != null && !isOffsetAtOrBeyond(entry.getValue(), startingOffset);
    }).map(Map.Entry::getKey).collect(Collectors.toSet());
  }

  private void killTaskGroupForPartitions(Set<PartitionIdType> partitions, String reasonFormat, Object... args)
  {
    for (PartitionIdType partition : partitions) {
      int taskGroupId = getTaskGroupIdForPartition(partition);
      killTasksInGroup(activelyReadingTaskGroups.get(taskGroupId), reasonFormat, args);
      partitionGroups.remove(taskGroupId);
      activelyReadingTaskGroups.remove(taskGroupId);
    }
  }

  private boolean isTaskInPendingCompletionGroups(String taskId)
  {
    for (List<TaskGroup> taskGroups : pendingCompletionTaskGroups.values()) {
      for (TaskGroup taskGroup : taskGroups) {
        if (taskGroup.tasks.containsKey(taskId)) {
          return true;
        }
      }
    }
    return false;
  }

  @Override
  public void handoffTaskGroupsEarly(List<Integer> taskGroupIds)
  {
    addNotice(new HandoffTaskGroupsNotice(taskGroupIds));
  }

  public void handoffTasksEarly(Set<String> taskIds)
  {
    addNotice(new HandoffTasksNotice(taskIds));
  }

  private void discoverTasks() throws ExecutionException, InterruptedException
  {
    int taskCount = 0;
    List<String> futureTaskIds = new ArrayList<>();
    List<ListenableFuture<Boolean>> futures = new ArrayList<>();

    final Map<Integer, TaskGroup> taskGroupsToVerify = new HashMap<>();

    final Map<String, Task> activeTaskMap = getActiveTaskMap();

    for (Task task : activeTaskMap.values()) {
      if (!doesTaskMatchSupervisor(task)) {
        continue;
      }

      taskCount++;
      @SuppressWarnings("unchecked")
      final SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType> seekableStreamIndexTask = (SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType>) task;
      final String taskId = task.getId();

      // Check if the task has any inactive partitions. If so, terminate the task. Even if some of the
      // partitions assigned to the task are still active, we still terminate the task. We terminate such tasks early
      // to more rapidly ensure that all active partitions are evenly distributed and being read, and to avoid
      // having to map expired partitions which are no longer tracked in partitionIds to a task group.
      if (supportsPartitionExpiration()) {
        Set<PartitionIdType> taskPartitions = seekableStreamIndexTask.getIOConfig()
                                                                     .getStartSequenceNumbers()
                                                                     .getPartitionSequenceNumberMap()
                                                                     .keySet();
        Set<PartitionIdType> inactivePartitionsInTask = Sets.difference(
            taskPartitions,
            new HashSet<>(partitionIds)
        );
        if (!inactivePartitionsInTask.isEmpty()) {
          killTaskWithSuccess(
              taskId,
              "Task partition set[%s] has inactive partitions[%s].",
              taskPartitions,
              inactivePartitionsInTask
          );
          continue;
        }
      }

      // Determine which task group this task belongs to based on one of the partitions handled by this task. If we
      // later determine that this task is actively reading, we will make sure that it matches our current partition
      // allocation (getTaskGroupIdForPartition(partition) should return the same value for every partition being read
      // by this task) and kill it if it is not compatible. If the task is instead found to be in the publishing
      // state, we will permit it to complete even if it doesn't match our current partition allocation to support
      // seamless schema migration.

      Iterator<PartitionIdType> it = seekableStreamIndexTask.getIOConfig()
                                                            .getStartSequenceNumbers()
                                                            .getPartitionSequenceNumberMap()
                                                            .keySet()
                                                            .iterator();
      final Integer taskGroupId = (it.hasNext() ? getTaskGroupIdForPartition(it.next()) : null);

      if (taskGroupId != null) {
        // check to see if we already know about this task, either in [activelyReadingTaskGroups] or in [pendingCompletionTaskGroups]
        // and if not add it to activelyReadingTaskGroups or pendingCompletionTaskGroups (if status = PUBLISHING)
        TaskGroup taskGroup = activelyReadingTaskGroups.get(taskGroupId);

        if (!isTaskInPendingCompletionGroups(taskId) && (taskGroup == null || !taskGroup.tasks.containsKey(taskId))) {
          futureTaskIds.add(taskId);
          futures.add(
              Futures.transform(
                  getStatusAndPossiblyEndOffsets(taskId),
                  new Function<>()
                  {
                    @Nullable
                    @Override
                    public Boolean apply(Pair<SeekableStreamIndexTaskRunner.Status, Map<PartitionIdType, SequenceOffsetType>> pair)
                    {
                      final SeekableStreamIndexTaskRunner.Status status = pair.lhs;
                      final Map<PartitionIdType, SequenceOffsetType> publishingTaskEndOffsets = pair.rhs;

                      try {
                        log.debug("Task [%s], status [%s]", taskId, status);
                        if (status == SeekableStreamIndexTaskRunner.Status.PUBLISHING) {
                          seekableStreamIndexTask.getIOConfig()
                                                 .getStartSequenceNumbers()
                                                 .getPartitionSequenceNumberMap()
                                                 .keySet()
                                                 .forEach(
                                                     partition -> addDiscoveredTaskToPendingCompletionTaskGroups(
                                                         getTaskGroupIdForPartition(
                                                             partition),
                                                         taskId,
                                                         seekableStreamIndexTask.getIOConfig()
                                                                                .getStartSequenceNumbers()
                                                                                .getPartitionSequenceNumberMap(),
                                                         seekableStreamIndexTask.getIOConfig()
                                                                                .getStartSequenceNumbers()
                                                                                .getExclusivePartitions(),
                                                         seekableStreamIndexTask.getIOConfig().getBaseSequenceName()
                                                     ));

                          // update partitionGroups with the publishing task's sequences (if they are greater than what is
                          // existing) so that the next tasks will start reading from where this task left off.
                          // If we received invalid endOffset values, we clear the known offset to refetch the last committed offset
                          // from metadata. If any endOffset values are invalid, we treat the entire set as invalid as a safety measure.
                          boolean endOffsetsAreInvalid = false;
                          for (Entry<PartitionIdType, SequenceOffsetType> entry : publishingTaskEndOffsets.entrySet()) {
                            PartitionIdType partition = entry.getKey();
                            SequenceOffsetType sequence = entry.getValue();
                            if (sequence.equals(getEndOfPartitionMarker())) {
                              log.info(
                                  "Got end-of-partition(EOS) marker for partition[%s] from task[%s] in discoverTasks, clearing partition offset to refetch from metadata.",
                                  partition,
                                  taskId
                              );
                              endOffsetsAreInvalid = true;
                              partitionOffsets.put(partition, getNotSetMarker());
                            }
                          }

                          if (!endOffsetsAreInvalid) {
                            for (Entry<PartitionIdType, SequenceOffsetType> entry : publishingTaskEndOffsets.entrySet()) {
                              PartitionIdType partition = entry.getKey();
                              SequenceOffsetType sequence = entry.getValue();

                              boolean succeeded;
                              do {
                                succeeded = true;
                                SequenceOffsetType previousOffset = partitionOffsets.putIfAbsent(partition, sequence);
                                if (previousOffset != null
                                    && (makeSequenceNumber(previousOffset)
                                    .compareTo(makeSequenceNumber(
                                        sequence))) < 0) {
                                  succeeded = partitionOffsets.replace(partition, previousOffset, sequence);
                                }
                              } while (!succeeded);
                            }
                          }
                        } else {
                          for (PartitionIdType partition : seekableStreamIndexTask.getIOConfig()
                                                                                  .getStartSequenceNumbers()
                                                                                  .getPartitionSequenceNumberMap()
                                                                                  .keySet()) {
                            if (!taskGroupId.equals(getTaskGroupIdForPartition(partition))) {
                              log.warn(
                                  "Stopping task[%s] as it does not match the current partition allocation.",
                                  taskId
                              );

                              // Returning false triggers a call to stopTask.
                              return false;
                            }
                          }
                          // make sure the task's io and tuning configs match with the supervisor config
                          // if it is current then only create corresponding taskGroup if it does not exist
                          if (!isTaskCurrent(taskGroupId, taskId, activeTaskMap)) {
                            log.info("Stopping task[%s] as it does not match the current supervisor spec.", taskId);

                            // Returning false triggers a call to stopTask.
                            return false;
                          } else {
                            final TaskGroup taskGroup = activelyReadingTaskGroups.computeIfAbsent(
                                taskGroupId,
                                k -> {
                                  log.info("Creating a new task group for taskGroupId[%d]", taskGroupId);
                                  // We reassign the task's original base sequence name (from the existing task) to the
                                  // task group so that the replica segment allocations are the same.

                                  // Extract end sequences from task IOConfig if present (for bounded mode)
                                  ImmutableMap<PartitionIdType, SequenceOffsetType> endSequences = null;
                                  if (seekableStreamIndexTask.getIOConfig().getEndSequenceNumbers() != null) {
                                    endSequences = ImmutableMap.copyOf(
                                        seekableStreamIndexTask.getIOConfig()
                                                               .getEndSequenceNumbers()
                                                               .getPartitionSequenceNumberMap()
                                    );
                                  }

                                  return new TaskGroup(
                                      taskGroupId,
                                      ImmutableMap.copyOf(
                                          seekableStreamIndexTask.getIOConfig()
                                                                 .getStartSequenceNumbers()
                                                                 .getPartitionSequenceNumberMap()
                                      ),
                                      null,
                                      endSequences,
                                      seekableStreamIndexTask.getIOConfig().getMinimumMessageTime(),
                                      seekableStreamIndexTask.getIOConfig().getMaximumMessageTime(),
                                      seekableStreamIndexTask.getIOConfig()
                                                             .getStartSequenceNumbers()
                                                             .getExclusivePartitions(),
                                      seekableStreamIndexTask.getIOConfig().getBaseSequenceName()
                                  );
                                }
                            );
                            taskGroupsToVerify.put(taskGroupId, taskGroup);
                            final TaskData prevTaskData = taskGroup.tasks.putIfAbsent(taskId, new TaskData());
                            if (prevTaskData != null) {
                              throw new ISE(
                                  "Task[%s] already exists in taskGroup[%d] with data[%s]",
                                  taskId, taskGroup.groupId, prevTaskData
                              );
                            }
                            final Integer serverPriority = seekableStreamIndexTask.getServerPriority();
                            if (serverPriority != null) {
                              taskGroup.taskIdToServerPriority.putIfAbsent(taskId, serverPriority);
                            }
                            verifySameSequenceNameForAllTasksInGroup(taskGroupId);
                          }
                        }
                        return true;
                      }
                      catch (Throwable t) {
                        stateManager.recordThrowableEvent(t);
                        log.error(t, "An error occurred while discovering task[%s]", taskId);
                        return null;
                      }
                    }
                  }, workerExec
              )
          );
        }
      }
    }

    List<Either<Throwable, Boolean>> results = coalesceAndAwait(futures);

    final List<ListenableFuture<Void>> stopFutures = new ArrayList<>();
    for (int i = 0; i < results.size(); i++) {
      String taskId = futureTaskIds.get(i);
      if (results.get(i).isError() || results.get(i).valueOrThrow() == null) {
        killTask(taskId, "Task[%s] failed to return status, killing task", taskId);
      } else if (Boolean.valueOf(false).equals(results.get(i).valueOrThrow())) {
        // "return false" above means that we want to stop the task.
        stopFutures.add(stopTask(taskId, false));
      }
    }
    log.debug("Found [%d] seekablestream indexing tasks for supervisor[%s] for datasource[%s]", taskCount, supervisorId, dataSource);

    if (!stopFutures.isEmpty()) {
      coalesceAndAwait(stopFutures);
    }

    // make sure the checkpoints are consistent with each other and with the metadata store
    verifyAndMergeCheckpoints(taskGroupsToVerify.values());

    // A pause from the previous Overlord's supervisor, immediately before leader change,
    // can lead to tasks being in a state where they are active but do not read.
    resumeAllActivelyReadingTasks();
  }

  /**
   * Returns a Pair of information about a task:
   * <p>
   * Left-hand side: Status of the task from {@link SeekableStreamIndexTaskClient#getStatusAsync}.
   * <p>
   * Right-hand side: If status is {@link SeekableStreamIndexTaskRunner.Status#PUBLISHING}, end offsets from
   * {@link SeekableStreamIndexTaskClient#getEndOffsetsAsync}. Otherwise, null.
   * <p>
   * Used by {@link #discoverTasks()}.
   */
  private ListenableFuture<Pair<SeekableStreamIndexTaskRunner.Status, Map<PartitionIdType, SequenceOffsetType>>> getStatusAndPossiblyEndOffsets(
      final String taskId
  )
  {
    return FutureUtils.transformAsync(
        taskClient.getStatusAsync(taskId),
        status -> {
          if (status == SeekableStreamIndexTaskRunner.Status.PUBLISHING) {
            return FutureUtils.transform(
                taskClient.getEndOffsetsAsync(taskId),
                endOffsets -> Pair.of(status, endOffsets)
            );
          } else {
            return Futures.immediateFuture(Pair.of(status, null));
          }
        }
    );
  }

  /**
   * If this is the first run, resume all tasks in the set of activelyReadingTaskGroups
   * Paused tasks will be resumed
   * Other tasks in this set are not affected adversely by the resume operation
   */
  private void resumeAllActivelyReadingTasks()
  {
    if (!getState().isFirstRunOnly()) {
      return;
    }

    Map<String, ListenableFuture<Boolean>> tasksToResume = new HashMap<>();
    if (activelyReadingTaskGroups.isEmpty()) {
      return;
    }
    // Resume only running tasks and not pending / waiting ones.
    if (!taskMaster.getTaskRunner().isPresent()) {
      return;
    }
    Set<String> runningTaskIds = taskMaster.getTaskRunner()
                                           .get()
                                           .getRunningTasks()
                                           .stream()
                                           .map(TaskRunnerWorkItem::getTaskId)
                                           .collect(Collectors.toSet());
    for (TaskGroup taskGroup : activelyReadingTaskGroups.values()) {
      for (String taskId : taskGroup.tasks.keySet()) {
        if (runningTaskIds.contains(taskId)) {
          tasksToResume.put(taskId, taskClient.resumeAsync(taskId));
        }
      }
    }

    final String killMsg =
        "Killing forcefully as task could not be resumed in the first supervisor run after Overlord change.";
    for (Map.Entry<String, ListenableFuture<Boolean>> entry : tasksToResume.entrySet()) {
      String taskId = entry.getKey();
      ListenableFuture<Boolean> future = entry.getValue();
      future.addListener(
          () -> {
            try {
              if (entry.getValue().get()) {
                log.info("Resumed task[%s] in first supervisor run.", taskId);
              } else {
                log.warn("Failed to resume task[%s] in first supervisor run.", taskId);
                killTask(taskId, killMsg);
              }
            }
            catch (Exception e) {
              log.warn(e, "Failed to resume task[%s] in first supervisor run.", taskId);
              killTask(taskId, killMsg);
            }
          },
          workerExec
      );
    }
  }

  private void verifyAndMergeCheckpoints(final Collection<TaskGroup> taskGroupsToVerify)
  {
    final List<ListenableFuture<Object>> futures = new ArrayList<>();
    for (TaskGroup taskGroup : taskGroupsToVerify) {
      //noinspection unchecked
      futures.add((ListenableFuture<Object>) verifyAndMergeCheckpoints(taskGroup));
    }

    try {
      // Ignore return value; just await.
      coalesceAndAwait(futures);
    }
    catch (InterruptedException | ExecutionException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Calls {@link SeekableStreamIndexTaskClient#getCheckpointsAsync(String, boolean)} on each task in the group,
   * then calls {@link #verifyAndMergeCheckpoints(TaskGroup, List, List)} as a callback in {@link #workerExec}.
   */
  private ListenableFuture<?> verifyAndMergeCheckpoints(final TaskGroup taskGroup)
  {
    final List<ListenableFuture<TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>>>> futures = new ArrayList<>();
    final List<String> taskIds = new ArrayList<>();

    for (String taskId : taskGroup.taskIds()) {
      final ListenableFuture<TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>>> checkpointsFuture =
          taskClient.getCheckpointsAsync(
              taskId,
              true
          );
      futures.add(checkpointsFuture);
      taskIds.add(taskId);
    }

    return Futures.transform(
        FutureUtils.coalesce(futures),
        futuresResult -> {
          verifyAndMergeCheckpoints(taskGroup, taskIds, futuresResult);
          return null;
        },
        workerExec
    );
  }

  /**
   * This method does two things in {@link #workerExec} -
   * 1. Makes sure the checkpoints information in the taskGroup is consistent with that of the tasks, if not kill
   * inconsistent tasks.
   * 2. truncates the checkpoints in the taskGroup corresponding to which segments have been published, so that any newly
   * created tasks for the taskGroup start indexing from after the latest published sequences.
   */
  private void verifyAndMergeCheckpoints(
      final TaskGroup taskGroup,
      final List<String> taskIds,
      final List<Either<Throwable, TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>>>> checkpointResults
  )
  {
    final int groupId = taskGroup.groupId;
    final List<Pair<String, TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>>>> taskSequences = new ArrayList<>();

    for (int i = 0; i < checkpointResults.size(); i++) {
      final Either<Throwable, TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>>> checkpointResult =
          checkpointResults.get(i);
      final String taskId = taskIds.get(i);
      if (checkpointResult.isError()) {
        final Throwable e = new RuntimeException(checkpointResult.error());
        stateManager.recordThrowableEvent(e);
        log.error(e, "Problem while getting checkpoints for task [%s], killing the task", taskId);
        killTask(taskId, "Exception[%s] while getting checkpoints", e.getClass());
        taskGroup.removeTask(taskId);
      } else if (checkpointResult.valueOrThrow().isEmpty()) {
        log.warn("Ignoring task [%s], as probably it is not started running yet", taskId);
      } else {
        taskSequences.add(new Pair<>(taskId, checkpointResult.valueOrThrow()));
      }
    }

    final DataSourceMetadata rawDataSourceMetadata = indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(
        supervisorId);

    if (rawDataSourceMetadata != null && !checkSourceMetadataMatch(rawDataSourceMetadata)) {
      throw new IAE(
          "Datasource metadata instance does not match required, found instance of [%s]",
          rawDataSourceMetadata.getClass()
      );
    }

    @SuppressWarnings("unchecked")
    final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> latestDataSourceMetadata = (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) rawDataSourceMetadata;

    final boolean hasValidOffsetsFromDb = latestDataSourceMetadata != null &&
                                          latestDataSourceMetadata.getSeekableStreamSequenceNumbers() != null &&
                                          ioConfig.getStream().equals(
                                              latestDataSourceMetadata.getSeekableStreamSequenceNumbers().getStream()
                                          );
    final Map<PartitionIdType, SequenceOffsetType> latestOffsetsFromDb;
    if (hasValidOffsetsFromDb) {
      latestOffsetsFromDb = latestDataSourceMetadata.getSeekableStreamSequenceNumbers().getPartitionSequenceNumberMap();
    } else {
      latestOffsetsFromDb = null;
    }

    // order tasks of this taskGroup by the latest sequenceId
    taskSequences.sort((o1, o2) -> o2.rhs.firstKey().compareTo(o1.rhs.firstKey()));

    final Set<String> tasksToKill = new HashSet<>();
    final AtomicInteger earliestConsistentSequenceId = new AtomicInteger(-1);
    int taskIndex = 0;

    while (taskIndex < taskSequences.size()) {
      TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>> taskCheckpoints = taskSequences.get(taskIndex).rhs;
      String taskId = taskSequences.get(taskIndex).lhs;
      if (earliestConsistentSequenceId.get() == -1) {
        // find the first replica task with earliest sequenceId consistent with datasource metadata in the metadata
        // store
        if (taskCheckpoints.entrySet().stream().anyMatch(
            sequenceCheckpoint -> sequenceCheckpoint.getValue().entrySet().stream().allMatch(
                partitionOffset -> {
                  OrderedSequenceNumber<SequenceOffsetType> sequence = makeSequenceNumber(partitionOffset.getValue());
                  OrderedSequenceNumber<SequenceOffsetType> latestOffset = makeSequenceNumber(
                      latestOffsetsFromDb == null ? partitionOffset.getValue() :
                      latestOffsetsFromDb.getOrDefault(
                          partitionOffset
                              .getKey(),
                          partitionOffset
                              .getValue()
                      )
                  );

                  return sequence.compareTo(latestOffset) == 0;
                }
            ) && earliestConsistentSequenceId.compareAndSet(-1, sequenceCheckpoint.getKey()))
            // OR if there is an older publishing task for the same groupId, use the first sequenceId of this task
            // since the offsets persisted in metadata store might still be behind the checkpoints of this task
            || (!pendingCompletionTaskGroups.getOrDefault(groupId, new CopyOnWriteArrayList<>()).isEmpty()
                && earliestConsistentSequenceId.compareAndSet(-1, taskCheckpoints.firstKey()))

            // OR if there is an older publishing task for another groupId, use the first sequenceId of this task
            // since the offsets persisted in metadata store might still be behind the checkpoints of this task
            || (isOlderTaskGroupPublishingToPartitions(taskId, Map.copyOf(taskGroup.startingSequences))
                && earliestConsistentSequenceId.compareAndSet(-1, taskCheckpoints.firstKey()))
        ) {
          final SortedMap<Integer, Map<PartitionIdType, SequenceOffsetType>> latestCheckpoints = new TreeMap<>(
              taskCheckpoints.tailMap(earliestConsistentSequenceId.get())
          );

          log.info("Setting taskGroup sequences to [%s] for group [%d]", latestCheckpoints, groupId);
          taskGroup.checkpointSequences.clear();
          taskGroup.checkpointSequences.putAll(latestCheckpoints);
        } else {
          log.warn(
              "Adding task[%s] to kill list as its checkpoints[%s] are not consistent with checkpoints[%s] in metadata store",
              taskId,
              taskCheckpoints,
              latestOffsetsFromDb
          );
          tasksToKill.add(taskId);
        }
      } else {
        // check consistency with taskGroup sequences
        if (taskCheckpoints.get(taskGroup.checkpointSequences.firstKey()) == null
            || !(taskCheckpoints.get(taskGroup.checkpointSequences.firstKey())
                                .equals(taskGroup.checkpointSequences.firstEntry().getValue()))
            || taskCheckpoints.tailMap(taskGroup.checkpointSequences.firstKey()).size()
               != taskGroup.checkpointSequences.size()) {
          log.warn(
              "Adding task[%s] to kill list as its checkpoints[%s] are not consistent with taskGroup checkpoints[%s]",
              taskId,
              taskCheckpoints,
              taskGroup.checkpointSequences
          );
          tasksToKill.add(taskId);
        }
      }
      taskIndex++;
    }

    if ((!tasksToKill.isEmpty() && tasksToKill.size() == taskGroup.tasks.size()) ||
        (taskGroup.tasks.isEmpty()
         && pendingCompletionTaskGroups.getOrDefault(groupId, new CopyOnWriteArrayList<>()).isEmpty())) {
      // killing all tasks or no task left in the group ?
      // clear state about the taskgroup so that get latest sequence information is fetched from metadata store
      log.warn("Clearing task group[%d] information as no valid tasks left in the group", groupId);
      activelyReadingTaskGroups.remove(groupId);
      for (PartitionIdType partitionId : taskGroup.startingSequences.keySet()) {
        partitionOffsets.put(partitionId, getNotSetMarker());
      }
    }

    taskSequences.stream().filter(taskIdSequences -> tasksToKill.contains(taskIdSequences.lhs)).forEach(
        sequenceCheckpoint -> {
          killTask(
              sequenceCheckpoint.lhs,
              "Killing task as its checkpoints are not consistent with group checkpoints"
              + " or latest persisted sequences in metadata store."
          );
          taskGroup.removeTask(sequenceCheckpoint.lhs);
        }
    );
  }

  /**
   * Checks if there is an older task group (which does not contain {@code taskId})
   * publishing to any of the given partitions. If this method returns a non-empty map,it
   * indicates that the current task would need to wait for the older tasks to
   * finish publishing before it can publish its own offsets.
   *
   * @return Map containing the conflicting TaskGroups that are publishing to
   * overlapping partitions.
   */
  private Map<TaskGroup, Set<PartitionIdType>> getOlderTaskGroupsPublishingToPartitions(
      String taskId,
      Map<PartitionIdType, SequenceOffsetType> taskStartOffsets
  )
  {
    // Identify all the partitions that are being published by other taskGroups
    final Map<PartitionIdType, Map<TaskGroup, SequenceOffsetType>> partitionIdToPublishingGroups = new HashMap<>();
    pendingCompletionTaskGroups.values().stream().flatMap(Collection::stream).forEach(group -> {
      // Do not consider this taskId or its replicas
      if (group.taskIds().contains(taskId)) {
        return;
      }
      group.startingSequences.forEach(
          (partitionId, offset) -> partitionIdToPublishingGroups
              .computeIfAbsent(partitionId, p -> new HashMap<>()).put(group, offset)
      );
    });

    if (partitionIdToPublishingGroups.isEmpty()) {
      return Map.of();
    }

    // Check if any of the partitions of this taskId are being published by other taskGroups
    final Map<TaskGroup, Set<PartitionIdType>> blockingTaskGroups = new HashMap<>();
    taskStartOffsets.forEach((partitionId, taskOffset) -> {
      if (partitionIdToPublishingGroups.containsKey(partitionId)) {
        partitionIdToPublishingGroups.get(partitionId).forEach((taskGroup, pendingGroupOffset) -> {
          // Consider only task groups which are reading from offsets
          // strictly smaller than the candidate taskId
          if (!isOffsetAtOrBeyond(pendingGroupOffset, taskOffset)) {
            blockingTaskGroups.computeIfAbsent(taskGroup, _ -> new HashSet<>())
                              .add(partitionId);
          }
        });
      }
    });

    return blockingTaskGroups;
  }

  private boolean isOlderTaskGroupPublishingToPartitions(
      String taskId,
      Map<PartitionIdType, SequenceOffsetType> taskStartOffsets
  )
  {
    return !getOlderTaskGroupsPublishingToPartitions(taskId, taskStartOffsets).isEmpty();
  }

  /**
   * Checks if there is a Task distinct from the given {@code taskId} or its replicas
   * publishing to any of the given partitions.
   *
   * @return A future that completes when the current task is ready to publish
   * its segments since all previous tasks that were reading from an overlapping
   * set of partitions have already published their offsets.
   */
  public ListenableFuture<Boolean> isTaskReadyToPublishSegments(String taskId, DataSourceMetadata startMetadata)
  {
    if (!(startMetadata instanceof SeekableStreamDataSourceMetadata<?, ?> streamStartMetadata)) {
      throw InvalidInput.exception(
          "Start metadata[%s] of type[%s] is not valid streaming metadata",
          startMetadata, startMetadata == null ? null : startMetadata.getClass()
      );
    }

    @SuppressWarnings("unchecked")
    final Map<PartitionIdType, SequenceOffsetType> taskStartOffsets =
        (Map<PartitionIdType, SequenceOffsetType>) streamStartMetadata
            .getSeekableStreamSequenceNumbers()
            .getPartitionSequenceNumberMap();

    final Map<TaskGroup, Set<PartitionIdType>> blockingTaskGroups =
        getOlderTaskGroupsPublishingToPartitions(taskId, taskStartOffsets);

    // No tasks writing to overlapping partitions, task may proceed with publish
    if (blockingTaskGroups.isEmpty()) {
      return Futures.immediateFuture(true);
    } else {
      final TaskWaitingToPublish waitingTask = new TaskWaitingToPublish(taskId, blockingTaskGroups);

      log.info(
          "Task[%s] needs to wait before publishing as [%d] other taskGroups are"
          + " currently publishing to partitions[%s].",
          taskId,
          blockingTaskGroups.size(),
          blockingTaskGroups.values().stream().flatMap(Collection::stream).collect(Collectors.toSet())
      );
      return waitingTask.readyToPublish;
    }
  }

  @VisibleForTesting
  protected void addDiscoveredTaskToPendingCompletionTaskGroups(
      int groupId,
      String taskId,
      Map<PartitionIdType, SequenceOffsetType> startingPartitions
  )
  {
    addDiscoveredTaskToPendingCompletionTaskGroups(
        groupId,
        taskId,
        startingPartitions,
        Collections.emptySet(),
        generateSequenceName(startingPartitions, null, null, spec.getSpec().getDataSchema(), taskTuningConfig)
    );
  }

  protected void addDiscoveredTaskToPendingCompletionTaskGroups(
      int groupId,
      String taskId,
      Map<PartitionIdType, SequenceOffsetType> startingPartitions,
      Set<PartitionIdType> exclusiveStartSequenceNumberPartitions,
      String baseSequenceName
  )
  {
    final CopyOnWriteArrayList<TaskGroup> taskGroupList = pendingCompletionTaskGroups.compute(
        groupId,
        (k, val) -> {
          // Creating new pending completion task groups while compute so that read and writes are locked.
          // To ensure synchronisatoin across threads, we need to do updates in compute so that we get only one task group for all replica tasks
          if (val == null) {
            val = new CopyOnWriteArrayList<>();
          }

          boolean isTaskGroupPresent = false;
          for (TaskGroup taskGroup : val) {
            if (taskGroup.startingSequences.equals(startingPartitions)
                && taskGroup.exclusiveStartSequenceNumberPartitions.equals(exclusiveStartSequenceNumberPartitions)
                && taskGroup.baseSequenceName.equals(baseSequenceName)) {
              isTaskGroupPresent = true;
              break;
            }
          }
          if (!isTaskGroupPresent) {
            log.info("Creating new pending completion task group[%s] for discovered task[%s].", groupId, taskId);

            // Keep the task's original sequence name, including for tasks created before the naming change.
            // reading the minimumMessageTime & maximumMessageTime from the publishing task and setting it here is not necessary as this task cannot
            // change to a state where it will read any more events.
            // This is a discovered task, so it would not have been assigned closed partitions initially.
            TaskGroup newTaskGroup = new TaskGroup(
                groupId,
                ImmutableMap.copyOf(startingPartitions),
                null,
                null,
                null,
                null,
                exclusiveStartSequenceNumberPartitions,
                baseSequenceName
            );

            newTaskGroup.tasks.put(taskId, new TaskData());
            newTaskGroup.completionTimeout = DateTimes.nowUtc().plus(ioConfig.getCompletionTimeout());

            val.add(newTaskGroup);
          }
          return val;
        }
    );

    for (TaskGroup taskGroup : taskGroupList) {
      if (taskGroup.startingSequences.equals(startingPartitions)
          && taskGroup.exclusiveStartSequenceNumberPartitions.equals(exclusiveStartSequenceNumberPartitions)
          && taskGroup.baseSequenceName.equals(baseSequenceName)) {
        if (taskGroup.tasks.putIfAbsent(taskId, new TaskData()) == null) {
          log.info(
              "Added discovered task[%s] to taskGroup[%s] with pending completion tasks[%s].",
              taskId, groupId, taskGroup.taskIds()
          );
        }
        return;
      }
    }
  }

  @VisibleForTesting
  protected CopyOnWriteArrayList<TaskGroup> getPendingCompletionTaskGroups(int groupId)
  {
    return pendingCompletionTaskGroups.get(groupId);
  }

  @VisibleForTesting
  protected TaskGroup getActiveTaskGroup(int groupId)
  {
    return activelyReadingTaskGroups.get(groupId);
  }

  // Sanity check to ensure that tasks have the same sequence name as their task group
  private void verifySameSequenceNameForAllTasksInGroup(int groupId)
  {
    String taskGroupSequenceName = activelyReadingTaskGroups.get(groupId).baseSequenceName;
    boolean allSequenceNamesMatch =
        activelyReadingTaskGroups.get(groupId)
            .tasks
            .keySet()
            .stream()
            .map(x -> {
              Optional<Task> taskOptional = taskStorage.getTask(x);
              if (!taskOptional.isPresent() || !doesTaskMatchSupervisor(taskOptional.get())) {
                return false;
              }
              @SuppressWarnings("unchecked")
              SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType> task =
                  (SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType>) taskOptional.get();
              return task.getIOConfig().getBaseSequenceName();
            })
            .allMatch(taskSeqName -> taskSeqName.equals(taskGroupSequenceName));
    if (!allSequenceNamesMatch) {
      throw new ISE(
          "Base sequence names do not match for the tasks in the task group with ID [%s]",
          groupId
      );
    }
  }

  private ListenableFuture<Void> stopTask(final String id, final boolean publish)
  {
    if (!publish) {
      unblockPublishAsNotReady(id);
    }
    return Futures.transform(
        taskClient.stopAsync(id, publish), new Function<>()
        {
          @Nullable
          @Override
          public Void apply(@Nullable Boolean result)
          {
            if (result == null || !result) {
              log.info("Killing task[%s] as it failed to stop in a timely manner.", id);
              killTask(id, "Failed to stop in a timely manner");
            }
            return null;
          }
        },
        MoreExecutors.directExecutor()
    );
  }

  /** Whether a task's partitions match what its group now owns; if not, the task is replaced. Default: always true. */
  protected boolean isTaskPartitionSetCurrent(int taskGroupId, Set<PartitionIdType> taskPartitions)
  {
    return true;
  }

  /**
   * Determines whether a given task was created by the current version of the supervisor.
   * Uses the Task object mapped to this taskId in the {@code activeTaskMap}.
   * If not found in the map, fetch it from the metadata store.
   *
   * @param taskGroupId   task group id
   * @param taskId        task id
   * @param activeTaskMap Set of active tasks that were pre-fetched
   * @return true if the task was created by the current supervisor
   */
  @VisibleForTesting
  public boolean isTaskCurrent(int taskGroupId, String taskId, Map<String, Task> activeTaskMap)
  {
    final Task genericTask;

    if (activeTaskMap != null && activeTaskMap.containsKey(taskId)) {
      genericTask = activeTaskMap.get(taskId);
    } else {
      genericTask = taskStorage.getTask(taskId).orNull();
    }

    if (genericTask == null || !doesTaskMatchSupervisor(genericTask)) {
      return false;
    }

    @SuppressWarnings("unchecked")
    SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType> task =
        (SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType>) genericTask;

    if (!isTaskPartitionSetCurrent(
        taskGroupId,
        task.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().keySet()
    )) {
      return false;
    }

    // We recompute the sequence name hash for the supervisor's own configuration and compare this to the hash created
    // by rehashing the task's sequence name using the most up-to-date class definitions of tuning config and
    // data schema. Recomputing both ensures that forwards-compatible tasks won't be killed (which would occur
    // if the hash generated using the old class definitions was used).
    final String taskSequenceName = generateSequenceName(
        task.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap(),
        task.getIOConfig().getMinimumMessageTime(),
        task.getIOConfig().getMaximumMessageTime(),
        task.getDataSchema(),
        task.getTuningConfig(),
        task.getIOConfig().getStartSequenceNumbers().getExclusivePartitions()
    );

    if (activelyReadingTaskGroups.get(taskGroupId) != null) {
      final TaskGroup taskGroup = activelyReadingTaskGroups.get(taskGroupId);
      return generateSequenceName(
          taskGroup.startingSequences,
          taskGroup.minimumMessageTime,
          taskGroup.maximumMessageTime,
          spec.getSpec().getDataSchema(),
          taskTuningConfig,
          taskGroup.exclusiveStartSequenceNumberPartitions
      ).equals(taskSequenceName);
    } else {
      return generateSequenceName(
          task.getIOConfig()
              .getStartSequenceNumbers()
              .getPartitionSequenceNumberMap(),
          task.getIOConfig().getMinimumMessageTime(),
          task.getIOConfig().getMaximumMessageTime(),
          spec.getSpec().getDataSchema(),
          taskTuningConfig,
          task.getIOConfig().getStartSequenceNumbers().getExclusivePartitions()
      ).equals(taskSequenceName);
    }
  }

  @VisibleForTesting
  public String generateSequenceName(
      Map<PartitionIdType, SequenceOffsetType> startPartitions,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      DataSchema dataSchema,
      SeekableStreamIndexTaskTuningConfig tuningConfig
  )
  {
    StringBuilder sb = new StringBuilder();

    for (Entry<PartitionIdType, SequenceOffsetType> entry : startPartitions.entrySet()) {
      sb.append(StringUtils.format("+%s(%s)", entry.getKey().toString(), entry.getValue().toString()));
    }
    String partitionOffsetStr = startPartitions.isEmpty() ? "" : sb.substring(1);

    String minMsgTimeStr = (minimumMessageTime == null ? "" : String.valueOf(minimumMessageTime.getMillis()));
    String maxMsgTimeStr = (maximumMessageTime == null ? "" : String.valueOf(maximumMessageTime.getMillis()));

    String dataSchemaStr, tuningConfigStr;
    try {
      dataSchemaStr = sortingMapper.writeValueAsString(dataSchema);
      tuningConfigStr = sortingMapper.writeValueAsString(tuningConfig);
    }
    catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    }

    String hashCode = DigestUtils.sha1Hex(dataSchemaStr
                                          + tuningConfigStr
                                          + partitionOffsetStr
                                          + minMsgTimeStr
                                          + maxMsgTimeStr)
                                 .substring(0, 15);

    return Joiner.on("_").join(baseTaskName(), supervisorId, hashCode);
  }

  protected String generateSequenceName(
      Map<PartitionIdType, SequenceOffsetType> startPartitions,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      DataSchema dataSchema,
      SeekableStreamIndexTaskTuningConfig tuningConfig,
      @Nullable Set<PartitionIdType> exclusiveStartSequenceNumberPartitions
  )
  {
    final String sequenceName = generateSequenceName(
        startPartitions,
        minimumMessageTime,
        maximumMessageTime,
        dataSchema,
        tuningConfig
    );
    if (exclusiveStartSequenceNumberPartitions == null || exclusiveStartSequenceNumberPartitions.isEmpty()) {
      return sequenceName;
    }

    // An inclusive and an exclusive start at the same offset must not reuse the same pending segment allocation.
    final List<String> sortedExclusivePartitions = exclusiveStartSequenceNumberPartitions.stream()
                                                                                         .map(Object::toString)
                                                                                         .sorted()
                                                                                         .collect(Collectors.toList());
    final String exclusivePartitions = String.join(",", sortedExclusivePartitions);
    final String hashCode = DigestUtils.sha1Hex(sequenceName + exclusivePartitions).substring(0, 15);
    return Joiner.on("_").join(baseTaskName(), supervisorId, hashCode);
  }

  protected abstract String baseTaskName();

  protected boolean supportsPartitionExpiration()
  {
    return false;
  }

  /**
   * The number of partitions as last fetched from the underlying stream.
   * This method differs from {@link #getPartitionCount()} as it does not
   * refetch the current partition count from the stream, thus avoiding the
   * need for locks or a network call.
   */
  public int getKnownPartitionCount()
  {
    return partitionIds.size();
  }

  /**
   * Fetches the current partition count from the underlying stream using the
   * {@link #recordSupplier}.
   */
  public int getPartitionCount()
  {
    recordSupplierLock.lock();
    try {
      return recordSupplier.getPartitionIds(ioConfig.getStream()).size();
    }
    finally {
      recordSupplierLock.unlock();
    }
  }

  private boolean updatePartitionDataFromStream()
  {
    // In bounded mode, partitionGroups is already initialized from config
    // Skip partition discovery to prevent recreating tasks
    if (ioConfig.isBounded()) {
      log.debug("Bounded mode: skipping partition discovery from stream");
      return true;
    }

    List<PartitionIdType> previousPartitionIds = new ArrayList<>(partitionIds);
    Set<PartitionIdType> partitionIdsFromSupplier;
    recordSupplierLock.lock();
    try {
      partitionIdsFromSupplier = recordSupplier.getPartitionIds(ioConfig.getStream());
    }
    catch (Exception e) {
      stateManager.recordThrowableEvent(e);
      log.warn("Could not fetch partitions for topic/stream [%s]: %s", ioConfig.getStream(), e.getMessage());
      log.debug(e, "full stack trace");
      return false;
    }
    finally {
      recordSupplierLock.unlock();
    }

    if (partitionIdsFromSupplier == null || partitionIdsFromSupplier.size() == 0) {
      String errMsg = StringUtils.format("No partitions found for stream [%s]", ioConfig.getStream());
      stateManager.recordThrowableEvent(new StreamException(new ISE(errMsg)));
      log.warn(errMsg);
      return false;
    }

    log.debug("Found [%d] partitions for stream[%s]", partitionIdsFromSupplier.size(), ioConfig.getStream());

    final int configuredTaskCount = spec.getSpec().getIOConfig().getTaskCount();
    if (configuredTaskCount > partitionIdsFromSupplier.size()) {
      log.warn(
          "Configured task count[%s] for supervisor[%s] is greater than the number of partitions[%d].",
          configuredTaskCount, supervisorId, partitionIdsFromSupplier.size()
      );
    }
    Map<PartitionIdType, SequenceOffsetType> storedMetadata = getOffsetsFromMetadataStorage();
    Set<PartitionIdType> storedPartitions = storedMetadata.keySet();
    Set<PartitionIdType> closedPartitions = storedMetadata
        .entrySet()
        .stream()
        .filter(x -> isEndOfShard(x.getValue()))
        .map(Entry::getKey)
        .collect(Collectors.toSet());
    Set<PartitionIdType> previouslyExpiredPartitions = storedMetadata
        .entrySet()
        .stream()
        .filter(x -> isShardExpirationMarker(x.getValue()))
        .map(Entry::getKey)
        .collect(Collectors.toSet());

    Set<PartitionIdType> partitionIdsFromSupplierWithoutPreviouslyExpiredPartitions = Sets.difference(
        partitionIdsFromSupplier,
        previouslyExpiredPartitions
    );

    Set<PartitionIdType> activePartitionsIdsFromSupplier = Sets.difference(
        partitionIdsFromSupplierWithoutPreviouslyExpiredPartitions,
        closedPartitions
    );

    Set<PartitionIdType> newlyClosedPartitions = Sets.intersection(
        closedPartitions,
        new HashSet<>(previousPartitionIds)
    );

    log.debug("active partitions from supplier: %s", activePartitionsIdsFromSupplier);

    if (partitionIdsFromSupplierWithoutPreviouslyExpiredPartitions.size() != partitionIdsFromSupplier.size()) {
      // this should never happen, but we check for it and exclude the expired partitions if they somehow reappear
      log.warn(
          "Previously expired partitions [%s] were present in the current list [%s] from the record supplier.",
          previouslyExpiredPartitions,
          partitionIdsFromSupplier
      );
    }
    if (activePartitionsIdsFromSupplier.isEmpty()) {
      String errMsg = StringUtils.format(
          "No active partitions found for stream[%s] after removing closed and previously expired partitions",
          ioConfig.getStream()
      );
      stateManager.recordThrowableEvent(new StreamException(new ISE(errMsg)));
      log.warn(errMsg);
      return false;
    }

    boolean initialPartitionDiscovery = this.partitionIds.isEmpty();
    for (PartitionIdType partitionId : partitionIdsFromSupplierWithoutPreviouslyExpiredPartitions) {
      if (closedPartitions.contains(partitionId)) {
        log.info("Skipping partition[%s] as it is closed and has no more data.", partitionId);
        continue;
      }

      if (!this.partitionIds.contains(partitionId)) {
        partitionIds.add(partitionId);

        if (!initialPartitionDiscovery) {
          subsequentlyDiscoveredPartitions.add(partitionId);
        }
      }
    }

    // When partitions expire, we need to recompute the task group assignments, considering only
    // non-closed and non-expired partitions, to ensure that we have even distribution of active
    // partitions across tasks.
    if (supportsPartitionExpiration()) {
      cleanupClosedAndExpiredPartitions(
          storedPartitions,
          newlyClosedPartitions,
          activePartitionsIdsFromSupplier,
          previouslyExpiredPartitions,
          partitionIdsFromSupplier
      );
    }

    Int2ObjectMap<List<PartitionIdType>> newlyDiscovered = new Int2ObjectLinkedOpenHashMap<>();
    for (PartitionIdType partitionId : activePartitionsIdsFromSupplier) {
      int taskGroupId = getTaskGroupIdForPartition(partitionId);
      Set<PartitionIdType> partitionGroup = partitionGroups.computeIfAbsent(
          taskGroupId,
          k -> new HashSet<>()
      );
      partitionGroup.add(partitionId);

      if (partitionOffsets.putIfAbsent(partitionId, getNotSetMarker()) == null) {
        log.debug(
            "Discovered new partition[%s] for stream [%s], added to taskGroup[%d]",
            partitionId,
            ioConfig.getStream(),
            taskGroupId
        );

        newlyDiscovered.computeIfAbsent(taskGroupId, k -> new ArrayList<>()).add(partitionId);
      }
    }

    if (!newlyDiscovered.isEmpty()) {
      for (Int2ObjectMap.Entry<List<PartitionIdType>> taskGroupPartitions : newlyDiscovered.int2ObjectEntrySet()) {
        log.info(
            "Discovered new partitions[%s] for stream[%s], added to taskGroup[%s].",
            taskGroupPartitions.getValue(),
            ioConfig.getStream(),
            taskGroupPartitions.getIntKey()
        );
      }
    }

    if (!partitionIds.equals(previousPartitionIds)) {
      assignRecordSupplierToPartitionIds();
      // the set of partition IDs has changed, have any running tasks stop early so that we can adjust to the
      // repartitioning quickly by creating new tasks
      for (TaskGroup taskGroup : activelyReadingTaskGroups.values()) {
        if (!taskGroup.taskIds().isEmpty()) {
          // Partitions have changed and we are managing active tasks - set an early publish time
          // at the current time + repartitionTransitionDuration.
          // This allows time for the stream to start writing to the new partitions after repartitioning.
          // For Kinesis ingestion, this cooldown time is particularly useful, lowering the possibility of
          // the new shards being empty, which can cause issues presently
          // (see https://github.com/apache/druid/issues/7600)
          earlyStopTime = DateTimes.nowUtc().plus(tuningConfig.getRepartitionTransitionDuration());
          log.info(
              "Previous partition set [%s] has changed to [%s] - requesting that tasks stop after [%s] at [%s]",
              previousPartitionIds, partitionIds, tuningConfig.getRepartitionTransitionDuration(), earlyStopTime
          );
          break;
        }
      }
    }

    return true;
  }

  /**
   * gets mapping of partitions in stream to their latest offsets.
   */
  public Map<PartitionIdType, SequenceOffsetType> getLatestSequencesFromStream()
  {
    return new HashMap<>();
  }

  /**
   * Converts a map with string keys from BoundedStreamConfig to a properly typed map.
   * The BoundedStreamConfig uses {@code Map<?, ?>} which Jackson deserializes as {@code Map<String, Object>}.
   * This method converts string keys to partition IDs and offset values to the appropriate types.
   *
   * @param rawMap the raw map from BoundedStreamConfig
   * @return a map with properly typed partition IDs and sequence offsets
   */
  private Map<PartitionIdType, SequenceOffsetType> convertBoundedConfigMap(Map<?, ?> rawMap)
  {
    Map<PartitionIdType, SequenceOffsetType> result = new HashMap<>();
    for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
      PartitionIdType partition = createPartitionIdFromString(entry.getKey().toString());
      SequenceOffsetType offset = createSequenceOffsetFromObject(entry.getValue());
      result.put(partition, offset);
    }
    return result;
  }

  /**
   * Initialize partitionGroups from bounded config instead of from stream discovery.
   * This prevents the supervisor from trying to recreate tasks as they complete.
   * Only called when in bounded mode during supervisor startup.
   */
  private void initializeBoundedPartitionGroups()
  {
    if (!ioConfig.isBounded()) {
      return;
    }

    BoundedStreamConfig boundedConfig = ioConfig.getBoundedStreamConfig();
    Map<PartitionIdType, SequenceOffsetType> configuredPartitions =
        convertBoundedConfigMap(boundedConfig.getStartSequenceNumbers());

    for (PartitionIdType partition : configuredPartitions.keySet()) {
      int taskGroupId = getTaskGroupIdForPartition(partition);

      partitionGroups.computeIfAbsent(taskGroupId, k -> new HashSet<>()).add(partition);
      partitionIds.add(partition);
      partitionOffsets.put(partition, getNotSetMarker());

      log.info("Bounded mode: initialized partition[%s] in taskGroup[%d]", partition, taskGroupId);
    }

    assignRecordSupplierToPartitionIds();

    log.info(
        "Bounded mode: initialized [%d] partitions in [%d] task groups",
        configuredPartitions.size(),
        partitionGroups.size()
    );
  }

  private void assignRecordSupplierToPartitionIds()
  {
    recordSupplierLock.lock();
    try {
      final Set<StreamPartition<PartitionIdType>> partitions = partitionIds.stream()
                                                                           .map(partitionId -> new StreamPartition<>(
                                                                               ioConfig.getStream(),
                                                                               partitionId
                                                                           ))
                                                                           .collect(Collectors.toSet());
      if (!recordSupplier.getAssignment().containsAll(partitions)) {
        recordSupplier.assign(partitions);
        try {
          recordSupplier.seekToEarliest(partitions);
        }
        catch (InterruptedException e) {
          throw new RuntimeException(e);
        }
      }
    }
    finally {
      recordSupplierLock.unlock();
    }
  }

  /**
   * This method determines the set of expired partitions from the set of partitions currently returned by
   * the record supplier and the set of partitions previously tracked in the metadata.
   * <p>
   * It will mark the expired partitions in metadata and recompute the partition->task group mappings, updating
   * the metadata, the partitionIds list, and the partitionGroups mappings.
   *
   * @param storedPartitions                Set of partitions previously tracked, from the metadata store
   * @param newlyClosedPartitions           Set of partitions that are closed in the metadata store but still present in the
   *                                        current {@link #partitionIds}
   * @param activePartitionsIdsFromSupplier Set of partitions currently returned by the record supplier, but with
   *                                        any partitions that are closed/expired in the metadata store removed
   * @param previouslyExpiredPartitions     Set of partitions that are recorded as expired in the metadata store
   * @param partitionIdsFromSupplier        Set of partitions currently returned by the record supplier.
   */
  private void cleanupClosedAndExpiredPartitions(
      Set<PartitionIdType> storedPartitions,
      Set<PartitionIdType> newlyClosedPartitions,
      Set<PartitionIdType> activePartitionsIdsFromSupplier,
      Set<PartitionIdType> previouslyExpiredPartitions,
      Set<PartitionIdType> partitionIdsFromSupplier
  )
  {
    // If a partition was previously known (stored in metadata) but no longer appears in the list of partitions
    // provided by the record supplier, it has expired.
    Set<PartitionIdType> newlyExpiredPartitions = Sets.difference(storedPartitions, previouslyExpiredPartitions);
    newlyExpiredPartitions = Sets.difference(newlyExpiredPartitions, partitionIdsFromSupplier);

    if (!newlyExpiredPartitions.isEmpty()) {
      log.info("Detected newly expired partitions: " + newlyExpiredPartitions);

      // Mark partitions as expired in metadata
      @SuppressWarnings("unchecked")
      SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> currentMetadata =
          (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>)
              indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(supervisorId);

      SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> cleanedMetadata =
          createDataSourceMetadataWithExpiredPartitions(currentMetadata, newlyExpiredPartitions);

      log.info("New metadata after partition expiration: " + cleanedMetadata);

      validateMetadataPartitionExpiration(newlyExpiredPartitions, currentMetadata, cleanedMetadata);

      try {
        boolean success = indexerMetadataStorageCoordinator.resetDataSourceMetadata(supervisorId, cleanedMetadata);
        if (!success) {
          log.error("Failed to update datasource metadata[%s] with expired partitions removed", cleanedMetadata);
        }
      }
      catch (IOException ioe) {
        throw new RuntimeException(ioe);
      }
    }

    if (!newlyClosedPartitions.isEmpty()) {
      log.info("Detected newly closed partitions: " + newlyClosedPartitions);
    }

    // Partitions have been dropped
    if (!newlyClosedPartitions.isEmpty() || !newlyExpiredPartitions.isEmpty()) {
      // Compute new partition groups, only including partitions that are
      // still in partitionIdsFromSupplier and not closed
      Map<Integer, Set<PartitionIdType>> newPartitionGroups =
          recomputePartitionGroupsForExpiration(activePartitionsIdsFromSupplier);

      validatePartitionGroupReassignments(activePartitionsIdsFromSupplier, newPartitionGroups);

      log.info("New partition groups after removing closed and expired partitions: " + newPartitionGroups);

      partitionIds.clear();
      partitionIds.addAll(activePartitionsIdsFromSupplier);
      assignRecordSupplierToPartitionIds();

      for (Integer groupId : partitionGroups.keySet()) {
        if (newPartitionGroups.containsKey(groupId)) {
          partitionGroups.put(groupId, newPartitionGroups.get(groupId));
        } else {
          partitionGroups.put(groupId, new HashSet<>());
        }
      }
    }
  }

  /**
   * When partitions are removed due to expiration it may be necessary to recompute the partitionID -> groupID
   * mappings to ensure balanced distribution of partitions.
   * <p>
   * This function should return a copy of partitionGroups, using the provided availablePartitions as the list of
   * active partitions, reassigning partitions to different groups if necessary.
   * <p>
   * If a partition is not in availablePartitions, it should be filtered out of the new partition groups returned
   * by this method.
   *
   * @param availablePartitions
   * @return a remapped copy of partitionGroups, containing only the partitions in availablePartitions
   */
  protected Map<Integer, Set<PartitionIdType>> recomputePartitionGroupsForExpiration(
      Set<PartitionIdType> availablePartitions
  )
  {
    throw new UnsupportedOperationException("This supervisor type does not support partition expiration.");
  }

  /**
   * Some seekable stream systems such as Kinesis allow partitions to expire. When this occurs, the supervisor should
   * mark the expired partitions in the saved metadata. This method returns a copy of the current metadata
   * with any expired partitions marked with an implementation-specific offset value that represents the expired state.
   *
   * @param currentMetadata     The current DataSourceMetadata from metadata storage
   * @param expiredPartitionIds The set of expired partition IDs.
   * @return currentMetadata but with any expired partitions removed.
   */
  protected SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> createDataSourceMetadataWithExpiredPartitions(
      SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> currentMetadata,
      Set<PartitionIdType> expiredPartitionIds
  )
  {
    throw new UnsupportedOperationException("This supervisor type does not support partition expiration.");
  }

  /**
   * Perform a sanity check on the datasource metadata returned by
   * {@link #createDataSourceMetadataWithExpiredPartitions}.
   * <p>
   * Specifically, we check that the cleaned metadata's partitions are a subset of the original metadata's partitions,
   * that newly expired partitions are marked as expired, and that none of the offsets for the non-expired partitions
   * have changed.
   *
   * @param oldMetadata     metadata containing expired partitions.
   * @param cleanedMetadata new metadata without expired partitions, generated by the subclass
   */
  private void validateMetadataPartitionExpiration(
      Set<PartitionIdType> newlyExpiredPartitions,
      SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> oldMetadata,
      SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> cleanedMetadata
  )
  {
    Map<PartitionIdType, SequenceOffsetType> oldPartitionSeqNos = oldMetadata.getSeekableStreamSequenceNumbers()
                                                                             .getPartitionSequenceNumberMap();

    Map<PartitionIdType, SequenceOffsetType> cleanedPartitionSeqNos = cleanedMetadata.getSeekableStreamSequenceNumbers()
                                                                                     .getPartitionSequenceNumberMap();

    for (Entry<PartitionIdType, SequenceOffsetType> cleanedPartitionSeqNo : cleanedPartitionSeqNos.entrySet()) {
      if (!oldPartitionSeqNos.containsKey(cleanedPartitionSeqNo.getKey())) {
        // cleaning the expired partitions added a partition somehow
        throw new IAE(
            "Cleaned partition map [%s] contains unexpected partition ID [%s], original partition map: [%s]",
            cleanedPartitionSeqNos,
            cleanedPartitionSeqNo.getKey(),
            oldPartitionSeqNos
        );
      }

      SequenceOffsetType oldOffset = oldPartitionSeqNos.get(cleanedPartitionSeqNo.getKey());
      if (newlyExpiredPartitions.contains(cleanedPartitionSeqNo.getKey())) {
        // this is a newly expired partition, check that we did actually mark it as expired
        if (!isShardExpirationMarker(cleanedPartitionSeqNo.getValue())) {
          throw new IAE(
              "Newly expired partition [%] was not marked as expired in the cleaned partition map [%s], original partition map: [%s]",
              cleanedPartitionSeqNo.getKey(),
              cleanedPartitionSeqNos,
              oldPartitionSeqNos
          );
        }
      } else if (!oldOffset.equals(cleanedPartitionSeqNo.getValue())) {
        // this is not an expired shard, check that the offset did not change
        throw new IAE(
            "Cleaned partition map [%s] has offset mismatch for partition ID [%s], original partition map: [%s]",
            cleanedPartitionSeqNos,
            cleanedPartitionSeqNo.getKey(),
            oldPartitionSeqNos
        );
      }
    }
  }

  /**
   * Perform a sanity check on the new partition groups returned by
   * {@link #recomputePartitionGroupsForExpiration}.
   * <p>
   * Specifically, we check that the new partition groups' partitions are a subset of the original groups' partitions,
   * and that none of the offsets for the non-expired partitions have changed.
   *
   * @param newPartitionGroups new metadata without expired partitions, generated by the subclass
   */
  private void validatePartitionGroupReassignments(
      Set<PartitionIdType> activePartitionsIdsFromSupplier,
      Map<Integer, Set<PartitionIdType>> newPartitionGroups
  )
  {
    for (Set<PartitionIdType> newGroup : newPartitionGroups.values()) {
      for (PartitionIdType partitionInNewGroup : newGroup) {
        if (!activePartitionsIdsFromSupplier.contains(partitionInNewGroup)) {
          // recomputing the groups without the expired partitions added an unknown partition somehow
          throw new IAE(
              "Recomputed partition groups [%s] contains unexpected partition ID [%s], old partition groups: [%s]",
              newPartitionGroups,
              partitionInNewGroup,
              partitionGroups
          );
        }
      }
    }
  }

  private void updateTaskStatus() throws ExecutionException, InterruptedException
  {
    final List<ListenableFuture<Boolean>> futures = new ArrayList<>();
    final List<String> futureTaskIds = new ArrayList<>();

    // update status (and startTime if unknown) of current tasks in activelyReadingTaskGroups
    for (TaskGroup group : activelyReadingTaskGroups.values()) {
      for (Entry<String, TaskData> entry : group.tasks.entrySet()) {
        final String taskId = entry.getKey();
        final TaskData taskData = entry.getValue();

        if (taskData.startTime == null) {
          futureTaskIds.add(taskId);
          futures.add(
              Futures.transform(
                  taskClient.getStartTimeAsync(taskId), new Function<>()
                  {
                    @Override
                    public Boolean apply(@Nullable DateTime startTime)
                    {
                      if (startTime == null) {
                        return false;
                      }

                      taskData.startTime = startTime;
                      long millisRemaining = ioConfig.getTaskDuration().getMillis() -
                                             (System.currentTimeMillis() - taskData.startTime.getMillis());
                      if (millisRemaining > 0) {
                        scheduledExec.schedule(
                            buildRunTask(),
                            millisRemaining + MAX_RUN_FREQUENCY_MILLIS,
                            TimeUnit.MILLISECONDS
                        );
                      }

                      return true;
                    }
                  }, workerExec
              )
          );
        }

        taskData.status = taskStorage.getStatus(taskId).get();
      }
    }

    // update status of pending completion tasks in pendingCompletionTaskGroups
    for (List<TaskGroup> taskGroups : pendingCompletionTaskGroups.values()) {
      for (TaskGroup group : taskGroups) {
        for (Entry<String, TaskData> entry : group.tasks.entrySet()) {
          entry.getValue().status = taskStorage.getStatus(entry.getKey()).get();
        }
      }
    }

    final List<Either<Throwable, Boolean>> results = coalesceAndAwait(futures);
    for (int i = 0; i < results.size(); i++) {
      // Ignore return value; but kill tasks that failed to return anything at all.
      if (results.get(i).isError()) {
        String taskId = futureTaskIds.get(i);
        log.noStackTrace().warn(results.get(i).error(), "Killing task[%s] as it failed to return start time.", taskId);
        killTask(taskId, "Failed to return start time: %s", results.get(i).error().getMessage());
      }
    }
  }

  /**
   * Checks the duration of {@link #activelyReadingTaskGroups}, requests them
   * to checkpoint themselves if they have exceeded the specified run duration
   * or if early stop has been requested. If checkpoint is successful, the
   * {@link #partitionOffsets} are updated and checkpointed tasks are moved to
   * {@link #pendingCompletionTaskGroups}.
   */
  private void checkTaskDuration() throws ExecutionException, InterruptedException
  {
    final List<ListenableFuture<Map<PartitionIdType, SequenceOffsetType>>> futures = new ArrayList<>();
    final List<Integer> futureGroupIds = new ArrayList<>();

    final boolean stopTasksEarly;
    if (earlyStopTime != null && !earlyStopTime.isAfterNow()) {
      log.info("Early stop requested for supervisor[%s], signalling tasks to complete.", supervisorId);
      earlyStopTime = null;
      stopTasksEarly = true;
    } else {
      stopTasksEarly = false;
    }

    final AtomicInteger numStoppedTasks = new AtomicInteger();
    final AtomicBoolean hasTaskRolloverStarted = new AtomicBoolean(false);
    // Sort task groups by start time to prioritize early termination of earlier groups, then iterate for processing
    activelyReadingTaskGroups.entrySet().stream().sorted(
            Comparator.comparingLong(
                taskGroupEntry -> computeEarliestTaskStartTime(taskGroupEntry.getValue()).getMillis()
            )
    )
        .forEach(entry -> {
          Integer groupId = entry.getKey();
          TaskGroup group = entry.getValue();

          final DateTime earliestTaskStart = computeEarliestTaskStartTime(group);
          final Duration runDuration = Duration.millis(DateTimes.nowUtc().getMillis() - earliestTaskStart.getMillis());
          if (stopTasksEarly || group.getHandoffEarly()) {
            // If handoffEarly has been set, stop tasks irrespective of stopTaskCount
            log.info(
                "Stopping taskGroup[%d] early after running for duration[%s].",
                groupId, runDuration
            );
            futureGroupIds.add(groupId);
            futures.add(checkpointTaskGroup(group, true));
            if (group.getHandoffEarly()) {
              numStoppedTasks.getAndIncrement();
            }
            if (stopTasksEarly) {
              hasTaskRolloverStarted.set(true);
            }
          } else if (earliestTaskStart.plus(ioConfig.getTaskDuration()).isBeforeNow()) {
            // Stop this task group if it has run longer than the configured duration
            // and the pending task groups are less than the configured stop task count.
            int numPendingCompletionTaskGroups = pendingCompletionTaskGroups.values().stream()
                                                                            .mapToInt(List::size).sum();
            if (numPendingCompletionTaskGroups + numStoppedTasks.get() < ioConfig.getMaxAllowedStops()) {
              log.info(
                  "Stopping taskGroup[%d] as it has already run for duration[%s], configured task duration[%s].",
                  groupId, runDuration, ioConfig.getTaskDuration()
              );
              futureGroupIds.add(groupId);
              futures.add(checkpointTaskGroup(group, true));
              numStoppedTasks.getAndIncrement();
              hasTaskRolloverStarted.set(true);
            }
          }
        });

    List<Either<Throwable, Map<PartitionIdType, SequenceOffsetType>>> results = coalesceAndAwait(futures);
    for (int j = 0; j < results.size(); j++) {
      Integer groupId = futureGroupIds.get(j);
      TaskGroup group = activelyReadingTaskGroups.get(groupId);

      if (results.get(j).isValue() && results.get(j).valueOrThrow() != null) {
        Map<PartitionIdType, SequenceOffsetType> endOffsets = results.get(j).valueOrThrow();
        // set a timeout and put this group in pendingCompletionTaskGroups so that it can be monitored for completion
        group.completionTimeout = DateTimes.nowUtc().plus(ioConfig.getCompletionTimeout());
        pendingCompletionTaskGroups.computeIfAbsent(groupId, k -> new CopyOnWriteArrayList<>()).add(group);

        boolean endOffsetsAreInvalid = false;
        for (Entry<PartitionIdType, SequenceOffsetType> entry : endOffsets.entrySet()) {
          if (entry.getValue().equals(getEndOfPartitionMarker())) {
            log.info(
                "Got end-of-partition(EOS) marker for partition[%s] in checkTaskDuration, not updating partition offset.",
                entry.getKey()
            );
            endOffsetsAreInvalid = true;
          }
        }

        // set endOffsets as the next startOffsets
        // If we received invalid endOffset values, we clear the known offset to refetch the last committed offset
        // from metadata. If any endOffset values are invalid, we treat the entire set as invalid as a safety measure.
        if (!endOffsetsAreInvalid) {
          partitionOffsets.putAll(endOffsets);
        } else {
          for (Entry<PartitionIdType, SequenceOffsetType> entry : endOffsets.entrySet()) {
            partitionOffsets.put(entry.getKey(), getNotSetMarker());
          }
        }
      } else {
        for (String id : group.taskIds()) {
          killTask(
              id,
              "All tasks in group[%s] failed to transition to publishing state",
              groupId
          );
        }
        // clear partitionGroups, so that latest sequences from db is used as start sequences not the stale ones
        // if tasks did some successful incremental handoffs
        for (PartitionIdType partitionId : group.startingSequences.keySet()) {
          partitionOffsets.put(partitionId, getNotSetMarker());
        }
      }

      // remove this task group from the list of current task groups now that it has been handled
      activelyReadingTaskGroups.remove(groupId);
    }

    // If rollover has started, check if scaling needs to be done
    if (numStoppedTasks.get() > 0 && hasTaskRolloverStarted.get()) {
      maybeScaleDuringTaskRollover();
    }
  }

  /**
   * Scales up or down the number of tasks during a task rollover, if applicable.
   * <p>
   * This method is invoked to determine whether a task count adjustment is needed
   * during a task rollover based on the recommendations from the task auto-scaler.
   */
  @VisibleForTesting
  void maybeScaleDuringTaskRollover()
  {
    if (taskAutoScaler == null) {
      // Do nothing
    } else {
      log.info("Computing optimal taskCount for supervisor[%s] during rollover.", supervisorId);
      final int currentTaskCount = getCurrentTaskCount();
      final int rolloverTaskCount = taskAutoScaler.computeTaskCountForRollover();
      if (rolloverTaskCount > 0 && rolloverTaskCount != currentTaskCount) {
        log.info(
            "Updating taskCount for supervisor[%s] from [%d] to [%d] during rollover.",
            supervisorId, currentTaskCount, rolloverTaskCount
        );
        handleDynamicAllocationTasksNotice(
            () -> rolloverTaskCount,
            () -> {},
            true
        );
      } else if (rolloverTaskCount != SupervisorTaskAutoScaler.CANNOT_COMPUTE) {
        // Reset last scale time even if taskCount is not being changed.
        // Otherwise, we might have a scaling event right after the task rollover.
        dynamicTriggerLastScaleRunTime = System.currentTimeMillis();
      }
    }
  }

  private DateTime computeEarliestTaskStartTime(TaskGroup group)
  {
    return group.tasks.values().stream()
                      .filter(taskData -> taskData.startTime != null)
                      .map(taskData -> taskData.startTime)
                      .min(DateTime::compareTo)
                      .orElse(DateTimes.nowUtc());
  }

  private ListenableFuture<Map<PartitionIdType, SequenceOffsetType>> checkpointTaskGroup(
      final TaskGroup taskGroup,
      final boolean finalize
  )
  {
    if (finalize) {
      // 1) Check if any task completed (in which case we're done) and kill unassigned tasks
      Iterator<Entry<String, TaskData>> i = taskGroup.tasks.entrySet().iterator();
      while (i.hasNext()) {
        Entry<String, TaskData> taskEntry = i.next();
        String taskId = taskEntry.getKey();
        TaskData task = taskEntry.getValue();

        if (task.status != null) {
          if (task.status.isSuccess()) {
            // If any task in this group has already completed, stop the rest of the tasks in the group and return.
            // This will cause us to create a new set of tasks next cycle that will start from the sequences in
            // metadata store (which will have advanced if we succeeded in publishing and will remain the same if
            // publishing failed and we need to re-ingest)
            stateManager.recordCompletedTaskState(TaskState.SUCCESS);
            return Futures.transform(
                stopTasksInGroup(taskGroup, "task[%s] succeeded in the taskGroup", task.status.getId()),
                new Function<Object, Map<PartitionIdType, SequenceOffsetType>>()
                {
                  @Nullable
                  @Override
                  public Map<PartitionIdType, SequenceOffsetType> apply(@Nullable Object input)
                  {
                    return null;
                  }
                },
                MoreExecutors.directExecutor()
            );
          }

          if (task.status.isRunnable()) {
            if (taskInfoProvider.getTaskLocation(taskId).equals(TaskLocation.unknown())) {
              killTask(taskId, "Killing task [%s] which hasn't been assigned to a worker", taskId);
              taskGroup.removeTask(i, taskId);
            }
          }
        }
      }
    }

    // 2) Pause running tasks
    final List<ListenableFuture<Map<PartitionIdType, SequenceOffsetType>>> pauseFutures = new ArrayList<>();
    final List<String> pauseTaskIds = ImmutableList.copyOf(taskGroup.taskIds());
    for (final String taskId : pauseTaskIds) {
      pauseFutures.add(taskClient.pauseAsync(taskId));
    }

    return Futures.transformAsync(
        FutureUtils.coalesce(pauseFutures),
        new AsyncFunction<>()
        {
          @Override
          public ListenableFuture<Map<PartitionIdType, SequenceOffsetType>> apply(List<Either<Throwable, Map<PartitionIdType, SequenceOffsetType>>> input)
          {
            // 3) Build a map of the highest sequence read by any task in the group for each partition
            final Map<PartitionIdType, SequenceOffsetType> endOffsets = new HashMap<>();
            final Set<String> publishingTaskIds = new HashSet<>();
            for (int i = 0; i < input.size(); i++) {
              final String taskId = pauseTaskIds.get(i);

              if (input.get(i).isError() && input.get(i).error() instanceof TaskPublishingException) {
                // The task finished reading on its own (e.g. all its shards were closed) and is publishing. Killing it
                // would interrupt the publish, so leave it to complete like any task in pendingCompletionTaskGroups.
                log.info("Task[%s] in taskGroup[%d] is already publishing, letting it finish.", taskId, taskGroup.groupId);
                publishingTaskIds.add(taskId);
              } else if (input.get(i).isError()) {
                // Get the exception
                final Throwable pauseException = input.get(i).error();
                stateManager.recordThrowableEvent(pauseException);

                killTask(
                    taskId,
                    "An exception occurred while waiting for task [%s] to pause: [%s]",
                    taskId,
                    pauseException
                );
                taskGroup.removeTask(taskId);

              } else if (input.get(i).valueOrThrow() == null || input.get(i).valueOrThrow().isEmpty()) {
                killTask(taskId, "Task [%s] returned empty offsets after pause", taskId);
                taskGroup.removeTask(taskId);
              } else { // otherwise build a map of the highest sequences seen
                for (Entry<PartitionIdType, SequenceOffsetType> sequence : input.get(i).valueOrThrow().entrySet()) {
                  if (!endOffsets.containsKey(sequence.getKey())
                      || makeSequenceNumber(endOffsets.get(sequence.getKey())).compareTo(
                      makeSequenceNumber(sequence.getValue())) < 0) {
                    endOffsets.put(sequence.getKey(), sequence.getValue());
                  }
                }
              }
            }

            // 4) Set the end sequences for each task to the values from step 3 and resume the tasks. All the tasks should
            //    finish reading and start publishing within a short period, depending on how in sync the tasks were.
            final List<ListenableFuture<Boolean>> setEndOffsetFutures = new ArrayList<>();
            final List<String> setEndOffsetTaskIds = ImmutableList.copyOf(
                Sets.difference(taskGroup.taskIds(), publishingTaskIds)
            );

            // Publishing tasks may commit offsets beyond endOffsets, so on final rollover make checkTaskDuration
            // refetch from metadata. Intermediate checkpoints keep the actual offsets, which the group records.
            final Map<PartitionIdType, SequenceOffsetType> groupEndOffsets = finalize && !publishingTaskIds.isEmpty()
                ? withEndOfPartitionMarkers(endOffsets, taskGroup)
                : endOffsets;

            if (setEndOffsetTaskIds.isEmpty()) {
              if (!publishingTaskIds.isEmpty()) {
                return Futures.immediateFuture(groupEndOffsets);
              }
              log.info("All tasks in taskGroup [%d] have failed, tasks will be re-created", taskGroup.groupId);
              return Futures.immediateFuture(null);
            }

            if (endOffsets.equals(taskGroup.checkpointSequences.lastEntry().getValue())) {
              log.warn(
                  "Checkpoint[%s] is same as the start sequences[%s] of latest sequence for the taskGroup[%d].",
                  endOffsets,
                  taskGroup.checkpointSequences.lastEntry().getValue(),
                  taskGroup.groupId
              );
            }

            log.info(
                "Setting endOffsets for tasks in taskGroup[%d] to [%s]",
                taskGroup.groupId, endOffsets
            );
            for (final String taskId : setEndOffsetTaskIds) {
              setEndOffsetFutures.add(taskClient.setEndOffsetsAsync(taskId, endOffsets, finalize));
            }

            return Futures.transform(
                FutureUtils.coalesce(setEndOffsetFutures),
                results -> {
                  try {
                    for (int i = 0; i < results.size(); i++) {
                      if (results.get(i).isValue() && Boolean.valueOf(true).equals(results.get(i).valueOrThrow())) {
                        log.info("Successfully set endOffsets for task[%s] and resumed it", setEndOffsetTaskIds.get(i));
                      } else {
                        String taskId = setEndOffsetTaskIds.get(i);
                        killTask(taskId, "Failed to set end offsets, killing task");
                        taskGroup.removeTask(taskId);
                      }
                    }
                  }
                  catch (Exception e) {
                    log.error("An exception occurred while setting end offsets: [%s]", e.getMessage());
                    throw new RuntimeException(e);
                  }

                  if (taskGroup.tasks.isEmpty()) {
                    log.info("All tasks in taskGroup[%d] have failed, tasks will be re-created", taskGroup.groupId);
                    return null;
                  }

                  return groupEndOffsets;
                },
                workerExec
            );
          }
        },
        workerExec
    );
  }

  /**
   * Marks every partition of the group with the end-of-partition marker, so that {@link #checkTaskDuration} refetches
   * the next start offsets from metadata once the publishing task has committed, instead of using stale offsets.
   */
  private Map<PartitionIdType, SequenceOffsetType> withEndOfPartitionMarkers(
      Map<PartitionIdType, SequenceOffsetType> endOffsets,
      TaskGroup taskGroup
  )
  {
    final Map<PartitionIdType, SequenceOffsetType> result = new HashMap<>(endOffsets);
    for (PartitionIdType partition : taskGroup.startingSequences.keySet()) {
      result.put(partition, getEndOfPartitionMarker());
    }
    return result;
  }

  private ListenableFuture<Void> stopTasksInGroup(
      @Nullable TaskGroup taskGroup,
      String stopReasonFormat,
      Object... args
  )
  {
    if (taskGroup == null) {
      return Futures.immediateFuture(null);
    }

    log.info(
        "Stopping all tasks in taskGroup[%s] because [%s].",
        taskGroup.groupId,
        StringUtils.format(stopReasonFormat, args)
    );

    final List<ListenableFuture<Void>> futures = new ArrayList<>();
    for (Entry<String, TaskData> entry : taskGroup.tasks.entrySet()) {
      final String taskId = entry.getKey();
      final TaskData taskData = entry.getValue();
      if (taskData.status == null) {
        killTask(taskId, "Killing task since task status is not known to supervisor");
      } else if (!taskData.status.isComplete()) {
        futures.add(stopTask(taskId, false));
      }
    }

    return FutureUtils.transform(FutureUtils.coalesce(futures), xs -> null);
  }

  private void checkPendingCompletionTasks()
      throws ExecutionException, InterruptedException
  {
    List<ListenableFuture<Void>> futures = new ArrayList<>();
    // Groups in all the lists that will not publish their segments
    final List<TaskGroup> failedGroups = new ArrayList<>();
    // Groups in all the lists that are no longer pending completion
    final Set<TaskGroup> toRemove = new LinkedHashSet<>();

    for (Entry<Integer, CopyOnWriteArrayList<TaskGroup>> pendingGroupList : pendingCompletionTaskGroups.entrySet()) {

      Integer groupId = pendingGroupList.getKey();
      CopyOnWriteArrayList<TaskGroup> taskGroupList = pendingGroupList.getValue();

      for (TaskGroup group : taskGroupList) {
        boolean foundSuccess = false, entireTaskGroupFailed = false;

        Iterator<Entry<String, TaskData>> iTask = group.tasks.entrySet().iterator();
        while (iTask.hasNext()) {
          final Entry<String, TaskData> entry = iTask.next();
          final String taskId = entry.getKey();
          final TaskData taskData = entry.getValue();

          Preconditions.checkNotNull(taskData.status, "Task[%s] has null status", taskId);

          if (taskData.status.isFailure()) {
            stateManager.recordCompletedTaskState(TaskState.FAILED);
            group.removeTask(iTask, taskId); // remove failed task
            if (group.tasks.isEmpty()) {
              // if all tasks in the group have failed, just nuke all task groups with this partition set and restart
              entireTaskGroupFailed = true;
              break;
            }
          }

          if (taskData.status.isSuccess()) {
            // If one of the pending completion tasks was successful, stop the rest of the tasks in the group as
            // we no longer need them to publish their segment.
            log.info("Task[%s] completed successfully, stopping tasks[%s]", taskId, group.taskIds());
            stateManager.recordCompletedTaskState(TaskState.SUCCESS);
            futures.add(
                stopTasksInGroup(group, "Task [%s] completed successfully, stopping tasks %s", taskId, group.taskIds())
            );
            foundSuccess = true;
            toRemove.add(group); // remove the TaskGroup from the list of pending completion task groups
            break; // skip iterating the rest of the tasks in this group as they've all been stopped now
          }
        }

        if ((!foundSuccess && group.completionTimeout.isBeforeNow()) || entireTaskGroupFailed) {
          if (entireTaskGroupFailed) {
            log.warn("All tasks in taskGroup[%d] failed to publish, killing all tasks for these partitions", groupId);
          } else {
            log.makeAlert(
                "No task in [%s] for taskGroup[%d] succeeded before the completion timeout elapsed [%s]! "
                + "Check metrics and logs to see if the creation, publish or handoff"
                + " of any segment is taking longer than usual.",
                group.taskIds(),
                groupId,
                ioConfig.getCompletionTimeout()
            ).emit();
          }

          // kill all the tasks in this pending completion group
          killTasksInGroup(
              group,
              "No successful task in taskGroup[%d] within completion timeout",
              groupId
          );
          // record the group so the pending completion groups that started after it will also stop
          failedGroups.add(group);
          toRemove.add(group);
        }
      }
    }

    if (!failedGroups.isEmpty()) {
      // Stop the pending completion groups that wait for a failed group to publish. This must happen before
      // onCompleted(), which would otherwise let their tasks publish from the unpublished end offsets of the failed
      // group.
      stopPendingCompletionTaskGroupsStartedAfter(failedGroups, toRemove, futures);

      // reset partitions sequences for the failed and stopped groups so that they will be re-read from metadata
      // storage, and kill the actively reading task groups that started from their unpublished end offsets. This
      // must also happen before onCompleted(), which would otherwise let the tasks of those task groups publish.
      final Set<PartitionIdType> failedPartitions = new HashSet<>();
      final Set<Integer> failedGroupIds = new TreeSet<>();
      for (TaskGroup group : failedGroups) {
        failedPartitions.addAll(group.startingSequences.keySet());
        failedGroupIds.add(group.groupId);
      }
      resetPartitionsAndKillReadingTaskGroups(failedPartitions, failedGroupIds);
    }

    for (CopyOnWriteArrayList<TaskGroup> taskGroupList : pendingCompletionTaskGroups.values()) {
      taskGroupList.removeAll(toRemove);
    }
    toRemove.forEach(TaskGroup::onCompleted);

    // Ignore return value; just await.
    coalesceAndAwait(futures);
  }

  private void checkCurrentTaskState() throws ExecutionException, InterruptedException
  {
    Map<String, Task> activeTaskMap = getActiveTaskMap();

    List<ListenableFuture<Void>> futures = new ArrayList<>();
    Iterator<Entry<Integer, TaskGroup>> iTaskGroups = activelyReadingTaskGroups.entrySet().iterator();
    while (iTaskGroups.hasNext()) {
      Entry<Integer, TaskGroup> taskGroupEntry = iTaskGroups.next();
      Integer groupId = taskGroupEntry.getKey();
      TaskGroup taskGroup = taskGroupEntry.getValue();

      if (!isTaskPartitionSetCurrent(groupId, taskGroup.startingSequences.keySet())) {
        futures.add(stopTasksInGroup(taskGroup, "Task group partition selection has changed"));
        iTaskGroups.remove();
        continue;
      }

      // Iterate the list of known tasks in this group and:
      //   1) Kill any tasks which are not "current" (have the partitions, starting sequences, and minimumMessageTime
      //      & maximumMessageTime (if applicable) in [activelyReadingTaskGroups])
      //   2) Remove any tasks that have failed from the list
      //   3) If any task completed successfully, stop all the tasks in this group and move to the next group

      log.debug("taskGroup[%d] pre-pruning: %s.", groupId, taskGroup.taskIds());

      Iterator<Entry<String, TaskData>> iTasks = taskGroup.tasks.entrySet().iterator();
      while (iTasks.hasNext()) {
        Entry<String, TaskData> task = iTasks.next();
        String taskId = task.getKey();
        TaskData taskData = task.getValue();

        // stop and remove bad tasks from the task group
        if (!isTaskCurrent(groupId, taskId, activeTaskMap)) {
          log.info("Stopping task[%s] as it does not match the expected sequence range and ingestion spec.", taskId);
          futures.add(stopTask(taskId, false));
          taskGroup.removeTask(iTasks, taskId);
          continue;
        }

        Preconditions.checkNotNull(taskData.status, "Task[%s] has null status", taskId);

        // remove failed tasks
        if (taskData.status.isFailure()) {
          stateManager.recordCompletedTaskState(TaskState.FAILED);
          taskGroup.removeTask(iTasks, taskId);
          continue;
        }

        // check for successful tasks, and if we find one, stop all tasks in the group and remove the group so it can
        // be recreated with the next set of sequences
        if (taskData.status.isSuccess()) {
          stateManager.recordCompletedTaskState(TaskState.SUCCESS);
          futures.add(stopTasksInGroup(taskGroup, "task[%s] succeeded in the same taskGroup", taskData.status.getId()));
          iTaskGroups.remove();
          break;
        }
      }
      log.debug("After pruning, taskGroup[%d] has tasks[%s].", groupId, taskGroup.taskIds());
    }

    // Ignore return value; just await.
    coalesceAndAwait(futures);
  }

  private void checkIfStreamInactiveAndTurnSupervisorIdle()
  {
    if (!idleConfig.isEnabled() || spec.isSuspended()) {
      return;
    }

    final long nowTime = DateTimes.nowUtc().getMillis();
    // if it is the first run and there is no lag observed when compared to the offsets from metadata storage stay idle
    if (!stateManager.isAtLeastOneSuccessfulRun()) {
      // Set previous sequences to the current offsets in metadata store
      previousSequencesFromStream.clear();
      previousSequencesFromStream.putAll(getOffsetsFromMetadataStorage());

      // Force update partition lag since the reporting thread might not have run yet
      updatePartitionLagFromStream();
    }

    Map<PartitionIdType, SequenceOffsetType> latestSequencesFromStream = getLatestSequencesFromStream();
    final boolean idle;
    final long idleTime;
    if (previousSequencesFromStream.equals(latestSequencesFromStream)
        && computeTotalLag() == 0) {
      idleTime = nowTime - lastActiveTimeMillis;
      idle = true;
    } else {
      idleTime = 0L;
      lastActiveTimeMillis = nowTime;
      idle = false;
    }

    previousSequencesFromStream.clear();
    previousSequencesFromStream.putAll(latestSequencesFromStream);
    if (!idle) {
      stateManager.maybeSetState(SupervisorStateManager.BasicState.RUNNING);
    } else if (!stateManager.isIdle() && idleTime > idleConfig.getInactiveAfterMillis()) {
      log.info("Setting supervisor[%s] to state[%s]", supervisorId, SupervisorStateManager.BasicState.IDLE.name());
      stateManager.maybeSetState(SupervisorStateManager.BasicState.IDLE);
      if (stateManager.isIdle()) {
        log.info(
            "Successfully set supervisor[%s] to state[%s]",
            supervisorId,
            SupervisorStateManager.BasicState.IDLE.name()
        );
      }
    }
  }

  private long computeTotalLag()
  {
    LagStats lagStats = computeLagStats();
    return lagStats != null ? lagStats.getTotalLag() : 0;
  }

  /**
   * If the seekable stream system supported by this supervisor allows for partition expiration, expired partitions
   * should be removed from the starting offsets sent to the tasks.
   *
   * @param startingOffsets
   * @return startingOffsets with entries for expired partitions removed
   */
  protected Map<PartitionIdType, OrderedSequenceNumber<SequenceOffsetType>> filterExpiredPartitionsFromStartingOffsets(
      Map<PartitionIdType, OrderedSequenceNumber<SequenceOffsetType>> startingOffsets
  )
  {
    return startingOffsets;
  }

  private void createNewTasks() throws JsonProcessingException
  {
    // update the checkpoints in the taskGroup to latest ones so that new tasks do not read what is already published
    verifyAndMergeCheckpoints(
        activelyReadingTaskGroups.values()
                                 .stream()
                                 .filter(taskGroup -> taskGroup.tasks.size() < ioConfig.getReplicas())
                                 .collect(Collectors.toList())
    );

    // check that there is a current task group for each group of partitions in [partitionGroups]
    // Fetch metadata offsets once and collect all stale partitions across all groups before committing
    // any state changes. New TaskGroups are staged locally and only written to activelyReadingTaskGroups
    // if no reset is required, keeping state consistent: either all new groups are committed or none are.
    final Map<PartitionIdType, SequenceOffsetType> metadataOffsets = getOffsetsFromMetadataStorage();
    final Map<PartitionIdType, SequenceOffsetType> partitionsToReset = new HashMap<>();
    final Map<Integer, TaskGroup> newTaskGroups = new HashMap<>();
    for (Integer groupId : partitionGroups.keySet()) {
      if (!activelyReadingTaskGroups.containsKey(groupId)) {

        // In bounded mode, check if task group has completed before recreating
        if (ioConfig.isBounded() && hasTaskGroupReachedBoundedEnd(groupId)) {
          log.debug(
              "Bounded taskGroup[%d] has reached end offsets, skipping recreation",
              groupId
          );
          continue; // Skip creating new task group
        }

        log.info("Creating new taskGroup[%d] for partitions[%s].", groupId, partitionGroups.get(groupId));
        final DateTime minimumMessageTime;
        if (ioConfig.getLateMessageRejectionStartDateTime().isPresent()) {
          minimumMessageTime = ioConfig.getLateMessageRejectionStartDateTime().get();
        } else {
          minimumMessageTime = ioConfig.getLateMessageRejectionPeriod().isPresent()
                               ? DateTimes.nowUtc().minus(ioConfig.getLateMessageRejectionPeriod().get())
                               : null;
        }

        final DateTime maximumMessageTime = ioConfig.getEarlyMessageRejectionPeriod().isPresent()
                                            ? DateTimes.nowUtc()
                                                       .plus(ioConfig.getTaskDuration())
                                                       .plus(ioConfig.getEarlyMessageRejectionPeriod().get())
                                            : null;

        final Map<PartitionIdType, OrderedSequenceNumber<SequenceOffsetType>> unfilteredStartingOffsets =
            generateStartingSequencesForPartitionGroup(groupId, metadataOffsets, partitionsToReset);

        final Map<PartitionIdType, OrderedSequenceNumber<SequenceOffsetType>> startingOffsets;
        if (supportsPartitionExpiration()) {
          startingOffsets = filterExpiredPartitionsFromStartingOffsets(unfilteredStartingOffsets);
        } else {
          startingOffsets = unfilteredStartingOffsets;
        }

        ImmutableMap<PartitionIdType, SequenceOffsetType> simpleStartingOffsets = startingOffsets
            .entrySet()
            .stream()
            .filter(entry -> entry.getValue().get() != null)
            .collect(
                Collectors.collectingAndThen(
                    Collectors.toMap(Entry::getKey, entry -> entry.getValue().get()),
                    ImmutableMap::copyOf
                )
            );

        ImmutableMap<PartitionIdType, SequenceOffsetType> simpleUnfilteredStartingOffsets;
        if (supportsPartitionExpiration()) {
          simpleUnfilteredStartingOffsets = unfilteredStartingOffsets
              .entrySet()
              .stream()
              .filter(entry -> entry.getValue().get() != null)
              .collect(
                  Collectors.collectingAndThen(
                      Collectors.toMap(Entry::getKey, entry -> entry.getValue().get()),
                      ImmutableMap::copyOf
                  )
              );
        } else {
          simpleUnfilteredStartingOffsets = simpleStartingOffsets;
        }

        Set<PartitionIdType> exclusiveStartSequenceNumberPartitions;
        if (!useExclusiveStartingSequence) {
          exclusiveStartSequenceNumberPartitions = Collections.emptySet();
        } else {
          exclusiveStartSequenceNumberPartitions = startingOffsets
              .entrySet()
              .stream()
              .filter(x -> x.getValue().get() != null
                           && x.getValue().isExclusive())
              .map(Entry::getKey)
              .collect(Collectors.toSet());
        }

        // NEW: Extract end offsets for bounded mode
        ImmutableMap<PartitionIdType, SequenceOffsetType> endOffsets = null;
        if (ioConfig.isBounded()) {
          endOffsets = ImmutableMap.copyOf(getEndOffsetsForGroup(groupId));
        }

        log.info(
            "Initializing taskGroup[%d] with startingOffsets[%s] and endOffsets[%s]",
            groupId,
            simpleStartingOffsets,
            endOffsets
        );
        newTaskGroups.put(
            groupId,
            new TaskGroup(
                groupId,
                simpleStartingOffsets,
                simpleUnfilteredStartingOffsets,
                endOffsets,
                minimumMessageTime,
                maximumMessageTime,
                exclusiveStartSequenceNumberPartitions
            )
        );
      }
    }

    // If any partitions need a reset, issue a single batch reset.
    if (!partitionsToReset.isEmpty()) {
      resetInternal(createDataSourceMetaDataForReset(ioConfig.getStream(), partitionsToReset));
      throw new StreamException(
          new ISE(
              "Previous sequenceNumbers %s are no longer available - automatically resetting sequences",
              partitionsToReset
          )
      );
    }

    for (Entry<Integer, TaskGroup> entry : newTaskGroups.entrySet()) {
      log.info("Initializing taskGroup[%d] with startingOffsets[%s].", entry.getKey(), entry.getValue().startingSequences);
      activelyReadingTaskGroups.put(entry.getKey(), entry.getValue());
    }

    // iterate through all the current task groups and make sure each one has the desired number of replica tasks
    boolean createdTask = false;
    for (Entry<Integer, TaskGroup> entry : activelyReadingTaskGroups.entrySet()) {
      TaskGroup taskGroup = entry.getValue();
      Integer groupId = entry.getKey();

      if (taskGroup.startingSequences == null ||
          taskGroup.startingSequences.isEmpty() ||
          taskGroup.startingSequences.values().stream().allMatch(x -> x == null || isEndOfShard(x))) {
        log.debug("Nothing to read in any partition for taskGroup[%d], skipping task creation.", groupId);
        continue;
      }

      if (ioConfig.getReplicas() > taskGroup.tasks.size()) {
        // In bounded mode, do not top up replicas for a task group that has already reached its end offsets.
        // Otherwise, as completed replicas exit, this loop keeps recreating replacement replicas whose start
        // offsets are already at the bounded end, producing an endless churn of tasks that complete instantly.
        // This mirrors the completion guard on the task-group recreation path in this method. The bounded-end
        // check (a metadata-store lookup) is intentionally kept inside this branch so it only runs when a top-up
        // would otherwise happen, not for every active group on every run.
        if (ioConfig.isBounded() && hasTaskGroupReachedBoundedEnd(groupId)) {
          log.info(
              "Bounded taskGroup[%d] has reached end offsets, skipping replica top-up",
              groupId
          );
          continue;
        }
        log.info(
            "Number of tasks[%d] does not match configured numReplicas[%d] in taskGroup[%d], creating more tasks.",
            taskGroup.tasks.size(), ioConfig.getReplicas(), groupId
        );
        createTasksForGroup(groupId, ioConfig.getReplicas() - taskGroup.tasks.size());
        createdTask = true;
      }
    }

    if (createdTask && firstRunTime.isBeforeNow()) {
      // Schedule a run event after a short delay to update our internal data structures with the new tasks that were
      // just created. This is mainly for the benefit of the status API in situations where the run period is lengthy.
      scheduledExec.schedule(buildRunTask(), ioConfig.getStartDelay().getMillis(), TimeUnit.MILLISECONDS);
    }
  }

  private void addNotice(Notice notice)
  {
    log.debug("Adding notice [%s] to notices queue", notice.getClass().getName());
    notices.add(notice);
  }

  @VisibleForTesting
  public void moveTaskGroupToPendingCompletion(int taskGroupId)
  {
    final TaskGroup taskGroup = activelyReadingTaskGroups.remove(taskGroupId);
    if (taskGroup != null) {
      pendingCompletionTaskGroups.computeIfAbsent(taskGroupId, k -> new CopyOnWriteArrayList<>()).add(taskGroup);
    }
  }

  @VisibleForTesting
  public int getNoticesQueueSize()
  {
    return notices.size();
  }

  /**
   * Builds the starting sequence map for one partition group.
   *
   * <p>Stale partitions (whose stored offsets are no longer available) are added to
   * {@code partitionsToReset} instead of the result map. The caller is responsible for
   * issuing the single batch reset after all groups have been processed.
   *
   * @param metadataOffsets pre-fetched metadata offsets shared across all groups in this run
   * @param partitionsToReset accumulator for partitions that need to be reset; mutated in-place
   */
  private Map<PartitionIdType, OrderedSequenceNumber<SequenceOffsetType>> generateStartingSequencesForPartitionGroup(
      int groupId,
      Map<PartitionIdType, SequenceOffsetType> metadataOffsets,
      Map<PartitionIdType, SequenceOffsetType> partitionsToReset
  )
  {
    // Existing logic for both streaming and bounded mode
    ImmutableMap.Builder<PartitionIdType, OrderedSequenceNumber<SequenceOffsetType>> builder = ImmutableMap.builder();
    final DataSourceMetadata dataSourceMetadata = retrieveDataSourceMetadata();
    final BoundedStreamConfig metadataBoundedConfig = getBoundedConfigFromMetadata(dataSourceMetadata);

    for (PartitionIdType partitionId : partitionGroups.get(groupId)) {
      SequenceOffsetType sequence = partitionOffsets.get(partitionId);

      if (!getNotSetMarker().equals(sequence)) {
        // if we are given a startingOffset (set by a previous task group which is pending completion) then use it
        if (!isEndOfShard(sequence)) {
          builder.put(partitionId, makeSequenceNumber(sequence, useExclusiveStartSequenceNumberForNonFirstSequence()));
        }
      } else {
        // if we don't have a startingOffset (first run, or we had some previous failures and reset the sequences) then
        // get the sequence from metadata storage (if available) or Kafka/Kinesis (otherwise)
        OrderedSequenceNumber<SequenceOffsetType> offsetFromStorage = getOffsetFromStorageForPartition(
            partitionId,
            metadataOffsets,
            metadataBoundedConfig,
            partitionsToReset
        );

        if (offsetFromStorage != null) {
          builder.put(partitionId, offsetFromStorage);
        }
      }
    }
    return builder.build();
  }

  /**
   * Extracts BoundedStreamConfig from DataSourceMetadata if available.
   */
  @Nullable
  private BoundedStreamConfig getBoundedConfigFromMetadata(@Nullable DataSourceMetadata metadata)
  {
    if (metadata instanceof SeekableStreamDataSourceMetadata) {
      return ((SeekableStreamDataSourceMetadata<?, ?>) metadata).getBoundedStreamConfig();
    }
    return null;
  }

  /**
   * Queries the dataSource metadata table to see if there is a previous ending sequence for this partition. If it
   * doesn't find any data, it will retrieve the latest or earliest Kafka/Kinesis sequence depending on the
   * {@link SeekableStreamSupervisorIOConfig#useEarliestSequenceNumber}.
   *
   * When {@code resetOffsetAutomatically} is enabled and the stored offset is no longer available, the partition is
   * added to {@code partitionsToReset} and {@code null} is returned. The caller is responsible for performing the
   * batch reset after iterating all partitions.
   */
  @Nullable
  private OrderedSequenceNumber<SequenceOffsetType> getOffsetFromStorageForPartition(
      PartitionIdType partition,
      final Map<PartitionIdType, SequenceOffsetType> metadataOffsets,
      @Nullable final BoundedStreamConfig metadataBoundedConfig,
      final Map<PartitionIdType, SequenceOffsetType> partitionsToReset
  )
  {
    SequenceOffsetType sequence = metadataOffsets.get(partition);
    if (sequence != null) {
      // In bounded mode, check if the metadata's bounded config matches the current supervisor's config
      if (ioConfig.isBounded()) {
        BoundedStreamConfig currentBoundedConfig = ioConfig.getBoundedStreamConfig();

        // If configs don't match (or metadata has no config), throw exception
        if (!currentBoundedConfig.equals(metadataBoundedConfig)) {
          throw DruidException.forPersona(DruidException.Persona.ADMIN)
                              .ofCategory(DruidException.Category.INVALID_INPUT)
                              .build(
                                  "Bounded supervisor detected existing metadata from a different run. "
                                  + "Metadata bounded config [%s] does not match current config [%s]. "
                                  + "To start a new bounded ingestion, either: "
                                  + "(1) use the supervisor reset API to clear existing metadata, or "
                                  + "(2) use a different supervisor ID.",
                                  metadataBoundedConfig,
                                  currentBoundedConfig
                              );
        }
      }

      log.debug("Getting sequence [%s] from metadata storage for partition [%s]", sequence, partition);
      if (!taskTuningConfig.isSkipSequenceNumberAvailabilityCheck()) {
        if (!checkOffsetAvailability(partition, sequence)) {
          if (taskTuningConfig.isResetOffsetAutomatically()) {
            partitionsToReset.put(partition, sequence);
            return null;
          } else {
            throw new StreamException(
                new ISE(
                    "Previous sequenceNumber [%s] is no longer available for partition [%s]. You can clear the previous"
                    + " sequenceNumber and start reading from a valid message by using the supervisor's reset API.",
                    sequence,
                    partition
                )
            );
          }
        }
      }
      return makeSequenceNumber(sequence, useExclusiveStartSequenceNumberForNonFirstSequence());
    } else {
      // NEW: In bounded mode, if no checkpoint exists (task failed before first checkpoint),
      // fall back to bounded start offset
      if (ioConfig.isBounded()) {
        BoundedStreamConfig boundedConfig = ioConfig.getBoundedStreamConfig();
        Map<PartitionIdType, SequenceOffsetType> startOffsets =
            convertBoundedConfigMap(boundedConfig.getStartSequenceNumbers());
        SequenceOffsetType startOffset = startOffsets.get(partition);
        if (startOffset != null) {
          log.info(
              "Bounded mode: no checkpoint found for partition[%s], using configured start offset[%s]",
              partition,
              startOffset
          );
          return makeSequenceNumber(startOffset, false);
        }
      }

      boolean useEarliestSequenceNumber = ioConfig.isUseEarliestSequenceNumber();
      if (subsequentlyDiscoveredPartitions.contains(partition)) {
        log.info(
            "Overriding useEarliestSequenceNumber and starting from beginning of newly discovered partition [%s] (which is probably from a split or merge)",
            partition
        );
        useEarliestSequenceNumber = true;
      }

      sequence = getOffsetFromStreamForPartition(partition, useEarliestSequenceNumber);
      if (sequence == null) {
        throw new ISE("unable to fetch sequence number for partition[%s] from stream", partition);
      }
      log.debug("Getting sequence number [%s] for partition [%s]", sequence, partition);
      return makeSequenceNumber(sequence, false);
    }
  }

  public Map<PartitionIdType, SequenceOffsetType> getOffsetsFromMetadataStorage()
  {
    final DataSourceMetadata dataSourceMetadata = retrieveDataSourceMetadata();
    if (dataSourceMetadata instanceof SeekableStreamDataSourceMetadata
        && checkSourceMetadataMatch(dataSourceMetadata)) {
      @SuppressWarnings("unchecked")
      SeekableStreamSequenceNumbers<PartitionIdType, SequenceOffsetType> partitions = ((SeekableStreamDataSourceMetadata) dataSourceMetadata)
          .getSeekableStreamSequenceNumbers();
      if (partitions != null) {
        if (!ioConfig.getStream().equals(partitions.getStream())) {
          log.warn(
              "Topic/stream in metadata storage [%s] doesn't match spec topic/stream [%s], ignoring stored sequences",
              partitions.getStream(),
              ioConfig.getStream()
          );
          return Collections.emptyMap();
        } else if (partitions.getPartitionSequenceNumberMap() != null) {
          return partitions.getPartitionSequenceNumberMap();
        }
      }
    }

    return Collections.emptyMap();
  }

  /**
   * Check if all partitions in a task group have reached their bounded end offsets.
   * Used to determine if the task group completed successfully vs failed midway.
   *
   * @param groupId The task group ID to check
   * @return true if all partitions in the group have reached their end offsets, false otherwise
   */
  private boolean hasTaskGroupReachedBoundedEnd(int groupId)
  {
    Set<PartitionIdType> partitionsInGroup = partitionGroups.get(groupId);
    if (partitionsInGroup == null || partitionsInGroup.isEmpty()) {
      return false;
    }
    BoundedStreamConfig boundedConfig = ioConfig.getBoundedStreamConfig();
    Map<PartitionIdType, SequenceOffsetType> startOffsets =
        convertBoundedConfigMap(boundedConfig.getStartSequenceNumbers());
    Map<PartitionIdType, SequenceOffsetType> endOffsets =
        convertBoundedConfigMap(boundedConfig.getEndSequenceNumbers());

    // Check if all partitions have empty ranges.
    // Reversed ranges (start > end) return false so createNewTasks() runs and the task IO config
    // rejects the invalid range with a clear error, making the supervisor UNHEALTHY.
    // For exclusive end offsets (Kafka): start == end is a legitimate empty range.
    // For inclusive end offsets (Kinesis): start == end is one record, not empty.
    boolean allPartitionsEmptyRange = true;
    for (PartitionIdType partition : partitionsInGroup) {
      SequenceOffsetType start = startOffsets.get(partition);
      SequenceOffsetType end = endOffsets.get(partition);

      boolean startBeyondEnd = isOffsetAtOrBeyond(start, end) && !start.equals(end);
      if (startBeyondEnd) {
        return false;
      }

      boolean isEmpty = isEndOffsetExclusive() && start.equals(end);
      if (!isEmpty) {
        allPartitionsEmptyRange = false;
        break;
      }
    }

    if (allPartitionsEmptyRange) {
      log.warn(
          "TaskGroup[%d] has empty range for all partitions (start == end). "
          + "No work to do, marking as complete. Start: %s, End: %s",
          groupId,
          startOffsets,
          endOffsets
      );
      return true;
    }

    // Offsets from a prior bounded run with a different config must not count as completion evidence.
    BoundedStreamConfig metadataBoundedConfig = getBoundedConfigFromMetadata(retrieveDataSourceMetadata());
    if (!boundedConfig.equals(metadataBoundedConfig)) {
      return false;
    }
    Map<PartitionIdType, SequenceOffsetType> currentOffsets = getOffsetsFromMetadataStorage();

    log.info(
        "Bounded mode: checking completion for taskGroup[%d]. Current offsets from metadata: %s, End offsets: %s",
        groupId,
        currentOffsets,
        endOffsets
    );

    if (currentOffsets == null || currentOffsets.isEmpty()) {
      log.debug("No checkpointed offsets found, taskGroup[%d] has not completed", groupId);
      return false; // No progress yet, task hasn't completed
    }

    // Check if ALL partitions in this group have reached their end offsets
    for (PartitionIdType partition : partitionsInGroup) {
      SequenceOffsetType endOffset = endOffsets.get(partition);
      SequenceOffsetType currentOffset = currentOffsets.get(partition);

      if (currentOffset == null) {
        log.debug(
            "Partition[%s] in taskGroup[%d] has no checkpointed offset, not complete",
            partition,
            groupId
        );
        return false; // Partition hasn't started processing
      }

      if (!isOffsetAtOrBeyond(currentOffset, endOffset)) {
        log.debug(
            "Partition[%s] in taskGroup[%d] at offset[%s], has not reached end[%s]",
            partition,
            groupId,
            currentOffset,
            endOffset
        );
        return false; // This partition hasn't reached its end
      }
    }

    log.info(
        "All partitions in taskGroup[%d] have reached their end offsets",
        groupId
    );
    return true; // All partitions have reached their end offsets
  }

  /**
   * Get end offsets for all partitions in a task group from bounded config.
   */
  private Map<PartitionIdType, SequenceOffsetType> getEndOffsetsForGroup(int groupId)
  {
    BoundedStreamConfig boundedConfig = ioConfig.getBoundedStreamConfig();
    Map<PartitionIdType, SequenceOffsetType> endOffsets =
        convertBoundedConfigMap(boundedConfig.getEndSequenceNumbers());
    Set<PartitionIdType> partitionsInGroup = partitionGroups.get(groupId);

    if (partitionsInGroup == null) {
      return Collections.emptyMap();
    }

    return partitionsInGroup.stream()
        .filter(endOffsets::containsKey)
        .collect(Collectors.toMap(
            p -> p,
            endOffsets::get
        ));
  }

  /**
   * For bounded supervisors, we determine completion by checking if new tasks would be created.
   * In {@link #createNewTasks()}, bounded mode checks {@link #hasTaskGroupReachedBoundedEnd(int)} before creating tasks.
   * If that returns true (offsets reached), no new tasks are created.
   * So completion is: no active tasks, no pending tasks, and {@link #createNewTasks()} chose not to create any.
   *
   * @return true if all bounded work is complete, false otherwise
   */
  private boolean isBoundedWorkComplete()
  {
    if (!ioConfig.isBounded()) {
      return false;
    }

    // Check if task groups are empty (no tasks active or pending)
    boolean noActiveTasks = activelyReadingTaskGroups.isEmpty();
    boolean noPendingTasks = pendingCompletionTaskGroups.values().stream().allMatch(List::isEmpty);

    if (!noActiveTasks || !noPendingTasks) {
      return false;
    }
    // If hasTaskGroupReachedBoundedEnd() returns false for any group, createNewTasks()
    // will create tasks next iteration, so we're not complete.
    for (Integer groupId : partitionGroups.keySet()) {
      if (!hasTaskGroupReachedBoundedEnd(groupId)) {
        log.debug("TaskGroup[%d] has not reached bounded end, tasks will be recreated", groupId);
        return false;
      }
    }

    log.info("All bounded tasks completed for supervisor[%s]", supervisorId);
    return true;
  }

  /**
   * Handle bounded processing completion by shutting down the supervisor.
   * At this point, all task groups are already empty (verified by isBoundedWorkComplete),
   * so we just need to mark the supervisor as completed.
   */
  private void handleBoundedCompletion()
  {
    log.info("Bounded processing complete for supervisor[%s]. Marking as COMPLETED.", supervisorId);
    stateManager.maybeSetState(SupervisorStateManager.BasicState.COMPLETED);
  }

  protected DataSourceMetadata retrieveDataSourceMetadata()
  {
    return indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(supervisorId);
  }

  /**
   * Fetches the earliest or latest offset from the stream via the {@link RecordSupplier}
   */
  @Nullable
  private SequenceOffsetType getOffsetFromStreamForPartition(PartitionIdType partition, boolean useEarliestOffset)
  {
    recordSupplierLock.lock();
    try {
      StreamPartition<PartitionIdType> topicPartition = new StreamPartition<>(ioConfig.getStream(), partition);
      if (!recordSupplier.getAssignment().contains(topicPartition)) {
        // this shouldn't happen, but in case it does...
        throw new IllegalStateException("Record supplier does not match current known partitions");
      }

      return useEarliestOffset
             ? recordSupplier.getEarliestSequenceNumber(topicPartition)
             : recordSupplier.getLatestSequenceNumber(topicPartition);
    }
    finally {
      recordSupplierLock.unlock();
    }
  }

  private void createTasksForGroup(int groupId, int replicas)
      throws JsonProcessingException
  {

    TaskGroup group = activelyReadingTaskGroups.get(groupId);
    Map<PartitionIdType, SequenceOffsetType> startPartitions = group.startingSequences;
    Map<PartitionIdType, SequenceOffsetType> endPartitions = new HashMap<>();

    if (group.endSequences != null && !group.endSequences.isEmpty()) {
      // Bounded mode: use explicit end offsets from task group
      endPartitions.putAll(group.endSequences);
      log.info("Creating bounded tasks for taskGroup[%d] with endOffsets: %s", groupId, group.endSequences);
    } else {
      // Streaming mode: use exclusive end (effectively no end)
      for (PartitionIdType partition : startPartitions.keySet()) {
        endPartitions.put(partition, getEndOfPartitionMarker());
      }
    }

    Set<PartitionIdType> exclusiveStartSequenceNumberPartitions = activelyReadingTaskGroups
        .get(groupId)
        .exclusiveStartSequenceNumberPartitions;

    DateTime minimumMessageTime = group.minimumMessageTime;
    DateTime maximumMessageTime = group.maximumMessageTime;

    SeekableStreamIndexTaskIOConfig newIoConfig = createTaskIoConfig(
        groupId,
        startPartitions,
        endPartitions,
        group.baseSequenceName,
        minimumMessageTime,
        maximumMessageTime,
        exclusiveStartSequenceNumberPartitions,
        ioConfig
    );

    final List<Integer> unassignedServerPriorities = computeUnassignedServerPriorities(group, replicas);

    List<SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType>> taskList = createIndexTasks(
        replicas,
        group.baseSequenceName,
        sortingMapper,
        group.checkpointSequences,
        newIoConfig,
        taskTuningConfig,
        rowIngestionMetersFactory,
        unassignedServerPriorities
    );

    for (SeekableStreamIndexTask indexTask : taskList) {
      Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
      if (taskQueue.isPresent()) {
        try {
          taskQueue.get().add(indexTask);
        }
        catch (DruidException e) {
          stateManager.recordThrowableEvent(e);
          log.noStackTrace().error(e, "Tried to add task [%s] but encountered error", indexTask.getId());
        }
      } else {
        log.error("Failed to get task queue because I'm not the leader!");
      }
    }
  }

  /**
   * Computes the remaining unassigned server priorities for the given task group.
   *
   * @return the unassigned server priorities, or {@code null} if
   *         {@link SeekableStreamSupervisorIOConfig#getServerPriorityToReplicas()} is not configured
   */
  @Nullable
  public List<Integer> computeUnassignedServerPriorities(final TaskGroup group, final int replicas)
  {
    final Map<Integer, Integer> serverPriorityToReplicas = ioConfig.getServerPriorityToReplicas();
    if (serverPriorityToReplicas == null) {
      return null;
    }

    // Build the full list of all required priorities and sort them from highest to lowest priorities
    final List<Integer> allRequiredPriorities = new ArrayList<>();
    for (Map.Entry<Integer, Integer> entry : serverPriorityToReplicas.entrySet()) {
      for (int i = 0; i < entry.getValue(); i++) {
        allRequiredPriorities.add(entry.getKey());
      }
    }
    allRequiredPriorities.sort(Collections.reverseOrder());

    // Remove already assigned priorities
    final List<Integer> assignedPriorities = new ArrayList<>(group.taskIdToServerPriority.values());
    final List<Integer> unassignedServerPriorities = new ArrayList<>(allRequiredPriorities);
    for (Integer assigned : assignedPriorities) {
      unassignedServerPriorities.remove(assigned);
    }

    log.info(
        "Server priorities[%s] to be assigned for new tasks in taskGroupId[%d] with replicas[%d]. Task server priorities[%s] have already been assigned to tasks[%s].",
        unassignedServerPriorities, group.groupId, replicas, group.taskIdToServerPriority.values(), group.taskIds()
    );

    if (unassignedServerPriorities.size() < replicas) {
      // Sanity check: if this triggers, this suggests a bug as the invariant should already be validated in the ctr.
      throw DruidException.defensive(
          "Found unassignedServerPriorities[%s] of size[%d] < total replicas[%d] for taskGroupId[%d]. Task server priorities[%s] have already been assigned to tasks[%s].",
          unassignedServerPriorities, unassignedServerPriorities.size(), replicas, group.groupId, assignedPriorities, group.taskIds()
      );
    }
    return unassignedServerPriorities;
  }

  /**
   * monitoring method, fetches current partition offsets and lag in a background reporting thread
   */
  @VisibleForTesting
  public void updateCurrentAndLatestOffsets()
  {
    // if we aren't in a steady state, chill out for a bit, don't worry, we'll get called later, but if we aren't
    // healthy go ahead and try anyway to try if possible to provide insight into how much time is left to fix the
    // issue for cluster operators since this feeds the lag metrics
    if (stateManager.isIdle() || stateManager.isSteadyState() || !stateManager.isHealthy()) {
      final Stopwatch runTime = Stopwatch.createStarted();
      try {
        updateCurrentOffsets();
        updatePartitionLagFromStream();
        sequenceLastUpdated = DateTimes.nowUtc();
      }
      catch (Exception e) {
        log.warn(e, "Exception while getting current/latest sequences");
      }
      finally {
        emitUpdateOffsetsTime(runTime.millisElapsed());
      }
    }
  }

  private void updateCurrentOffsets() throws InterruptedException, ExecutionException
  {
    final List<ListenableFuture<Void>> futures = Stream.concat(
        activelyReadingTaskGroups.values().stream().flatMap(taskGroup -> taskGroup.tasks.entrySet().stream()),
        pendingCompletionTaskGroups.values()
                                   .stream()
                                   .flatMap(List::stream)
                                   .flatMap(taskGroup -> taskGroup.tasks.entrySet().stream())
    ).map(
        task -> Futures.transform(
            taskClient.getCurrentOffsetsAsync(task.getKey(), false),
            (Function<Map<PartitionIdType, SequenceOffsetType>, Void>) (currentSequences) -> {

              if (currentSequences != null && !currentSequences.isEmpty()) {
                task.getValue().currentSequences = currentSequences;
              }

              return null;
            },
            MoreExecutors.directExecutor()
        )
    ).collect(Collectors.toList());

    // Ignore return value; just await.
    coalesceAndAwait(futures);
  }

  public abstract void updatePartitionLagFromStream();

  /**
   * Gets 'lag' of currently processed offset behind latest offset as a measure of difference between offsets.
   */
  @Nullable
  protected abstract Map<PartitionIdType, Long> getPartitionRecordLag();

  /**
   * Gets 'lag' of currently processed offset behind latest offset as a measure of the difference in time inserted.
   */
  @Nullable
  protected abstract Map<PartitionIdType, Long> getPartitionTimeLag();

  /**
   * Gets highest current offsets of all the tasks (actively reading and publishing) for all partitions of the stream.
   * In case if no task is reading for a partition, returns offset stored in metadata storage for that partition.
   * In case of no active and publishing task groups, returns offsets stored in metadata storage.
   * Used to compute lag by comparing with latest offsets from stream for reporting and determining idleness.
   */
  protected Map<PartitionIdType, SequenceOffsetType> getHighestCurrentOffsets()
  {
    Map<PartitionIdType, SequenceOffsetType> offsetsFromMetadataStorage = getOffsetsFromMetadataStorage();
    if (!spec.isSuspended()) {
      if (!activelyReadingTaskGroups.isEmpty() || !pendingCompletionTaskGroups.isEmpty()) {
        Map<PartitionIdType, SequenceOffsetType> currentOffsets =
            Stream.concat(
                activelyReadingTaskGroups
                    .values()
                    .stream()
                    .flatMap(taskGroup -> taskGroup.tasks.entrySet().stream())
                    .flatMap(taskData -> taskData.getValue().currentSequences.entrySet().stream()),
                pendingCompletionTaskGroups
                    .values()
                    .stream()
                    .flatMap(taskGroups -> taskGroups.stream()
                                                     .flatMap(taskGroup -> taskGroup.tasks.entrySet().stream()))
                    .flatMap(taskData -> taskData.getValue().currentSequences.entrySet().stream())
            ).collect(Collectors.toMap(
                Entry::getKey,
                Entry::getValue,
                (v1, v2) -> makeSequenceNumber(v1).compareTo(makeSequenceNumber(v2)) > 0 ? v1 : v2
            ));

        partitionIds.forEach(partitionId -> currentOffsets.putIfAbsent(
            partitionId,
            offsetsFromMetadataStorage.get(partitionId)
        ));
        return currentOffsets;
      }
    }
    // if supervisor is suspended or is idle and nothing is running, use offsets in metadata, if exist
    return offsetsFromMetadataStorage;
  }

  private OrderedSequenceNumber<SequenceOffsetType> makeSequenceNumber(SequenceOffsetType seq)
  {
    return makeSequenceNumber(seq, false);
  }

  // exposed for testing for visibility into initialization state
  @VisibleForTesting
  public boolean isStarted()
  {
    return started;
  }

  // exposed for testing for visibility into initialization state
  @VisibleForTesting
  public boolean isLifecycleStarted()
  {
    return lifecycleStarted;
  }

  // exposed for testing for visibility into initialization state
  @VisibleForTesting
  public int getInitRetryCounter()
  {
    return initRetryCounter;
  }

  // exposed for testing to allow "bootstrap.servers" to be changed after supervisor is created
  @VisibleForTesting
  public SeekableStreamSupervisorIOConfig getIoConfig()
  {
    return ioConfig;
  }

  @Override
  public void checkpoint(int taskGroupId, DataSourceMetadata checkpointMetadata)
  {
    Preconditions.checkNotNull(checkpointMetadata, "checkpointMetadata");

    //noinspection unchecked
    final SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> seekableMetadata =
        (SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType>) checkpointMetadata;

    Preconditions.checkArgument(
        spec.getSpec().getIOConfig().getStream().equals(seekableMetadata.getSeekableStreamSequenceNumbers().getStream()),
        "Supervisor stream [%s] and stream in checkpoint [%s] does not match",
        spec.getSpec().getIOConfig().getStream(),
        seekableMetadata.getSeekableStreamSequenceNumbers().getStream()
    );
    Preconditions.checkArgument(
        seekableMetadata.getSeekableStreamSequenceNumbers() instanceof SeekableStreamStartSequenceNumbers,
        "checkpointMetadata must be SeekableStreamStartSequenceNumbers"
    );

    log.info("Checkpointing [%s] for taskGroup [%s]", checkpointMetadata, taskGroupId);
    addNotice(new CheckpointNotice(taskGroupId, seekableMetadata));
  }

  @VisibleForTesting
  public Map<String, Object> createBaseTaskContexts()
  {
    final Map<String, Object> contexts = new HashMap<>();
    if (spec.getContext() != null) {
      contexts.putAll(spec.getContext());
    }
    return contexts;
  }

  @VisibleForTesting
  public ConcurrentHashMap<Integer, Set<PartitionIdType>> getPartitionGroups()
  {
    return partitionGroups;
  }

  @VisibleForTesting
  public boolean isPartitionIdsEmpty()
  {
    return this.partitionIds.isEmpty();
  }

  public ConcurrentHashMap<PartitionIdType, SequenceOffsetType> getPartitionOffsets()
  {
    return partitionOffsets;
  }

  /**
   * Should never be called outside of tests.
   */
  @VisibleForTesting
  public void setPartitionIdsForTests(
      List<PartitionIdType> partitionIdsForTests
  )
  {
    partitionIds.clear();
    partitionIds.addAll(partitionIdsForTests);
  }

  /**
   * Get all active tasks either from memory or metadata store, if not cached.
   *
   * @return map from taskId to Task
   */
  private Map<String, Task> getActiveTaskMap()
  {
    final Optional<TaskQueue> taskQueue = taskMaster.getTaskQueue();
    if (taskQueue.isPresent()) {
      return taskQueue.get().getActiveTasksForDatasource(dataSource);
    } else {
      return CollectionUtils.toMap(
          taskStorage.getActiveTasksByDatasource(dataSource),
          Task::getId,
          task -> task
      );
    }
  }

  /**
   * creates a specific task IOConfig instance for Kafka/Kinesis
   *
   * @return specific instance of Kafka/Kinesis IOConfig
   */
  protected abstract SeekableStreamIndexTaskIOConfig createTaskIoConfig(
      int groupId,
      Map<PartitionIdType, SequenceOffsetType> startPartitions,
      Map<PartitionIdType, SequenceOffsetType> endPartitions,
      String baseSequenceName,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      Set<PartitionIdType> exclusiveStartSequenceNumberPartitions,
      SeekableStreamSupervisorIOConfig ioConfig
  );

  /**
   * Creates a list of {@link SeekableStreamIndexTask}s using the given {@code replicas} and
   * {@code serverPrioritiesToAssign} for each task, if it is non-null/non-empty.
   *
   * @return a list of {@link SeekableStreamIndexTask}s
   * @throws JsonProcessingException if task serialization fails
   */
  protected abstract List<SeekableStreamIndexTask<PartitionIdType, SequenceOffsetType, RecordType>> createIndexTasks(
      int replicas,
      String baseSequenceName,
      ObjectMapper sortingMapper,
      TreeMap<Integer, Map<PartitionIdType, SequenceOffsetType>> sequenceOffsets,
      SeekableStreamIndexTaskIOConfig taskIoConfig,
      SeekableStreamIndexTaskTuningConfig taskTuningConfig,
      RowIngestionMetersFactory rowIngestionMetersFactory,
      @Nullable List<Integer> serverPrioritiesToAssign
  ) throws JsonProcessingException;

  /**
   * Converts a string representation of a partition ID to the typed partition ID.
   * Used for deserializing bounded stream config where partition keys come as strings.
   *
   * @param partitionIdString string representation of partition ID
   * @return typed partition ID
   */
  protected abstract PartitionIdType createPartitionIdFromString(String partitionIdString);

  /**
   * Converts an object (typically Number) to the typed sequence offset.
   * Used for deserializing bounded stream config where offset values may come as Integer, Long, String, etc.
   * Jackson may deserialize numeric values as Integer if they fit, but implementations like Kafka need Long.
   *
   * @param offsetObj the offset object from deserialization
   * @return typed sequence offset
   */
  protected abstract SequenceOffsetType createSequenceOffsetFromObject(Object offsetObj);

  /**
   * calculates the taskgroup id that the given partition belongs to.
   * different between Kafka/Kinesis since Kinesis uses String as partition id
   *
   * @param partition partition id
   * @return taskgroup id
   */
  protected abstract int getTaskGroupIdForPartition(PartitionIdType partition);

  /**
   * checks if the passed in DataSourceMetadata is a specific instance
   * of [kafka/kinesis]DataSourceMetadata
   *
   * @param metadata datasource metadata
   * @return true if isInstance else false
   */
  protected abstract boolean checkSourceMetadataMatch(DataSourceMetadata metadata);

  /**
   * checks if the passed in Task is a specific instance of
   * [Kafka/Kinesis]IndexTask
   *
   * @param task task
   * @return true if isInstance else false
   */
  protected abstract boolean doesTaskMatchSupervisor(Task task);

  /**
   * creates a specific instance of kafka/kinesis datasource metadata. Only used for reset.
   *
   * @param stream stream name
   * @param map    partitionId -> sequence
   * @return specific instance of datasource metadata
   */
  public abstract SeekableStreamDataSourceMetadata<PartitionIdType, SequenceOffsetType> createDataSourceMetaDataForReset(
      String stream,
      Map<PartitionIdType, SequenceOffsetType> map
  );

  /**
   * wraps the passed in SequenceOffsetType sequence number into a {@link OrderedSequenceNumber} object
   * to facilitate comparison and accomodate exclusive starting sequennce in kinesis
   *
   * @return specific instance of [Kafka/Kinesis]OrderedSequenceNumber
   */
  protected abstract OrderedSequenceNumber<SequenceOffsetType> makeSequenceNumber(
      SequenceOffsetType seq,
      boolean isExclusive
  );

  /**
   * default implementation, schedules periodic fetch of latest offsets and {@link #emitLag} reporting for Kafka and Kinesis
   * and periodic reporting of {@link #emitNoticesQueueSize} for various data sources.
   */
  protected void scheduleReporting(ScheduledExecutorService reportingExec)
  {
    final SeekableStreamSupervisorIOConfig ioConfig = spec.getSpec().getIOConfig();
    final SeekableStreamSupervisorTuningConfig tuningConfig = spec.getSpec().getTuningConfig();
    // Lag is collected with fixed delay instead of fixed rate as lag collection can involve calling external
    // services and with fixed delay, a cooling buffer is guaranteed between successive calls
    ScheduledExecutors.scheduleWithFixedDelay(
        reportingExec,
        Duration.millis(ioConfig.getStartDelay().getMillis() + INITIAL_GET_OFFSET_DELAY_MILLIS),
        Duration.millis(Math.max(
            tuningConfig.getOffsetFetchPeriod().getMillis(), MINIMUM_GET_OFFSET_PERIOD_MILLIS
        )),
        this::updateCurrentAndLatestOffsets
    );

    ScheduledExecutors.scheduleAtFixedRate(
        reportingExec,
        Duration.millis(ioConfig.getStartDelay().getMillis() + INITIAL_EMIT_LAG_METRIC_DELAY_MILLIS),
        Duration.millis(spec.getMonitorSchedulerConfig().getEmissionDuration().getMillis()),
        this::emitLag
    );
    ScheduledExecutors.scheduleAtFixedRate(
        reportingExec,
        Duration.millis(ioConfig.getStartDelay().getMillis() + INITIAL_EMIT_LAG_METRIC_DELAY_MILLIS),
        Duration.millis(spec.getMonitorSchedulerConfig().getEmissionDuration().getMillis()),
        this::emitNoticesQueueSize
    );
  }

  /**
   * Calculates record lag per partition using the current offsets from tasks.
   *
   * @return Map from partition ID to record lag.
   * @see #getPartitionRecordLag
   */
  protected abstract Map<PartitionIdType, Long> getRecordLagPerPartition(
      Map<PartitionIdType, SequenceOffsetType> currentOffsets
  );

  /**
   * Calculates time lag per partition using the current offsets from tasks.
   *
   * @return Map from partition ID to time lag.
   * @see #getPartitionTimeLag
   */
  protected abstract Map<PartitionIdType, Long> getTimeLagPerPartition(
      Map<PartitionIdType, SequenceOffsetType> currentOffsets
  );

  /**
   * returns an instance of a specific Kinesis/Kafka recordSupplier
   *
   * @return specific instance of Kafka/Kinesis RecordSupplier
   */
  protected abstract RecordSupplier<PartitionIdType, SequenceOffsetType, RecordType> setupRecordSupplier();

  /**
   * creates a specific instance of Kafka/Kinesis Supervisor Report Payload
   *
   * @return specific instance of Kafka/Kinesis Supervisor Report Payload
   */
  protected abstract SeekableStreamSupervisorReportPayload<PartitionIdType, SequenceOffsetType> createReportPayload(
      int numPartitions,
      boolean includeOffsets
  );

  /**
   * checks if offset from metadata storage is still valid
   *
   * @return true if still valid else false
   */
  private boolean checkOffsetAvailability(
      @NotNull PartitionIdType partition,
      @NotNull SequenceOffsetType offsetFromMetadata
  )
  {
    StreamPartition<PartitionIdType> streamPartition = StreamPartition.of(ioConfig.getStream(), partition);
    OrderedSequenceNumber<SequenceOffsetType> sequenceNumber = makeSequenceNumber(offsetFromMetadata);
    recordSupplierLock.lock();
    try {
      if (!recordSupplier.getAssignment().contains(streamPartition)) {
        // this shouldn't happen, but in case it does...
        throw new IllegalStateException("Record supplier does not match current known partitions");
      }
      return recordSupplier.isOffsetAvailable(streamPartition, sequenceNumber);
    }
    finally {
      recordSupplierLock.unlock();
    }
  }

  /**
   * Whether this supervisor is in a {@link SupervisorStateManager.BasicState#STOPPING} state.
   */
  private boolean isStopping()
  {
    return stateManager.getSupervisorState().getBasicState().equals(SupervisorStateManager.BasicState.STOPPING);
  }

  /**
   * Call {@link FutureUtils#coalesce} on the provided list, and wait for the result.
   */
  private <T> List<Either<Throwable, T>> coalesceAndAwait(final List<ListenableFuture<T>> futures)
      throws ExecutionException, InterruptedException
  {
    return FutureUtils.get(FutureUtils.coalesce(futures), true);
  }

  protected void emitNoticeProcessTime(String noticeType, long timeInMillis)
  {
    try {
      emitter.emit(
          ServiceMetricEvent.builder()
                            .setDimension("noticeType", noticeType)
                            .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                            .setDimension(DruidMetrics.DATASOURCE, dataSource)
                            .setDimensionIfNotNull(DruidMetrics.TAGS, spec.getContextValue(DruidMetrics.TAGS))
                            .setMetric("ingest/notices/time", timeInMillis)
      );
    }
    catch (Exception e) {
      log.warn(e, "Unable to emit notices process time");
    }
  }

  private void emitUpdateOffsetsTime(long timeInMillis)
  {
    try {
      emitter.emit(
          ServiceMetricEvent.builder()
                            .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                            .setDimension(DruidMetrics.DATASOURCE, dataSource)
                            .setDimensionIfNotNull(DruidMetrics.TAGS, spec.getContextValue(DruidMetrics.TAGS))
                            .setMetric(StringUtils.format("ingest/%s/fetchOffsets/time", spec.getType()), timeInMillis)
      );
    }
    catch (Exception e) {
      log.warn(e, "Unable to emit updateOffsets time");
    }
  }

  protected void emitNoticesQueueSize()
  {
    if (spec.isSuspended()) {
      // don't emit metrics if supervisor is suspended
      return;
    }
    try {
      emitter.emit(
          ServiceMetricEvent.builder()
                            .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                            .setDimension(DruidMetrics.DATASOURCE, dataSource)
                            .setDimensionIfNotNull(DruidMetrics.TAGS, spec.getContextValue(DruidMetrics.TAGS))
                            .setMetric("ingest/notices/queueSize", getNoticesQueueSize())
      );
    }
    catch (Exception e) {
      log.warn(e, "Unable to emit notices queue size");
    }
  }

  private ServiceMetricEvent.Builder getMetricBuilder()
  {
    return ServiceMetricEvent
        .builder()
        .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
        .setDimension(DruidMetrics.DATASOURCE, dataSource)
        .setDimension(DruidMetrics.STREAM, getIoConfig().getStream())
        .setDimensionIfNotNull(DruidMetrics.TAGS, spec.getContextValue(DruidMetrics.TAGS));
  }

  protected void emitLag()
  {
    SupervisorStateManager.State basicState = stateManager.getSupervisorState().getBasicState();
    boolean unhealthySupervisorOrTasks = SupervisorStateManager.BasicState.UNHEALTHY_TASKS.equals(basicState)
                                         || SupervisorStateManager.BasicState.UNHEALTHY_SUPERVISOR.equals(basicState);

    if (spec.isSuspended() || !(stateManager.isSteadyState() || stateManager.isIdle() || unhealthySupervisorOrTasks)) {
      // Don't emit metrics if the supervisor is suspended. Also,
      // to emit metrics, the state must be in {healthy steady state, idle or UNHEALTHY_TASKS or UNHEALTHY_SUPERVISOR}
      // (lag should still be available in the status report)
      return;
    }
    try {
      Map<PartitionIdType, Long> partitionRecordLags = getPartitionRecordLag();
      Map<PartitionIdType, Long> partitionTimeLags = getPartitionTimeLag();

      if (partitionRecordLags == null && partitionTimeLags == null) {
        throw new ISE("Latest offsets have not been fetched");
      }
      final String type = spec.getType();

      BiConsumer<Map<PartitionIdType, Long>, String> emitFn = (partitionLags, suffix) -> {
        if (partitionLags == null) {
          return;
        }

        // Try emitting lag even with stale metrics provided that none of the partitions has negative lag
        final long staleMillis = sequenceLastUpdated == null
                                 ? 0
                                 : DateTimes.nowUtc().getMillis()
                                   - (tuningConfig.getOffsetFetchPeriod().getMillis() + sequenceLastUpdated.getMillis());
        if (staleMillis > 0 && partitionLags.values().stream().anyMatch(x -> x < 0)) {
          // Log at most once every twenty supervisor runs to reduce noise in the logs
          if ((staleMillis / getIoConfig().getPeriod().getMillis()) % 20 == 0) {
            log.warn("Lag is negative and will not be emitted because topic offsets have become stale. "
                     + "This will not impact data processing. "
                     + "Offsets may become stale because of connectivity issues.");
          }
          return;
        }

        final LagStats lagStats = aggregatePartitionLags(partitionLags);
        Map<String, Object> metricTags = spec.getContextValue(DruidMetrics.TAGS);
        for (Map.Entry<PartitionIdType, Long> entry : partitionLags.entrySet()) {
          emitter.emit(
              ServiceMetricEvent.builder()
                                .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                                .setDimension(DruidMetrics.DATASOURCE, dataSource)
                                .setDimension(DruidMetrics.STREAM, getIoConfig().getStream())
                                .setDimension(DruidMetrics.PARTITION, entry.getKey())
                                .setDimensionIfNotNull(DruidMetrics.TAGS, metricTags)
                                .setMetric(
                                    StringUtils.format("ingest/%s/partitionLag%s", type, suffix),
                                    entry.getValue()
                                )
          );
        }
        emitter.emit(
            ServiceMetricEvent.builder()
                              .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                              .setDimension(DruidMetrics.DATASOURCE, dataSource)
                              .setDimension(DruidMetrics.STREAM, getIoConfig().getStream())
                              .setDimensionIfNotNull(DruidMetrics.TAGS, metricTags)
                              .setMetric(StringUtils.format("ingest/%s/lag%s", type, suffix), lagStats.getTotalLag())
        );
        emitter.emit(
            ServiceMetricEvent.builder()
                              .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                              .setDimension(DruidMetrics.DATASOURCE, dataSource)
                              .setDimension(DruidMetrics.STREAM, getIoConfig().getStream())
                              .setDimensionIfNotNull(DruidMetrics.TAGS, metricTags)
                              .setMetric(StringUtils.format("ingest/%s/maxLag%s", type, suffix), lagStats.getMaxLag())
        );
        emitter.emit(
            ServiceMetricEvent.builder()
                              .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                              .setDimension(DruidMetrics.DATASOURCE, dataSource)
                              .setDimension(DruidMetrics.STREAM, getIoConfig().getStream())
                              .setDimensionIfNotNull(DruidMetrics.TAGS, metricTags)
                              .setMetric(StringUtils.format("ingest/%s/avgLag%s", type, suffix), lagStats.getAvgLag())
        );
      };

      // this should probably really be /count or /records or something.. but keeping like this for backwards compat
      emitFn.accept(partitionRecordLags, "");
      emitFn.accept(partitionTimeLags, "/time");
    }
    catch (Exception e) {
      log.warn(e, "Unable to compute lag");
    }
  }


  /**
   * This method computes maxLag, totalLag and avgLag
   *
   * @param partitionLags lags per partition
   */
  protected LagStats aggregatePartitionLags(Map<PartitionIdType, Long> partitionLags)
  {
    return spec.getSpec().getIOConfig().getLagAggregator().aggregate(partitionLags);
  }

  /**
   * a special sequence number that is used to indicate that the sequence offset
   * for a particular partition has not yet been calculated by the supervisor. When
   * the not_set marker is read by the supervisor, it will first attempt to restore it
   * from metadata storage, if that fails, from the Kafka/Kinesis
   *
   * @return sequence offset that represets NOT_SET
   */
  protected abstract SequenceOffsetType getNotSetMarker();

  /**
   * returns the logical maximum number for a Kafka partition or Kinesis shard. This is
   * used to set the initial endoffsets when creating a new task, since we don't know
   * what sequence offsets to read to initially
   *
   * @return end of partition sequence offset
   */
  protected abstract SequenceOffsetType getEndOfPartitionMarker();

  /**
   * checks if seqNum marks the end of a Kinesis shard. This indicates that the shard is closed. Used by Kinesis only.
   */
  protected abstract boolean isEndOfShard(SequenceOffsetType seqNum);

  /**
   * checks if seqNum marks an expired Kinesis shard. Used by Kinesis only.
   */
  protected abstract boolean isShardExpirationMarker(SequenceOffsetType seqNum);

  /**
   * Compares if current offset has reached or exceeded the target offset.
   * Used to determine if a bounded task group has completed successfully.
   *
   * @param current Current offset from metadata storage
   * @param target Target end offset from bounded config
   * @return true if current >= target
   */
  protected abstract boolean isOffsetAtOrBeyond(SequenceOffsetType current, SequenceOffsetType target);

  /**
   * Returns true if the start sequence number should be exclusive for the non-first sequences for the whole partition.
   * For example, in Kinesis, the start offsets are inclusive for the first sequence, but exclusive for following
   * sequences. In Kafka, start offsets are always inclusive.
   */
  protected abstract boolean useExclusiveStartSequenceNumberForNonFirstSequence();

  /**
   * Returns true if end offsets are exclusive (like Kafka), false if inclusive (like Kinesis).
   * Used for bounded mode to correctly detect empty ranges: start == end is empty only if exclusive.
   */
  protected abstract boolean isEndOffsetExclusive();
}
