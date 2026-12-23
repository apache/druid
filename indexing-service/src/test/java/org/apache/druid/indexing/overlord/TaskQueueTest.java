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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Optional;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.common.guava.DSuppliers;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.HttpInputSource;
import org.apache.druid.data.input.impl.HttpInputSourceConfig;
import org.apache.druid.data.input.impl.NoopInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.WorkerNodeService;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.RunnerTaskState;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.common.TaskToolboxFactory;
import org.apache.druid.indexing.common.TimeChunkLock;
import org.apache.druid.indexing.common.actions.TaskActionClient;
import org.apache.druid.indexing.common.actions.TaskActionClientFactory;
import org.apache.druid.indexing.common.config.TaskStorageConfig;
import org.apache.druid.indexing.common.task.AbstractBatchIndexTask;
import org.apache.druid.indexing.common.task.IngestionTestBase;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.indexing.common.task.NoopTaskContextEnricher;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexIOConfig;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexIngestionSpec;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexSupervisorTask;
import org.apache.druid.indexing.common.task.batch.parallel.SinglePhaseParallelIndexTaskRunner;
import org.apache.druid.indexing.overlord.autoscaling.NoopProvisioningStrategy;
import org.apache.druid.indexing.overlord.config.DefaultTaskConfig;
import org.apache.druid.indexing.overlord.config.HttpRemoteTaskRunnerConfig;
import org.apache.druid.indexing.overlord.config.TaskLockConfig;
import org.apache.druid.indexing.overlord.config.TaskQueueConfig;
import org.apache.druid.indexing.overlord.hrtr.HttpRemoteTaskRunner;
import org.apache.druid.indexing.overlord.hrtr.HttpRemoteTaskRunnerTest;
import org.apache.druid.indexing.overlord.hrtr.WorkerHolder;
import org.apache.druid.indexing.overlord.setup.DefaultWorkerBehaviorConfig;
import org.apache.druid.indexing.seekablestream.TestSeekableStreamIndexTask;
import org.apache.druid.indexing.seekablestream.TestSeekableStreamIndexTaskIOConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateTest;
import org.apache.druid.indexing.test.TestIndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.worker.TaskAnnouncement;
import org.apache.druid.indexing.worker.Worker;
import org.apache.druid.indexing.worker.config.WorkerConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.core.Event;
import org.apache.druid.java.util.emitter.service.AlertEvent;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.metadata.DefaultPasswordProvider;
import org.apache.druid.metadata.DerbyMetadataStorageActionHandlerFactory;
import org.apache.druid.metadata.SQLMetadataConnector;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.coordinator.stats.CoordinatorRunStats;
import org.apache.druid.server.coordinator.stats.Dimension;
import org.apache.druid.server.coordinator.stats.RowKey;
import org.apache.druid.timeline.DataSegment;
import org.easymock.EasyMock;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TaskQueueTest extends IngestionTestBase
{
  private static final Granularity SEGMENT_GRANULARITY = Granularities.DAY;
  private static final String PERSIST_FAILED_METRIC = "task/status/persistFailed/count";
  private static final TaskLocation PERSISTENCE_TASK_LOCATION = TaskLocation.create("worker", 8100, 8300);

  private TaskActionClientFactory actionClientFactory;
  private TaskQueue taskQueue;
  private StubServiceEmitter serviceEmitter;
  private Map<String, Object> defaultTaskContext;
  private TaskStorage statusPersistenceStorage;
  private TaskRunner statusPersistenceRunner;

  @BeforeEach
  @Override
  public void setUpIngestionTestBase() throws IOException
  {
    super.setUpIngestionTestBase();
    serviceEmitter = new StubServiceEmitter();
    actionClientFactory = createActionClientFactory();
    defaultTaskContext = new HashMap<>();

    taskQueue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(3, null, null, null, null, null),
        new DefaultTaskConfig()
        {
          @Override
          public Map<String, Object> getContext()
          {
            return defaultTaskContext;
          }
        },
        getTaskStorage(),
        new SimpleTaskRunner(serviceEmitter),
        actionClientFactory,
        getLockbox(),
        serviceEmitter,
        getObjectMapper(),
        new NoopTaskContextEnricher()
    );
    taskQueue.setActive(true);
  }

  @Timeout(30)
  @Test
  public void testManageQueuedTasksReleaseLockWhenTaskIsNotReady() throws Exception
  {
    // task1 emulates a case when there is a task that was issued before task2 and acquired locks conflicting
    // to task2.
    final TestTask task1 = new TestTask("t1", Intervals.of("2021-01/P1M"));
    // Manually get locks for task1. task2 cannot be ready because of task1.
    prepareTaskForLocking(task1);
    Assertions.assertTrue(task1.isReady(actionClientFactory.create(task1)));

    final TestTask task2 = new TestTask("t2", Intervals.of("2021-01-31/P1M"));
    taskQueue.add(task2);
    taskQueue.manageQueuedTasks();
    Assertions.assertFalse(task2.isDone());
    Assertions.assertTrue(getLockbox().findLocksForTask(task2).isEmpty());

    // task3 can run because task2 is still blocked by task1.
    final TestTask task3 = new TestTask("t3", Intervals.of("2021-02-01/P1M"));
    taskQueue.add(task3);
    taskQueue.manageQueuedTasks();

    // Wait for task3 to exit.
    waitForTaskToExit(task3);

    Assertions.assertFalse(task2.isDone());
    Assertions.assertTrue(task3.isDone());
    Assertions.assertTrue(getLockbox().findLocksForTask(task2).isEmpty());

    // Shut down task1 and release its locks.
    shutdownTask(task1);

    // Now task2 should run.
    taskQueue.manageQueuedTasks();
    waitForTaskToExit(task2);
    Assertions.assertTrue(task2.isDone());

    // Sleep to allow all metrics to be emitted
    Thread.sleep(100);

    serviceEmitter.verifyEmitted("task/run/time", 2);
    verifySuccessfulTaskCount(taskQueue, 2);
    verifyFailedTaskCount(taskQueue, 0);

    final CoordinatorRunStats stats = taskQueue.getQueueStats();
    Assertions.assertEquals(2, stats.get(Stats.TaskQueue.HANDLED_STATUS_UPDATES));
    Assertions.assertEquals(0, stats.get(Stats.TaskQueue.STATUS_UPDATES_IN_QUEUE));
  }

  @Test
  public void testManageQueuedTasksDoesNothingWhenInactive() throws Exception
  {
    // Add a task to the queue while active
    final TestTask task = new TestTask("t1", Intervals.of("2021-01/P1M"));
    taskQueue.add(task);

    // Now set the queue to inactive (simulating stop())
    taskQueue.setActive(false);

    // Call manageQueuedTasks - it should exit early without starting the task
    taskQueue.manageQueuedTasks();

    // Verify task was NOT started (it should still be incomplete)
    Assertions.assertFalse(task.isDone());

    // Verify task is still in queue
    final Optional<TaskInfo> taskInfo = taskQueue.getActiveTaskInfo(task.getId());
    Assertions.assertTrue(taskInfo.isPresent());
    Assertions.assertEquals(TaskState.RUNNING, taskInfo.get().getStatus().getStatusCode());

    // Verify no metrics were emitted since no tasks were processed
    serviceEmitter.verifyNotEmitted("task/waiting/time");
    serviceEmitter.verifyNotEmitted("task/run/time");
  }


  @Test
  public void testShutdownReleasesTaskLock() throws Exception
  {
    // Create a Task and add it to the TaskQueue
    final TestTask task = new TestTask("t1", Intervals.of("2021-01/P1M"));
    taskQueue.add(task);

    // Acquire a lock for the Task
    getLockbox().lock(
        task,
        new TimeChunkLockRequest(TaskLockType.EXCLUSIVE, task, task.interval, null)
    );
    final List<TaskLock> locksForTask = getLockbox().findLocksForTask(task);
    Assertions.assertEquals(1, locksForTask.size());
    Assertions.assertEquals(task.interval, locksForTask.get(0).getInterval());

    // Verify that locks are removed on calling shutdown
    taskQueue.shutdown(task.getId(), "Shutdown Task test");
    Assertions.assertTrue(getLockbox().findLocksForTask(task).isEmpty());

    Optional<TaskStatus> statusOptional = getTaskStorage().getStatus(task.getId());
    Assertions.assertTrue(statusOptional.isPresent());
    Assertions.assertEquals(TaskState.FAILED, statusOptional.get().getStatusCode());
    Assertions.assertNotNull(statusOptional.get().getErrorMsg());
    Assertions.assertEquals("Shutdown Task test", statusOptional.get().getErrorMsg());
  }

  @Test
  public void testAddThrowsExceptionWhenQueueIsFull()
  {
    // Fill up the queue
    for (int i = 0; i < 3; ++i) {
      taskQueue.add(new TestTask("t_" + i, Intervals.of("2021-01/P1M")));
    }

    // Verify that adding another task throws an exception
    Assertions.assertThrows(
        DruidException.class,
        () -> taskQueue.add(new TestTask("tx", Intervals.of("2021-01/P1M")))
    );
  }

  @Test
  public void testAddThrowsExceptionWhenPayloadIsTooLarge()
  {
    HumanReadableBytes maxPayloadSize10Mib = HumanReadableBytes.valueOf(10 * 1024 * 1024);
    TaskQueue maxPayloadTaskQueue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(3, null, null, null, null, maxPayloadSize10Mib),
        new DefaultTaskConfig()
        {
          @Override
          public Map<String, Object> getContext()
          {
            return defaultTaskContext;
          }
        },
        getTaskStorage(),
        new SimpleTaskRunner(serviceEmitter),
        actionClientFactory,
        getLockbox(),
        serviceEmitter,
        getObjectMapper(),
        new NoopTaskContextEnricher()
    );
    maxPayloadTaskQueue.setActive(true);

    // 1 MB is not too large
    char[] context = new char[1024 * 1024];
    Arrays.fill(context, 'a');
    maxPayloadTaskQueue.add(
        new TestTask(
            "tx",
            Intervals.of("2021-01/P1M"),
            ImmutableMap.of(
                "contextKey", new String(context)
            )
        )
    );

    // 100 MB is too large
    char[] contextLarge = new char[100 * 1024 * 1024];
    Arrays.fill(contextLarge, 'a');

    Assertions.assertThrows(
        DruidException.class,
        () -> maxPayloadTaskQueue.add(
            new TestTask(
                "tx2",
                Intervals.of("2021-01/P1M"),
                ImmutableMap.of(
                    "contextKey", new String(contextLarge)
                )
            )
        )
    );

    // If no limit is set, don't throw anything
    taskQueue.add(
        new TestTask(
            "tx3",
            Intervals.of("2021-01/P1M"),
            ImmutableMap.of(
                "contextKey", new String(contextLarge)
            )
        )
    );
  }

  @Test
  public void testAddedTaskUsesLineageBasedSegmentAllocationByDefault()
  {
    final Task task = new TestTask("t1", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);

    final List<Task> tasks = taskQueue.getTasks();
    Assertions.assertEquals(1, tasks.size());
    final Task queuedTask = tasks.get(0);
    Assertions.assertTrue(
        Boolean.TRUE.equals(
            queuedTask.getContextValue(SinglePhaseParallelIndexTaskRunner.CTX_USE_LINEAGE_BASED_SEGMENT_ALLOCATION_KEY)
        )
    );
  }

  @Test
  public void testDefaultTaskContextOverrideDefaultLineageBasedSegmentAllocation()
  {
    defaultTaskContext.put(
        SinglePhaseParallelIndexTaskRunner.CTX_USE_LINEAGE_BASED_SEGMENT_ALLOCATION_KEY,
        false
    );
    final Task task = new TestTask("t1", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);
    final List<Task> tasks = taskQueue.getTasks();
    Assertions.assertEquals(1, tasks.size());
    final Task queuedTask = tasks.get(0);
    Assertions.assertFalse(
        Boolean.TRUE.equals(
            queuedTask.getContextValue(SinglePhaseParallelIndexTaskRunner.CTX_USE_LINEAGE_BASED_SEGMENT_ALLOCATION_KEY)
        )
    );
  }

  @Test
  public void testUserProvidedTaskContextOverrideDefaultLineageBasedSegmentAllocation()
  {
    final Task task = new TestTask(
        "t1",
        Intervals.of("2021-01-01/P1D"),
        ImmutableMap.of(
            SinglePhaseParallelIndexTaskRunner.CTX_USE_LINEAGE_BASED_SEGMENT_ALLOCATION_KEY,
            false
        )
    );
    taskQueue.add(task);
    final List<Task> tasks = taskQueue.getTasks();
    Assertions.assertEquals(1, tasks.size());
    final Task queuedTask = tasks.get(0);
    Assertions.assertFalse(
        Boolean.TRUE.equals(
            queuedTask.getContextValue(SinglePhaseParallelIndexTaskRunner.CTX_USE_LINEAGE_BASED_SEGMENT_ALLOCATION_KEY)
        )
    );
  }

  @Test
  public void testLockConfigTakePrecedenceThanDefaultTaskContext()
  {
    defaultTaskContext.put(Tasks.FORCE_TIME_CHUNK_LOCK_KEY, false);
    final Task task = new TestTask("t1", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);
    final List<Task> tasks = taskQueue.getTasks();
    Assertions.assertEquals(1, tasks.size());
    final Task queuedTask = tasks.get(0);
    Assertions.assertTrue(Boolean.TRUE.equals(queuedTask.getContextValue(Tasks.FORCE_TIME_CHUNK_LOCK_KEY)));
  }

  @Test
  public void testUserProvidedContextOverrideLockConfig()
  {
    final Task task = new TestTask(
        "t1",
        Intervals.of("2021-01-01/P1D"),
        ImmutableMap.of(
            Tasks.FORCE_TIME_CHUNK_LOCK_KEY,
            false
        )
    );
    taskQueue.add(task);
    final List<Task> tasks = taskQueue.getTasks();
    Assertions.assertEquals(1, tasks.size());
    final Task queuedTask = tasks.get(0);
    Assertions.assertFalse(Boolean.TRUE.equals(queuedTask.getContextValue(Tasks.FORCE_TIME_CHUNK_LOCK_KEY)));
  }

  @Test
  public void testExceptionInIsReadyFailsTask()
  {
    final String exceptionMsg = "isReady failure test";
    final Task task = new TestTask("t1", Intervals.of("2021-01-01/P1D"))
    {
      @Override
      public boolean isReady(TaskActionClient taskActionClient)
      {
        throw new RuntimeException(exceptionMsg);
      }
    };
    taskQueue.add(task);
    taskQueue.manageQueuedTasks();

    Optional<TaskStatus> statusOptional = getTaskStorage().getStatus(task.getId());
    Assertions.assertTrue(statusOptional.isPresent());
    Assertions.assertEquals(TaskState.FAILED, statusOptional.get().getStatusCode());
    Assertions.assertNotNull(statusOptional.get().getErrorMsg());
    Assertions.assertTrue(
        statusOptional.get().getErrorMsg().contains(exceptionMsg)
    );

    serviceEmitter.verifyEmitted("task/run/time", 1);
    verifySuccessfulTaskCount(taskQueue, 0);
    verifyFailedTaskCount(taskQueue, 1);

    final CoordinatorRunStats stats = taskQueue.getQueueStats();
    Assertions.assertEquals(0, stats.get(Stats.TaskQueue.HANDLED_STATUS_UPDATES));
    Assertions.assertEquals(0, stats.get(Stats.TaskQueue.STATUS_UPDATES_IN_QUEUE));
  }

  @Test
  public void testKilledTasksEmitRuntimeMetricWithHttpRemote() throws InterruptedException
  {
    final HttpRemoteTaskRunner taskRunner = createHttpRemoteTaskRunner();
    taskRunner.start();

    WorkerHolder workerHolder = EasyMock.createMock(WorkerHolder.class);
    EasyMock.expect(workerHolder.getWorker())
            .andReturn(new Worker("http", "worker", "127.0.0.1", 1, "v1", WorkerConfig.DEFAULT_CATEGORY))
            .anyTimes();
    workerHolder.incrementContinuouslyFailedTasksCount();
    EasyMock.expectLastCall();
    workerHolder.setLastCompletedTaskTime(EasyMock.anyObject());
    EasyMock.expect(workerHolder.getContinuouslyFailedTasksCount()).andReturn(1);
    EasyMock.replay(workerHolder);
    final TaskQueue taskQueue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(null, null, null, null, null, null),
        new DefaultTaskConfig(),
        getTaskStorage(),
        taskRunner,
        actionClientFactory,
        getLockbox(),
        serviceEmitter,
        getObjectMapper(),
        new NoopTaskContextEnricher()
    );
    taskQueue.setActive(true);
    final Task task = new TestTask("t1", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);
    taskQueue.manageQueuedTasks();

    // Announce the task and wait for it to start running
    final String taskId = task.getId();
    final TaskLocation taskLocation = TaskLocation.create("worker", 1, 2);
    taskRunner.taskAddedOrUpdated(
        TaskAnnouncement.create(task, TaskStatus.running(taskId), taskLocation),
        workerHolder
    );
    while (taskRunner.getRunnerTaskState(taskId) != RunnerTaskState.RUNNING) {
      Thread.sleep(100);
    }

    // Kill the task, send announcement and wait for TaskQueue to handle update
    taskQueue.shutdown(taskId, "shutdown");
    taskRunner.taskAddedOrUpdated(
        TaskAnnouncement.create(task, TaskStatus.failure(taskId, "shutdown on runner"), taskLocation),
        workerHolder
    );
    taskQueue.manageQueuedTasks();
    Thread.sleep(100);

    // Verify that metrics are emitted on receiving announcement
    serviceEmitter.verifyEmitted("task/run/time", Map.of(DruidMetrics.DESCRIPTION, "shutdown"), 1);
    verifySuccessfulTaskCount(taskQueue, 0);
    verifyFailedTaskCount(taskQueue, 1);

    final CoordinatorRunStats stats = taskQueue.getQueueStats();
    Assertions.assertEquals(1, stats.get(Stats.TaskQueue.HANDLED_STATUS_UPDATES));
    Assertions.assertEquals(0, stats.get(Stats.TaskQueue.STATUS_UPDATES_IN_QUEUE));
  }

  @Test
  public void testGetTaskStatus_successfulTask()
  {
    final TestTask task = new TestTask("successfulTask", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);

    // Active task: status should come from activeTasks map
    final Optional<TaskStatus> activeStatus = taskQueue.getTaskStatus(task.getId());
    Assertions.assertTrue(activeStatus.isPresent());
    Assertions.assertEquals(TaskState.RUNNING, activeStatus.get().getStatusCode());
    Assertions.assertEquals(task.getId(), activeStatus.get().getId());

    // Run the task so it completes
    taskQueue.manageQueuedTasks();
    waitForTaskToExit(task);

    final Optional<TaskStatus> completedStatus = taskQueue.getTaskStatus(task.getId());
    Assertions.assertTrue(completedStatus.isPresent());
    Assertions.assertEquals(TaskState.SUCCESS, completedStatus.get().getStatusCode());
  }

  @Test
  public void testGetTaskStatus_failedTask()
  {
    final TestTask task = new TestTask("failedTask", Intervals.of("2021-01-01/P1D"))
    {
      @Override
      public TaskStatus runTask(TaskToolbox toolbox)
      {
        super.done = true;
        return TaskStatus.failure(getId(), "intentional failure");
      }
    };
    taskQueue.add(task);
    taskQueue.manageQueuedTasks();
    waitForTaskToExit(task);

    final Optional<TaskStatus> failedStatus = taskQueue.getTaskStatus(task.getId());
    Assertions.assertTrue(failedStatus.isPresent());
    Assertions.assertEquals(TaskState.FAILED, failedStatus.get().getStatusCode());
    Assertions.assertEquals("intentional failure", failedStatus.get().getErrorMsg());
  }

  @Test
  public void testGetTaskStatus_unknownTask()
  {
    final Optional<TaskStatus> unknownStatus = taskQueue.getTaskStatus("unknownTask");
    Assertions.assertFalse(unknownStatus.isPresent());
  }

  @Test
  public void testGetActiveTaskRedactsPassword() throws JsonProcessingException
  {
    final String password = "AbCd_1234";
    final ObjectMapper mapper = getObjectMapper();

    final HttpInputSourceConfig httpInputSourceConfig = new HttpInputSourceConfig(Collections.singleton("http"), null);
    mapper.setInjectableValues(new InjectableValues.Std()
                                   .addValue(HttpInputSourceConfig.class, httpInputSourceConfig)
                                   .addValue(ObjectMapper.class, new DefaultObjectMapper())
    );

    final SQLMetadataConnector derbyConnector = derbyConnectorRule.getConnector();
    final TaskStorage taskStorage = new MetadataTaskStorage(
        derbyConnector,
        new TaskStorageConfig(null),
        new DerbyMetadataStorageActionHandlerFactory(
            derbyConnector,
            derbyConnectorRule.metadataTablesConfigSupplier().get(),
            mapper
        )
    );

    final TaskQueue taskQueue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(null, null, null, null, null, null),
        new DefaultTaskConfig(),
        taskStorage,
        EasyMock.createMock(HttpRemoteTaskRunner.class),
        createActionClientFactory(),
        new GlobalTaskLockbox(taskStorage, new TestIndexerMetadataStorageCoordinator()),
        new StubServiceEmitter("druid/overlord", "testHost"),
        mapper,
        new NoopTaskContextEnricher()
    );

    final DataSchema dataSchema =
        DataSchema.builder()
                  .withDataSource("DS")
                  .withTimestamp(TimestampSpec.DEFAULT)
                  .withDimensions(DimensionsSpec.builder().build())
                  .withGranularity(
                      new UniformGranularitySpec(Granularities.YEAR, Granularities.DAY, null)
                  )
                  .build();
    final ParallelIndexIOConfig ioConfig = new ParallelIndexIOConfig(
        new HttpInputSource(Collections.singletonList(URI.create("http://host.org")),
                            "user",
                            new DefaultPasswordProvider(password),
                            null,
                            null,
                            httpInputSourceConfig),
        new NoopInputFormat(),
        null,
        null
    );
    final ParallelIndexSupervisorTask taskWithPassword = new ParallelIndexSupervisorTask(
        "taskWithPassword",
        "taskWithPassword",
        null,
        new ParallelIndexIngestionSpec(
            dataSchema,
            ioConfig,
            null
        ),
        null,
        null,
        false
    );
    Assertions.assertTrue(mapper.writeValueAsString(taskWithPassword).contains(password));

    taskQueue.start();
    taskQueue.add(taskWithPassword);

    final Optional<Task> taskInStorage = taskStorage.getTask(taskWithPassword.getId());
    Assertions.assertTrue(taskInStorage.isPresent());
    final String taskInStorageAsString = mapper.writeValueAsString(taskInStorage.get());
    Assertions.assertFalse(taskInStorageAsString.contains(password));

    final Optional<Task> taskInQueue = taskQueue.getActiveTask(taskWithPassword.getId());
    Assertions.assertTrue(taskInQueue.isPresent());
    final String taskInQueueAsString = mapper.writeValueAsString(taskInQueue.get());
    Assertions.assertFalse(taskInQueueAsString.contains(password));

    Assertions.assertEquals(taskInStorageAsString, taskInQueueAsString);
  }

  @Test
  public void testTaskShutdownUpdatesTaskStatusInTaskQueue()
  {
    final String shutdownReason = "Test shutdown reason";
    final TaskStatus shutdownStatus = TaskStatus.failure("shutdown-test-task", shutdownReason);
    final TestTask task = new TestTask("shutdown-test-task", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);

    final Optional<TaskInfo> activeInfoOpt = taskQueue.getActiveTaskInfo(task.getId());
    Assertions.assertTrue(activeInfoOpt.isPresent());
    Assertions.assertEquals(TaskState.RUNNING, activeInfoOpt.get().getStatus().getStatusCode());

    taskQueue.shutdown(task.getId(), shutdownReason);

    final Optional<TaskInfo> afterShutdownInfoOpt = taskQueue.getActiveTaskInfo(task.getId());
    Assertions.assertTrue(afterShutdownInfoOpt.isPresent());
    Assertions.assertEquals(shutdownStatus, afterShutdownInfoOpt.get().getStatus());
    Assertions.assertEquals(shutdownStatus, getTaskStorage().getStatus(task.getId()).get());
  }

  @Test
  public void testTaskSuccessUpdatesTaskStatusInTaskQueue() throws Exception
  {
    final TaskStatus successStatus = TaskStatus.success("success-test-task");
    final TestTask task = new TestTask("success-test-task", Intervals.of("2021-01-01/P1D"));
    taskQueue.add(task);
    taskQueue.manageQueuedTasks();

    // ensure success callback has fired
    Thread.sleep(100);
    Assertions.assertTrue(task.isDone());

    final Optional<TaskInfo> activeInfoOpt = taskQueue.getActiveTaskInfo(task.getId());
    Assertions.assertTrue(activeInfoOpt.isPresent());
    Assertions.assertEquals(successStatus, activeInfoOpt.get().getStatus());
    Assertions.assertEquals(successStatus, getTaskStorage().getStatus(task.getId()).get());
  }

  @Test
  public void testTaskFailureUpdatesTaskStatusInTaskQueue() throws Exception
  {
    final TaskStatus failedStatus = TaskStatus.failure("failure-test-task", "error");
    final TestTask task = new TestTask("failure-test-task", Intervals.of("2021-01-01/P1D"))
    {
      @Override
      public TaskStatus runTask(TaskToolbox toolbox)
      {
        super.done = true;
        return failedStatus;
      }
    };

    taskQueue.add(task);
    taskQueue.manageQueuedTasks();

    // ensure failed callback has fired
    Thread.sleep(100);
    Assertions.assertTrue(task.isDone());

    final Optional<TaskInfo> activeInfoOpt = taskQueue.getActiveTaskInfo(task.getId());
    Assertions.assertTrue(activeInfoOpt.isPresent());
    Assertions.assertEquals(failedStatus, activeInfoOpt.get().getStatus());
    Assertions.assertEquals(failedStatus, getTaskStorage().getStatus(task.getId()).get());
  }

  @Test
  public void testTaskWaitingTimeMetricNotEmittedWhenTaskNotReady() throws Exception
  {
    // task1 acquires a lock that will block task2
    final TestTask task1 = new TestTask("t1", Intervals.of("2021-01/P1M"));
    prepareTaskForLocking(task1);
    Assertions.assertTrue(task1.isReady(actionClientFactory.create(task1)));

    // task2 will not be ready because of task1's lock
    final TestTask task2 = new TestTask("t2", Intervals.of("2021-01-31/P1M"));
    taskQueue.add(task2);
    taskQueue.manageQueuedTasks();

    Thread.sleep(100);

    // Verify that task/waiting/time was not emitted for task2 since it's not ready
    serviceEmitter.verifyNotEmitted("task/waiting/time");

    // Now release task1's lock
    shutdownTask(task1);

    // task2 should now be ready and run
    taskQueue.manageQueuedTasks();
    Thread.sleep(100);
    serviceEmitter.verifyEmitted("task/waiting/time", 1);
    serviceEmitter.verifyEmitted("task/run/time", 1);
  }

  @Test
  public void testTaskWaitingTimeMetricEmittedForMultipleTasks() throws Exception
  {
    final TestTask task1 = new TestTask("multi-wait-task-1", Intervals.of("2021-01-01/P1D"));
    final TestTask task2 = new TestTask("multi-wait-task-2", Intervals.of("2021-01-02/P1D"));
    final TestTask task3 = new TestTask("multi-wait-task-3", Intervals.of("2021-01-03/P1D"));

    taskQueue.add(task1);
    taskQueue.add(task2);
    taskQueue.add(task3);
    taskQueue.manageQueuedTasks();

    Thread.sleep(100);

    serviceEmitter.verifyEmitted("task/waiting/time", 3);
    serviceEmitter.verifyEmitted("task/run/time", 3);
  }

  @Test
  public void testTaskSubmissionToTaskRunnerBasedOnPriority()
  {
    final RecordingTaskRunner recordingRunner = new RecordingTaskRunner(serviceEmitter);
    final TaskQueue priorityQueue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(10, null, null, null, null, null),
        new DefaultTaskConfig(),
        getTaskStorage(),
        recordingRunner,
        actionClientFactory,
        getLockbox(),
        serviceEmitter,
        getObjectMapper(),
        new NoopTaskContextEnricher()
    );
    priorityQueue.setActive(true);

    final NoopTask lowPriority1 = NoopTask.ofPriority(1);
    final NoopTask lowPriority2 = NoopTask.ofPriority(10);
    final NoopTask medPriority = NoopTask.ofPriority(50);
    final NoopTask highPriority1 = NoopTask.ofPriority(90);

    // Create a task with a String priority value to verify that it gets coerced as an integer
    final NoopTask highPriority2 = new NoopTask(null, null, null, 0, 0, Map.of(Tasks.PRIORITY_KEY, "100"));

    priorityQueue.add(lowPriority1);
    priorityQueue.add(medPriority);
    priorityQueue.add(lowPriority2);
    priorityQueue.add(highPriority2);
    priorityQueue.add(highPriority1);

    priorityQueue.manageQueuedTasks();

    final List<String> submitted = recordingRunner.getSubmittedTaskIds();
    Assertions.assertEquals(5, submitted.size());
    Assertions.assertEquals(highPriority2.getId(), submitted.get(0));
    Assertions.assertEquals(highPriority1.getId(), submitted.get(1));
    Assertions.assertEquals(medPriority.getId(), submitted.get(2));
    Assertions.assertEquals(lowPriority2.getId(), submitted.get(3));
    Assertions.assertEquals(lowPriority1.getId(), submitted.get(4));
  }

  @Timeout(20)
  @Test
  public void testSuccessfulWriteIsNotRetried()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    taskQueue.shutdownWithSuccess(task.getId(), "test completion");

    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();

    verify(statusPersistenceStorage, times(1)).setStatus(any());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    serviceEmitter.verifyNotEmitted(PERSIST_FAILED_METRIC);
    serviceEmitter.verifyEmitted("task/run/time", 1);
  }

  @Timeout(20)
  @Test
  public void testFailedWriteIsRetriedWithoutRerunningTask()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    final TaskStatus expected = TaskStatus.success(task.getId()).withLocation(PERSISTENCE_TASK_LOCATION);
    doThrow(new ISE("Metadata unavailable")).doCallRealMethod().when(statusPersistenceStorage).setStatus(any());

    taskQueue.shutdownWithSuccess(task.getId(), "test completion");
    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isRunnable());
    serviceEmitter.verifyEmitted(PERSIST_FAILED_METRIC, 1);

    // Even with a runnable storage record, a completed entry must never be submitted to the runner again.
    taskQueue.manageQueuedTasks();
    taskQueue.syncFromStorage();
    Assertions.assertEquals(expected, statusPersistenceStorage.getStatus(task.getId()).get());
    Assertions.assertEquals(PERSISTENCE_TASK_LOCATION, statusPersistenceStorage.getStatus(task.getId()).get().getLocation());
    Assertions.assertTrue(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    taskQueue.manageQueuedTasks();

    taskQueue.syncFromStorage();
    taskQueue.manageQueuedTasks();
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    verify(statusPersistenceRunner, never()).run(any());
    verify(statusPersistenceStorage, times(2)).setStatus(expected);
    serviceEmitter.verifyEmitted("task/run/time", 1);
    Assertions.assertEquals(1L, taskQueue.getSuccessfulTaskCount().values().stream().mapToLong(Long::longValue).sum());
  }

  @Timeout(20)
  @ParameterizedTest
  @ValueSource(classes = {AlertEvent.class, ServiceMetricEvent.class, Event.class})
  public void testFailedWriteCleanupWhenEmitterThrows(final Class<? extends Event> failedEventType) throws Exception
  {
    serviceEmitter = spy(serviceEmitter);
    setUpStatusPersistenceTest();
    final TestTask task = new TestTask("persist-failure", Intervals.of("2021-01/P1M"));
    taskQueue.add(task);
    getLockbox().lock(task, new TimeChunkLockRequest(TaskLockType.EXCLUSIVE, task, task.interval, null));
    Assertions.assertEquals(1, getLockbox().findLocksForTask(task).size());
    doThrow(new ISE("Metadata unavailable")).doCallRealMethod().when(statusPersistenceStorage).setStatus(any());
    doThrow(new ISE("Emitter unavailable")).when(serviceEmitter).emit(any(failedEventType));

    Assertions.assertDoesNotThrow(() -> taskQueue.shutdownWithSuccess(task.getId(), "test completion"));
    Assertions.assertTrue(getLockbox().findLocksForTask(task).isEmpty());
    verify(statusPersistenceRunner, timeout(5000)).shutdown(task.getId(), "test completion", new Object[0]);
    doCallRealMethod().when(serviceEmitter).emit(any(Event.class));

    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();
    taskQueue.manageQueuedTasks();

    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isSuccess());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    verify(statusPersistenceStorage, times(2)).setStatus(any());
    verify(statusPersistenceRunner, never()).run(any());
    verify(serviceEmitter, times(1)).emit(argThat((Event event) ->
        event instanceof ServiceMetricEvent && "task/run/time".equals(((ServiceMetricEvent) event).getMetric())
    ));
    Assertions.assertEquals(1L, taskQueue.getSuccessfulTaskCount().values().stream().mapToLong(Long::longValue).sum());
  }

  @Timeout(20)
  @Test
  public void testFailedCompletionRetainsErrorMessage()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    doThrow(new ISE("Metadata unavailable")).doCallRealMethod().when(statusPersistenceStorage).setStatus(any());

    taskQueue.shutdown(task.getId(), "original failure");
    taskQueue.syncFromStorage();

    Assertions.assertEquals(
        TaskStatus.failure(task.getId(), "original failure").withLocation(PERSISTENCE_TASK_LOCATION),
        statusPersistenceStorage.getStatus(task.getId()).get()
    );
  }

  @Timeout(20)
  @Test
  public void testCallbackRetryPreservesDurationAndLocation() throws InterruptedException
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    final TaskStatus status = TaskStatus.success(task.getId()).withDuration(1234);
    final CountDownLatch writeAttempted = new CountDownLatch(1);
    when(statusPersistenceRunner.run(task)).thenReturn(Futures.immediateFuture(status));
    doAnswer(invocation -> {
      writeAttempted.countDown();
      throw new ISE("Metadata unavailable");
    }).doCallRealMethod().when(statusPersistenceStorage).setStatus(any());

    taskQueue.manageQueuedTasks();
    Assertions.assertTrue(writeAttempted.await(5, TimeUnit.SECONDS));
    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();
    taskQueue.manageQueuedTasks();

    Assertions.assertEquals(status.withLocation(PERSISTENCE_TASK_LOCATION), statusPersistenceStorage.getStatus(task.getId()).get());
    Assertions.assertEquals(PERSISTENCE_TASK_LOCATION, statusPersistenceStorage.getStatus(task.getId()).get().getLocation());
    verify(statusPersistenceRunner, times(1)).run(task);
    serviceEmitter.verifyEmitted("task/run/time", 1);
  }

  @Timeout(20)
  @Test
  public void testFailedStatusReadIsRetried()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    doThrow(new ISE("Metadata unavailable")).doCallRealMethod().when(statusPersistenceStorage).getStatus(task.getId());

    taskQueue.shutdownWithSuccess(task.getId(), "test completion");
    taskQueue.syncFromStorage();

    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isSuccess());
    verify(statusPersistenceStorage, times(1)).setStatus(any());
    serviceEmitter.verifyEmitted(PERSIST_FAILED_METRIC, 1);
  }

  @Timeout(20)
  @Test
  public void testCommittedWriteWithLostAcknowledgementIsNotRetried()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    doAnswer(invocation -> {
      invocation.callRealMethod();
      throw new ISE("Connection lost after commit");
    }).when(statusPersistenceStorage).setStatus(any());

    taskQueue.shutdownWithSuccess(task.getId(), "test completion");
    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();

    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isSuccess());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    verify(statusPersistenceStorage, times(1)).setStatus(any());
  }

  @Timeout(20)
  @Test
  public void testStaleSnapshotDoesNotOverwriteTerminalStatus()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    doThrow(new ISE("Metadata unavailable")).when(statusPersistenceStorage).setStatus(any());
    taskQueue.shutdownWithSuccess(task.getId(), "test completion");
    doCallRealMethod().when(statusPersistenceStorage).setStatus(any());
    final TaskStatus storedStatus = TaskStatus.failure(task.getId(), "completed elsewhere");
    final List<TaskInfo> snapshot = statusPersistenceStorage.getActiveTaskInfos();

    doAnswer(invocation -> {
      statusPersistenceStorage.setStatus(storedStatus);
      return snapshot;
    }).doReturn(snapshot).doCallRealMethod().when(statusPersistenceStorage).getActiveTaskInfos();

    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();

    // A second stale snapshot must not retry again once storage has been found terminal.
    verify(statusPersistenceStorage, times(2)).getStatus(task.getId());
    // Storage was already terminal when the retry checked it, so only the initial failure emits an alert.
    Assertions.assertEquals(1, serviceEmitter.getAlerts().size());
    Assertions.assertEquals(storedStatus, statusPersistenceStorage.getStatus(task.getId()).get());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    verify(statusPersistenceStorage, times(2)).setStatus(any());
  }

  @Timeout(20)
  @Test
  public void testOneFailedRetryDoesNotPreventOtherTasksFromRecovering()
  {
    setUpStatusPersistenceTest();
    final Task failingTask = addTaskForStatusPersistenceTest();
    final Task recoveringTask = addTaskForStatusPersistenceTest();
    final TaskStatus failedWrite = TaskStatus.success(failingTask.getId()).withLocation(PERSISTENCE_TASK_LOCATION);
    final TaskStatus recoveringWrite = TaskStatus.success(recoveringTask.getId()).withLocation(PERSISTENCE_TASK_LOCATION);
    doThrow(new ISE("Metadata unavailable")).when(statusPersistenceStorage).setStatus(any());
    taskQueue.shutdownWithSuccess(failingTask.getId(), "test completion");
    taskQueue.shutdownWithSuccess(recoveringTask.getId(), "test completion");
    doCallRealMethod().when(statusPersistenceStorage).setStatus(recoveringWrite);

    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();
    Assertions.assertTrue(statusPersistenceStorage.getStatus(failingTask.getId()).get().isRunnable());
    Assertions.assertEquals(recoveringWrite, statusPersistenceStorage.getStatus(recoveringTask.getId()).get());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(recoveringTask.getId()).isPresent());
    serviceEmitter.verifyEmitted(PERSIST_FAILED_METRIC, Map.of(DruidMetrics.TASK_ID, failingTask.getId()), 3);

    doCallRealMethod().when(statusPersistenceStorage).setStatus(failedWrite);
    taskQueue.syncFromStorage();
    taskQueue.syncFromStorage();
    Assertions.assertEquals(failedWrite, statusPersistenceStorage.getStatus(failingTask.getId()).get());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(failingTask.getId()).isPresent());
    verify(statusPersistenceRunner, never()).run(any());
    serviceEmitter.verifyEmitted("task/run/time", 2);
  }

  @Timeout(20)
  @Test
  public void testCompletionDuringStorageSnapshotDoesNotReaddTask()
  {
    setUpStatusPersistenceTest();
    final Task task = addTaskForStatusPersistenceTest();
    doAnswer(invocation -> {
      final List<TaskInfo> snapshot = (List<TaskInfo>) invocation.callRealMethod();
      taskQueue.shutdownWithSuccess(task.getId(), "completion during sync");
      return snapshot;
    }).doCallRealMethod().when(statusPersistenceStorage).getActiveTaskInfos();

    taskQueue.syncFromStorage();
    taskQueue.manageQueuedTasks();
    taskQueue.syncFromStorage();
    taskQueue.manageQueuedTasks();

    // The snapshot predates completion, but the successful write must not be retried or alert.
    verify(statusPersistenceStorage, times(1)).getStatus(task.getId());
    Assertions.assertTrue(serviceEmitter.getAlerts().isEmpty());
    Assertions.assertFalse(taskQueue.getActiveTaskInfo(task.getId()).isPresent());
    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isSuccess());
    verify(statusPersistenceStorage, times(1)).setStatus(any());
    verify(statusPersistenceRunner, never()).run(any());
    serviceEmitter.verifyEmitted("task/run/time", 1);
  }

  @Timeout(20)
  @Test
  public void testTaskAddedDuringStorageSyncIsNotResubmittedAfterFailedStatusWrite()
  {
    setUpStatusPersistenceTest();
    final Task task = NoopTask.create();
    final CountDownLatch writeAttempted = new CountDownLatch(1);
    when(statusPersistenceRunner.run(task)).thenReturn(Futures.immediateFuture(TaskStatus.success(task.getId())));
    doAnswer(invocation -> {
      writeAttempted.countDown();
      throw new ISE("Metadata unavailable");
    }).when(statusPersistenceStorage).setStatus(any());

    doAnswer(invocation -> {
      final Object snapshot = invocation.callRealMethod();
      // the storage snapshot predates this submission and its failed completion write
      taskQueue.add(task);
      taskQueue.manageQueuedTasks();
      Assertions.assertTrue(writeAttempted.await(5, TimeUnit.SECONDS), "Task completion did not reach storage");
      return snapshot;
    }).doCallRealMethod().when(statusPersistenceStorage).getActiveTaskInfos();

    taskQueue.syncFromStorage();
    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isRunnable());
    doCallRealMethod().when(statusPersistenceStorage).setStatus(any());
    taskQueue.syncFromStorage();
    taskQueue.manageQueuedTasks();

    verify(statusPersistenceRunner, times(1)).run(task);
    Assertions.assertTrue(statusPersistenceStorage.getStatus(task.getId()).get().isSuccess());
  }

  @Test
  public void testStartRemovesAllLocksOfTaskThatFailsToReacquireLock()
  {
    taskQueue.setActive(false);

    final Task task = NoopTask.forDatasource("test_datasource");
    getTaskStorage().insert(task, TaskStatus.running(task.getId()));
    for (final String interval : List.of("2024-01-01/P1D", "2024-01-02/P1D")) {
      // The task cannot reacquire these locks because they belong to a different group
      getTaskStorage().addLock(
          task.getId(),
          new TimeChunkLock(
              TaskLockType.EXCLUSIVE,
              "other_group",
              task.getDataSource(),
              Intervals.of(interval),
              "v1",
              task.getPriority()
          )
      );
    }

    try {
      taskQueue.start();

      Assertions.assertTrue(getTaskStorage().getStatus(task.getId()).get().isFailure());
      Assertions.assertTrue(getTaskStorage().getLocks(task.getId()).isEmpty());
    }
    finally {
      taskQueue.stop();
    }
  }

  @AfterEach
  public void stopStatusPersistenceTestQueue()
  {
    if (statusPersistenceStorage != null) {
      taskQueue.stop();
    }
  }

  private void setUpStatusPersistenceTest()
  {
    statusPersistenceStorage = spy(getTaskStorage());
    statusPersistenceRunner = mock(TaskRunner.class);
    when(statusPersistenceRunner.getKnownTasks()).thenReturn(List.of());
    when(statusPersistenceRunner.getTaskLocation(any())).thenReturn(PERSISTENCE_TASK_LOCATION);
    EmittingLogger.registerEmitter(serviceEmitter);
    taskQueue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(null, null, null, null, null, null),
        new DefaultTaskConfig(),
        statusPersistenceStorage,
        statusPersistenceRunner,
        actionClientFactory,
        getLockbox(),
        serviceEmitter,
        getObjectMapper(),
        new NoopTaskContextEnricher()
    );
    taskQueue.setActive(true);
  }

  private Task addTaskForStatusPersistenceTest()
  {
    final Task task = NoopTask.create();
    taskQueue.add(task);
    return task;
  }

  @Test
  public void testRunningAndPendingTaskCountForCompletedAndRemovedTasks()
  {
    final TestTask activeTask = new TestTask("active", Intervals.of("2021-01/P1M"));
    final TestTask completedTask = new TestTask("completed", Intervals.of("2021-02/P1M"));
    final TestSeekableStreamIndexTask completedStreamTask = createStreamTask("completedStream");
    final TestSeekableStreamIndexTask removedStreamTask = createStreamTask("removedStream");

    final TaskRunner taskRunner = EasyMock.createNiceMock(TaskRunner.class);
    EasyMock.<Collection<? extends TaskRunnerWorkItem>>expect(taskRunner.getRunningTasks()).andReturn(List.of(
        workItem(activeTask),
        workItem(completedTask),
        workItem(completedStreamTask),
        workItemWithTask(removedStreamTask)
    )).anyTimes();
    EasyMock.<Collection<? extends TaskRunnerWorkItem>>expect(taskRunner.getPendingTasks()).andReturn(List.of(
        new RemoteTaskRunnerWorkItem("unknown", "index_kafka", null, null, "wiki")
    )).anyTimes();
    EasyMock.replay(taskRunner);

    final TaskQueue queue = new TaskQueue(
        new TaskLockConfig(),
        new TaskQueueConfig(null, null, null, null, null, null),
        new DefaultTaskConfig(),
        getTaskStorage(),
        taskRunner,
        actionClientFactory,
        getLockbox(),
        serviceEmitter,
        getObjectMapper(),
        new NoopTaskContextEnricher()
    );
    queue.setActive(true);
    queue.add(removedStreamTask);
    queue.shutdown(removedStreamTask.getId(), "test shutdown");
    queue.syncFromStorage();
    Assertions.assertFalse(queue.getActiveTaskInfo(removedStreamTask.getId()).isPresent());

    queue.add(activeTask);
    queue.add(completedTask);
    queue.add(completedStreamTask);
    queue.shutdown(completedTask.getId(), "test shutdown");
    queue.shutdown(completedStreamTask.getId(), "test shutdown");

    Assertions.assertEquals(
        Map.of(
            RowKey.with(Dimension.DATASOURCE, "datasource").and(Dimension.TASK_TYPE, "test"), 2L,
            RowKey.with(Dimension.DATASOURCE, "stream")
                  .with(Dimension.TASK_TYPE, "test_seekable_stream")
                  .and(Dimension.SUPERVISOR_ID, "supervisor"), 2L
        ),
        queue.getRunningTaskCount()
    );
    Assertions.assertEquals(Map.of(RowKey.empty(), 1L), queue.getPendingTaskCount());
  }

  private HttpRemoteTaskRunner createHttpRemoteTaskRunner()
  {
    final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider
        = EasyMock.createMock(DruidNodeDiscoveryProvider.class);
    EasyMock.expect(druidNodeDiscoveryProvider.getForService(WorkerNodeService.DISCOVERY_SERVICE_KEY))
            .andReturn(new HttpRemoteTaskRunnerTest.TestDruidNodeDiscovery());
    EasyMock.replay(druidNodeDiscoveryProvider);

    return new HttpRemoteTaskRunner(
        getObjectMapper(),
        new HttpRemoteTaskRunnerConfig(),
        EasyMock.createNiceMock(HttpClient.class),
        DSuppliers.of(new AtomicReference<>(DefaultWorkerBehaviorConfig.defaultConfig())),
        new NoopProvisioningStrategy<>(),
        druidNodeDiscoveryProvider,
        EasyMock.createNiceMock(TaskStorage.class),
        serviceEmitter
    );
  }

  private void waitForTaskToExit(final Task task)
  {
    while (taskQueue.getActiveTasksForDatasource(task.getDataSource()).containsKey(task.getId())) {
      try {
        Thread.sleep(10);
      }
      catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private static void verifySuccessfulTaskCount(final TaskQueue taskQueue, int successCount)
  {
    Assertions.assertEquals(
        successCount,
        taskQueue.getSuccessfulTaskCount().values().stream().mapToLong(Long::longValue).sum()
    );
  }

  private static void verifyFailedTaskCount(final TaskQueue taskQueue, int failureCount)
  {
    Assertions.assertEquals(
        failureCount,
        taskQueue.getFailedTaskCount().values().stream().mapToLong(Long::longValue).sum()
    );
  }

  private static TaskRunnerWorkItem workItem(final Task task)
  {
    return new RemoteTaskRunnerWorkItem(task.getId(), task.getType(), null, null, task.getDataSource());
  }

  private static TaskRunnerWorkItem workItemWithTask(final Task task)
  {
    return new RemoteTaskRunnerWorkItem(task.getId(), task.getType(), null, null, task.getDataSource())
    {
      @Override
      public Task getTask()
      {
        return task;
      }
    };
  }

  private static TestSeekableStreamIndexTask createStreamTask(final String id)
  {
    return new TestSeekableStreamIndexTask(
        id,
        "supervisor",
        null,
        DataSchema.builder()
                  .withDataSource("stream")
                  .withTimestamp(TimestampSpec.DEFAULT)
                  .withDimensions(DimensionsSpec.builder().build())
                  .withGranularity(new UniformGranularitySpec(Granularities.HOUR, Granularities.NONE, null))
                  .build(),
        SeekableStreamSupervisorStateTest.createSupervisorTuningConfig().convertToTaskTuningConfig(),
        new TestSeekableStreamIndexTaskIOConfig(),
        null,
        null
    );
  }

  private static class TestTask extends AbstractBatchIndexTask
  {
    private final Interval interval;
    private boolean done;

    private TestTask(String id, Interval interval)
    {
      this(id, interval, null);
    }

    private TestTask(String id, Interval interval, Map<String, Object> context)
    {
      super(id, "datasource", context, IngestionMode.NONE);
      this.interval = interval;
    }

    @Override
    public boolean isReady(TaskActionClient taskActionClient) throws Exception
    {
      return tryTimeChunkLock(taskActionClient, ImmutableList.of(interval));
    }

    @Override
    public String setup(TaskToolbox toolbox)
    {
      // do nothing
      return null;
    }

    @Override
    public void cleanUp(TaskToolbox toolbox, TaskStatus taskStatus)
    {
      // do nothing
    }

    @Override
    public TaskStatus runTask(TaskToolbox toolbox)
    {
      done = true;
      return TaskStatus.success(getId());
    }

    @Override
    public boolean requireLockExistingSegments()
    {
      return false;
    }

    @Override
    public List<DataSegment> findSegmentsToLock(TaskActionClient taskActionClient, List<Interval> intervals)
    {
      return null;
    }

    @Override
    public boolean isPerfectRollup()
    {
      return false;
    }

    @Nullable
    @Override
    public Granularity getSegmentGranularity()
    {
      return SEGMENT_GRANULARITY;
    }

    @Override
    public String getType()
    {
      return "test";
    }

    public boolean isDone()
    {
      return done;
    }
  }

  static class SimpleTaskRunner extends SingleTaskBackgroundRunner
  {
    SimpleTaskRunner(ServiceEmitter emitter)
    {
      super(
          EasyMock.createMock(TaskToolboxFactory.class),
          null,
          emitter,
          new DruidNode("overlord", "localhost", false, 8091, null, true, false),
          null
      );
    }

    @Override
    public ListenableFuture<TaskStatus> run(Task task)
    {
      try {
        return Futures.immediateFuture(task.run(null));
      }
      catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  /**
   * A task runner that records the order in which tasks are submitted via {@link #run(Task)}.
   */
  static class RecordingTaskRunner extends SimpleTaskRunner
  {
    private final List<String> submittedTaskIds = new ArrayList<>();

    RecordingTaskRunner(ServiceEmitter emitter)
    {
      super(emitter);
    }

    @Override
    public ListenableFuture<TaskStatus> run(Task task)
    {
      submittedTaskIds.add(task.getId());
      return Futures.immediateFuture(TaskStatus.success(task.getId()));
    }

    List<String> getSubmittedTaskIds()
    {
      return submittedTaskIds;
    }
  }
}
