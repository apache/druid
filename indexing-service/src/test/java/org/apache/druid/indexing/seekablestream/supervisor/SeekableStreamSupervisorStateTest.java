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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.base.Optional;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.SegmentUpgradeMetrics;
import org.apache.druid.indexing.common.TestUtils;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.overlord.DataSourceMetadata;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.ObjectMetadata;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueue;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.indexing.overlord.TaskRunnerListener;
import org.apache.druid.indexing.overlord.TaskRunnerWorkItem;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.supervisor.Supervisor;
import org.apache.druid.indexing.overlord.supervisor.SupervisorManager;
import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManager;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManager.BasicState;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManagerConfig;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.LagStats;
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
import org.apache.druid.indexing.seekablestream.TestSeekableStreamIndexTask;
import org.apache.druid.indexing.seekablestream.common.OrderedSequenceNumber;
import org.apache.druid.indexing.seekablestream.common.RecordSupplier;
import org.apache.druid.indexing.seekablestream.common.StreamException;
import org.apache.druid.indexing.seekablestream.common.StreamPartition;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateManager.SeekableStreamExceptionEvent;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateManager.SeekableStreamState;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.AutoScalerConfig;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.LagBasedAutoScalerConfig;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.DruidMonitorSchedulerConfig;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.metadata.MetadataSupervisorManager;
import org.apache.druid.metadata.PendingSegmentRecord;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.realtime.appenderator.SegmentIdWithShardSpec;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.easymock.Capture;
import org.easymock.CaptureType;
import org.easymock.EasyMock;
import org.easymock.EasyMockSupport;
import org.joda.time.DateTime;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorTestUtils.expectSupervisorConfig;

public class SeekableStreamSupervisorStateTest extends EasyMockSupport
{
  private static final JsonMapper OBJECT_MAPPER = TestHelper.makeJsonMapper();
  private static final String DATASOURCE = "testDS";
  private static final String SUPERVISOR_ID = "testSupervisorId";
  private static final String STREAM = "stream";
  private static final String SHARD_ID = "0";
  private static final StreamPartition<String> SHARD0_PARTITION = StreamPartition.of(STREAM, SHARD_ID);
  private static final String EXCEPTION_MSG = "I had an exception";
  private static final Map<String, Object> METRIC_TAGS = ImmutableMap.of("k1", "v1", "k2", 20);
  private static final int DEFAULT_WORKER_THREADS = 2;
  private static final int DEFAULT_TASKS_PER_WORKER_THREAD = 4;

  private static void assertInvalidInputException(DruidException exception, String message)
  {
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, exception.getCategory());
    Assertions.assertEquals("invalidInput", exception.getErrorCode());
    Assertions.assertEquals(message, exception.getMessage());
  }

  private TaskStorage taskStorage;
  private TaskMaster taskMaster;
  private TaskRunner taskRunner;
  private TaskQueue taskQueue;
  private IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator;
  private SeekableStreamIndexTaskClientFactory taskClientFactory;
  private SeekableStreamSupervisorSpec spec;
  private SeekableStreamIndexTaskClient indexTaskClient;
  private RecordSupplier<String, String, ByteEntity> recordSupplier;
  private SeekableStreamIndexTaskRunner<String, String, ByteEntity> streamingTaskRunner;

  private RowIngestionMetersFactory rowIngestionMetersFactory;
  private SupervisorStateManagerConfig supervisorConfig;

  private StubServiceEmitter emitter;

  @BeforeEach
  public void setupTest()
  {
    taskStorage = createMock(TaskStorage.class);
    taskMaster = createMock(TaskMaster.class);
    taskRunner = createMock(TaskRunner.class);
    taskQueue = createMock(TaskQueue.class);
    indexerMetadataStorageCoordinator = createMock(IndexerMetadataStorageCoordinator.class);
    taskClientFactory = createMock(SeekableStreamIndexTaskClientFactory.class);
    spec = createMock(SeekableStreamSupervisorSpec.class);
    indexTaskClient = createMock(SeekableStreamIndexTaskClient.class);
    recordSupplier = createMock(RecordSupplier.class);
    streamingTaskRunner = createMock(SeekableStreamIndexTaskRunner.class);

    rowIngestionMetersFactory = new TestUtils().getRowIngestionMetersFactory();

    supervisorConfig = new SupervisorStateManagerConfig();

    emitter = new StubServiceEmitter("test-supervisor-state", "localhost");
    EmittingLogger.registerEmitter(emitter);

    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();

    expectSupervisorConfig(spec, getDataSchema(), createSupervisorIOConfig(), getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();

    EasyMock.expect(taskClientFactory.build(
        EasyMock.anyString(),
        EasyMock.anyObject(),
        EasyMock.anyObject(),
        EasyMock.anyObject()
    )).andReturn(
        indexTaskClient).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expectLastCall().times(0, 1);

    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(null).anyTimes();
    EasyMock.expect(recordSupplier.getAssignment()).andReturn(ImmutableSet.of(SHARD0_PARTITION)).anyTimes();
    EasyMock.expect(recordSupplier.getLatestSequenceNumber(EasyMock.anyObject())).andReturn("10").anyTimes();
  }

  @Test
  public void testRunning()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testCheckOffsetAvailabilityReleasesLockWhenAssignmentDoesNotMatch() throws Exception
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.reset(recordSupplier);
    EasyMock.expect(recordSupplier.getAssignment()).andReturn(ImmutableSet.of());
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.recordSupplier = recordSupplier;
    final Method checkOffsetAvailability = SeekableStreamSupervisor.class.getDeclaredMethod(
        "checkOffsetAvailability",
        Object.class,
        Object.class
    );
    checkOffsetAvailability.setAccessible(true);

    final InvocationTargetException exception = Assertions.assertThrows(
        InvocationTargetException.class,
        () -> checkOffsetAvailability.invoke(supervisor, SHARD_ID, "1")
    );
    Assertions.assertEquals(IllegalStateException.class, exception.getCause().getClass());
    Assertions.assertFalse(supervisor.getRecordSupplierLock().isLocked());
    verifyAll();
  }

  @Test
  public void testRunningStreamGetSequenceNumberReturnsNull()
  {
    EasyMock.reset(recordSupplier);
    EasyMock.expect(recordSupplier.getAssignment()).andReturn(ImmutableSet.of(SHARD0_PARTITION)).anyTimes();
    EasyMock.expect(recordSupplier.getLatestSequenceNumber(EasyMock.anyObject())).andReturn(null).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CREATING_TASKS, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    List<SupervisorStateManager.ExceptionEvent> exceptionEvents = supervisor.stateManager.getExceptionEvents();
    Assertions.assertEquals(1, exceptionEvents.size());
    Assertions.assertFalse(((SeekableStreamExceptionEvent) exceptionEvents.get(0)).isStreamException());
    Assertions.assertEquals(ISE.class.getName(), exceptionEvents.get(0).getExceptionClass());
    Assertions.assertEquals(StringUtils.format("unable to fetch sequence number for partition[%s] from stream", SHARD_ID), exceptionEvents.get(0).getMessage());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CREATING_TASKS, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(2, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testAddDiscoveredTaskToPendingCompletionTaskGroups() throws Exception
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(ImmutableList.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();
    ExecutorService threadExecutor = Execs.multiThreaded(3, "my-thread-pool-%d");

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    Map<String, String> startingPartitions = new HashMap<>();
    startingPartitions.put("partition", "offset");

    // Test concurrent threads adding to same task group
    Callable<Boolean> task1 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_1", startingPartitions);
      return true;
    };
    Callable<Boolean> task2 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_2", startingPartitions);
      return true;
    };
    Callable<Boolean> task3 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_3", startingPartitions);
      return true;
    };

    // Create a list to hold the Callable tasks
    List<Callable<Boolean>> tasks = new ArrayList<>();
    tasks.add(task1);
    tasks.add(task2);
    tasks.add(task3);
    List<Future<Boolean>> futures = threadExecutor.invokeAll(tasks);
    // Wait for all tasks to complete
    for (Future<Boolean> future : futures) {
      try {
        Boolean result = future.get();
        Assertions.assertTrue(result);
      }
      catch (ExecutionException e) {
        Assertions.fail();
      }
    }
    CopyOnWriteArrayList<SeekableStreamSupervisor.TaskGroup> taskGroups = supervisor.getPendingCompletionTaskGroups(0);
    Assertions.assertEquals(1, taskGroups.size());
    Assertions.assertEquals(3, taskGroups.get(0).tasks.size());

    // Test concurrent threads adding to different task groups
    task1 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "task_1", startingPartitions);
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "task_1", startingPartitions);
      return true;
    };
    task2 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(2, "task_1", startingPartitions);
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(2, "task_1", startingPartitions);
      return true;
    };
    task3 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "task_2", startingPartitions);
      return true;
    };
    Callable<Boolean> task4 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(2, "task_2", startingPartitions);
      return true;
    };
    Callable<Boolean> task5 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "task_3", startingPartitions);
      return true;
    };
    Callable<Boolean> task6 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "task_1", startingPartitions);
      return true;
    };

    tasks = new ArrayList<>();
    tasks.add(task1);
    tasks.add(task2);
    tasks.add(task3);
    tasks.add(task4);
    tasks.add(task5);
    tasks.add(task6);
    futures = threadExecutor.invokeAll(tasks);
    for (Future<Boolean> future : futures) {
      try {
        Boolean result = future.get();
        Assertions.assertTrue(result);
      }
      catch (ExecutionException e) {
        Assertions.fail();
      }
    }

    taskGroups = supervisor.getPendingCompletionTaskGroups(1);
    Assertions.assertEquals(1, taskGroups.size());
    Assertions.assertEquals(3, taskGroups.get(0).tasks.size());

    taskGroups = supervisor.getPendingCompletionTaskGroups(2);
    Assertions.assertEquals(1, taskGroups.size());
    Assertions.assertEquals(2, taskGroups.get(0).tasks.size());
  }

  @Test
  public void testDiscoveredPublishingTasksWithDifferentStartExclusivityStayInSeparateGroups()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(ImmutableList.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    final SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    final Map<String, String> startingPartitions = Map.of(SHARD_ID, "3");

    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(
        0,
        "inclusive",
        startingPartitions,
        Set.of(),
        "inclusive-sequence"
    );
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(
        0,
        "inclusive-replica",
        startingPartitions,
        Set.of(),
        "inclusive-sequence"
    );
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(
        0,
        "exclusive",
        startingPartitions,
        Set.of(SHARD_ID),
        "exclusive-sequence"
    );
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(
        0,
        "exclusive-replica",
        startingPartitions,
        Set.of(SHARD_ID),
        "exclusive-sequence"
    );

    final CopyOnWriteArrayList<SeekableStreamSupervisor.TaskGroup> taskGroups =
        supervisor.getPendingCompletionTaskGroups(0);
    Assertions.assertEquals(2, taskGroups.size());
    Assertions.assertEquals(Set.of("inclusive", "inclusive-replica"), taskGroups.get(0).taskIds());
    Assertions.assertEquals(Set.of("exclusive", "exclusive-replica"), taskGroups.get(1).taskIds());

    verifyAll();
  }

  @Test
  public void testAddDiscoveredTaskToPendingCompletionMultipleTaskGroups() throws Exception
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(ImmutableList.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    // Test adding tasks with same task group and different partition offsets.
    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    ExecutorService threadExecutor = Execs.multiThreaded(3, "my-thread-pool-%d");
    Map<String, String> startingPartiions = new HashMap<>();
    startingPartiions.put("partition", "offset");

    Map<String, String> startingPartiions1 = new HashMap<>();
    startingPartiions.put("partition", "offset1");

    Callable<Boolean> task1 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_1", startingPartiions);
      return true;
    };
    Callable<Boolean> task2 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_2", startingPartiions);
      return true;
    };
    Callable<Boolean> task3 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_3", startingPartiions);
      return true;
    };
    Callable<Boolean> task4 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_7", startingPartiions1);
      return true;
    };
    Callable<Boolean> task5 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_8", startingPartiions1);
      return true;
    };
    Callable<Boolean> task6 = () -> {
      supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "task_9", startingPartiions1);
      return true;
    };

    List<Callable<Boolean>> tasks = new ArrayList<>();
    tasks.add(task1);
    tasks.add(task2);
    tasks.add(task3);
    tasks.add(task4);
    tasks.add(task5);
    tasks.add(task6);

    List<Future<Boolean>> futures = threadExecutor.invokeAll(tasks);

    for (Future<Boolean> future : futures) {
      try {
        Boolean result = future.get();
        Assertions.assertTrue(result);
      }
      catch (ExecutionException e) {
        Assertions.fail();
      }
    }

    CopyOnWriteArrayList<SeekableStreamSupervisor.TaskGroup> taskGroups = supervisor.getPendingCompletionTaskGroups(0);

    Assertions.assertEquals(2, taskGroups.size());
    Assertions.assertEquals(3, taskGroups.get(0).tasks.size());
    Assertions.assertEquals(3, taskGroups.get(1).tasks.size());
  }

  @Test
  public void test_isTaskReadyToPublishSegments_throwsException_ifMetadataIsInvalid()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(List.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    Assertions.assertThrows(
        DruidException.class,
        () -> supervisor.isTaskReadyToPublishSegments(
            "task1",
            new ObjectMetadata("abc")
        )
    );
  }

  @Test
  public void test_isTaskReadyToPublishSegments_returnsCompleted_ifNoConflictingTask()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(List.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    final ListenableFuture<Boolean> future = supervisor.isTaskReadyToPublishSegments(
        "task1",
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(STREAM, Map.of("p1", "100"), Set.of())
        )
    );

    Assertions.assertTrue(future.isDone());
    Assertions.assertEquals(Boolean.TRUE, FutureUtils.getUnchecked(future, true));
  }

  @Test
  public void test_isTaskReadyToPublishSegments_waitsForEarlierTask()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(List.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "earlierGroupPendingCompletion", Map.of("p1", "0"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "laterGroupPendingCompletion", Map.of("p1", "10000"));

    final ListenableFuture<Boolean> future = supervisor.isTaskReadyToPublishSegments(
        "waitingTask",
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(STREAM, Map.of("p1", "100"), Set.of())
        )
    );
    Assertions.assertFalse(future.isDone());

    // Mark the earlier task group as completed
    final SeekableStreamSupervisor<?, ?, ?>.TaskGroup earlierTaskGroup =
        supervisor.getPendingCompletionTaskGroups(0).get(0);
    earlierTaskGroup.onCompleted();

    // Verify that the task is now ready to publish even though the later task group is not complete yet
    Assertions.assertTrue(future.isDone());
    Assertions.assertEquals(Boolean.TRUE, FutureUtils.getUnchecked(future, true));

    final SeekableStreamSupervisor<?, ?, ?>.TaskGroup laterTaskGroup =
        supervisor.getPendingCompletionTaskGroups(1).get(0);
    Assertions.assertFalse(laterTaskGroup.completed.get());
  }

  @Test
  public void test_isTaskReadyToPublishSegments_returnsFalse_ifTaskIsStoppedAfterEarlierTaskTimesOut()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(taskStorage.getStatus("earlierTask"))
            .andReturn(Optional.of(TaskStatus.running("earlierTask"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("laterTask"))
            .andReturn(Optional.of(TaskStatus.running("laterTask"))).anyTimes();

    taskQueue.shutdown(EasyMock.eq("earlierTask"), EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().atLeastOnce();
    EasyMock.expect(indexTaskClient.stopAsync("laterTask", false))
            .andReturn(Futures.immediateFuture(true)).atLeastOnce();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "earlierTask", Map.of(SHARD_ID, "0"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "laterTask", Map.of(SHARD_ID, "100"));

    final ListenableFuture<Boolean> future = supervisor.isTaskReadyToPublishSegments(
        "laterTask",
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(STREAM, Map.of(SHARD_ID, "100"), Set.of())
        )
    );
    Assertions.assertFalse(future.isDone());

    // Expire the earlier task group so that the supervisor kills it and stops the later task group
    supervisor.getPendingCompletionTaskGroups(0).get(0).completionTimeout = DateTimes.nowUtc().minusMinutes(1);
    supervisor.runInternal();

    Assertions.assertTrue(future.isDone());
    Assertions.assertEquals(Boolean.FALSE, FutureUtils.getUnchecked(future, true));
    verifyAll();
  }

  @Test
  public void testPendingCompletionTimeout_afterScaling_killsReadingTaskGroupsOverlappingPartitions()
  {
    // taskCount is now 3, so the actively reading task groups are {0, 3}, {1} and {2}
    final SeekableStreamSupervisorIOConfig ioConfig = setupSpecForPendingCompletionTest(4);

    // Tasks of the pending completion task groups that were created when taskCount was 2: {0, 2} and {1, 3}
    expectRunningTask("failedTask");
    expectRunningTask("publishingTask");
    taskQueue.shutdown(EasyMock.eq("failedTask"), EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();

    // Task groups 0 and 2 read the partitions of the failed task group and must be killed. Task group 1 does not.
    expectRunningTask("readingTask0");
    expectRunningTask("readingTask1");
    expectRunningTask("readingTask2");
    taskQueue.shutdown(EasyMock.eq("readingTask0"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    taskQueue.shutdown(EasyMock.eq("readingTask2"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    expectCurrentTask("readingTask1", 1, Map.of("1", "150"), ioConfig);

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "failedTask", Map.of("0", "100", "2", "200"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "publishingTask", Map.of("1", "100", "3", "300"));
    addActivelyReadingTaskGroup(supervisor, 0, Map.of("0", "150", "3", "350"), Set.of("readingTask0"));
    addActivelyReadingTaskGroup(supervisor, 1, Map.of("1", "150"), Set.of("readingTask1"));
    addActivelyReadingTaskGroup(supervisor, 2, Map.of("2", "250"), Set.of("readingTask2"));
    supervisor.getPartitionOffsets().putAll(Map.of("0", "150", "1", "150", "2", "250", "3", "350"));

    supervisor.getPendingCompletionTaskGroups(0).get(0).completionTimeout = DateTimes.nowUtc().minusMinutes(1);
    supervisor.runInternal();
    verifyAll();

    // Only the partitions of the failed task group are re-read from the stream
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get("0"));
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get("2"));
    Assertions.assertEquals("150", supervisor.getPartitionOffsets().get("1"));
    Assertions.assertEquals("350", supervisor.getPartitionOffsets().get("3"));

    Assertions.assertEquals(Set.of("readingTask1"), supervisor.getActiveTaskGroup(1).taskIds());
    Assertions.assertEquals(Map.of("0", "10", "3", "350"), supervisor.getActiveTaskGroup(0).startingSequences);
    Assertions.assertEquals(Map.of("2", "10"), supervisor.getActiveTaskGroup(2).startingSequences);

    Assertions.assertTrue(supervisor.getPendingCompletionTaskGroups(0).isEmpty());
    Assertions.assertEquals(1, supervisor.getPendingCompletionTaskGroups(1).size());
  }

  @Test
  public void testPendingCompletionTimeout_stopsOnlyLaterTaskGroupsOverlappingPartitions()
  {
    final SeekableStreamSupervisorIOConfig ioConfig = setupSpecForPendingCompletionTest(4);

    expectRunningTask("failedTask");
    expectRunningTask("disjointTask");
    expectRunningTask("overlappingTask");
    taskQueue.shutdown(EasyMock.eq("failedTask"), EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    EasyMock.expect(indexTaskClient.stopAsync("overlappingTask", false))
            .andReturn(Futures.immediateFuture(true)).once();

    // Task group 2 reads the partition of the failed task group, and task group 0 reads partition 3 from the end
    // offsets of the stopped task group
    expectRunningTask("readingTask0");
    expectRunningTask("readingTask1");
    expectRunningTask("readingTask2");
    taskQueue.shutdown(EasyMock.eq("readingTask0"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    taskQueue.shutdown(EasyMock.eq("readingTask2"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    expectCurrentTask("readingTask1", 1, Map.of("1", "150"), ioConfig);

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    // After a scale action, the later task groups in the same list may handle a different partition set
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "failedTask", Map.of("2", "200"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "disjointTask", Map.of("1", "100"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "overlappingTask", Map.of("2", "250", "3", "350"));
    addActivelyReadingTaskGroup(supervisor, 0, Map.of("0", "150", "3", "400"), Set.of("readingTask0"));
    addActivelyReadingTaskGroup(supervisor, 1, Map.of("1", "150"), Set.of("readingTask1"));
    addActivelyReadingTaskGroup(supervisor, 2, Map.of("2", "300"), Set.of("readingTask2"));
    supervisor.getPartitionOffsets().putAll(Map.of("0", "150", "1", "150", "2", "300", "3", "400"));

    supervisor.getPendingCompletionTaskGroups(0).get(0).completionTimeout = DateTimes.nowUtc().minusMinutes(1);
    supervisor.runInternal();
    verifyAll();

    // The partitions of the failed and the stopped task groups are re-read from the stream
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get("2"));
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get("3"));
    Assertions.assertEquals("150", supervisor.getPartitionOffsets().get("0"));
    Assertions.assertEquals("150", supervisor.getPartitionOffsets().get("1"));

    Assertions.assertEquals(Set.of("readingTask1"), supervisor.getActiveTaskGroup(1).taskIds());
    Assertions.assertEquals(Map.of("0", "150", "3", "10"), supervisor.getActiveTaskGroup(0).startingSequences);
    Assertions.assertEquals(Map.of("2", "10"), supervisor.getActiveTaskGroup(2).startingSequences);

    // The task group that does not overlap the failed task group keeps publishing
    Assertions.assertEquals(1, supervisor.getPendingCompletionTaskGroups(0).size());
    Assertions.assertEquals(Set.of("disjointTask"), supervisor.getPendingCompletionTaskGroups(0).get(0).taskIds());
  }

  @Test
  public void testPendingCompletionTimeout_stopsTaskGroupsStartedAfterFailedTaskGroupInOtherLists()
  {
    final SeekableStreamSupervisorIOConfig ioConfig = setupSpecForPendingCompletionTest(4);

    expectRunningTask("failedTask");
    expectRunningTask("olderTask");
    expectRunningTask("laterTask");
    expectRunningTask("transitiveTask");
    taskQueue.shutdown(EasyMock.eq("failedTask"), EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    EasyMock.expect(indexTaskClient.stopAsync("laterTask", false))
            .andReturn(Futures.immediateFuture(true)).once();
    EasyMock.expect(indexTaskClient.stopAsync("transitiveTask", false))
            .andReturn(Futures.immediateFuture(true)).once();

    // Task group 2 reads the partition of the failed task group, and task group 0 reads partition 3 from the end
    // offsets of the stopped task groups
    expectRunningTask("readingTask0");
    expectRunningTask("readingTask1");
    expectRunningTask("readingTask2");
    taskQueue.shutdown(EasyMock.eq("readingTask0"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    taskQueue.shutdown(EasyMock.eq("readingTask2"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    expectCurrentTask("readingTask1", 1, Map.of("1", "150"), ioConfig);

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    // After scale actions, the task groups that started from the end offsets of a task group are not necessarily
    // in the same list of pending completion task groups
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "failedTask", Map.of("2", "200"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "olderTask", Map.of("1", "100", "3", "300"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(2, "laterTask", Map.of("2", "250", "3", "350"));
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(1, "transitiveTask", Map.of("3", "400"));
    addActivelyReadingTaskGroup(supervisor, 0, Map.of("0", "150", "3", "450"), Set.of("readingTask0"));
    addActivelyReadingTaskGroup(supervisor, 1, Map.of("1", "150"), Set.of("readingTask1"));
    addActivelyReadingTaskGroup(supervisor, 2, Map.of("2", "300"), Set.of("readingTask2"));
    supervisor.getPartitionOffsets().putAll(Map.of("0", "150", "1", "150", "2", "300", "3", "450"));

    // The later task waits for the failed task group to publish
    final ListenableFuture<Boolean> readyToPublish = supervisor.isTaskReadyToPublishSegments(
        "laterTask",
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(STREAM, Map.of("2", "250", "3", "350"), Set.of())
        )
    );
    Assertions.assertFalse(readyToPublish.isDone());

    supervisor.getPendingCompletionTaskGroups(0).get(0).completionTimeout = DateTimes.nowUtc().minusMinutes(1);
    supervisor.runInternal();
    verifyAll();

    // The later task is stopped before it can publish from the unpublished end offsets of the failed task group
    Assertions.assertTrue(readyToPublish.isDone());
    Assertions.assertEquals(Boolean.FALSE, FutureUtils.getUnchecked(readyToPublish, true));

    // The partitions of the failed and the stopped task groups are re-read from the stream
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get("2"));
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get("3"));
    Assertions.assertEquals("150", supervisor.getPartitionOffsets().get("0"));
    Assertions.assertEquals("150", supervisor.getPartitionOffsets().get("1"));

    Assertions.assertEquals(Set.of("readingTask1"), supervisor.getActiveTaskGroup(1).taskIds());
    Assertions.assertEquals(Map.of("0", "150", "3", "10"), supervisor.getActiveTaskGroup(0).startingSequences);
    Assertions.assertEquals(Map.of("2", "10"), supervisor.getActiveTaskGroup(2).startingSequences);

    // The task group that started reading partition 3 before the stopped task groups keeps publishing
    Assertions.assertTrue(supervisor.getPendingCompletionTaskGroups(0).isEmpty());
    Assertions.assertTrue(supervisor.getPendingCompletionTaskGroups(2).isEmpty());
    Assertions.assertEquals(1, supervisor.getPendingCompletionTaskGroups(1).size());
    Assertions.assertEquals(Set.of("olderTask"), supervisor.getPendingCompletionTaskGroups(1).get(0).taskIds());
  }

  @Test
  public void testPendingCompletionTimeout_killsTaskGroupAssignedUnreadPartition_notTaskGroupWithSameId()
  {
    // The task groups are {0, 3}, {1, 4} and {2, 5}
    final SeekableStreamSupervisorIOConfig ioConfig = setupSpecForPendingCompletionTest(6);

    expectRunningTask("failedTask");
    taskQueue.shutdown(EasyMock.eq("failedTask"), EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();

    // Task group 2 is assigned the partition of the failed task group and must be killed. Task group 0 keeps running
    // even though it has the same groupId as the failed task group, since it does not read that partition.
    expectRunningTask("readingTask0");
    expectRunningTask("readingTask1");
    expectRunningTask("readingTask2");
    taskQueue.shutdown(EasyMock.eq("readingTask2"), EasyMock.anyString(), EasyMock.anyObject(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();
    expectCurrentTask("readingTask0", 0, Map.of("0", "150", "3", "350"), ioConfig);
    expectCurrentTask("readingTask1", 1, Map.of("1", "150", "4", "450"), ioConfig);

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    // The failed task group was created when partition 2 was assigned to task group 0, e.g. before Kinesis shards
    // were reassigned
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "failedTask", Map.of("2", "200"));
    addActivelyReadingTaskGroup(supervisor, 0, Map.of("0", "150", "3", "350"), Set.of("readingTask0"));
    addActivelyReadingTaskGroup(supervisor, 1, Map.of("1", "150", "4", "450"), Set.of("readingTask1"));
    // Task group 2 is not reading partition 2, as for a closed Kinesis shard whose end offset was never published
    addActivelyReadingTaskGroup(supervisor, 2, Map.of("5", "550"), Set.of("readingTask2"));
    supervisor.getPartitionOffsets().putAll(Map.of("0", "150", "1", "150", "3", "350", "4", "450", "5", "550"));

    supervisor.getPendingCompletionTaskGroups(0).get(0).completionTimeout = DateTimes.nowUtc().minusMinutes(1);
    supervisor.runInternal();
    verifyAll();

    Assertions.assertEquals(Set.of("readingTask0"), supervisor.getActiveTaskGroup(0).taskIds());
    Assertions.assertEquals(Set.of("readingTask1"), supervisor.getActiveTaskGroup(1).taskIds());
    // Task group 2 is recreated to re-read partition 2
    Assertions.assertEquals(Map.of("2", "10", "5", "550"), supervisor.getActiveTaskGroup(2).startingSequences);
    Assertions.assertTrue(supervisor.getPendingCompletionTaskGroups(0).isEmpty());
  }

  @Test
  public void testPendingCompletionTimeout_afterPublishing_keepsReadingTaskGroupsStartedFromCommittedOffsets()
  {
    final SeekableStreamSupervisorIOConfig ioConfig = setupSpecForPendingCompletionTest(4);

    // The failed task group published its end offsets, but did not complete within the completion timeout, e.g.
    // because handoff took too long
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(STREAM, Map.of("0", "150", "1", "150", "2", "250", "3", "350"))
        )
    ).anyTimes();

    expectRunningTask("failedTask");
    taskQueue.shutdown(EasyMock.eq("failedTask"), EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();

    // None of the actively reading task groups are killed, since they started from the committed offsets
    expectRunningTask("readingTask0");
    expectRunningTask("readingTask1");
    expectRunningTask("readingTask2");
    expectCurrentTask("readingTask0", 0, Map.of("0", "150", "3", "350"), ioConfig);
    expectCurrentTask("readingTask1", 1, Map.of("1", "150"), ioConfig);
    expectCurrentTask("readingTask2", 2, Map.of("2", "250"), ioConfig);

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    supervisor.addDiscoveredTaskToPendingCompletionTaskGroups(0, "failedTask", Map.of("0", "100", "2", "200"));
    addActivelyReadingTaskGroup(supervisor, 0, Map.of("0", "150", "3", "350"), Set.of("readingTask0"));
    addActivelyReadingTaskGroup(supervisor, 1, Map.of("1", "150"), Set.of("readingTask1"));
    addActivelyReadingTaskGroup(supervisor, 2, Map.of("2", "250"), Set.of("readingTask2"));
    supervisor.getPartitionOffsets().putAll(Map.of("0", "150", "1", "150", "2", "250", "3", "350"));

    supervisor.getPendingCompletionTaskGroups(0).get(0).completionTimeout = DateTimes.nowUtc().minusMinutes(1);
    supervisor.runInternal();
    verifyAll();

    Assertions.assertEquals(Set.of("readingTask0"), supervisor.getActiveTaskGroup(0).taskIds());
    Assertions.assertEquals(Set.of("readingTask1"), supervisor.getActiveTaskGroup(1).taskIds());
    Assertions.assertEquals(Set.of("readingTask2"), supervisor.getActiveTaskGroup(2).taskIds());
    Assertions.assertTrue(supervisor.getPendingCompletionTaskGroups(0).isEmpty());
  }

  /**
   * Sets up a supervisor with taskCount 3 reading partitions 0 to {@code numPartitions - 1}, so that the task groups
   * are {0, 3, ...}, {1, 4, ...} and {2, 5, ...}.
   */
  private SeekableStreamSupervisorIOConfig setupSpecForPendingCompletionTest(int numPartitions)
  {
    final SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(3, null);

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    final ImmutableSet.Builder<String> partitionIds = ImmutableSet.builder();
    final ImmutableSet.Builder<StreamPartition<String>> assignment = ImmutableSet.builder();
    for (int partition = 0; partition < numPartitions; partition++) {
      partitionIds.add(String.valueOf(partition));
      assignment.add(StreamPartition.of(STREAM, String.valueOf(partition)));
    }

    EasyMock.reset(recordSupplier);
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(partitionIds.build()).anyTimes();
    EasyMock.expect(recordSupplier.getAssignment()).andReturn(assignment.build()).anyTimes();
    EasyMock.expect(recordSupplier.getLatestSequenceNumber(EasyMock.anyObject())).andReturn("10").anyTimes();

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(ImmutableList.of()).anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    return ioConfig;
  }

  private void addActivelyReadingTaskGroup(
      TestSeekableStreamSupervisor supervisor,
      int groupId,
      Map<String, String> startingSequences,
      Set<String> taskIds
  )
  {
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        groupId,
        ImmutableMap.copyOf(startingSequences),
        null,
        null,
        taskIds,
        Set.of(),
        null
    );
  }

  private void expectRunningTask(String taskId)
  {
    EasyMock.expect(taskStorage.getStatus(taskId)).andReturn(Optional.of(TaskStatus.running(taskId))).anyTimes();
  }

  /**
   * Makes {@link SeekableStreamSupervisor#isTaskCurrent} return true for an actively reading task.
   */
  private void expectCurrentTask(
      String taskId,
      int groupId,
      Map<String, String> startPartitions,
      SeekableStreamSupervisorIOConfig ioConfig
  )
  {
    final SeekableStreamIndexTaskIOConfig taskIoConfig = createTaskIoConfigExt(
        groupId,
        startPartitions,
        startPartitions,
        "test",
        null,
        null,
        Set.of(),
        ioConfig
    );
    final TestSeekableStreamIndexTask task =
        createTestTask(taskId, String.valueOf(groupId), null, taskIoConfig, recordSupplier);
    EasyMock.expect(taskStorage.getTask(taskId)).andReturn(Optional.of(task)).anyTimes();
  }

  @Test
  public void testConnectingToStreamFail()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM))
            .andThrow(new StreamException(new IllegalStateException(EXCEPTION_MSG)))
            .anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CONNECTING_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    List<SupervisorStateManager.ExceptionEvent> exceptionEvents = supervisor.stateManager.getExceptionEvents();
    Assertions.assertEquals(1, exceptionEvents.size());
    Assertions.assertTrue(((SeekableStreamExceptionEvent) exceptionEvents.get(0)).isStreamException());
    Assertions.assertEquals(IllegalStateException.class.getName(), exceptionEvents.get(0).getExceptionClass());
    Assertions.assertEquals(
        StringUtils.format("%s: %s", IllegalStateException.class.getName(), EXCEPTION_MSG),
        exceptionEvents.get(0).getMessage()
    );
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CONNECTING_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(2, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.UNABLE_TO_CONNECT_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testConnectingToStreamFailRecoveryFailRecovery()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM))
            .andThrow(new StreamException(new IllegalStateException()))
            .times(3);
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).times(3);
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM))
            .andThrow(new StreamException(new IllegalStateException()))
            .times(3);
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).times(3);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(ImmutableList.of()).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CONNECTING_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CONNECTING_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.UNABLE_TO_CONNECT_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertEquals(SeekableStreamState.UNABLE_TO_CONNECT_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    supervisor.runInternal();
    Assertions.assertEquals(SeekableStreamState.UNABLE_TO_CONNECT_TO_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    supervisor.runInternal();
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    supervisor.runInternal();
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    supervisor.runInternal();
    Assertions.assertEquals(SeekableStreamState.LOST_CONTACT_WITH_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.LOST_CONTACT_WITH_STREAM, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.LOST_CONTACT_WITH_STREAM, supervisor.stateManager.getSupervisorState());
    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testDiscoveringInitialTasksFailRecoveryFail()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andThrow(new IllegalStateException(EXCEPTION_MSG)).times(3);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).times(6);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andThrow(new IllegalStateException(EXCEPTION_MSG)).times(3);
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.DISCOVERING_INITIAL_TASKS, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    List<SupervisorStateManager.ExceptionEvent> exceptionEvents = supervisor.stateManager.getExceptionEvents();
    Assertions.assertEquals(1, exceptionEvents.size());
    Assertions.assertFalse(((SeekableStreamExceptionEvent) exceptionEvents.get(0)).isStreamException());
    Assertions.assertEquals(IllegalStateException.class.getName(), exceptionEvents.get(0).getExceptionClass());
    Assertions.assertEquals(EXCEPTION_MSG, exceptionEvents.get(0).getMessage());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.DISCOVERING_INITIAL_TASKS, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(2, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testIdleStateTransition() throws Exception
  {
    EasyMock.reset(spec);
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    expectSupervisorConfig(
        spec,
        getDataSchema(),
        new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
            .withStream("stream")
            .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
            .withReplicas(1)
            .withTaskCount(1)
            .withTaskDuration(new Period("PT1H"))
            .withStartDelay(new Period("PT1S"))
            .withSupervisorRunPeriod(new Period("PT30S"))
            .withUseEarliestSequenceNumber(false)
            .withCompletionTimeout(new Period("PT30M"))
            .withLagAggregator(LagAggregator.DEFAULT)
            .withIdleConfig(new IdleConfig(true, 200L))
            .build(),
        getTuningConfig()
    );
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(new DruidMonitorSchedulerConfig() {
      @Override
      public Duration getEmissionDuration()
      {
        return new Period("PT1S").toStandardDuration();
      }
    }).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("test").anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.setStreamOffsets(ImmutableMap.of("0", "10"));
    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    Thread.sleep(100L);
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    Thread.sleep(100L);
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.IDLE, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.IDLE, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    Thread.sleep(100L);
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.IDLE, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.IDLE, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testIdleOnStartUpAndTurnsToRunningAfterLagUpdates()
  {
    Map<String, String> initialOffsets = ImmutableMap.of("0", "10");
    Map<String, String> laterOffsets = ImmutableMap.of("0", "20");

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                STREAM,
                initialOffsets
            )
        )
    ).anyTimes();
    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(spec.getContextValue("tags")).andReturn("").anyTimes();
    expectSupervisorConfig(
        spec,
        getDataSchema(),
        new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
            .withStream("stream")
            .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
            .withReplicas(1)
            .withTaskCount(1)
            .withTaskDuration(new Period("PT1H"))
            .withStartDelay(new Period("PT1S"))
            .withSupervisorRunPeriod(new Period("PT30S"))
            .withUseEarliestSequenceNumber(false)
            .withCompletionTimeout(new Period("PT30M"))
            .withLagAggregator(LagAggregator.DEFAULT)
            .withIdleConfig(new IdleConfig(true, 200L))
            .build(),
        getTuningConfig()
    );
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(new DruidMonitorSchedulerConfig()
    {
      @Override
      public Duration getEmissionDuration()
      {
        return new Period("PT1S").toStandardDuration();
      }
    }).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("test").anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(recordSupplier.isOffsetAvailable(EasyMock.anyObject(), EasyMock.anyObject()))
            .andReturn(true)
            .anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    replayAll();

    TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.setStreamOffsets(initialOffsets);
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.IDLE, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.IDLE, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.setStreamOffsets(laterOffsets);
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());
  }

  @Test
  public void testCreatingTasksFailRecoveryFail()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andThrow(new IllegalStateException(EXCEPTION_MSG)).times(3);
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).times(3);
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andThrow(new IllegalStateException(EXCEPTION_MSG)).times(3);
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(ImmutableList.of()).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CREATING_TASKS, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    List<SupervisorStateManager.ExceptionEvent> exceptionEvents = supervisor.stateManager.getExceptionEvents();
    Assertions.assertEquals(1, exceptionEvents.size());
    Assertions.assertFalse(((SeekableStreamExceptionEvent) exceptionEvents.get(0)).isStreamException());
    Assertions.assertEquals(IllegalStateException.class.getName(), exceptionEvents.get(0).getExceptionClass());
    Assertions.assertEquals(EXCEPTION_MSG, exceptionEvents.get(0).getMessage());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(SeekableStreamState.CREATING_TASKS, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(2, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertEquals(3, supervisor.stateManager.getExceptionEvents().size());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();
    Assertions.assertFalse(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.UNHEALTHY_SUPERVISOR, supervisor.stateManager.getSupervisorState());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testSuspended()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(true).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.SUSPENDED, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.SUSPENDED, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.SUSPENDED, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.SUSPENDED, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    verifyAll();
  }

  @Test
  public void testStopping()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    taskRunner.unregisterListener("testSupervisorId");
    indexTaskClient.close();
    recordSupplier.close();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.stop(false);

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.STOPPING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.STOPPING, supervisor.stateManager.getSupervisorState().getBasicState());

    verifyAll();
  }

  @Test
  public void testStopGracefully() throws Exception
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    taskRunner.unregisterListener("testSupervisorId");
    indexTaskClient.close();
    recordSupplier.close();

    replayAll();
    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.runInternal();
    ListenableFuture<Void> stopFuture = supervisor.stopAsync();
    stopFuture.get();
    verifyAll();
  }

  @Test
  public void testStoppingGracefully()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    taskRunner.unregisterListener("testSupervisorId");
    indexTaskClient.close();
    recordSupplier.close();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.RUNNING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertTrue(supervisor.stateManager.isAtLeastOneSuccessfulRun());

    supervisor.stop(true);

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.STOPPING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.STOPPING, supervisor.stateManager.getSupervisorState().getBasicState());

    // Subsequent run after graceful shutdown has begun
    supervisor.runInternal();
    Assertions.assertEquals(BasicState.STOPPING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.STOPPING, supervisor.stateManager.getSupervisorState().getBasicState());

    verifyAll();
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  public void testCheckpointForActiveTaskGroup() throws InterruptedException, JsonProcessingException
  {
    DateTime startTime = DateTimes.nowUtc();
    SeekableStreamSupervisorIOConfig ioConfig = new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
        .withStream(STREAM)
        .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
        .withReplicas(1)
        .withTaskCount(1)
        .withTaskDuration(new Period("PT1H"))
        .withStartDelay(new Period("PT1S"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withLagAggregator(LagAggregator.DEFAULT)
        .withIdleConfig(new IdleConfig(true, 200L))
        .build();

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(new DruidMonitorSchedulerConfig() {
      @Override
      public Duration getEmissionDuration()
      {
        return new Period("PT2S").toStandardDuration();
      }
    }).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("stream").anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    EasyMock.expect(spec.getContextValue("tags")).andReturn("").anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    SeekableStreamIndexTaskIOConfig taskIoConfig = createTaskIoConfigExt(
            0,
            Collections.singletonMap("0", "10"),
            Collections.singletonMap("0", "20"),
            "test",
            startTime,
            null,
            Collections.emptySet(),
            ioConfig
    );

    SeekableStreamIndexTaskTuningConfig taskTuningConfig = getTuningConfig().convertToTaskTuningConfig();

    TreeMap<Integer, Map<String, Long>> sequenceOffsets = new TreeMap<>();
    sequenceOffsets.put(0, ImmutableMap.of("0", 10L, "1", 20L));

    Map<String, Object> context = new HashMap<>();
    context.put("checkpoints", new ObjectMapper().writeValueAsString(sequenceOffsets));

    TestSeekableStreamIndexTask id1 = new TestSeekableStreamIndexTask(
            "id1",
            null,
            null,
            getDataSchema(),
            taskTuningConfig,
            taskIoConfig,
            context,
            "0",
            null,
            recordSupplier
    );

    TestSeekableStreamIndexTask id2 = new TestSeekableStreamIndexTask(
            "id2",
            null,
            null,
            getDataSchema(),
            taskTuningConfig,
            taskIoConfig,
            context,
            "0",
            null,
            recordSupplier
    );

    TestSeekableStreamIndexTask id3 = new TestSeekableStreamIndexTask(
        "id3",
        null,
        null,
        getDataSchema(),
        taskTuningConfig,
        taskIoConfig,
        context,
        "0",
        null,
        recordSupplier
    );

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    final TaskLocation location3 = TaskLocation.create("testHost3", 145, -1);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));
    workItems.add(new TestTaskRunnerWorkItem(id3, null, location3));

    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(id1.getId(), id1, id2.getId(), id2, id3.getId(), id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id2)).anyTimes();

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID))
            .andReturn(new TestSeekableStreamDataSourceMetadata(null)).anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id1"))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id2"))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id3"))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.PAUSED))
            .anyTimes();

    EasyMock.expect(indexTaskClient.getStartTimeAsync("id1")).andReturn(Futures.immediateFuture(startTime)).anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime)).anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync("id3")).andReturn(Futures.immediateFuture(startTime)).anyTimes();

    ImmutableMap<String, String> partitionOffset = ImmutableMap.of("0", "10");
    final TreeMap<Integer, Map<String, String>> checkpoints = new TreeMap<>();
    checkpoints.put(0, partitionOffset);

    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.pauseAsync("id1"))
            .andReturn(Futures.immediateFuture(partitionOffset))
            .anyTimes();
    EasyMock.expect(indexTaskClient.pauseAsync("id2"))
            .andReturn(Futures.immediateFuture(partitionOffset))
            .anyTimes();
    EasyMock.expect(indexTaskClient.pauseAsync("id3"))
            .andReturn(Futures.immediateFuture(partitionOffset))
            .anyTimes();
    EasyMock.expect(indexTaskClient.setEndOffsetsAsync("id1", partitionOffset, false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.setEndOffsetsAsync("id2", partitionOffset, false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.setEndOffsetsAsync("id3", partitionOffset, false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.resumeAsync("id1"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.resumeAsync("id2"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.resumeAsync("id3"))
            .andReturn(Futures.immediateFuture(false))
            .anyTimes();
    EasyMock.expect(indexTaskClient.stopAsync("id1", false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.stopAsync("id2", false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();

    taskQueue.shutdown(
        "id3",
        "Killing forcefully as task could not be resumed in the"
        + " first supervisor run after Overlord change."
    );
    EasyMock.expectLastCall().atLeastOnce();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.runInternal();

    supervisor.checkpoint(
            0,
            new TestSeekableStreamDataSourceMetadata(
                    new SeekableStreamStartSequenceNumbers<>(STREAM, checkpoints.get(0), ImmutableSet.of())
            )
    );

    while (supervisor.getNoticesQueueSize() > 0) {
      Thread.sleep(100);
    }

    verifyAll();

    Assertions.assertTrue(supervisor.getNoticesQueueSize() == 0);
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  public void testEarlyStoppingOfTaskGroupBasedOnStopTaskCount() throws InterruptedException, JsonProcessingException
  {
    // Assuming tasks have surpassed their duration limit at test execution
    DateTime startTime = DateTimes.nowUtc().minusHours(2);
    // Configure supervisor to stop only one task at a time
    int stopTaskCount = 1;
    SeekableStreamSupervisorIOConfig ioConfig = new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
        .withStream(STREAM)
        .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
        .withReplicas(1)
        .withTaskCount(3)
        .withTaskDuration(new Period("PT1H"))
        .withStartDelay(new Period("PT1S"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withLagAggregator(LagAggregator.DEFAULT)
        .withIdleConfig(new IdleConfig(true, 200L))
        .withStopTaskCount(stopTaskCount)
        .build();

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(new DruidMonitorSchedulerConfig()
    {
      @Override
      public Duration getEmissionDuration()
      {
        return new Period("PT2S").toStandardDuration();
      }
    }).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("stream").anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    EasyMock.expect(spec.getContextValue("tags")).andReturn("").anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    SeekableStreamIndexTaskTuningConfig taskTuningConfig = getTuningConfig().convertToTaskTuningConfig();

    TreeMap<Integer, Map<String, Long>> sequenceOffsets = new TreeMap<>();
    sequenceOffsets.put(0, ImmutableMap.of("0", 10L, "1", 20L));

    Map<String, Object> context = new HashMap<>();
    context.put("checkpoints", new ObjectMapper().writeValueAsString(sequenceOffsets));

    TestSeekableStreamIndexTask id1 = new TestSeekableStreamIndexTask(
        "id1",
        null,
        null,
        getDataSchema(),
        taskTuningConfig,
        createTaskIoConfigExt(
            0,
            Collections.singletonMap("0", "10"),
            Collections.singletonMap("0", "20"),
            "test",
            startTime,
            null,
            Collections.emptySet(),
            ioConfig
        ),
        context,
        "0",
        null,
        recordSupplier
    );

    TestSeekableStreamIndexTask id2 = new TestSeekableStreamIndexTask(
        "id2",
        null,
        null,
        getDataSchema(),
        taskTuningConfig,
        createTaskIoConfigExt(
            1,
            Collections.singletonMap("1", "10"),
            Collections.singletonMap("1", "20"),
            "test",
            startTime,
            null,
            Collections.emptySet(),
            ioConfig
        ),
        context,
        "1",
        null,
        recordSupplier
    );

    TestSeekableStreamIndexTask id3 = new TestSeekableStreamIndexTask(
        "id3",
        null,
        null,
        getDataSchema(),
        taskTuningConfig,
        createTaskIoConfigExt(
            2,
            Collections.singletonMap("2", "10"),
            Collections.singletonMap("2", "20"),
            "test",
            startTime,
            null,
            Collections.emptySet(),
            ioConfig
        ),
        context,
        "2",
        null,
        recordSupplier
    );

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    final TaskLocation location3 = TaskLocation.create("testHost3", 145, -1);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));
    workItems.add(new TestTaskRunnerWorkItem(id3, null, location3));

    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id2.getId())).andReturn(location2).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id3.getId())).andReturn(location3).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(id1.getId(), id1, id2.getId(), id2, id3.getId(), id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id2)).anyTimes();

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID))
            .andReturn(new TestSeekableStreamDataSourceMetadata(null)).anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id1"))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id2"))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id3"))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();

    EasyMock.expect(indexTaskClient.getStartTimeAsync("id1"))
            .andReturn(Futures.immediateFuture(startTime.plusSeconds(1)))
            .anyTimes();
    // Mocking to return the earliest start time for task id2, indicating it's the first group to start
    EasyMock.expect(indexTaskClient.getStartTimeAsync("id2"))
            .andReturn(Futures.immediateFuture(startTime)).anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync("id3"))
            .andReturn(Futures.immediateFuture(startTime.plusSeconds(2)))
            .anyTimes();

    ImmutableMap<String, String> partitionOffset = ImmutableMap.of("0", "10");
    final TreeMap<Integer, Map<String, String>> checkpoints = new TreeMap<>();
    checkpoints.put(0, partitionOffset);

    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.setEndOffsetsAsync("id1", partitionOffset, false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.setEndOffsetsAsync("id2", partitionOffset, false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.setEndOffsetsAsync("id3", partitionOffset, false))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.resumeAsync("id1"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.resumeAsync("id2"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.resumeAsync("id3"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.pauseAsync("id1"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.pauseAsync("id2"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();
    EasyMock.expect(indexTaskClient.pauseAsync("id3"))
            .andReturn(Futures.immediateFuture(true))
            .anyTimes();

    // Expect the earliest-started task (id2) to transition to publishing first
    taskQueue.shutdown("id2", "All tasks in group[%s] failed to transition to publishing state", 1);

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.runInternal();

    Assertions.assertNull(id1.getCurrentRunnerStatus());

    supervisor.checkpoint(
        0,
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(STREAM, checkpoints.get(0), ImmutableSet.of())
        )
    );

    while (supervisor.getNoticesQueueSize() > 0) {
      Thread.sleep(100);
    }

    verifyAll();

    Assertions.assertTrue(supervisor.getNoticesQueueSize() == 0);
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.SECONDS)
  public void testSupervisorStopTaskGroupEarly() throws JsonProcessingException, InterruptedException
  {
    DateTime startTime = DateTimes.nowUtc();
    SeekableStreamSupervisorIOConfig ioConfig = new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
        .withStream(STREAM)
        .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
        .withReplicas(1)
        .withTaskCount(1)
        .withTaskDuration(new Period("PT1H"))
        .withStartDelay(new Period("PT1S"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withLagAggregator(LagAggregator.DEFAULT)
        .withIdleConfig(new IdleConfig(true, 200L))
        .build();

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(new DruidMonitorSchedulerConfig()
    {
      @Override
      public Duration getEmissionDuration()
      {
        return new Period("PT2S").toStandardDuration();
      }
    }).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("stream").anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    EasyMock.expect(spec.getContextValue("tags")).andReturn("").anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(streamingTaskRunner.getStatus()).andReturn(null);
    EasyMock.expect(streamingTaskRunner.getStatus()).andReturn(SeekableStreamIndexTaskRunner.Status.NOT_STARTED);

    SeekableStreamIndexTaskTuningConfig taskTuningConfig = getTuningConfig().convertToTaskTuningConfig();

    TreeMap<Integer, Map<String, Long>> sequenceOffsets = new TreeMap<>();
    sequenceOffsets.put(0, ImmutableMap.of("0", 10L, "1", 20L));

    Map<String, Object> context = new HashMap<>();
    context.put("checkpoints", new ObjectMapper().writeValueAsString(sequenceOffsets));

    TestSeekableStreamIndexTask id1 = new TestSeekableStreamIndexTask(
        "id1",
        null,
        null,
        getDataSchema(),
        taskTuningConfig,
        createTaskIoConfigExt(
            0,
            Collections.singletonMap("0", "10"),
            Collections.singletonMap("0", "20"),
            "test",
            startTime,
            null,
            Collections.emptySet(),
            ioConfig
        ),
        context,
        "0",
        streamingTaskRunner,
        recordSupplier
    );

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));

    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
        .andReturn(Map.of(id1.getId(), id1))
        .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID))
        .andReturn(new TestSeekableStreamDataSourceMetadata(null)).anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id1"))
        .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
        .anyTimes();

    EasyMock.expect(indexTaskClient.getStartTimeAsync("id1"))
        .andReturn(Futures.immediateFuture(startTime.plusSeconds(1)))
        .anyTimes();

    ImmutableMap<String, String> partitionOffset = ImmutableMap.of("0", "10");
    final TreeMap<Integer, Map<String, String>> checkpoints = new TreeMap<>();
    checkpoints.put(0, partitionOffset);

    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
        .andReturn(Futures.immediateFuture(checkpoints))
        .anyTimes();

    // The task should only be pause/resumed in one of the runInternal commands, after stopTaskGroupEarly has been called.
    EasyMock.expect(indexTaskClient.resumeAsync("id1"))
        .andReturn(Futures.immediateFuture(true))
        .once();
    EasyMock.expect(indexTaskClient.pauseAsync("id1"))
        .andReturn(Futures.immediateFuture(true))
        .once();
    taskQueue.shutdown("id1", "All tasks in group[%s] failed to transition to publishing state", 0);

    replayAll();

    final CountDownLatch handoffNoticeHandled = new CountDownLatch(1);
    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor()
    {
      @Override
      protected void emitNoticeProcessTime(String noticeType, long timeInMillis)
      {
        super.emitNoticeProcessTime(noticeType, timeInMillis);
        if ("handoff_task_group_notice".equals(noticeType)) {
          handoffNoticeHandled.countDown();
        }
      }
    };

    supervisor.start();
    supervisor.runInternal();
    supervisor.handoffTaskGroupsEarly(ImmutableList.of(0));

    Assertions.assertNull(id1.getCurrentRunnerStatus());
    Assertions.assertEquals("NOT_STARTED", id1.getCurrentRunnerStatus());

    Assertions.assertTrue(
        handoffNoticeHandled.await(5, TimeUnit.SECONDS),
        "Handoff task group notice was not handled"
    );
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.SECONDS)
  public void testSupervisorStopTaskGroupEarly_taskAlreadyPublishing_isLeftToFinish() throws JsonProcessingException, InterruptedException
  {
    DateTime startTime = DateTimes.nowUtc();
    SeekableStreamSupervisorIOConfig ioConfig = new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
        .withStream(STREAM)
        .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
        .withReplicas(1)
        .withTaskCount(1)
        .withTaskDuration(new Period("PT1H"))
        .withStartDelay(new Period("PT1H"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withLagAggregator(LagAggregator.DEFAULT)
        .build();

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("stream").anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    EasyMock.expect(spec.getContextValue("tags")).andReturn("").anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    SeekableStreamIndexTaskTuningConfig taskTuningConfig = getTuningConfig().convertToTaskTuningConfig();

    TreeMap<Integer, Map<String, Long>> sequenceOffsets = new TreeMap<>();
    sequenceOffsets.put(0, ImmutableMap.of("0", 10L, "1", 20L));

    Map<String, Object> context = new HashMap<>();
    context.put("checkpoints", new ObjectMapper().writeValueAsString(sequenceOffsets));

    TestSeekableStreamIndexTask id1 = new TestSeekableStreamIndexTask(
        "id1",
        null,
        null,
        getDataSchema(),
        taskTuningConfig,
        createTaskIoConfigExt(
            0,
            Collections.singletonMap("0", "10"),
            Collections.singletonMap("0", "20"),
            "test",
            startTime,
            null,
            Collections.emptySet(),
            ioConfig
        ),
        context,
        "0",
        streamingTaskRunner,
        recordSupplier
    );

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));

    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
        .andReturn(Map.of(id1.getId(), id1))
        .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID))
        .andReturn(new TestSeekableStreamDataSourceMetadata(null)).anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync("id1"))
        .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
        .anyTimes();

    EasyMock.expect(indexTaskClient.getStartTimeAsync("id1"))
        .andReturn(Futures.immediateFuture(startTime.plusSeconds(1)))
        .anyTimes();

    ImmutableMap<String, String> partitionOffset = ImmutableMap.of("0", "10");
    final TreeMap<Integer, Map<String, String>> checkpoints = new TreeMap<>();
    checkpoints.put(0, partitionOffset);

    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
        .andReturn(Futures.immediateFuture(checkpoints))
        .anyTimes();

    // Discovery resumes the task once. It then starts publishing on its own, so the early handoff can't pause it,
    // and it must not be shut down.
    EasyMock.expect(indexTaskClient.resumeAsync("id1"))
        .andReturn(Futures.immediateFuture(true))
        .once();
    EasyMock.expect(indexTaskClient.pauseAsync("id1"))
        .andReturn(Futures.immediateFailedFuture(new TaskPublishingException("id1")))
        .once();

    replayAll();

    final CountDownLatch handoffNoticeHandled = new CountDownLatch(1);
    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor()
    {
      @Override
      protected void emitNoticeProcessTime(String noticeType, long timeInMillis)
      {
        super.emitNoticeProcessTime(noticeType, timeInMillis);
        if ("handoff_task_group_notice".equals(noticeType)) {
          handoffNoticeHandled.countDown();
        }
      }
    };

    supervisor.start();
    supervisor.runInternal();
    supervisor.getPartitionOffsets().put(SHARD_ID, "15");
    supervisor.handoffTaskGroupsEarly(ImmutableList.of(0));

    Assertions.assertTrue(
        handoffNoticeHandled.await(5, TimeUnit.SECONDS),
        "Handoff task group notice was not handled"
    );
    supervisor.runInternal();
    final List<SeekableStreamSupervisor.TaskGroup> pendingGroups = supervisor.getPendingCompletionTaskGroups(0);
    Assertions.assertEquals(1, pendingGroups.size());
    Assertions.assertEquals(Set.of("id1"), pendingGroups.get(0).taskIds());
    // The publishing task may commit past the offsets it had reached, so the next start offset is refetched
    Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get(SHARD_ID));
    verifyAll();
  }

  @Test
  public void test_handoffTasksEarly_ignoresPendingCompletionGroupWithSameId() throws InterruptedException
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    replayAll();

    final CountDownLatch firstNotice = new CountDownLatch(1);
    final CountDownLatch secondNotice = new CountDownLatch(1);
    final SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor()
    {
      @Override
      protected void emitNoticeProcessTime(String noticeType, long timeInMillis)
      {
        super.emitNoticeProcessTime(noticeType, timeInMillis);
        if ("handoff_task_group_notice".equals(noticeType)) {
          if (firstNotice.getCount() > 0) {
            firstNotice.countDown();
          } else {
            secondNotice.countDown();
          }
        }
      }
    };

    supervisor.start();
    final SeekableStreamSupervisor.TaskGroup pending = supervisor.addTaskGroupToPendingCompletionTaskGroup(
        0,
        ImmutableMap.of("0", "0"),
        null,
        null,
        ImmutableSet.of("publishing-task"),
        ImmutableSet.of(),
        null
    );
    final SeekableStreamSupervisor.TaskGroup active = supervisor.addTaskGroupToActivelyReadingTaskGroup(
        0,
        ImmutableMap.of("0", "0"),
        null,
        null,
        ImmutableSet.of("replacement-task"),
        ImmutableSet.of(),
        null
    );

    supervisor.handoffTasksEarly(ImmutableSet.of("publishing-task"));
    Assertions.assertTrue(
        firstNotice.await(5, TimeUnit.SECONDS),
        "First handoff notice was not handled"
    );
    Assertions.assertFalse(active.getHandoffEarly());
    Assertions.assertFalse(pending.getHandoffEarly());

    supervisor.handoffTasksEarly(ImmutableSet.of("replacement-task"));
    Assertions.assertTrue(
        secondNotice.await(5, TimeUnit.SECONDS),
        "Second handoff notice was not handled"
    );
    Assertions.assertTrue(active.getHandoffEarly());
    Assertions.assertFalse(pending.getHandoffEarly());

    verifyAll();
  }

  @Test
  public void testEmitBothLag() throws Exception
  {
    expectEmitterSupervisor(false);

    CountDownLatch latch = new CountDownLatch(1);
    TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.LAG,
        ImmutableMap.of("1", 100L, "2", 250L, "3", 500L),
        ImmutableMap.of("1", 10000L, "2", 15000L, "3", 20000L)
    );


    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());


    latch.await();

    final Map<String, Object> dimFilters = ImmutableMap.of(DruidMetrics.TAGS, METRIC_TAGS);
    emitter.verifyValue("ingest/test/lag", dimFilters, 850L);
    emitter.verifyValue("ingest/test/maxLag", dimFilters, 500L);
    emitter.verifyValue("ingest/test/avgLag", dimFilters, 283L);
    emitter.verifyValue("ingest/test/lag/time", dimFilters, 45000L);
    emitter.verifyValue("ingest/test/maxLag/time", dimFilters, 20000L);
    emitter.verifyValue("ingest/test/avgLag/time", dimFilters, 15000L);
    verifyAll();
  }

  @Test
  public void testEmitRecordLag() throws Exception
  {
    expectEmitterSupervisor(false);

    CountDownLatch latch = new CountDownLatch(1);
    TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.LAG,
        ImmutableMap.of("1", 100L, "2", 250L, "3", 500L),
        null
    );

    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());


    latch.await();

    final Map<String, Object> dimFilters = ImmutableMap.of(DruidMetrics.TAGS, METRIC_TAGS);
    emitter.verifyValue("ingest/test/lag", dimFilters, 850L);
    emitter.verifyValue("ingest/test/maxLag", dimFilters, 500L);
    emitter.verifyValue("ingest/test/avgLag", dimFilters, 283L);
    verifyAll();
  }

  @Test
  public void testEmitTimeLag() throws Exception
  {
    expectEmitterSupervisor(false);

    CountDownLatch latch = new CountDownLatch(1);
    TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.LAG,
        null,
        ImmutableMap.of("1", 10000L, "2", 15000L, "3", 20000L)
    );


    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());


    latch.await();

    final Map<String, Object> dimFilters = ImmutableMap.of(DruidMetrics.TAGS, METRIC_TAGS);
    emitter.verifyValue("ingest/test/lag/time", dimFilters, 45000L);
    emitter.verifyValue("ingest/test/maxLag/time", dimFilters, 20000L);
    emitter.verifyValue("ingest/test/avgLag/time", dimFilters, 15000L);

    verifyAll();
  }

  @Test
  public void testEmitNoticesQueueSize() throws Exception
  {
    expectEmitterSupervisor(false);

    CountDownLatch latch = new CountDownLatch(1);
    TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.NOTICE_QUEUE,
        null,
        null
    );


    supervisor.start();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());


    latch.await();

    final Map<String, Object> dimFilters = ImmutableMap.of(
        DruidMetrics.TAGS, METRIC_TAGS,
        DruidMetrics.DATASOURCE, "testDS"
    );
    emitter.verifyValue("ingest/notices/queueSize", dimFilters, 0);

    verifyAll();
  }

  @Test
  public void testEmitNoticesTime() throws Exception
  {
    expectEmitterSupervisor(false);
    CountDownLatch latch = new CountDownLatch(1);
    TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.NOTICE_PROCESS,
        null,
        null
    );
    supervisor.start();
    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.PENDING, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());
    Assertions.assertFalse(supervisor.stateManager.isAtLeastOneSuccessfulRun());
    latch.await();

    final Map<String, Object> dimFilters = ImmutableMap.of(
        DruidMetrics.TAGS, METRIC_TAGS,
        DruidMetrics.DATASOURCE, "testDS",
        "noticeType", "run_notice"
    );
    long observedNoticeTime = emitter.getValue("ingest/notices/time", dimFilters).longValue();
    Assertions.assertTrue(observedNoticeTime > 0);

    verifyAll();
  }

  @Test
  public void testEmitNoLagWhenSuspended() throws Exception
  {
    expectEmitterSupervisor(true);

    CountDownLatch latch = new CountDownLatch(1);
    TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.LAG,
        ImmutableMap.of("1", 100L, "2", 250L, "3", 500L),
        ImmutableMap.of("1", 10000L, "2", 15000L, "3", 20000L)
    );


    supervisor.start();
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.stateManager.isHealthy());
    Assertions.assertEquals(BasicState.SUSPENDED, supervisor.stateManager.getSupervisorState());
    Assertions.assertEquals(BasicState.SUSPENDED, supervisor.stateManager.getSupervisorState().getBasicState());
    Assertions.assertTrue(supervisor.stateManager.getExceptionEvents().isEmpty());


    latch.await();

    emitter.verifyNotEmitted("ingest/test/lag");
    emitter.verifyNotEmitted("ingest/test/maxLag");
    emitter.verifyNotEmitted("ingest/test/avgLag");
    emitter.verifyNotEmitted("ingest/test/lag/time");
    emitter.verifyNotEmitted("ingest/test/maxLag/time");
    emitter.verifyNotEmitted("ingest/test/avgLag/time");

    verifyAll();
  }

  @Test
  public void testGetStats()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.expect(indexTaskClient.getMovingAveragesAsync("task1"))
            .andReturn(Futures.immediateFuture(ImmutableMap.of("prop1", "val1")))
            .times(1);
    EasyMock.expect(indexTaskClient.getMovingAveragesAsync("task2"))
            .andReturn(Futures.immediateFuture(ImmutableMap.of("prop2", "val2")))
            .times(1);
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "0"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "0"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );
    Map<String, Map<String, Object>> stats = supervisor.getStats();

    verifyAll();

    Assertions.assertEquals(1, stats.size());
    Assertions.assertEquals(ImmutableSet.of("0"), stats.keySet());
    Assertions.assertEquals(
        ImmutableMap.of(
            "task1", ImmutableMap.of("prop1", "val1"),
            "task2", ImmutableMap.of("prop2", "val2")
        ),
        stats.get("0")
    );
  }

  @Test
  public void testSupervisorResetAllWithCheckpoints() throws InterruptedException
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.expect(indexerMetadataStorageCoordinator.deleteDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        true
    );
    taskQueue.shutdown("task1", "DataSourceMetadata is not found while reset");
    EasyMock.expectLastCall();
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "6"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    Assertions.assertEquals(1, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(0, supervisor.getNoticesQueueSize());
    Assertions.assertEquals(0, supervisor.getPartitionOffsets().size());

    supervisor.reset(null);
    validateSupervisorStateAfterResetOffsets(supervisor, ImmutableMap.of(), 0);
  }

  @Test
  public void testSupervisorResetOneTaskSpecificOffsetsWithCheckpoints() throws InterruptedException, IOException
  {
    final ImmutableMap<String, String> checkpointOffsets = ImmutableMap.of("0", "0", "1", "10", "2", "20", "3", "30");
    final ImmutableMap<String, String> resetOffsets = ImmutableMap.of("0", "1000", "2", "2500");
    final ImmutableMap<String, String> expectedOffsets = ImmutableMap.of("0", "1000", "1", "10", "2", "2500", "3", "30");

    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                STREAM,
                checkpointOffsets
            )
        )
    );
    EasyMock.expect(indexerMetadataStorageCoordinator.resetDataSourceMetadata(SUPERVISOR_ID, new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            STREAM,
            expectedOffsets
        ))
    )).andReturn(
        true
    );

    taskQueue.shutdown("task1", "DataSourceMetadata is updated while reset offsets is called");
    EasyMock.expectLastCall();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        checkpointOffsets,
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    final DataSourceMetadata resetMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            STREAM,
            resetOffsets
        )
    );

    Assertions.assertEquals(1, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(0, supervisor.getNoticesQueueSize());
    Assertions.assertEquals(0, supervisor.getPartitionOffsets().size());

    supervisor.resetOffsets(resetMetadata);

    validateSupervisorStateAfterResetOffsets(supervisor, resetOffsets, 0);
  }

  @Test
  public void testRegisterNewVersionOfPendingSegment()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);

    Capture<PendingSegmentRecord> captured0 = Capture.newInstance(CaptureType.FIRST);
    Capture<PendingSegmentRecord> captured1 = Capture.newInstance(CaptureType.FIRST);
    EasyMock.expect(
        indexTaskClient.registerNewVersionOfPendingSegmentAsync(EasyMock.eq("task0"), EasyMock.capture(captured0))
    ).andReturn(Futures.immediateFuture(true));
    EasyMock.expect(
        indexTaskClient.registerNewVersionOfPendingSegmentAsync(EasyMock.eq("task2"), EasyMock.capture(captured1))
    ).andReturn(Futures.immediateFuture(true));

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // Spin off two active tasks with each task serving one partition.
    supervisor.getIoConfig().setTaskCount(3);
    supervisor.start();

    final SeekableStreamSupervisor.TaskGroup taskGroup0 = supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        ImmutableSet.of("task0"),
        ImmutableSet.of(),
        null
    );
    final SeekableStreamSupervisor.TaskGroup taskGroup1 = supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "6"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );
    final SeekableStreamSupervisor.TaskGroup taskGroup2 = supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition("2"),
        ImmutableMap.of("2", "100"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    final PendingSegmentRecord pendingSegmentRecord0 = PendingSegmentRecord.create(
        new SegmentIdWithShardSpec(
            "DS",
            Intervals.of("2024/2025"),
            "2024",
            new NumberedShardSpec(1, 0)
        ),
        taskGroup0.getBaseSequenceName(),
        "prevId0",
        "someAppendedSegment0",
        taskGroup0.getBaseSequenceName()
    );
    final PendingSegmentRecord pendingSegmentRecord1 = PendingSegmentRecord.create(
        new SegmentIdWithShardSpec(
            "DS",
            Intervals.of("2024/2025"),
            "2024",
            new NumberedShardSpec(2, 0)
        ),
        taskGroup2.getBaseSequenceName(),
        "prevId1",
        "someAppendedSegment1",
        taskGroup2.getBaseSequenceName()
    );

    supervisor.registerNewVersionOfPendingSegment(pendingSegmentRecord0);
    supervisor.registerNewVersionOfPendingSegment(pendingSegmentRecord1);

    Assertions.assertEquals(pendingSegmentRecord0, captured0.getValue());
    Assertions.assertEquals(pendingSegmentRecord1, captured1.getValue());

    // Both records matched a running task, so each emits a notified metric and none is unmatched.
    Assertions.assertEquals(2, emitter.getMetricEventCount(SegmentUpgradeMetrics.NOTIFIED));
    Assertions.assertEquals(0, emitter.getMetricEventCount(SegmentUpgradeMetrics.UNMATCHED));
    verifyAll();
  }

  @Test
  public void testRegisterNewVersionOfPendingSegmentUnmatchedEmitsMetric()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.getIoConfig().setTaskCount(3);
    supervisor.start();

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        Set.of("task0"),
        Set.of(),
        null
    );

    // A taskAllocatorId that matches no running task group
    final PendingSegmentRecord record = PendingSegmentRecord.create(
        new SegmentIdWithShardSpec("DS", Intervals.of("2024/2025"), "2024", new NumberedShardSpec(1, 0)),
        "no-such-allocator",
        "prevId",
        "someAppendedSegment",
        "no-such-allocator"
    );

    supervisor.registerNewVersionOfPendingSegment(record);

    Assertions.assertEquals(1, emitter.getMetricEventCount(SegmentUpgradeMetrics.UNMATCHED));
    Assertions.assertEquals(0, emitter.getMetricEventCount(SegmentUpgradeMetrics.NOTIFIED));
    verifyAll();
  }

  @Test
  public void testRegisterNewVersionOfPendingSegmentSendFailureEmitsMetric()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.expect(
        indexTaskClient.registerNewVersionOfPendingSegmentAsync(EasyMock.eq("task0"), EasyMock.anyObject())
    ).andReturn(Futures.immediateFailedFuture(new RuntimeException("boom")));
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.getIoConfig().setTaskCount(3);
    supervisor.start();

    final SeekableStreamSupervisor.TaskGroup taskGroup0 = supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        Set.of("task0"),
        Set.of(),
        null
    );

    final PendingSegmentRecord record = PendingSegmentRecord.create(
        new SegmentIdWithShardSpec("DS", Intervals.of("2024/2025"), "2024", new NumberedShardSpec(1, 0)),
        taskGroup0.getBaseSequenceName(),
        "prevId",
        "someAppendedSegment",
        taskGroup0.getBaseSequenceName()
    );

    supervisor.registerNewVersionOfPendingSegment(record);

    // The record matched task0 (so notified fires) but delivery failed over the wire (so sendFailed fires).
    Assertions.assertEquals(1, emitter.getMetricEventCount(SegmentUpgradeMetrics.NOTIFIED));
    Assertions.assertEquals(1, emitter.getMetricEventCount(SegmentUpgradeMetrics.SEND_FAILED));
    verifyAll();
  }

  @Test
  public void testSupervisorResetSpecificOffsetsTasksWithCheckpoints() throws InterruptedException, IOException
  {
    final ImmutableMap<String, String> checkpointOffsets = ImmutableMap.of("0", "5", "1", "6", "2", "100");
    final ImmutableMap<String, String> resetOffsets = ImmutableMap.of("0", "10", "1", "8");
    final ImmutableMap<String, String> expectedOffsets = ImmutableMap.of("0", "10", "1", "8", "2", "100");

    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                STREAM,
                checkpointOffsets
            )
        )
    );

    EasyMock.expect(indexerMetadataStorageCoordinator.resetDataSourceMetadata(SUPERVISOR_ID, new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            "stream",
            expectedOffsets
        )
    ))).andReturn(true);
    taskQueue.shutdown("task1", "DataSourceMetadata is updated while reset offsets is called");
    EasyMock.expectLastCall();

    taskQueue.shutdown("task2", "DataSourceMetadata is updated while reset offsets is called");
    EasyMock.expectLastCall();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // Spin off two active tasks with each task serving one partition.
    supervisor.getIoConfig().setTaskCount(3);
    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "6"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("2"),
        ImmutableMap.of("2", "100"),
        null,
        null,
        ImmutableSet.of("task3"),
        ImmutableSet.of(),
        null
    );

    final DataSourceMetadata resetMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            STREAM,
            resetOffsets
        )
    );

    Assertions.assertEquals(3, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(0, supervisor.getNoticesQueueSize());
    Assertions.assertEquals(0, supervisor.getPartitionOffsets().size());

    supervisor.resetOffsets(resetMetadata);

    validateSupervisorStateAfterResetOffsets(supervisor, resetOffsets, 1);
  }

  @Test
  public void testSupervisorResetOffsetsWithNoCheckpoints() throws InterruptedException
  {
    final ImmutableMap<String, String> resetOffsets = ImmutableMap.of("0", "10", "1", "8");
    final ImmutableMap<String, String> expectedOffsets = ImmutableMap.copyOf(resetOffsets);

    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(null);
    EasyMock.expect(indexerMetadataStorageCoordinator.insertDataSourceMetadata(SUPERVISOR_ID, new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            "stream",
            expectedOffsets
        )
    ))).andReturn(true);
    taskQueue.shutdown("task1", "DataSourceMetadata is updated while reset offsets is called");
    EasyMock.expectLastCall();

    taskQueue.shutdown("task2", "DataSourceMetadata is updated while reset offsets is called");
    EasyMock.expectLastCall();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // Spin off three active tasks with each task serving one partition.
    supervisor.getIoConfig().setTaskCount(3);
    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "6"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("2"),
        ImmutableMap.of("2", "100"),
        null,
        null,
        ImmutableSet.of("task3"),
        ImmutableSet.of(),
        null
    );

    final DataSourceMetadata resetMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            STREAM,
            resetOffsets
        )
    );

    Assertions.assertEquals(3, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(0, supervisor.getNoticesQueueSize());
    Assertions.assertEquals(0, supervisor.getPartitionOffsets().size());

    supervisor.resetOffsets(resetMetadata);

    validateSupervisorStateAfterResetOffsets(supervisor, resetOffsets, 1);
  }


  @Test
  public void testSupervisorResetWithNoPartitions() throws IOException, InterruptedException
  {
    final ImmutableMap<String, String> checkpointOffsets = ImmutableMap.of("0", "5", "1", "6");
    final ImmutableMap<String, String> resetOffsets = ImmutableMap.of();
    final ImmutableMap<String, String> expectedOffsets = ImmutableMap.of("0", "5", "1", "6");

    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                STREAM,
                checkpointOffsets
            )
        )
    );
    EasyMock.expect(indexerMetadataStorageCoordinator.resetDataSourceMetadata(SUPERVISOR_ID, new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            "stream",
            expectedOffsets
        )
    ))).andReturn(true);

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // Spin off two active tasks with each task serving one partition.
    supervisor.getIoConfig().setTaskCount(2);
    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "6"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    final DataSourceMetadata resetMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            STREAM,
            resetOffsets
        )
    );

    Assertions.assertEquals(2, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(0, supervisor.getNoticesQueueSize());
    Assertions.assertEquals(0, supervisor.getPartitionOffsets().size());

    supervisor.resetOffsets(resetMetadata);

    validateSupervisorStateAfterResetOffsets(supervisor, resetOffsets, 2);
  }

  @Test
  public void testSupervisorResetWithNewPartition() throws IOException, InterruptedException
  {
    final ImmutableMap<String, String> checkpointOffsets = ImmutableMap.of("0", "5", "1", "6");
    final ImmutableMap<String, String> resetOffsets = ImmutableMap.of("2", "20");
    final ImmutableMap<String, String> expectedOffsets = ImmutableMap.of("0", "5", "1", "6", "2", "20");

    EasyMock.expect(spec.isSuspended()).andReturn(false);
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID)).andReturn(
        new TestSeekableStreamDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                STREAM,
                checkpointOffsets
            )
        )
    );
    EasyMock.expect(indexerMetadataStorageCoordinator.resetDataSourceMetadata(SUPERVISOR_ID, new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            "stream",
            expectedOffsets
        )
    ))).andReturn(true);
    taskQueue.shutdown("task1", "DataSourceMetadata is updated while reset offsets is called");
    EasyMock.expectLastCall();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // Spin off two active tasks with each task serving one partition.
    supervisor.getIoConfig().setTaskCount(2);
    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "5"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "6"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    final DataSourceMetadata resetMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            STREAM,
            resetOffsets
        )
    );

    Assertions.assertEquals(2, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(0, supervisor.getNoticesQueueSize());
    Assertions.assertEquals(0, supervisor.getPartitionOffsets().size());

    supervisor.resetOffsets(resetMetadata);

    validateSupervisorStateAfterResetOffsets(supervisor, resetOffsets, 1);
  }

  @Test
  public void testSupervisorNoResetDataSourceMetadata()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "0"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "0"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    verifyAll();

    assertInvalidInputException(
        Assertions.assertThrows(DruidException.class, () -> supervisor.resetOffsets(null)),
        "Reset dataSourceMetadata is required for resetOffsets."
    );
  }

  @Test
  public void testSupervisorResetWithInvalidStartSequenceMetadata()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "0"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "0"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    verifyAll();

    final DataSourceMetadata dataSourceMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamStartSequenceNumbers<>(
            "i-am-not-real",
            ImmutableMap.of("0", "10", "1", "20", "2", "30"),
            ImmutableSet.of()
        )
    );

    assertInvalidInputException(
        Assertions.assertThrows(DruidException.class, () -> supervisor.resetOffsets(dataSourceMetadata)),
        StringUtils.format(
            "Provided datasourceMetadata[%s] is invalid. Sequence numbers can only be of type[SeekableStreamEndSequenceNumbers], but found[SeekableStreamStartSequenceNumbers].",
            dataSourceMetadata
        )
    );
  }

  @Test
  public void testSupervisorResetInvalidStream()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false);
    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition("0"),
        ImmutableMap.of("0", "0"),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition("1"),
        ImmutableMap.of("1", "0"),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    verifyAll();

    final DataSourceMetadata dataSourceMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(
            "i-am-not-real",
            ImmutableMap.of("0", "10", "1", "20", "2", "30")
        )
    );

    assertInvalidInputException(
        Assertions.assertThrows(DruidException.class, () -> supervisor.resetOffsets(dataSourceMetadata)),
        "Stream[i-am-not-real] doesn't exist in the supervisor[testSupervisorId]. Supervisor is consuming stream[stream]."
    );
  }

  @Test
  public void testStaleOffsetsNegativeLagNotEmitted() throws Exception
  {
    expectEmitterSupervisor(false);

    CountDownLatch latch = new CountDownLatch(1);

    final TestEmittingTestSeekableStreamSupervisor supervisor = new TestEmittingTestSeekableStreamSupervisor(
        latch,
        TestEmittingTestSeekableStreamSupervisor.LAG,
        // Record lag must not be emitted
        ImmutableMap.of("0", 10L, "1", -100L),
        null
    );
    supervisor.start();
    // Forcibly set the offsets to be stale
    supervisor.sequenceLastUpdated = DateTimes.nowUtc().minus(Integer.MAX_VALUE);

    latch.await();

    supervisor.emitLag();
    Assertions.assertEquals(0, emitter.getMetricEvents("ingest/test/lag").size());
    Assertions.assertEquals(0, emitter.getMetricEvents("ingest/test/maxLag").size());
    Assertions.assertEquals(0, emitter.getMetricEvents("ingest/test/avgLag").size());
  }

  private void validateSupervisorStateAfterResetOffsets(
      final TestSeekableStreamSupervisor supervisor,
      final ImmutableMap<String, String> expectedResetOffsets,
      final int expectedActiveTaskCount
  ) throws InterruptedException
  {
    // Wait for the notice queue to be drained asynchronously before we validate the supervisor's final state.
    while (supervisor.getNoticesQueueSize() > 0) {
      Thread.sleep(100);
    }
    Thread.sleep(1000);
    Assertions.assertEquals(expectedActiveTaskCount, supervisor.getActiveTaskGroupsCount());
    Assertions.assertEquals(expectedResetOffsets.size(), supervisor.getPartitionOffsets().size());
    for (Map.Entry<String, String> entry : expectedResetOffsets.entrySet()) {
      Assertions.assertEquals(supervisor.getNotSetMarker(), supervisor.getPartitionOffsets().get(entry.getKey()));
    }
    verifyAll();
  }

  @Test
  public void testScheduleReporting()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    DruidMonitorSchedulerConfig config = new DruidMonitorSchedulerConfig();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(config).times(2);
    // ScheduledExecutors.scheduleWithFixedDelay and scheduleAtFixedRate use exec.schedule internally,
    // so we expect 3 schedule calls (1 for delay-based offset fetching, 2 for fixed-rate lag/queue reporting)
    ScheduledExecutorService executorService = EasyMock.createMock(ScheduledExecutorService.class);
    EasyMock.expect(executorService.schedule(EasyMock.anyObject(Runnable.class), EasyMock.anyLong(), EasyMock.eq(TimeUnit.MILLISECONDS))).andReturn(EasyMock.createMock(ScheduledFuture.class)).times(3);
    EasyMock.expect(executorService.isShutdown()).andReturn(false).anyTimes();

    EasyMock.replay(executorService, spec);
    final BaseTestSeekableStreamSupervisor supervisor = new BaseTestSeekableStreamSupervisor()
    {
      @Override
      public LagStats computeLagStats()
      {
        return new LagStats(0, 0, 0);
      }

      @Override
      protected boolean isEndOffsetExclusive()
      {
        return true;
      }

      @Override
      protected boolean isOffsetAtOrBeyond(String current, String target)
      {
        return Long.parseLong(current) >= Long.parseLong(target);
      }

      @Override
      protected String createPartitionIdFromString(String partitionIdString)
      {
        return partitionIdString;
      }

      @Override
      protected String createSequenceOffsetFromObject(Object offsetObj)
      {
        return offsetObj.toString();
      }
    };
    supervisor.scheduleReporting(executorService);
    EasyMock.verify(executorService, spec);
  }

  @Test
  public void test_calculateWorkerThreads_shouldHonourWorkerConfig()
  {
    final int numWorkerThreads = 5;
    final int taskCount = 1;
    SeekableStreamSupervisorTuningConfig tuningConfig = createSupervisorTuningConfigWithWorkerThreads(numWorkerThreads);
    SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(taskCount, null);
    Assertions.assertEquals(numWorkerThreads, SeekableStreamSupervisor.calculateWorkerThreads(tuningConfig, ioConfig));
  }

  @Test
  public void test_calculateWorkerThreads_shouldUseDefaultWorkerThreads()
  {
    final int taskCount = 1;
    SeekableStreamSupervisorTuningConfig tuningConfig = createSupervisorTuningConfig();
    SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(taskCount, null);
    Assertions.assertEquals(
        DEFAULT_WORKER_THREADS,
        SeekableStreamSupervisor.calculateWorkerThreads(tuningConfig, ioConfig)
    );
  }

  @Test
  public void test_calculateWorkerThreads_shouldUseMinimumWorkerThreadstWithTasks()
  {
    final int taskCount = 7;
    SeekableStreamSupervisorTuningConfig tuningConfig = createSupervisorTuningConfig();
    SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(taskCount, null);
    Assertions.assertEquals(
        DEFAULT_WORKER_THREADS,
        SeekableStreamSupervisor.calculateWorkerThreads(tuningConfig, ioConfig)
    );
  }

  @Test
  public void test_calculateWorkerThreads_shouldUseFactorOfTaskCount()
  {
    final int taskCount = 18;
    SeekableStreamSupervisorTuningConfig tuningConfig = createSupervisorTuningConfig();
    SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(taskCount, null);
    Assertions.assertEquals(
        taskCount / DEFAULT_TASKS_PER_WORKER_THREAD,
        SeekableStreamSupervisor.calculateWorkerThreads(tuningConfig, ioConfig)
    );
  }

  @Test
  public void test_calculateWorkerThreads_shouldUseAutoScalerConfig()
  {
    final int taskCountMax = 21;
    final int taskCountMin = 5;
    SeekableStreamSupervisorTuningConfig tuningConfig = createSupervisorTuningConfig();
    AutoScalerConfig autoScalerConfig = new LagBasedAutoScalerConfig(
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        taskCountMax,
        null,
        taskCountMin,
        null,
        null,
        true,
        null,
        null,
        null,
        null,
        null
    );
    SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(1, autoScalerConfig, null);
    Assertions.assertEquals(
        taskCountMax / DEFAULT_TASKS_PER_WORKER_THREAD,
        SeekableStreamSupervisor.calculateWorkerThreads(tuningConfig, ioConfig)
    );
  }

  private void expectEmitterSupervisor(boolean suspended)
  {
    spec = createMock(SeekableStreamSupervisorSpec.class);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(
        spec,
        getDataSchema(),
        new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
            .withStream("stream")
            .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
            .withReplicas(1)
            .withTaskCount(1)
            .withTaskDuration(new Period("PT1H"))
            .withStartDelay(new Period("PT1S"))
            .withSupervisorRunPeriod(new Period("PT30S"))
            .withUseEarliestSequenceNumber(false)
            .withCompletionTimeout(new Period("PT30M"))
            .withLagAggregator(LagAggregator.DEFAULT)
            .build(),
        getTuningConfig()
    );
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getMonitorSchedulerConfig()).andReturn(new DruidMonitorSchedulerConfig() {
      @Override
      public Duration getEmissionDuration()
      {
        return new Period("PT1S").toStandardDuration();
      }
    }).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(suspended).anyTimes();
    EasyMock.expect(spec.getType()).andReturn("test").anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();

    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();
  }

  @Test
  public void testMaxAllowedStopsWithStopTaskCountRatio()
  {
    LagAggregator lagAggregator = createMock(LagAggregator.class);
    AutoScalerConfig autoScalerConfig = new LagBasedAutoScalerConfig(
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        45,
        null,
        5,
        null,
        null,
        true,
        null,
        null,
        null,
        null,
        0.4
    );
    SeekableStreamSupervisorIOConfig config = new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
        .withStream("stream")
        .withReplicas(1)
        .withTaskDuration(new Period("PT1H"))
        .withStartDelay(new Period("PT1S"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withAutoScalerConfig(autoScalerConfig)
        .withLagAggregator(lagAggregator)
        .withStopTaskCount(1) // ensure this is overridden
        .build();

    Assertions.assertEquals(2, config.getMaxAllowedStops());
    config.setTaskCount(30);
    Assertions.assertEquals(12, config.getMaxAllowedStops());
  }

  @Test
  public void testCreateAutoscalerStoresAndReturnsAutoscaler()
  {
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();

    replayAll();

    SeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // Test that createAutoscaler returns null when spec returns null
    SeekableStreamSupervisorSpec mockSpec = EasyMock.createMock(SeekableStreamSupervisorSpec.class);
    EasyMock.expect(mockSpec.createAutoscaler(supervisor)).andReturn(null).once();
    EasyMock.replay(mockSpec);

    Assertions.assertNull(supervisor.createAutoscaler(mockSpec));
    EasyMock.verify(mockSpec);

    verifyAll();
  }

  @Test
  public void testComputeUnassignedServerPriorities_whenMultipleReplicasPerPriorityIsSet()
  {
    final SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(5, Map.of(10, 2, 20, 3));

    Assertions.assertEquals(5, (int) ioConfig.getReplicas());

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    replayAll();

    TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();

    // No tasks assigned yet, need all 5 replicas
    final SeekableStreamSupervisor<String, String, ByteEntity>.TaskGroup taskGroup1 =
        supervisor.addTaskGroupToActivelyReadingTaskGroup(
            0,
            ImmutableMap.of("0", "0"),
            null,
            null,
            Set.of(),
            Set.of(),
            Map.of()
        );

    Assertions.assertEquals(List.of(20, 20, 20, 10, 10), supervisor.computeUnassignedServerPriorities(taskGroup1, 5));

    // Two tasks with priority 10 already assigned, need 3 more replicas
    final SeekableStreamSupervisor<String, String, ByteEntity>.TaskGroup taskGroup2 =
        supervisor.addTaskGroupToActivelyReadingTaskGroup(
            1,
            ImmutableMap.of("0", "0"),
            null,
            null,
            Set.of("task1", "task2"),
            Set.of(),
            Map.of("task1", 10, "task2", 10)
        );

    Assertions.assertEquals(List.of(20, 20, 20), supervisor.computeUnassignedServerPriorities(taskGroup2, 3));

    // Two tasks with priority 10 and one with priority 20 assigned, need 2 more replicas
    final SeekableStreamSupervisor<String, String, ByteEntity>.TaskGroup taskGroup3 =
        supervisor.addTaskGroupToActivelyReadingTaskGroup(
            2,
            ImmutableMap.of("0", "0"),
            null,
            null,
            Set.of("task1", "task2", "task3"),
            Set.of(),
            Map.of("task1", 10, "task2", 10, "task3", 20)
        );

    Assertions.assertEquals(List.of(20, 20), supervisor.computeUnassignedServerPriorities(taskGroup3, 2));

    verifyAll();
  }

  /**
   * A bounded task group that has reached its configured end offsets is not topped up with replacement replicas,
   * exercising the metadata-based completion path (non-empty range with committed offsets at the end).
   */
  @Test
  public void testCreateNewTasks_boundedGroupReachedEnd_doesNotTopUpReplicas()
  {
    // replicas = 2, taskCount = 1, non-empty bounded range [0, 100).
    final BoundedStreamConfig boundedConfig = new BoundedStreamConfig(
        ImmutableMap.of("0", "0"),
        ImmutableMap.of("0", "100")
    );
    final SeekableStreamSupervisorIOConfig ioConfig =
        new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
            .withStream(STREAM)
            .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
            .withReplicas(2)
            .withTaskCount(1)
            .withTaskDuration(new Period("PT1H"))
            .withStartDelay(new Period("P1D"))
            .withSupervisorRunPeriod(new Period("PT30S"))
            .withUseEarliestSequenceNumber(false)
            .withCompletionTimeout(new Period("PT30M"))
            .withLagAggregator(LagAggregator.DEFAULT)
            .withBoundedStreamConfig(boundedConfig)
            .build();

    // A single already-running task for group 0 whose committed offset ("100") has reached the configured end, so the
    // group has one task, i.e. fewer than the configured replica count (2). That would normally trigger a top-up.
    // minMsgTime/maxMsgTime and start sequences must match the injected task group so isTaskCurrent() keeps the task.
    final SeekableStreamIndexTaskIOConfig taskIoConfig = createTaskIoConfigExt(
        0,
        Map.of("0", "100"),
        Map.of("0", "100"),
        "test",
        null,
        null,
        Set.of(),
        ioConfig
    );
    final TestSeekableStreamIndexTask task1 = createTestTask("task1", "0", null, taskIoConfig, recordSupplier);

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    // Metadata store reports committed offsets that have reached the end, with a bounded config matching the
    // supervisor's, so hasTaskGroupReachedBoundedEnd() returns true through its metadata-offset path.
    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID))
            .andReturn(new TestSeekableStreamDataSourceMetadata(
                new SeekableStreamEndSequenceNumbers<>(STREAM, ImmutableMap.of("0", "100")),
                boundedConfig
            ))
            .anyTimes();

    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of("0")).anyTimes();
    EasyMock.expect(taskStorage.getStatus("task1")).andReturn(Optional.of(TaskStatus.running("task1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("task1")).andReturn(Optional.of(task1)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(task1.getId(), task1))
            .anyTimes();
    // Task checkpoints match the reached-end committed offsets so the task is not killed as inconsistent.
    final TreeMap<Integer, Map<String, String>> task1Checkpoints = new TreeMap<>();
    task1Checkpoints.put(0, ImmutableMap.of("0", "100"));
    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(task1Checkpoints))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCurrentOffsetsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(ImmutableMap.of("0", "100")))
            .anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(ImmutableList.of()).anyTimes();

    final Capture<Task> submittedTasks = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskQueue.add(EasyMock.capture(submittedTasks))).andReturn(true).anyTimes();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    // Pre-populate an actively-reading task group with the single running task. This keeps isBoundedWorkComplete()
    // false (there is an active group), so runInternal() flows through to createNewTasks() rather than short-circuiting
    // on completion, and it models the real churn scenario where a completed replica has exited leaving fewer tasks
    // than the configured replica count.
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        0,
        ImmutableMap.of("0", "100"),
        null,
        null,
        Set.of("task1"),
        Set.of(),
        Map.of()
    );
    supervisor.runInternal();

    Assertions.assertFalse(
        submittedTasks.hasCaptured(),
        "No replica top-up task should be submitted for a bounded task group that has reached its end offsets"
    );
    Assertions.assertEquals(1, supervisor.getActiveTaskGroup(0).tasks.size());

    verifyAll();
  }

  /**
   * Verifies that when N stored offsets are all outside stream retention, all N partitions are collected in a single
   * pass and reset together in one {@code resetInternal()} call, producing exactly one exception event.
   */
  @Test
  public void testBatchResetOfMultipleUnavailableOffsets() throws IOException
  {
    final StreamPartition<String> shard1Partition = StreamPartition.of(STREAM, "1");
    final ImmutableMap<String, String> storedOffsets = ImmutableMap.of("0", "5", "1", "10");

    final SeekableStreamSupervisorTuningConfig tuningConfigWithAutoReset = new SeekableStreamSupervisorTuningConfig()
    {
      @Override
      public Integer getWorkerThreads()
      {
        return 1;
      }

      @Override
      public Long getChatRetries()
      {
        return 1L;
      }

      @Override
      public Duration getHttpTimeout()
      {
        return new Period("PT1M").toStandardDuration();
      }

      @Override
      public Duration getShutdownTimeout()
      {
        return new Period("PT1S").toStandardDuration();
      }

      @Override
      public Duration getRepartitionTransitionDuration()
      {
        return new Period("PT2M").toStandardDuration();
      }

      @Override
      public Duration getOffsetFetchPeriod()
      {
        return new Period("PT5M").toStandardDuration();
      }

      @Override
      public SeekableStreamIndexTaskTuningConfig convertToTaskTuningConfig()
      {
        return new SeekableStreamIndexTaskTuningConfig(
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            true,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        )
        {
          @Override
          public SeekableStreamIndexTaskTuningConfig withBasePersistDirectory(File dir)
          {
            return null;
          }

          @Override
          public String toString()
          {
            return null;
          }
        };
      }
    };

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), createSupervisorIOConfig(), tuningConfigWithAutoReset);
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    final TestSeekableStreamDataSourceMetadata storedMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(STREAM, storedOffsets)
    );
    // After resetting both stale partitions, no offsets remain in the metadata store.
    final TestSeekableStreamDataSourceMetadata expectedAfterReset = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(STREAM, ImmutableMap.of())
    );

    EasyMock.reset(indexerMetadataStorageCoordinator);
    // Called once in getOffsetsFromMetadataStorage() and once inside resetInternal().
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(SUPERVISOR_ID))
            .andReturn(storedMetadata)
            .anyTimes();
    // Must be called exactly once — not once per unavailable partition.
    EasyMock.expect(
        indexerMetadataStorageCoordinator.resetDataSourceMetadata(SUPERVISOR_ID, expectedAfterReset)
    ).andReturn(true).times(1);

    EasyMock.reset(recordSupplier);
    EasyMock.expect(recordSupplier.getAssignment())
            .andReturn(ImmutableSet.of(SHARD0_PARTITION, shard1Partition))
            .anyTimes();
    EasyMock.expect(recordSupplier.getLatestSequenceNumber(EasyMock.anyObject()))
            .andReturn("10")
            .anyTimes();
    EasyMock.expect(recordSupplier.getPartitionIds(STREAM))
            .andReturn(ImmutableSet.of(SHARD_ID, "1"))
            .anyTimes();
    // Both stored offsets are outside stream retention.
    EasyMock.expect(recordSupplier.isOffsetAvailable(EasyMock.anyObject(), EasyMock.anyObject()))
            .andReturn(false)
            .anyTimes();

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();

    replayAll();

    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor()
    {
      @Override
      public SeekableStreamDataSourceMetadata<String, String> createDataSourceMetaDataForReset(
          String stream,
          Map<String, String> map
      )
      {
        return new TestSeekableStreamDataSourceMetadata(new SeekableStreamEndSequenceNumbers<>(stream, map));
      }
    };

    supervisor.start();
    supervisor.runInternal();

    // The StreamException is recorded exactly once — not once per unavailable partition.
    final List<SupervisorStateManager.ExceptionEvent> exceptionEvents = supervisor.stateManager.getExceptionEvents();
    Assertions.assertEquals(1, exceptionEvents.size());
    Assertions.assertTrue(((SeekableStreamExceptionEvent) exceptionEvents.get(0)).isStreamException());

    // EasyMock validates that resetDataSourceMetadata was called exactly once (see .times(1) above).
    verifyAll();
  }

  private static DataSchema getDataSchema()
  {
    List<DimensionSchema> dimensions = new ArrayList<>();
    dimensions.add(StringDimensionSchema.create("dim1"));
    dimensions.add(StringDimensionSchema.create("dim2"));

    return DataSchema.builder()
                     .withDataSource(DATASOURCE)
                     .withTimestamp(new TimestampSpec("timestamp", "iso", null))
                     .withDimensions(dimensions)
                     .withAggregators(new CountAggregatorFactory("rows"))
                     .withGranularity(
                         new UniformGranularitySpec(
                             Granularities.HOUR,
                             Granularities.NONE,
                             ImmutableList.of()
                         )
                     )
                     .build();
  }

  private static SeekableStreamSupervisorIOConfig createSupervisorIOConfig()
  {
    return createSupervisorIOConfig(1, OBJECT_MAPPER.convertValue(getProperties(), AutoScalerConfig.class), null);
  }

  private static SeekableStreamSupervisorIOConfig createSupervisorIOConfig(
      int taskCount,
      @Nullable Map<Integer, Integer> serverPriorityToReplicas
  )
  {
    return createSupervisorIOConfig(taskCount, null, serverPriorityToReplicas);
  }

  private static SeekableStreamSupervisorIOConfig createSupervisorIOConfig(
      int taskCount,
      @Nullable AutoScalerConfig autoScalerConfig,
      @Nullable Map<Integer, Integer> serverPriorityToReplicas
  )
  {
    return new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder()
        .withStream("stream")
        .withInputFormat(new JsonInputFormat(new JSONPathSpec(true, List.of()), Map.of(), false, false, false))
        .withReplicas(serverPriorityToReplicas == null
                      ? 1
                      : serverPriorityToReplicas.values().stream().mapToInt(Integer::intValue).sum())
        .withTaskCount(taskCount)
        .withTaskDuration(new Period("PT1H"))
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withAutoScalerConfig(autoScalerConfig)
        .withLagAggregator(LagAggregator.DEFAULT)
        .withServerPriorityToReplicas(serverPriorityToReplicas)
        .build();
  }

  private static Map<String, Object> getProperties()
  {
    HashMap<String, Object> autoScalerConfig = new HashMap<>();
    autoScalerConfig.put("enableTaskAutoScaler", true);
    autoScalerConfig.put("lagCollectionIntervalMillis", 500);
    autoScalerConfig.put("lagCollectionRangeMillis", 500);
    autoScalerConfig.put("scaleOutThreshold", 5000000);
    autoScalerConfig.put("triggerScaleOutFractionThreshold", 0.3);
    autoScalerConfig.put("scaleInThreshold", 1000000);
    autoScalerConfig.put("triggerScaleInFractionThreshold", 0.8);
    autoScalerConfig.put("scaleActionStartDelayMillis", 0);
    autoScalerConfig.put("scaleActionPeriodMillis", 100);
    autoScalerConfig.put("taskCountMax", 8);
    autoScalerConfig.put("taskCountMin", 1);
    autoScalerConfig.put("scaleInStep", 1);
    autoScalerConfig.put("scaleOutStep", 2);
    autoScalerConfig.put("minScaleUpDelay", "PT20M");
    autoScalerConfig.put("minScaleDownDelay", "PT20M");
    return autoScalerConfig;
  }

  private static SeekableStreamSupervisorTuningConfig getTuningConfig()
  {
    return createSupervisorTuningConfigWithWorkerThreads(1);
  }

  public static SeekableStreamSupervisorTuningConfig createSupervisorTuningConfig()
  {
    return createSupervisorTuningConfigWithWorkerThreads(null);
  }

  private static SeekableStreamSupervisorTuningConfig createSupervisorTuningConfigWithWorkerThreads(@Nullable Integer workerThreads)
  {
    return new SeekableStreamSupervisorTuningConfig()
    {
      @Override
      public Integer getWorkerThreads()
      {
        return workerThreads;
      }

      @Override
      public Long getChatRetries()
      {
        return 1L;
      }

      @Override
      public Duration getHttpTimeout()
      {
        return new Period("PT1M").toStandardDuration();
      }

      @Override
      public Duration getShutdownTimeout()
      {
        return new Period("PT1S").toStandardDuration();
      }

      @Override
      public Duration getRepartitionTransitionDuration()
      {
        return new Period("PT2M").toStandardDuration();
      }

      @Override
      public Duration getOffsetFetchPeriod()
      {
        return new Period("PT5M").toStandardDuration();
      }

      @Override
      public SeekableStreamIndexTaskTuningConfig convertToTaskTuningConfig()
      {
        return new SeekableStreamIndexTaskTuningConfig(
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        )
        {
          @Override
          public SeekableStreamIndexTaskTuningConfig withBasePersistDirectory(File dir)
          {
            return null;
          }

          @Override
          public String toString()
          {
            return null;
          }
        };
      }
    };
  }


  private abstract class BaseTestSeekableStreamSupervisor extends SeekableStreamSupervisor<String, String, ByteEntity>
  {
    private BaseTestSeekableStreamSupervisor()
    {
      super(
          "testSupervisorId",
          taskStorage,
          taskMaster,
          indexerMetadataStorageCoordinator,
          taskClientFactory,
          OBJECT_MAPPER,
          spec,
          rowIngestionMetersFactory,
          false
      );
    }

    @Override
    protected String baseTaskName()
    {
      return "test";
    }

    @Override
    public void updatePartitionLagFromStream()
    {
      // do nothing
    }

    @Nullable
    @Override
    protected Map<String, Long> getPartitionRecordLag()
    {
      return null;
    }

    @Nullable
    @Override
    protected Map<String, Long> getPartitionTimeLag()
    {
      return null;
    }

    @Override
    protected SeekableStreamIndexTaskIOConfig createTaskIoConfig(
        int groupId,
        Map<String, String> startPartitions,
        Map<String, String> endPartitions,
        String baseSequenceName,
        DateTime minimumMessageTime,
        DateTime maximumMessageTime,
        Set<String> exclusiveStartSequenceNumberPartitions,
        SeekableStreamSupervisorIOConfig ioConfig
    )
    {
      return new SeekableStreamIndexTaskIOConfig<>(
          groupId,
          baseSequenceName,
          new SeekableStreamStartSequenceNumbers<>(STREAM, startPartitions, exclusiveStartSequenceNumberPartitions),
          new SeekableStreamEndSequenceNumbers<>(STREAM, endPartitions),
          true,
          minimumMessageTime,
          maximumMessageTime,
          ioConfig.getInputFormat(),
          ioConfig.getTaskDuration().getStandardMinutes(),
          null
      )
      {
      };
    }

    @Override
    protected List<SeekableStreamIndexTask<String, String, ByteEntity>> createIndexTasks(
        int replicas,
        String baseSequenceName,
        ObjectMapper sortingMapper,
        TreeMap<Integer, Map<String, String>> sequenceOffsets,
        SeekableStreamIndexTaskIOConfig taskIoConfig,
        SeekableStreamIndexTaskTuningConfig taskTuningConfig,
        RowIngestionMetersFactory rowIngestionMetersFactory,
        @Nullable List<Integer> serverPrioritiesToAssign
    )
    {
      return ImmutableList.of(new TestSeekableStreamIndexTask(
          "id",
          null,
          null,
          getDataSchema(),
          taskTuningConfig,
          taskIoConfig,
          null,
          null,
          null,
          recordSupplier
      ));
    }

    @Override
    protected int getTaskGroupIdForPartition(String partition)
    {
      try {
        return Integer.parseInt(partition) % spec.getSpec().getIOConfig().getTaskCount();
      }
      catch (NumberFormatException e) {
        return 0;
      }
    }

    @Override
    protected boolean checkSourceMetadataMatch(DataSourceMetadata metadata)
    {
      return true;
    }

    @Override
    protected boolean doesTaskMatchSupervisor(Task task)
    {
      return true;
    }

    @Override
    public SeekableStreamDataSourceMetadata<String, String> createDataSourceMetaDataForReset(
        String stream,
        Map<String, String> map
    )
    {
      return null;
    }

    @Override
    protected OrderedSequenceNumber<String> makeSequenceNumber(String seq, boolean isExclusive)
    {
      // Offset ordering intentionally excludes boundary exclusivity, which value equality includes.
      // codeql[java/inconsistent-compareto-and-equals]
      return new OrderedSequenceNumber<>(seq, isExclusive)
      {
        @Override
        public int compareTo(OrderedSequenceNumber<String> o)
        {
          return new BigInteger(this.get()).compareTo(new BigInteger(o.get()));
        }
      };
    }

    @Override
    protected Map<String, Long> getRecordLagPerPartition(Map<String, String> currentOffsets)
    {
      return null;
    }

    @Override
    protected Map<String, Long> getTimeLagPerPartition(Map<String, String> currentOffsets)
    {
      return null;
    }

    @Override
    protected RecordSupplier<String, String, ByteEntity> setupRecordSupplier()
    {
      return SeekableStreamSupervisorStateTest.this.recordSupplier;
    }

    @Override
    protected SeekableStreamSupervisorReportPayload<String, String> createReportPayload(
        int numPartitions,
        boolean includeOffsets
    )
    {
      return new SeekableStreamSupervisorReportPayload<>(
          SUPERVISOR_ID,
          DATASOURCE,
          STREAM,
          1,
          1,
          1L,
          null,
          null,
          null,
          null,
          null,
          null,
          false,
          true,
          null,
          null,
          null
      )
      {
      };
    }

    @Override
    protected String getNotSetMarker()
    {
      return "NOT_SET";
    }

    @Override
    protected String getEndOfPartitionMarker()
    {
      return "EOF";
    }

    @Override
    protected boolean isEndOfShard(String seqNum)
    {
      return false;
    }

    @Override
    protected boolean isShardExpirationMarker(String seqNum)
    {
      return false;
    }

    @Override
    protected boolean useExclusiveStartSequenceNumberForNonFirstSequence()
    {
      return false;
    }

    @Override
    protected boolean isEndOffsetExclusive()
    {
      return true;
    }

    @Override
    protected boolean isOffsetAtOrBeyond(String current, String target)
    {
      return Long.parseLong(current) >= Long.parseLong(target);
    }

    @Override
    protected String createPartitionIdFromString(String partitionIdString)
    {
      return partitionIdString;
    }

    @Override
    protected String createSequenceOffsetFromObject(Object offsetObj)
    {
      return offsetObj.toString();
    }
  }

  private class TestSeekableStreamSupervisor extends BaseTestSeekableStreamSupervisor
  {
    Map<String, String> streamOffsets = new HashMap<>();

    @Override
    protected void scheduleReporting(ScheduledExecutorService reportingExec)
    {
      // do nothing
    }

    @Override
    public LagStats computeLagStats()
    {
      return new LagStats(0, 0, 0);
    }

    @Override
    public Map<String, String> getLatestSequencesFromStream()
    {
      return streamOffsets;
    }

    public void setStreamOffsets(Map<String, String> streamOffsets)
    {
      this.streamOffsets = streamOffsets;
    }
  }

  private class StateOverrideTestSeekableStreamSupervisor extends TestSeekableStreamSupervisor
  {
    private final SupervisorStateManager.State state;

    private StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.State state)
    {
      this.state = state;
    }

    @Override
    public SupervisorStateManager.State getState()
    {
      return state;
    }

    /**
     * The shared record-supplier mock in this test returns a single-partition stream, which would
     * otherwise cause the supervisor's partition-count ceiling in DynamicAllocationTasksNotice to
     * clamp every cooldown-test scale down to 1. Report a large partition count so the cooldown
     * tests can exercise bounds at the autoscaler-config level only.
     */
    @Override
    public int getPartitionCount()
    {
      return 1_000;
    }
  }

  private class TestEmittingTestSeekableStreamSupervisor extends BaseTestSeekableStreamSupervisor
  {
    private final CountDownLatch latch;
    private final Map<String, Long> partitionsRecordLag;
    private final Map<String, Long> partitionsTimeLag;
    private final byte metricFlag;

    private static final byte LAG = 0x01;
    private static final byte NOTICE_QUEUE = 0x02;
    private static final byte NOTICE_PROCESS = 0x04;


    TestEmittingTestSeekableStreamSupervisor(
        CountDownLatch latch,
        byte metricFlag,
        Map<String, Long> partitionsRecordLag,
        Map<String, Long> partitionsTimeLag
    )
    {
      this.latch = latch;
      this.metricFlag = metricFlag;
      this.partitionsRecordLag = partitionsRecordLag;
      this.partitionsTimeLag = partitionsTimeLag;
    }

    @Nullable
    @Override
    protected Map<String, Long> getPartitionRecordLag()
    {
      return partitionsRecordLag;
    }

    @Nullable
    @Override
    protected Map<String, Long> getPartitionTimeLag()
    {
      return partitionsTimeLag;
    }

    @Override
    protected void emitLag()
    {
      if ((metricFlag & LAG) == 0) {
        return;
      }
      super.emitLag();
      if (stateManager.isSteadyState()) {
        latch.countDown();
      }
    }

    @Override
    protected void emitNoticesQueueSize()
    {
      if ((metricFlag & NOTICE_QUEUE) == 0) {
        return;
      }
      super.emitNoticesQueueSize();
      latch.countDown();
    }

    @Override
    public void emitNoticeProcessTime(String noticeType, long timeInMillis)
    {
      if ((metricFlag & NOTICE_PROCESS) == 0) {
        return;
      }
      super.emitNoticeProcessTime(noticeType, timeInMillis);
      latch.countDown();
    }

    @Override
    public LagStats computeLagStats()
    {
      return null;
    }

    @Override
    protected void scheduleReporting(ScheduledExecutorService reportingExec)
    {
      final SeekableStreamSupervisorIOConfig ioConfig = spec.getSpec().getIOConfig();
      ScheduledExecutors.scheduleAtFixedRate(
          reportingExec,
          Duration.millis(ioConfig.getStartDelay().getMillis()),
          Duration.millis(spec.getMonitorSchedulerConfig().getEmissionDuration().getMillis()),
          this::emitLag
      );
      ScheduledExecutors.scheduleAtFixedRate(
          reportingExec,
          Duration.millis(ioConfig.getStartDelay().getMillis()),
          Duration.millis(spec.getMonitorSchedulerConfig().getEmissionDuration().getMillis()),
          this::emitNoticesQueueSize
      );
    }

    @Override
    protected boolean isEndOffsetExclusive()
    {
      return true;
    }
  }

  private static class TestTaskRunnerWorkItem extends TaskRunnerWorkItem
  {
    private final String taskType;
    private final TaskLocation location;
    private final String dataSource;

    TestTaskRunnerWorkItem(Task task, ListenableFuture<TaskStatus> result, TaskLocation location)
    {
      super(task.getId(), result);
      this.taskType = task.getType();
      this.location = location;
      this.dataSource = task.getDataSource();
    }

    @Override
    public TaskLocation getLocation()
    {
      return location;
    }

    @Override
    public String getTaskType()
    {
      return taskType;
    }

    @Override
    public String getDataSource()
    {
      return dataSource;
    }
  }

  private static class TestSeekableStreamDataSourceMetadata extends SeekableStreamDataSourceMetadata<String, String>
  {

    @JsonCreator
    public TestSeekableStreamDataSourceMetadata(
            @JsonProperty("partitions") SeekableStreamSequenceNumbers<String, String> partitions
    )
    {
      super(partitions);
    }

    public TestSeekableStreamDataSourceMetadata(
            SeekableStreamSequenceNumbers<String, String> partitions,
            BoundedStreamConfig boundedStreamConfig
    )
    {
      super(partitions, boundedStreamConfig);
    }

    @Override
    public DataSourceMetadata asStartMetadata()
    {
      final SeekableStreamSequenceNumbers<String, String> sequenceNumbers = getSeekableStreamSequenceNumbers();
      if (sequenceNumbers instanceof SeekableStreamEndSequenceNumbers) {
        return createConcreteDataSourceMetaData(
                ((SeekableStreamEndSequenceNumbers<String, String>) sequenceNumbers).asStartPartitions(true)
        );
      } else {
        return this;
      }
    }

    @Override
    protected SeekableStreamDataSourceMetadata<String, String> createConcreteDataSourceMetaData(
            SeekableStreamSequenceNumbers<String, String> seekableStreamSequenceNumbers
    )
    {
      return new TestSeekableStreamDataSourceMetadata(seekableStreamSequenceNumbers);
    }
  }

  private static SeekableStreamIndexTaskIOConfig createTaskIoConfigExt(
          int groupId,
          Map<String, String> startPartitions,
          Map<String, String> endPartitions,
          String baseSequenceName,
          DateTime minimumMessageTime,
          DateTime maximumMessageTime,
          Set<String> exclusiveStartSequenceNumberPartitions,
          SeekableStreamSupervisorIOConfig ioConfig
  )
  {
    return new SeekableStreamIndexTaskIOConfig<>(
            groupId,
            baseSequenceName,
            new SeekableStreamStartSequenceNumbers<>(STREAM, startPartitions, exclusiveStartSequenceNumberPartitions),
            new SeekableStreamEndSequenceNumbers<>(STREAM, endPartitions),
            true,
            minimumMessageTime,
            maximumMessageTime,
            ioConfig.getInputFormat(),
            ioConfig.getTaskDuration().getStandardMinutes(),
            null
    )
    {
    };
  }

  @Test
  public void testDiscoverExistingTasks_withServerPriorities()
  {
    final SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(5, Map.of(10, 2, 20, 3));

    Assertions.assertEquals(5, (int) ioConfig.getReplicas());

    final SeekableStreamIndexTaskIOConfig taskIoConfig = createTaskIoConfigExt(
        0,
        Map.of("0", "0"),
        Map.of("0", "10"),
        "test",
        DateTimes.nowUtc(),
        null,
        Set.of(),
        ioConfig
    );

    final TestSeekableStreamIndexTask task1 = createTestTask("task1", "0", 20, taskIoConfig, recordSupplier);
    final TestSeekableStreamIndexTask task2 = createTestTask("task2", "0", 20, taskIoConfig, recordSupplier);
    final TestSeekableStreamIndexTask task3 = createTestTask("task3", "0", 10, taskIoConfig, recordSupplier);

    // Reset the spec mock to return our custom ioConfig
    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of("0")).anyTimes();
    EasyMock.expect(taskStorage.getStatus("task1")).andReturn(Optional.of(TaskStatus.running("task1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("task2")).andReturn(Optional.of(TaskStatus.running("task2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("task3")).andReturn(Optional.of(TaskStatus.running("task3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("task1")).andReturn(Optional.of(task1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("task2")).andReturn(Optional.of(task2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("task3")).andReturn(Optional.of(task3)).anyTimes();

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(task1.getId(), task1, task2.getId(), task2, task3.getId(), task3))
            .anyTimes();

    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(new TreeMap<>()))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCurrentOffsetsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(ImmutableMap.of("0", "5")))
            .anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(ImmutableList.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor();
    supervisor.start();
    supervisor.runInternal();

    // Verify that tasks were discovered and their server priorities were captured
    SeekableStreamSupervisor.TaskGroup taskGroup = supervisor.getActiveTaskGroup(0);
    Assertions.assertEquals(0, taskGroup.groupId);
    Assertions.assertEquals(3, taskGroup.tasks.size());

    // Verify server priorities were correctly stored
    Map<String, Integer> taskIdToServerPriority = taskGroup.taskIdToServerPriority;
    Assertions.assertEquals(Integer.valueOf(20), taskIdToServerPriority.get("task1"));
    Assertions.assertEquals(Integer.valueOf(20), taskIdToServerPriority.get("task2"));
    Assertions.assertEquals(Integer.valueOf(10), taskIdToServerPriority.get("task3"));

    verifyAll();
  }

  /**
   * Regression test: {@link SeekableStreamSupervisor.TaskGroup#tasks} and {@link SeekableStreamSupervisor.TaskGroup#taskIdToServerPriority}
   * must not go out of sync when a newly-submitted task dies before the next supervisor run observes it. Otherwise, the orphan priority entry
   * makes {@link SeekableStreamSupervisor#computeUnassignedServerPriorities} throw on the replacement attempt.
   */
  @Test
  public void testReplacementSubmittedWhenPriorityTaskDiesBeforeDiscovery()
  {
    // replicas=2, taskCount=1, priorities {0:1, 1:1}
    final SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(1, Map.of(0, 1, 1, 1));

    Assertions.assertEquals(2, (int) ioConfig.getReplicas());

    EasyMock.reset(spec);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    EasyMock.expect(recordSupplier.getPartitionIds(STREAM)).andReturn(ImmutableSet.of(SHARD_ID)).anyTimes();

    // Run 1 starts with no active tasks in the overlord. After runInternal() we reset & replay the mock
    // below to simulate run 2, where one replica is missing from activeTaskMap.
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of())
            .anyTimes();

    EasyMock.expect(indexTaskClient.getCheckpointsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(new TreeMap<>()))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(SeekableStreamIndexTaskRunner.Status.READING))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexTaskClient.getCurrentOffsetsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(ImmutableMap.of(SHARD_ID, "5")))
            .anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(ImmutableList.of()).anyTimes();

    final Capture<Task> submittedTasks = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskQueue.add(EasyMock.capture(submittedTasks))).andReturn(true).anyTimes();

    replayAll();

    // Custom supervisor that honors serverPrioritiesToAssign when creating tasks so run 1 produces
    // two replicas carrying priorities
    final TestSeekableStreamSupervisor supervisor = new TestSeekableStreamSupervisor()
    {
      @Override
      protected List<SeekableStreamIndexTask<String, String, ByteEntity>> createIndexTasks(
          int replicas,
          String baseSequenceName,
          ObjectMapper sortingMapper,
          TreeMap<Integer, Map<String, String>> sequenceOffsets,
          SeekableStreamIndexTaskIOConfig taskIoConfig,
          SeekableStreamIndexTaskTuningConfig taskTuningConfig,
          RowIngestionMetersFactory rowIngestionMetersFactory,
          @Nullable List<Integer> serverPrioritiesToAssign
      )
      {
        final List<SeekableStreamIndexTask<String, String, ByteEntity>> tasks = new ArrayList<>();
        for (int i = 0; i < replicas; i++) {
          final Integer priority = serverPrioritiesToAssign == null ? null : serverPrioritiesToAssign.get(i);
          tasks.add(createTestTask(
              baseSequenceName + "_replica_" + i + "_p" + priority,
              "0",
              priority,
              taskIoConfig,
              recordSupplier
          ));
        }
        return tasks;
      }
    };

    supervisor.start();
    supervisor.runInternal();

    // Run 1 should have submitted 2 replicas.
    final List<Task> run1Tasks = submittedTasks.getValues();
    Assertions.assertEquals(2, run1Tasks.size());
    final TestSeekableStreamIndexTask orphan = (TestSeekableStreamIndexTask) run1Tasks.get(0);
    final TestSeekableStreamIndexTask survivor = (TestSeekableStreamIndexTask) run1Tasks.get(1);
    Assertions.assertEquals(
        Set.of(0, 1),
        Set.of(orphan.getServerPriority(), survivor.getServerPriority())
    );

    // Run 2: only the survivor is still active. The orphan died before discoverTasks() could observe it,
    // so with the old eager-write bug it would linger in taskIdToServerPriority and block replacement.
    EasyMock.reset(taskQueue, taskStorage);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(survivor.getId(), survivor))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus(survivor.getId()))
            .andReturn(Optional.of(TaskStatus.running(survivor.getId())))
            .anyTimes();
    EasyMock.expect(taskStorage.getTask(survivor.getId())).andReturn(Optional.of(survivor)).anyTimes();
    final Capture<Task> replacementCapture = Capture.newInstance();
    EasyMock.expect(taskQueue.add(EasyMock.capture(replacementCapture))).andReturn(true).once();
    EasyMock.replay(taskQueue, taskStorage);

    // Must not throw.
    supervisor.runInternal();

    // Replacement task should carry the orphan's missing priority, not duplicate the survivor's.
    final TestSeekableStreamIndexTask replacement = (TestSeekableStreamIndexTask) replacementCapture.getValue();
    Assertions.assertEquals(orphan.getServerPriority(), replacement.getServerPriority());
  }


  @Test
  public void testInFlightScaleAfterSuspendSpecInsert()
  {
    setupSupervisorForAutoScalingTest(0, 0, 2);
    final TestSeekableStreamSupervisor supervisor = new StateOverrideTestSeekableStreamSupervisor(BasicState.RUNNING);
    final MetadataSupervisorManager metadata = EasyMock.createStrictMock(MetadataSupervisorManager.class);
    final SupervisorSpec suspendedSpec = EasyMock.mock(SupervisorSpec.class);
    final RuntimeException writeFailure = new RuntimeException("metadata unavailable");
    EasyMock.expect(suspendedSpec.getId()).andReturn(SUPERVISOR_ID).times(2);
    metadata.insert(SUPERVISOR_ID, suspendedSpec);
    EasyMock.expectLastCall().andThrow(writeFailure);
    metadata.insert(SUPERVISOR_ID, spec);
    metadata.insert(SUPERVISOR_ID, suspendedSpec);
    EasyMock.reset(taskMaster);
    final SupervisorManager manager = new SupervisorManager(OBJECT_MAPPER, metadata);
    EasyMock.expect(taskMaster.getSupervisorManager()).andReturn(Optional.of(manager));
    EasyMock.replay(taskMaster, metadata, suspendedSpec);

    Assertions.assertSame(
        writeFailure,
        Assertions.assertThrows(RuntimeException.class, () -> supervisor.persistSpecBeforeStop(metadata, suspendedSpec))
    );
    supervisor.handleDynamicAllocationTasksNotice(() -> 5, () -> {}, false);
    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount());

    supervisor.handleDynamicAllocationTasksNotice(
        () -> {
          supervisor.persistSpecBeforeStop(metadata, suspendedSpec);
          return 7;
        },
        () -> Assertions.fail("Old supervisor reported a successful scale after suspend"),
        false
    );
    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount());
    EasyMock.verify(taskMaster, metadata, suspendedSpec);
  }

  @Test
  public void testSuspendWaitsForInFlightAutoscalerWrite() throws Exception
  {
    setupSupervisorForAutoScalingTest(0, 0, 2);
    final TestSeekableStreamSupervisor supervisor = new StateOverrideTestSeekableStreamSupervisor(BasicState.RUNNING);
    final MetadataSupervisorManager metadata = EasyMock.createStrictMock(MetadataSupervisorManager.class);
    final SupervisorManager manager = new SupervisorManager(OBJECT_MAPPER, metadata);
    final SupervisorSpec suspendedSpec = EasyMock.mock(SupervisorSpec.class);
    final FutureTask<Void> suspend = new FutureTask<>(
        () -> supervisor.persistSpecBeforeStop(metadata, suspendedSpec),
        null
    );
    final Thread suspendThread = Execs.makeThread("suspend-supervisor", suspend, true);
    final ThreadMXBean threads = ManagementFactory.getThreadMXBean();

    metadata.insert(SUPERVISOR_ID, spec);
    EasyMock.expectLastCall().andAnswer(() -> {
      suspendThread.start();
      final long startNanos = System.nanoTime();
      while (!suspend.isDone() && System.nanoTime() - startNanos < TimeUnit.SECONDS.toNanos(10)) {
        final ThreadInfo info = threads.getThreadInfo(suspendThread.threadId());
        // wait for contention on the supervisor itself, since the metadata mock also serializes calls
        if (info != null && info.getThreadState() == Thread.State.BLOCKED
            && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(supervisor)) {
          return null;
        }
        Thread.sleep(1);
      }
      throw new AssertionError("Suspend did not wait for the in-flight autoscaler write");
    });
    metadata.insert(SUPERVISOR_ID, suspendedSpec);
    EasyMock.expect(suspendedSpec.getId()).andReturn(SUPERVISOR_ID);
    EasyMock.reset(taskMaster);
    EasyMock.expect(taskMaster.getSupervisorManager()).andReturn(Optional.of(manager));
    EasyMock.replay(taskMaster, metadata, suspendedSpec);

    try {
      supervisor.handleDynamicAllocationTasksNotice(() -> 5, () -> {}, false);
      suspend.get(10, TimeUnit.SECONDS);
      EasyMock.verify(taskMaster, metadata, suspendedSpec);
    }
    finally {
      suspendThread.join(10_000);
    }
  }

  @Test
  public void testDynamicAllocationScaleUpAllowedWhenCooldownElapsed()
  {
    final long zeroCooldown = 0L;
    final long unusedCooldown = Duration.standardHours(1).getMillis();
    setupSupervisorForAutoScalingTest(zeroCooldown, unusedCooldown, 2);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    // minScaleUpDelay = 0 means any scale-up is immediately allowed.
    supervisor.handleDynamicAllocationTasksNotice(() -> 5, () -> {}, false);

    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size(), "Exactly one required-tasks emission expected");
    assertScaledToTaskCount(events.get(0), 5);
  }

  @Test
  public void testDynamicAllocationScaleUpBlockedWhenCooldownNotElapsed()
  {
    final long scaleUpCooldown = Duration.standardHours(1).getMillis();
    final long unusedCooldown = 0L;
    setupSupervisorForAutoScalingTest(scaleUpCooldown, unusedCooldown, 2);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    // First scale-up succeeds and stamps the last-scale timestamp.
    supervisor.handleDynamicAllocationTasksNotice(() -> 5, () -> {}, false);
    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount());

    // Second scale-up is within the 1h minScaleUpDelay window and must be blocked.
    supervisor.handleDynamicAllocationTasksNotice(() -> 7, () -> {}, false);
    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount(), "Second scale-up must not take effect");

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(2, events.size(), "Two required-tasks emissions expected (one applied, one skipped)");
    // First emission: the successful scale carries no skip-reason dim and reports the applied count.
    assertScaledToTaskCount(events.get(0), 5);
    // Second emission: the gated scale carries the cooldown skip-reason dim and the proposed (not applied) count.
    assertScaleSkipped(events.get(1), 7, "Scale cooldown not elapsed yet");
  }

  @Test
  public void test_dynamicAllocation_allowsScaleUpDuringRollover_evenIfCooldownNotElapsed()
  {
    final long scaleUpCooldown = Duration.standardHours(1).getMillis();
    final long unusedCooldown = Duration.standardHours(1).getMillis();
    setupSupervisorForAutoScalingTest(scaleUpCooldown, unusedCooldown, 2);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    // First scale-up succeeds and stamps the last-scale timestamp.
    supervisor.handleDynamicAllocationTasksNotice(() -> 5, () -> {}, false);
    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount());

    // Second scale-up also succeeds since cooldown is ignored on rollover
    supervisor.handleDynamicAllocationTasksNotice(() -> 10, () -> {}, true);
    Assertions.assertEquals(10, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(2, events.size(), "Exactly one required-tasks emission expected");
    assertScaledToTaskCount(events.get(0), 5);
    assertScaledToTaskCount(events.get(1), 10);
  }

  @Test
  public void testDynamicAllocationScaleDownAllowedWhenCooldownElapsed()
  {
    final long unusedCooldown = Duration.standardHours(1).getMillis();
    final long zeroCooldown = 0L;
    setupSupervisorForAutoScalingTest(unusedCooldown, zeroCooldown, 5);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    // minScaleDownDelay = 0 means any scale-down is immediately allowed.
    supervisor.handleDynamicAllocationTasksNotice(() -> 2, () -> {}, false);

    Assertions.assertEquals(2, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size(), "Exactly one required-tasks emission expected");
    assertScaledToTaskCount(events.get(0), 2);
  }

  @Test
  public void testDynamicAllocationScaleDownBlockedWhenCooldownNotElapsed()
  {
    final long unusedCooldown = 0L;
    final long scaleDownCooldown = Duration.standardHours(1).getMillis();
    setupSupervisorForAutoScalingTest(unusedCooldown, scaleDownCooldown, 5);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    // First scale-down succeeds and stamps the last-scale timestamp.
    supervisor.handleDynamicAllocationTasksNotice(() -> 3, () -> {}, false);
    Assertions.assertEquals(3, supervisor.getIoConfig().getTaskCount());

    // Second scale-down is within the 1h minScaleDownDelay window and must be blocked.
    supervisor.handleDynamicAllocationTasksNotice(() -> 1, () -> {}, false);
    Assertions.assertEquals(3, supervisor.getIoConfig().getTaskCount(), "Second scale-down must not take effect");

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(2, events.size(), "Two required-tasks emissions expected (one applied, one skipped)");
    assertScaledToTaskCount(events.get(0), 3);
    assertScaleSkipped(events.get(1), 1, "Scale cooldown not elapsed yet");
  }

  @Test
  public void test_dynamicAllocation_allowsScaleDownDuringRollover_evenIfCooldownNotElapsed()
  {
    final long unusedCooldown = Duration.standardHours(1).getMillis();
    final long scaleDownCooldown = Duration.standardHours(1).getMillis();
    setupSupervisorForAutoScalingTest(unusedCooldown, scaleDownCooldown, 5);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    // First scale-down succeeds and stamps the last-scale timestamp.
    supervisor.handleDynamicAllocationTasksNotice(() -> 3, () -> {}, false);
    Assertions.assertEquals(3, supervisor.getIoConfig().getTaskCount());

    // Second scale down also passes since cooldown is ignored
    supervisor.handleDynamicAllocationTasksNotice(() -> 1, () -> {}, true);
    Assertions.assertEquals(1, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(2, events.size(), "Exactly one required-tasks emission expected");
    assertScaledToTaskCount(events.get(0), 3);
    assertScaledToTaskCount(events.get(1), 1);
  }

  @Test
  public void testDynamicAllocationClampsDesiredAboveMaxToMax()
  {
    // Scaler returns 20, but taskCountMax=10. Supervisor must clamp and scale to 10.
    setupSupervisorForAutoScalingTest(0L, 0L, 3, 1, 10);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    supervisor.handleDynamicAllocationTasksNotice(() -> 20, () -> {}, false);

    // Task count is clamped to max (10), not the scaler's desired (20).
    Assertions.assertEquals(10, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size());
    // The emitted metric value reflects the scaler's unclamped desired (the operator hint), not
    // the clamped value the supervisor actually applied.
    assertScaledToTaskCount(events.get(0), 20);
  }

  @Test
  public void testDynamicAllocationClampsDesiredBelowMinToMin()
  {
    // Scaler returns 1, but taskCountMin=3. Supervisor must clamp and scale to 3.
    setupSupervisorForAutoScalingTest(0L, 0L, 5, 3, 10);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    supervisor.handleDynamicAllocationTasksNotice(() -> 1, () -> {}, false);

    Assertions.assertEquals(3, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size());
    assertScaledToTaskCount(events.get(0), 1);
  }

  @Test
  public void testDynamicAllocationEmitsAlreadyAtMaxWhenCurrentIsAtMaxAndDesiredAboveMax()
  {
    // Current (10) is already at configured max (10). Scaler wants 15 (above max). Supervisor
    // clamps to 10 which equals current -> emits "Already at max task count" skip reason.
    setupSupervisorForAutoScalingTest(0L, 0L, 10, 1, 10);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    supervisor.handleDynamicAllocationTasksNotice(() -> 15, () -> {}, false);

    Assertions.assertEquals(10, supervisor.getIoConfig().getTaskCount(), "Task count must not change when at max");

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size());
    assertScaleSkipped(events.get(0), 15, "Already at max task count");
  }

  @Test
  public void testDynamicAllocationEmitsAlreadyAtMinWhenCurrentIsAtMinAndDesiredBelowMin()
  {
    // Current (3) is already at configured min (3). Scaler wants 1 (below min). Supervisor clamps
    // to 3 which equals current -> emits "Already at min task count" skip reason.
    setupSupervisorForAutoScalingTest(0L, 0L, 3, 3, 10);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    supervisor.handleDynamicAllocationTasksNotice(() -> 1, () -> {}, false);

    Assertions.assertEquals(3, supervisor.getIoConfig().getTaskCount(), "Task count must not change when at min");

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size());
    assertScaleSkipped(events.get(0), 1, "Already at min task count");
  }

  @Test
  public void testDynamicAllocationEmitsNothingWhenDesiredEqualsCurrent()
  {
    // No skip metric in the steady-state no-op (avoid emitting on every tick).
    setupSupervisorForAutoScalingTest(0L, 0L, 5, 1, 10);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    supervisor.handleDynamicAllocationTasksNotice(() -> 5, () -> {}, false);

    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount());

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertTrue(events.isEmpty(), "No metric should be emitted in the steady-state no-op case");
  }

  @Test
  public void testDynamicAllocationEmitsPathologicalSkipReasonWhenScalerReturnsNonPositive()
  {
    // Scaler contract: a non-positive return means "I could not compute a useful answer".
    // Supervisor must not scale and must emit a skip reason surfacing the scaler's failure.
    setupSupervisorForAutoScalingTest(0L, 0L, 5, 1, 10);
    final TestSeekableStreamSupervisor supervisor =
        new StateOverrideTestSeekableStreamSupervisor(SupervisorStateManager.BasicState.RUNNING);

    supervisor.handleDynamicAllocationTasksNotice(() -> -1, () -> {}, false);

    Assertions.assertEquals(5, supervisor.getIoConfig().getTaskCount(), "Task count must not change on pathological return");

    final List<ServiceMetricEvent> events =
        emitter.getMetricEvents(SeekableStreamSupervisor.AUTOSCALER_REQUIRED_TASKS_METRIC);
    Assertions.assertEquals(1, events.size());
    assertScaleSkipped(events.get(0), -1, "Auto-scaler failed to compute a task count");
  }

  /**
   * Asserts that a required-tasks emission represents an scale event: it carries the standard
   * supervisor/datasource/stream dims, no scalingSkipReason dim, and the metric value matches the
   * new task count.
   */
  private static void assertScaledToTaskCount(ServiceMetricEvent event, int expectedRequiredCount)
  {
    assertStandardDimensions(event);
    Assertions.assertNull(
        event.getUserDims().get(SeekableStreamSupervisor.AUTOSCALER_SKIP_REASON_DIMENSION),
        "Attempted scale must not carry a scalingSkipReason dim"
    );
    Assertions.assertEquals(expectedRequiredCount, event.getValue().intValue());
  }

  /**
   * Asserts that a required-tasks emission represents a skipped scale: it carries the standard
   * supervisor/datasource/stream dims, a scalingSkipReason dim equal to {@code expectedReason},
   * and the metric value matches the proposed (not applied) task count.
   */
  private static void assertScaleSkipped(ServiceMetricEvent event, int expectedRequiredCount, String expectedReason)
  {
    assertStandardDimensions(event);
    Assertions.assertEquals(
        expectedReason,
        event.getUserDims().get(SeekableStreamSupervisor.AUTOSCALER_SKIP_REASON_DIMENSION)
    );
    Assertions.assertEquals(expectedRequiredCount, event.getValue().intValue());
  }

  private static void assertStandardDimensions(ServiceMetricEvent event)
  {
    final Map<String, Object> dims = event.getUserDims();
    Assertions.assertEquals(SUPERVISOR_ID, dims.get(DruidMetrics.SUPERVISOR_ID));
    Assertions.assertEquals(DATASOURCE, dims.get(DruidMetrics.DATASOURCE));
    Assertions.assertEquals(STREAM, dims.get(DruidMetrics.STREAM));
  }

  private static TestSeekableStreamIndexTask createTestTask(String taskId, String groupId, @Nullable Integer serverPriority, SeekableStreamIndexTaskIOConfig taskIoConfig, RecordSupplier recordSupplier)
  {
    return new TestSeekableStreamIndexTask(
        taskId,
        null,
        null,
        getDataSchema(),
        getTuningConfig().convertToTaskTuningConfig(),
        taskIoConfig,
        null,
        groupId,
        null,
        recordSupplier,
        serverPriority
    );
  }

  /**
   * Resets the {@link #spec} and {@link #taskMaster} mocks so the supervisor sees an ioConfig with
   * the given direction-specific cooldowns and so {@code changeTaskCountInIOConfig} can run
   * without hitting unmocked calls. Returns a dedicated emitter for the caller to pass into the
   * notice handler so dynamic-allocation events can be asserted in isolation.
   */
  private void setupSupervisorForAutoScalingTest(
      long minScaleUpDelayMillis,
      long minScaleDownDelayMillis,
      int initialTaskCount
  )
  {
    setupSupervisorForAutoScalingTest(minScaleUpDelayMillis, minScaleDownDelayMillis, initialTaskCount, 1, 100);
  }

  private void setupSupervisorForAutoScalingTest(
      long minScaleUpDelayMillis,
      long minScaleDownDelayMillis,
      int initialTaskCount,
      int taskCountMin,
      int taskCountMax
  )
  {
    final AutoScalerConfig autoScalerConfig = testAutoScalerConfig(
        minScaleUpDelayMillis,
        minScaleDownDelayMillis,
        taskCountMin,
        taskCountMax
    );
    final SeekableStreamSupervisorIOConfig ioConfig = createSupervisorIOConfig(
        initialTaskCount,
        autoScalerConfig,
        null
    );
    resetSpecAndTaskMasterForScaling(ioConfig);
  }

  /**
   * Returns a minimal test-only {@link AutoScalerConfig}
   */
  private static AutoScalerConfig testAutoScalerConfig(long minScaleUpDelayMillis, long minScaleDownDelayMillis)
  {
    return testAutoScalerConfig(minScaleUpDelayMillis, minScaleDownDelayMillis, 1, 100);
  }

  private static AutoScalerConfig testAutoScalerConfig(
      long minScaleUpDelayMillis,
      long minScaleDownDelayMillis,
      int taskCountMin,
      int taskCountMax
  )
  {
    return new AutoScalerConfig()
    {
      @Override
      public boolean getEnableTaskAutoScaler()
      {
        return true;
      }

      @Override
      public long getMinTriggerScaleActionFrequencyMillis()
      {
        return 0L;
      }

      @Override
      public Duration getMinScaleUpDelay()
      {
        return Duration.millis(minScaleUpDelayMillis);
      }

      @Override
      public Duration getMinScaleDownDelay()
      {
        return Duration.millis(minScaleDownDelayMillis);
      }

      @Override
      public int getTaskCountMax()
      {
        return taskCountMax;
      }

      @Override
      public int getTaskCountMin()
      {
        return taskCountMin;
      }

      @Override
      public Integer getTaskCountStart()
      {
        return null;
      }

      @Override
      public Double getStopTaskCountRatio()
      {
        return null;
      }

      @Override
      public SupervisorTaskAutoScaler createAutoScaler(
          Supervisor supervisor,
          SupervisorSpec spec,
          ServiceEmitter emitter
      )
      {
        throw new UnsupportedOperationException("test autoscaler config: createAutoScaler not used");
      }
    };
  }

  private void resetSpecAndTaskMasterForScaling(SeekableStreamSupervisorIOConfig ioConfig)
  {
    EasyMock.reset(spec, taskMaster);
    EasyMock.expect(spec.getId()).andReturn(SUPERVISOR_ID).anyTimes();
    EasyMock.expect(spec.getSupervisorStateManagerConfig()).andReturn(supervisorConfig).anyTimes();
    expectSupervisorConfig(spec, getDataSchema(), ioConfig, getTuningConfig());
    EasyMock.expect(spec.getEmitter()).andReturn(emitter).anyTimes();
    EasyMock.expect(spec.getContextValue(DruidMetrics.TAGS)).andReturn(METRIC_TAGS).anyTimes();
    EasyMock.expect(spec.isSuspended()).andReturn(false).anyTimes();

    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    // changeTaskCountInIOConfig calls this; absent path just logs and moves on.
    EasyMock.expect(taskMaster.getSupervisorManager()).andReturn(Optional.absent()).anyTimes();

    replayAll();
  }
}
