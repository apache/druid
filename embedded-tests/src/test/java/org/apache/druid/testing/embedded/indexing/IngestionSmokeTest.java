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

package org.apache.druid.testing.embedded.indexing;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.base.Optional;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.indexing.common.actions.TaskActionHolder;
import org.apache.druid.indexing.common.actions.TimeChunkLockTryAcquireAction;
import org.apache.druid.indexing.common.task.CompactionTask;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexSupervisorTask;
import org.apache.druid.indexing.kafka.KafkaIndexTaskModule;
import org.apache.druid.indexing.kafka.simulate.KafkaResource;
import org.apache.druid.indexing.kafka.supervisor.KafkaSupervisorSpec;
import org.apache.druid.indexing.overlord.Segments;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.indexing.overlord.TaskRunnerWorkItem;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStatus;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.metadata.storage.postgresql.PostgreSQLMetadataStorageModule;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.metadata.Metric;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.emitter.LatchableEmitterModule;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.testing.embedded.msq.EmbeddedMSQApis;
import org.apache.druid.testing.embedded.psql.PostgreSQLMetadataResource;
import org.apache.druid.testing.embedded.s3.S3StorageResource;
import org.apache.druid.testing.embedded.server.EmbeddedEventCollector;
import org.apache.druid.timeline.DataSegment;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Contains a variety of basic ingestion tests.
 */
public class IngestionSmokeTest extends EmbeddedClusterTestBase
{
  protected final EmbeddedOverlord overlord = new EmbeddedOverlord();

  /**
   * Indexer with 2 slots and 200MB each as the minimum required memory for the
   * MSQ tasks in {@link #test_ingestWikipedia1DayWithMSQ_andQueryData()} is 133 MB.
   */
  protected EmbeddedIndexer indexer = new EmbeddedIndexer()
      .setServerMemory(300_000_000)
      .addProperty("druid.worker.capacity", "2")
      .addProperty("druid.segment.handoff.pollDuration", "PT0.1s")
      // Use separate task log files because here, we're actually testing TaskLogStreamer.
      .addProperty("druid.worker.useSeparateTaskLogFiles", "true");

  /**
   * Broker with a short metadata refresh period.
   */
  protected EmbeddedBroker broker = new EmbeddedBroker();

  /**
   * Event collector used to wait for metric events to occur.
   */
  protected final EmbeddedEventCollector eventCollector = new EmbeddedEventCollector()
      .addProperty("druid.emitter", "latching");

  protected final KafkaResource kafkaServer = new KafkaResource();

  @Override
  public EmbeddedDruidCluster createCluster()
  {
    return addServers(
        EmbeddedDruidCluster
            .withZookeeper()
            .addExtensions(
                KafkaIndexTaskModule.class,
                LatchableEmitterModule.class,
                PostgreSQLMetadataStorageModule.class
            )
            .useDefaultTimeoutForLatchableEmitter(20)
            .addResource(new PostgreSQLMetadataResource())
            .addResource(new S3StorageResource())
            .addResource(kafkaServer)
            .addCommonProperty("druid.manager.segments.useIncrementalCache", "always")
            .addCommonProperty("druid.emitter", "http")
            .addCommonProperty("druid.emitter.http.recipientBaseUrl", eventCollector.getMetricsUrl())
            .addCommonProperty("druid.emitter.http.flushMillis", "500")
    );
  }

  /**
   * Adds servers to the given cluster.
   *
   * @return The updated cluster.
   */
  protected EmbeddedDruidCluster addServers(EmbeddedDruidCluster cluster)
  {
    return cluster
        .addServer(eventCollector)
        .addServer(new EmbeddedCoordinator())
        .addServer(overlord)
        .addServer(indexer)
        .addServer(broker)
        .addServer(new EmbeddedHistorical())
        .addServer(new EmbeddedRouter());
  }

  @AfterEach
  public void cleanUp()
  {
    try {
      final List<SupervisorStatus> supervisors = new ArrayList<>();
      cluster.callApi().onLeaderOverlord(OverlordClient::supervisorStatuses).forEachRemaining(supervisors::add);
      for (final SupervisorStatus supervisor : supervisors) {
        if (dataSource.equals(supervisor.getId())) {
          cluster.callApi().onLeaderOverlord(o -> o.terminateSupervisor(supervisor.getId()));
        }
      }

      cluster.callApi()
             .waitForResult(this::cancelTasksForCurrentTest, Set::isEmpty)
             .withTimeoutMillis(60_000)
             .go();
    }
    finally {
      markSegmentsAsUnused(dataSource);
    }
  }

  private Set<String> cancelTasksForCurrentTest()
  {
    final Set<String> taskIds = new HashSet<>();
    for (final String state : List.of("running", "pending", "waiting")) {
      for (final TaskStatusPlus task : cluster.callApi().getTasks(dataSource, state)) {
        taskIds.add(task.getId());
      }
    }

    // A task can be complete in storage while still occupying a worker slot.
    // Docker subclasses may use an external leader, so its runner is not available here.
    final Optional<TaskRunner> taskRunner = overlord.bindings().getInstance(TaskMaster.class).getTaskRunner();
    if (taskRunner.isPresent()) {
      final List<TaskRunnerWorkItem> runnerTasks = new ArrayList<>(taskRunner.get().getPendingTasks());
      runnerTasks.addAll(taskRunner.get().getRunningTasks());
      for (final TaskRunnerWorkItem task : runnerTasks) {
        if (dataSource.equals(task.getDataSource())) {
          taskIds.add(task.getTaskId());
        }
      }
    }

    for (final String taskId : taskIds) {
      cluster.callApi().onLeaderOverlord(o -> o.cancelTask(taskId));
    }
    return taskIds;
  }

  protected int markSegmentsAsUnused(String dataSource)
  {
    return cluster.callApi()
                  .onLeaderOverlord(o -> o.markSegmentsAsUnused(dataSource))
                  .getNumChangedSegments();
  }

  @Test
  public void test_runIndexTask_andKillData()
  {
    final int numSegments = 10;

    // Run an 'index' task and verify the ingested data
    final String taskId = IdUtils.getRandomId();
    final IndexTask task = MoreResources.Task.BASIC_INDEX.get().dataSource(dataSource).withId(taskId);
    cluster.callApi().onLeaderOverlord(o -> o.runTask(taskId, task));
    cluster.callApi().waitForTaskToSucceed(taskId, eventCollector.latchableEmitter());

    verifyUsedSegmentCount(numSegments);
    waitForSegmentsToBeQueryable(numSegments);

    cluster.callApi().verifySqlQuery("SELECT COUNT(*) FROM sys.segments WHERE datasource='%s'", dataSource, "10");
    cluster.callApi().verifySqlQuery("SELECT * FROM %s", dataSource, Resources.InlineData.CSV_10_DAYS);

    // Mark all segments as unused and verify state
    Assertions.assertEquals(
        numSegments,
        markSegmentsAsUnused(dataSource)
    );
    verifyUsedSegmentCount(0);
    eventCollector.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/loadQueue/success")
                      .hasDimension(DruidMetrics.DESCRIPTION, "DROP")
                      .hasService("druid/coordinator"),
        agg -> agg.hasSumAtLeast(numSegments)
    );

    // Wait for the Broker to remove this datasource from its schema cache
    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("segment/schemaCache/dataSource/removed")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasService("druid/broker")
    );

    waitForNextCoordinatorCacheSync();
    waitForNextBrokerCacheSync();

    cluster.callApi().verifySqlQuery("SELECT * FROM sys.segments WHERE datasource='%s'", dataSource, "");

    // Kill all unused segments
    final String killTaskId = cluster.callApi().onLeaderOverlord(
        o -> o.runKillTask(IdUtils.getRandomId(), dataSource, Intervals.ETERNITY, null, null, null)
    );
    cluster.callApi().waitForTaskToSucceed(killTaskId, eventCollector.latchableEmitter());

    eventCollector.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/nuked/bytes")
                      .hasService("druid/overlord"),
        agg -> agg.hasCountAtLeast(numSegments)
    );
  }

  @Test
  public void test_runIndexParallelTask_andCompactData()
  {
    final int numInitialSegments = 1;

    // Run an 'index_parallel' task and verify the ingested data
    final String taskId = IdUtils.getRandomId();
    final ParallelIndexSupervisorTask task = TaskBuilder
        .ofTypeIndexParallel()
        .timestampColumn("timestamp")
        .jsonInputFormat()
        .inputSource(Resources.HttpData.wikipedia1Day())
        .dimensions()
        .tuningConfig(t -> t.withMaxNumConcurrentSubTasks(1))
        .dataSource(dataSource)
        .withId(taskId);
    cluster.callApi().onLeaderOverlord(o -> o.runTask(taskId, task));
    cluster.callApi().waitForTaskToSucceed(taskId, eventCollector.latchableEmitter());

    waitForSegmentsToBeQueryable(numInitialSegments);
    cluster.callApi().verifySqlQuery("SELECT COUNT(*) FROM %s", dataSource, "24433");
    cluster.callApi().verifySqlQuery("SELECT COUNT(*) FROM sys.segments WHERE datasource='%s'", dataSource, "1");

    final String[] segmentIntervalParts = cluster.runSql(
        "SELECT \"start\", \"end\" FROM sys.segments WHERE datasource='%s'",
        dataSource
    ).split(",");
    final Interval segmentInterval = Intervals.of("%s/%s", segmentIntervalParts[0], segmentIntervalParts[1]);

    // Run compaction for this interval
    final String compactTaskId = IdUtils.getRandomId();
    final CompactionTask compactionTask = TaskBuilder
        .ofTypeCompact()
        .dataSource(dataSource)
        .interval(segmentInterval)
        .dynamicPartitionWithMaxRows(5000)
        .withId(compactTaskId);
    cluster.callApi().onLeaderOverlord(o -> o.runTask(compactTaskId, compactionTask));
    cluster.callApi().waitForTaskToSucceed(compactTaskId, eventCollector.latchableEmitter());

    // Verify the compacted data
    final int numCompactedSegments = 5;
    waitForSegmentsToBeQueryable(numInitialSegments + numCompactedSegments);
    cluster.callApi().verifySqlQuery("SELECT COUNT(*) FROM %s", dataSource, "24433");
    cluster.callApi().verifySqlQuery(
        "SELECT COUNT(*) FROM sys.segments WHERE datasource='%s' AND is_overshadowed=0",
        dataSource,
        "5"
    );
  }

  @Test
  public void test_ingestWikipedia1DayWithMSQ_andQueryData()
  {
    final String sql =
        "INSERT INTO %s"
        + " SELECT "
        + "  TIME_PARSE(\"timestamp\") AS __time, *"
        + " FROM TABLE("
        + "  EXTERN("
        + "    '{\"type\":\"http\",\"uris\":[\"https://druid.apache.org/data/wikipedia.json.gz\"]}',\n"
        + "    '{\"type\":\"json\"}',\n"
        + "    '[{\"name\":\"isRobot\",\"type\":\"string\"},{\"name\":\"channel\",\"type\":\"string\"},{\"name\":\"timestamp\",\"type\":\"string\"},{\"name\":\"flags\",\"type\":\"string\"},{\"name\":\"isUnpatrolled\",\"type\":\"string\"},{\"name\":\"page\",\"type\":\"string\"},{\"name\":\"diffUrl\",\"type\":\"string\"},{\"name\":\"added\",\"type\":\"long\"},{\"name\":\"comment\",\"type\":\"string\"},{\"name\":\"commentLength\",\"type\":\"long\"},{\"name\":\"isNew\",\"type\":\"string\"},{\"name\":\"isMinor\",\"type\":\"string\"},{\"name\":\"delta\",\"type\":\"long\"},{\"name\":\"isAnonymous\",\"type\":\"string\"},{\"name\":\"user\",\"type\":\"string\"},{\"name\":\"deltaBucket\",\"type\":\"long\"},{\"name\":\"deleted\",\"type\":\"long\"},{\"name\":\"namespace\",\"type\":\"string\"},{\"name\":\"cityName\",\"type\":\"string\"},{\"name\":\"countryName\",\"type\":\"string\"},{\"name\":\"regionIsoCode\",\"type\":\"string\"},{\"name\":\"metroCode\",\"type\":\"long\"},{\"name\":\"countryIsoCode\",\"type\":\"string\"},{\"name\":\"regionName\",\"type\":\"string\"}]'"
        + "  )"
        + ")"
        + " PARTITIONED BY DAY"
        + " CLUSTERED BY countryName";

    final EmbeddedMSQApis msqApis = new EmbeddedMSQApis(cluster, overlord);
    final SqlTaskStatus taskStatus = msqApis.submitTaskSql(sql, dataSource);
    cluster.callApi().waitForTaskToSucceed(taskStatus.getTaskId(), eventCollector.latchableEmitter());

    waitForSegmentsToBeQueryable(1);
    cluster.callApi().verifySqlQuery("SELECT COUNT(*) FROM %s", dataSource, "24433");
  }

  @Test
  public void test_runKafkaSupervisor()
  {
    final String topic = dataSource;
    kafkaServer.createTopicWithPartitions(topic, 2);

    kafkaServer.produceRecordsToTopic(
        generateRecordsForTopic(topic, 10, DateTimes.of("2025-06-01"))
    );

    // Submit and start a supervisor
    final String supervisorId = dataSource;
    final KafkaSupervisorSpec kafkaSupervisorSpec = createKafkaSupervisor(topic);

    final Map<String, String> startSupervisorResult = cluster.callApi().onLeaderOverlord(
        o -> o.postSupervisor(kafkaSupervisorSpec)
    );
    validateSupervisorUpdateResponse(startSupervisorResult, supervisorId);

    waitForSegmentsToBeQueryable(1);

    SupervisorStatus supervisorStatus = cluster.callApi().getSupervisorStatus(supervisorId);
    Assertions.assertFalse(supervisorStatus.isSuspended());
    Assertions.assertTrue(supervisorStatus.isHealthy());
    Assertions.assertEquals("RUNNING", supervisorStatus.getState());
    Assertions.assertEquals(topic, supervisorStatus.getSource());

    // Confirm tasks are being created and running
    int runningTasks = cluster.callApi().getTaskCount("running", dataSource);
    int completedTasks = cluster.callApi().getTaskCount("complete", dataSource);
    Assertions.assertTrue(runningTasks + completedTasks > 0);

    // Suspend the supervisor and verify the state
    cluster.callApi().onLeaderOverlord(
        o -> o.postSupervisor(kafkaSupervisorSpec.createSuspendedSpec())
    );
    supervisorStatus = cluster.callApi().getSupervisorStatus(supervisorId);
    Assertions.assertTrue(supervisorStatus.isSuspended());
  }

  @Test
  public void test_kafkaSupervisor_modifiedAndRestartedCombinations()
  {
    final String topic = dataSource;
    kafkaServer.createTopicWithPartitions(topic, 2);

    final String supervisorId = dataSource;

    // (1) First submission of a new supervisor: persisted and started.
    Assertions.assertEquals(
        Map.of("id", supervisorId, "modified", "true", "restarted", "true"),
        postKafkaSupervisor(createKafkaSupervisor(topic, Period.millis(500)))
    );

    // (2) Resubmitting a byte-identical spec is a no-op (the client always sets skipRestartIfUnmodified).
    Assertions.assertEquals(
        Map.of("id", supervisorId, "modified", "false", "restarted", "false"),
        postKafkaSupervisor(createKafkaSupervisor(topic, Period.millis(500)))
    );

    // (3) A restart-requiring change (taskDuration): persisted and restarted.
    Assertions.assertEquals(
        Map.of("id", supervisorId, "modified", "true", "restarted", "true"),
        postKafkaSupervisor(createKafkaSupervisor(topic, Period.seconds(10)))
    );

    // The (modified=true, restarted=false) case needs the autoscaler to mutate taskCount at runtime
    // (a plain resubmit is reset to taskCountStart by merge()), so it is covered deterministically in
    // SupervisorManagerTest#testCreateOrUpdateSkipRestart_changedNoRestart_persistsWithoutRestart.
  }

  @Test
  public void test_streamLogs_ofCancelledTask() throws Exception
  {
    final String taskId = IdUtils.getRandomId();
    final long runDurationMillis = 100_000L;
    cluster.callApi().onLeaderOverlord(
        o -> o.runTask(taskId, new NoopTask(taskId, null, dataSource, runDurationMillis, 0L, null))
    );

    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(NoopTask.EVENT_STARTED)
                      .hasDimension(DruidMetrics.TASK_ID, taskId)
    );

    cluster.callApi().onLeaderOverlord(o -> o.cancelTask(taskId));

    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("task/run/time")
                      .hasDimension(DruidMetrics.TASK_ID, taskId)
                      .hasDimension(DruidMetrics.TASK_STATUS, "FAILED")
    );

    final String expectedLogLine = StringUtils.format(
        "Running task[%s] for [%d] millis",
        taskId, runDurationMillis
    );

    // Fetch the log over HTTP from whichever Overlord is actually leading, the same way
    // runTask/cancelTask above do. The local "overlord" field's bindings only have task state
    // if that particular instance happens to be leader, which is not true in subclasses where
    // the leader is a separate container/pod (e.g. KubernetesClusterDockerTest).
    final URI leaderOverlordUri = cluster.callApi().onLeaderOverlord(OverlordClient::findCurrentLeader);
    final URI logUri = URI.create(leaderOverlordUri + "/druid/indexer/v1/task/" + taskId + "/log?offset=0");

    // The log can become available on the leader before the expected line has actually been
    // written to it, so poll until the content shows up rather than just until the request
    // succeeds.
    final String logs;
    try (HttpClient httpClient = HttpClient.newHttpClient()) {
      logs = cluster.callApi().waitForResult(
          () -> {
            final HttpResponse<String> response = httpClient.send(
                HttpRequest.newBuilder(logUri).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            return response.statusCode() == 200 ? response.body() : "";
          },
          logContent -> logContent.contains(expectedLogLine)
      ).go();
    }

    Assertions.assertFalse(logs.isEmpty());
    Assertions.assertTrue(logs.contains(expectedLogLine), "Actual logs are: " + logs);
  }

  @Test
  public void test_waitingTask_showsConflictingLockInErrorMessage()
  {
    final Interval interval = Intervals.of("2025-06-01/2025-06-02");

    // Start a high priority task
    final String lockHolderTaskId = IdUtils.getRandomId();
    final NoopTask lockHolderTask = new NoopTask(
        lockHolderTaskId,
        null,
        dataSource,
        300_000L,
        0L,
        Map.of("priority", 100)
    );
    cluster.callApi().onLeaderOverlord(o -> o.runTask(lockHolderTaskId, lockHolderTask));
    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(NoopTask.EVENT_STARTED)
                      .hasDimension(DruidMetrics.TASK_ID, lockHolderTaskId)
    );

    // Acquire a lock for the task
    final Map<String, TaskLock> responsePayload = cluster.callApi().serviceClient().onLeaderOverlord(
        mapper -> new RequestBuilder(HttpMethod.POST, "/druid/indexer/v1/action")
            .jsonContent(
                mapper,
                new TaskActionHolder(
                    lockHolderTask,
                    new TimeChunkLockTryAcquireAction(TaskLockType.EXCLUSIVE, interval)
                )
            ),
        new TypeReference<>(){}
    );
    Assertions.assertNotNull(responsePayload);

    final TaskLock lockResult = responsePayload.get("result");
    Assertions.assertNotNull(lockResult);
    Assertions.assertEquals(lockHolderTask.getGroupId(), lockResult.getGroupId());

    // Submit an index task of lower priority which needs a lock on the same interval
    final String waitingTaskId = IdUtils.getRandomId();
    final IndexTask waitingTask = MoreResources.Task.BASIC_INDEX
        .get()
        .granularitySpec(new UniformGranularitySpec(Granularities.DAY, null, List.of(interval)))
        .dataSource(dataSource)
        .withId(waitingTaskId);
    cluster.callApi().onLeaderOverlord(o -> o.runTask(waitingTaskId, waitingTask));

    // Verify that the WAITING task reports the conflicting lock
    final List<TaskStatusPlus> waitingTasks = cluster.callApi().waitForResult(
        () -> cluster.callApi().getTasks(dataSource, "waiting"),
        tasks -> tasks.size() == 1 && tasks.get(0).getErrorMsg() != null
    ).go();

    final TaskStatusPlus waitingTaskStatus = waitingTasks.get(0);
    Assertions.assertEquals(waitingTaskId, waitingTaskStatus.getId());
    Assertions.assertEquals(
        StringUtils.format(
            "Last lock attempt failed: Requested lock of type[EXCLUSIVE] on interval[%1$s] with priority[50]"
            + " conflicts with [1] existing lock(s) of same or higher priority:"
            + " [Lock of type[EXCLUSIVE] on interval[%1$s] with priority[100] held by tasks[%2$s]]",
            interval, lockHolderTaskId
        ),
        waitingTaskStatus.getErrorMsg()
    );

    // Verify that the message is also available in sys.tasks
    final String sysTasksErrorMsg = cluster.runSql(
        "SELECT error_msg FROM sys.tasks WHERE task_id = '%s' AND runner_status = 'WAITING'",
        waitingTaskId
    );
    Assertions.assertTrue(
        sysTasksErrorMsg.contains(StringUtils.format("held by tasks[%s]", lockHolderTaskId)),
        "Actual error_msg in sys.tasks: " + sysTasksErrorMsg
    );

    // Cancel the waiting task while the lock is still held so that it never
    // starts running on a worker
    cluster.callApi().onLeaderOverlord(o -> o.cancelTask(waitingTaskId));
    cluster.callApi().waitForResult(
        () -> cluster.callApi().getTaskStatus(waitingTaskId),
        status -> status.isComplete()
    ).go();
  }

  private KafkaSupervisorSpec createKafkaSupervisor(String topic)
  {
    return createKafkaSupervisor(topic, Period.millis(500));
  }

  private KafkaSupervisorSpec createKafkaSupervisor(String topic, Period taskDuration)
  {
    return MoreResources.Supervisor.KAFKA_JSON
        .get()
        .withDataSchema(schema -> schema.withTimestamp(TimestampSpec.DEFAULT))
        .withIoConfig(
            ioConfig -> ioConfig
                .withConsumerProperties(kafkaServer.consumerProperties())
                .withInputFormat(new CsvInputFormat(List.of("timestamp", "item"), null, null, false, 0, false))
                .withTaskDuration(taskDuration)
        )
        .withTuningConfig(tuningConfig -> tuningConfig.withMaxRowsPerSegment(1))
        .build(dataSource, topic);
  }

  private Map<String, String> postKafkaSupervisor(KafkaSupervisorSpec spec)
  {
    return cluster.callApi().onLeaderOverlord(o -> o.postSupervisor(spec));
  }

  private List<ProducerRecord<byte[], byte[]>> generateRecordsForTopic(
      String topic,
      int numRecords,
      DateTime startTime
  )
  {
    final List<ProducerRecord<byte[], byte[]>> records = new ArrayList<>();
    for (int i = 0; i < numRecords; ++i) {
      String valueCsv = StringUtils.format(
          "%s,%s,%d",
          startTime.plusDays(i),
          IdUtils.getRandomId(),
          ThreadLocalRandom.current().nextInt(1000)
      );
      records.add(
          new ProducerRecord<>(topic, 0, null, StringUtils.toUtf8(valueCsv))
      );
    }
    return records;
  }

  private void waitForSegmentsToBeQueryable(int numSegments)
  {
    eventCollector.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/schemaCache/refresh/count")
                      .hasService("druid/broker")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(numSegments)
    );
    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(Metric.SCHEMA_ROW_SIGNATURE_COLUMN_COUNT)
                      .hasService("druid/broker")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
    );
    waitForNextCoordinatorCacheSync();
    eventCollector.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("segment/metadataCache/sync/time")
                      .hasService("druid/broker")
    );
  }

  protected void validateSupervisorUpdateResponse(Map<String, String> startSupervisorResult, String supervisorId)
  {
    Assertions.assertEquals(Map.of("id", supervisorId, "modified", "true", "restarted", "true"), startSupervisorResult);
  }

  protected void waitForNextCoordinatorCacheSync()
  {
    eventCollector.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("segment/metadataCache/sync/time")
                      .hasService("druid/coordinator")
    );
  }

  /**
   * Waits, for each Broker, for a metadata cache sync that began after this method was called, since a SQL query
   * may be served by any of them. Earlier syncs are skipped because the HTTP emitter can deliver their events late.
   */
  protected void waitForNextBrokerCacheSync()
  {
    final DateTime waitStart = DateTimes.nowUtc();
    final Collection<DiscoveryDruidNode> brokers =
        broker.bindings().nodeDiscovery().getForNodeRole(NodeRole.BROKER).getAllNodes();
    for (final DiscoveryDruidNode brokerNode : brokers) {
      ServiceMetricEvent syncEvent;
      do {
        syncEvent = eventCollector.latchableEmitter().waitForNextEvent(
            event -> event.hasMetricName("segment/metadataCache/sync/time")
                          .hasService("druid/broker")
                          .hasHost(brokerNode.getDruidNode().getHostAndPortToUse())
        );
      } while (!syncEvent.getCreatedTime().minus(syncEvent.getValue().longValue()).isAfter(waitStart));
    }
  }

  /**
   * Verifies the total number of used segments in {@link #dataSource}.
   */
  private void verifyUsedSegmentCount(int expectedCount)
  {
    final Set<DataSegment> allUsedSegments = overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED);
    Assertions.assertEquals(expectedCount, allUsedSegments.size());
  }
}
