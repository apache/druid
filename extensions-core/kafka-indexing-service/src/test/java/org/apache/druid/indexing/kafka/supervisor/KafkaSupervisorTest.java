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

package org.apache.druid.indexing.kafka.supervisor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.google.common.base.Optional;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.netty.util.SuppressForbidden;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.data.input.kafka.KafkaRecordEntity;
import org.apache.druid.data.input.kafka.KafkaTopicPartition;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.TaskInfoProvider;
import org.apache.druid.indexing.common.TestUtils;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.kafka.KafkaConsumerConfigs;
import org.apache.druid.indexing.kafka.KafkaDataSourceMetadata;
import org.apache.druid.indexing.kafka.KafkaIndexTask;
import org.apache.druid.indexing.kafka.KafkaIndexTaskClientFactory;
import org.apache.druid.indexing.kafka.KafkaIndexTaskIOConfig;
import org.apache.druid.indexing.kafka.KafkaIndexTaskRunner;
import org.apache.druid.indexing.kafka.KafkaIndexTaskTuningConfig;
import org.apache.druid.indexing.kafka.KafkaRecordSupplier;
import org.apache.druid.indexing.kafka.test.EmbeddedKafkaBroker;
import org.apache.druid.indexing.overlord.DataSourceMetadata;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueue;
import org.apache.druid.indexing.overlord.TaskRunner;
import org.apache.druid.indexing.overlord.TaskRunnerListener;
import org.apache.druid.indexing.overlord.TaskRunnerWorkItem;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.supervisor.SupervisorReport;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManager;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManagerConfig;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.SupervisorTaskAutoScaler;
import org.apache.druid.indexing.seekablestream.SeekableStreamEndSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTask;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskClient;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskRunner.Status;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskTuningConfig;
import org.apache.druid.indexing.seekablestream.SeekableStreamStartSequenceNumbers;
import org.apache.druid.indexing.seekablestream.common.RecordSupplier;
import org.apache.druid.indexing.seekablestream.common.StreamException;
import org.apache.druid.indexing.seekablestream.supervisor.BoundedStreamConfig;
import org.apache.druid.indexing.seekablestream.supervisor.IdleConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisor;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorSpec;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateManager;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorTuningConfig;
import org.apache.druid.indexing.seekablestream.supervisor.TaskReportData;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.LagBasedAutoScalerConfig;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.AlertBuilder;
import org.apache.druid.java.util.emitter.service.AlertEvent;
import org.apache.druid.java.util.metrics.DruidMonitorSchedulerConfig;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.incremental.ParseExceptionReport;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.easymock.Capture;
import org.easymock.CaptureType;
import org.easymock.EasyMock;
import org.easymock.EasyMockSupport;
import org.easymock.IAnswer;
import org.joda.time.DateTime;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertThrows;

@ParameterizedClass
@MethodSource("constructorFeeder")
public class KafkaSupervisorTest extends EasyMockSupport
{
  private static final ObjectMapper OBJECT_MAPPER = TestHelper.makeJsonMapper();
  private static final InputFormat INPUT_FORMAT = new JsonInputFormat(
      new JSONPathSpec(true, ImmutableList.of()),
      ImmutableMap.of(),
      false,
      false,
      false
  );
  private static final String TOPIC_PREFIX = "testTopic";
  private static final String DATASOURCE = "testDS";
  private static final int NUM_PARTITIONS = 3;
  private static final int TEST_CHAT_RETRIES = 9;
  private static final Period TEST_HTTP_TIMEOUT = new Period("PT10S");
  private static final Period TEST_SHUTDOWN_TIMEOUT = new Period("PT80S");

  private static EmbeddedKafkaBroker kafkaServer;
  private static String kafkaHost;
  private static DataSchema dataSchema;
  private static int topicPostfix;

  private int numThreads;

  private TestableKafkaSupervisor supervisor;
  private TaskStorage taskStorage;
  private TaskMaster taskMaster;
  private TaskRunner taskRunner;
  private IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator;
  private SeekableStreamIndexTaskClient<KafkaTopicPartition, Long> taskClient;
  private TaskQueue taskQueue;
  private String topic;
  private String topicPattern;
  private boolean multiTopic;
  private Set<Integer> selectedPartitionIds;
  private RowIngestionMetersFactory rowIngestionMetersFactory;
  private StubServiceEmitter serviceEmitter;
  private SupervisorStateManagerConfig supervisorConfig;
  private KafkaSupervisorIngestionSpec ingestionSchema;

  private static String getTopic()
  {
    //noinspection StringConcatenationMissingWhitespace
    return TOPIC_PREFIX + topicPostfix;
  }

  private static String getTopicPattern()
  {
    //noinspection StringConcatenationMissingWhitespace
    return TOPIC_PREFIX + topicPostfix + ".*";
  }

  public static Iterable<Object[]> constructorFeeder()
  {
    return ImmutableList.of(new Object[]{1}, new Object[]{8});
  }

  public KafkaSupervisorTest(int numThreads)
  {
    this.numThreads = numThreads;
  }

  @BeforeAll
  public static void setupClass()
  {
    kafkaServer = new EmbeddedKafkaBroker(
        ImmutableMap.of(
            "KAFKA_NUM_PARTITIONS",
            String.valueOf(NUM_PARTITIONS),
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE",
            String.valueOf(false),
            // Kafka 4.x defaults log.message.timestamp.after.max.ms to 1h; addSomeEvents emits future timestamps.
            "KAFKA_LOG_MESSAGE_TIMESTAMP_AFTER_MAX_MS",
            String.valueOf(Long.MAX_VALUE)
        )
    );
    kafkaServer.start();
    kafkaHost = kafkaServer.getBootstrapServerUrl();

    dataSchema = getDataSchema(DATASOURCE);
  }

  @BeforeEach
  public void setupTest()
  {
    taskStorage = createMock(TaskStorage.class);
    taskMaster = createMock(TaskMaster.class);
    taskRunner = createMock(TaskRunner.class);
    indexerMetadataStorageCoordinator = createMock(IndexerMetadataStorageCoordinator.class);
    taskClient = createMock(SeekableStreamIndexTaskClient.class);
    EasyMock.expect(taskClient.resumeAsync(EasyMock.anyString())).andReturn(Futures.immediateFuture(true)).anyTimes();
    taskQueue = createMock(TaskQueue.class);

    topic = getTopic();
    topicPattern = getTopicPattern();
    topicPostfix++;
    selectedPartitionIds = null;
    multiTopic = false; // assign to true in test if you wish to test multi-topic
    rowIngestionMetersFactory = new TestUtils().getRowIngestionMetersFactory();
    serviceEmitter = new StubServiceEmitter("KafkaSupervisorTest", "localhost");
    EmittingLogger.registerEmitter(serviceEmitter);
    supervisorConfig = new SupervisorStateManagerConfig();
    ingestionSchema = EasyMock.createMock(KafkaSupervisorIngestionSpec.class);
  }

  @AfterEach
  public void tearDownTest()
  {
    supervisor = null;
  }

  @AfterAll
  public static void tearDownClass()
  {
    kafkaServer.close();
    kafkaServer = null;
  }

  @Test
  public void testNoInitialStateWithAutoscaler() throws Exception
  {
    final int taskCountMax = 2;
    final int replicas = 1;

    KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(
        null,
        null
    )
    {
      @Override
      public SeekableStreamIndexTaskClient<KafkaTopicPartition, Long> build(
          final String dataSource,
          final TaskInfoProvider taskInfoProvider,
          final SeekableStreamSupervisorTuningConfig tuningConfig,
          final ScheduledExecutorService connectExec
      )
      {
        Assertions.assertEquals(TEST_HTTP_TIMEOUT.toStandardDuration(), tuningConfig.getHttpTimeout());
        Assertions.assertEquals(TEST_CHAT_RETRIES, (long) tuningConfig.getChatRetries());
        return taskClient;
      }
    };

    HashMap<String, Object> autoScalerConfig = new HashMap<>();
    autoScalerConfig.put("enableTaskAutoScaler", true);
    autoScalerConfig.put("lagCollectionIntervalMillis", 500);
    autoScalerConfig.put("lagCollectionRangeMillis", 500);
    autoScalerConfig.put("scaleOutThreshold", 0);
    autoScalerConfig.put("triggerScaleOutFractionThreshold", 0.0);
    autoScalerConfig.put("scaleInThreshold", 1000000);
    autoScalerConfig.put("triggerScaleInFractionThreshold", 0.8);
    autoScalerConfig.put("scaleActionStartDelayMillis", 0);
    autoScalerConfig.put("scaleActionPeriodMillis", 600);
    autoScalerConfig.put("taskCountMax", taskCountMax);
    autoScalerConfig.put("taskCountMin", 1);
    autoScalerConfig.put("scaleInStep", 1);
    autoScalerConfig.put("scaleOutStep", 2);
    autoScalerConfig.put("minTriggerScaleActionFrequencyMillis", 1200000);

    final Map<String, Object> consumerProperties = KafkaConsumerConfigs.getConsumerProperties();
    consumerProperties.put("myCustomKey", "myCustomValue");
    consumerProperties.put("bootstrap.servers", kafkaHost);

    KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(topic)
        .withInputFormat(INPUT_FORMAT)
        .withReplicas(replicas)
        .withTaskCount(1)
        .withConsumerProperties(consumerProperties)
        .withAutoScalerConfig(OBJECT_MAPPER.convertValue(autoScalerConfig, LagBasedAutoScalerConfig.class))
        .withUseEarliestSequenceNumber(true)
        .build();

    final KafkaSupervisorTuningConfig tuningConfigOri = new KafkaTuningConfigBuilder()
        .withIntermediatePersistPeriod(Period.years(1))
        .withResetOffsetAutomatically(false)
        .withWorkerThreads(numThreads)
        .withShutdownTimeout(TEST_SHUTDOWN_TIMEOUT)
        .withMaxRowsInMemory(1000)
        .withMaxRowsPerSegment(50000)
        .withReportParseExceptions(false)
        .withChatHandlerNumRetries(TEST_CHAT_RETRIES)
        .withChatHandlerTimeout(TEST_HTTP_TIMEOUT.toStandardDuration())
        .build();
    EasyMock.expect(ingestionSchema.getIOConfig()).andReturn(kafkaSupervisorIOConfig).anyTimes();
    EasyMock.expect(ingestionSchema.getDataSchema()).andReturn(dataSchema).anyTimes();
    EasyMock.expect(ingestionSchema.getTuningConfig()).andReturn(tuningConfigOri).anyTimes();
    EasyMock.replay(ingestionSchema);

    SeekableStreamSupervisorSpec testableSupervisorSpec = new KafkaSupervisorSpec(
        null,
        ingestionSchema,
        dataSchema,
        tuningConfigOri,
        kafkaSupervisorIOConfig,
        null,
        false,
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new NoopServiceEmitter(),
        new DruidMonitorSchedulerConfig(),
        rowIngestionMetersFactory,
        new SupervisorStateManagerConfig()
    );

    supervisor = new TestableKafkaSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        (KafkaSupervisorSpec) testableSupervisorSpec,
        rowIngestionMetersFactory
    );

    SupervisorTaskAutoScaler autoscaler = testableSupervisorSpec.createAutoscaler(supervisor);


    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskMaster.getSupervisorManager()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    int taskCountBeforeScale = supervisor.getIoConfig().getTaskCount();
    Assertions.assertEquals(1, taskCountBeforeScale);
    autoscaler.start();
    supervisor.runInternal();
    Thread.sleep(1000);
    verifyAll();

    int taskCountAfterScale = supervisor.getIoConfig().getTaskCount();
    Assertions.assertEquals(2, taskCountAfterScale);

    KafkaIndexTask task = captured.getValue();
    Assertions.assertEquals(KafkaSupervisorTest.dataSchema, task.getDataSchema());
    Assertions.assertEquals(tuningConfig.convertToTaskTuningConfig(), task.getTuningConfig());

    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals(kafkaHost, taskConfig.getConsumerProperties().get("bootstrap.servers"));
    Assertions.assertEquals("myCustomValue", taskConfig.getConsumerProperties().get("myCustomKey"));
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertTrue(taskConfig.isUseTransaction(), "isUseTransaction");
    Assertions.assertNull(taskConfig.getMinimumMessageTime(), "minimumMessageTime");
    Assertions.assertNull(taskConfig.getMaximumMessageTime(), "maximumMessageTime");

    Assertions.assertEquals(topic, taskConfig.getStartSequenceNumbers().getStream());
    Assertions.assertEquals(
        0L,
        (long) taskConfig.getStartSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 0))
    );
    Assertions.assertEquals(
        0L,
        (long) taskConfig.getStartSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 1))
    );
    Assertions.assertEquals(
        0L,
        (long) taskConfig.getStartSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 2))
    );

    Assertions.assertEquals(topic, taskConfig.getEndSequenceNumbers().getStream());
    Assertions.assertEquals(
        Long.MAX_VALUE,
        (long) taskConfig.getEndSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 0))
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        (long) taskConfig.getEndSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 1))
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        (long) taskConfig.getEndSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 2))
    );
    Assertions.assertEquals(
        Collections.singleton(new ResourceAction(
            new Resource(KafkaSupervisorSpec.TASK_TYPE, ResourceType.EXTERNAL),
            Action.READ
        )),
        testableSupervisorSpec.getInputSourceResources()
    );

    autoscaler.reset();
    autoscaler.stop();
  }

  @Test
  public void testGetTaskRunnerType() throws JsonProcessingException
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    final SeekableStreamIndexTask<KafkaTopicPartition, Long, KafkaRecordEntity> indexTask = supervisor.createIndexTasks(
        1,
        "seq",
        OBJECT_MAPPER,
        new TreeMap<>(),
        new KafkaIndexTaskIOConfig(
            0,
            "seq",
            new SeekableStreamStartSequenceNumbers<>("test", Collections.emptyMap(), Collections.emptySet()),
            new SeekableStreamEndSequenceNumbers<>("test", Collections.emptyMap()),
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            INPUT_FORMAT,
            null,
            Duration.standardHours(2).getStandardMinutes(),
            null
        ),
        supervisor.getTuningConfig(),
        null,
        null
    ).get(0);
    Assertions.assertTrue(indexTask.getRunner() instanceof KafkaIndexTaskRunner);
    Assertions.assertNull(indexTask.getServerPriority());
  }

  @Test
  public void testCreateIndexTasksWithServerPrioritiesToAssign() throws JsonProcessingException
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    final List<SeekableStreamIndexTask<KafkaTopicPartition, Long, KafkaRecordEntity>> taskList =
        supervisor.createIndexTasks(
            3,
            "seq",
            OBJECT_MAPPER,
            new TreeMap<>(),
            new KafkaIndexTaskIOConfig(
                0,
                "seq",
                new SeekableStreamStartSequenceNumbers<>("test", Collections.emptyMap(), Collections.emptySet()),
                new SeekableStreamEndSequenceNumbers<>("test", Collections.emptyMap()),
                Collections.emptyMap(),
                null,
                null,
                null,
                null,
                INPUT_FORMAT,
                null,
                Duration.standardHours(2).getStandardMinutes()
            ),
            supervisor.getTuningConfig(),
            null,
            List.of(10, 20, 20)
        );
    Assertions.assertEquals(3, taskList.size());
    Assertions.assertEquals(Integer.valueOf(10), taskList.get(0).getServerPriority());
    Assertions.assertEquals(Integer.valueOf(20), taskList.get(1).getServerPriority());
    Assertions.assertEquals(Integer.valueOf(20), taskList.get(2).getServerPriority());
  }

  @Test
  public void testSelectedPartitionAssignmentAndLag() throws Exception
  {
    selectedPartitionIds = Set.of(0, 2);
    supervisor = getTestableSupervisor(1, 2, true, "PT1H", null, null);
    addSomeEvents(1);
    final Capture<KafkaIndexTask> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(null).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);
    replayAll();
    supervisor.start();
    // A previous generation had only partition 0. Rebuild the group, not just its tasks.
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        0,
        singlePartitionMap(topic, 0, 0L),
        null,
        null,
        Set.of(),
        Set.of(),
        null
    );
    supervisor.runInternal();
    final Set<KafkaTopicPartition> selected = singlePartitionMap(topic, 0, 0L, 2, 0L).keySet();

    Assertions.assertEquals(
        Set.of(Set.of(new KafkaTopicPartition(false, topic, 0)), Set.of(new KafkaTopicPartition(false, topic, 2))),
        captured.getValues().stream()
                .map(task -> task.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().keySet())
                .collect(Collectors.toSet())
    );
    captured.getValues().forEach(task -> Assertions.assertEquals(
        task.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().keySet(),
        task.getIOConfig().getEndSequenceNumbers().getPartitionSequenceNumberMap().keySet()
    ));

    Assertions.assertEquals(2, supervisor.getPartitionCount());
    supervisor.updatePartitionLagFromStream();

    Assertions.assertEquals(selected, supervisor.getPartitionRecordLag().keySet());
    verifyAll();
  }

  @Test
  public void testSparseSelectedPartitionGrouping()
  {
    selectedPartitionIds = Set.of(0, 3, 6);
    supervisor = getTestableSupervisor(1, 3, true, "PT1H", null, null);

    Assertions.assertEquals(0, supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 0)));
    Assertions.assertEquals(1, supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 3)));
    Assertions.assertEquals(2, supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 6)));
    // Older tasks may still contain excluded partitions while being replaced.
    Assertions.assertEquals(1, supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 7)));
  }

  @Test
  public void testOffsetsFromMetadataStorageIgnoreUnselectedPartitions()
  {
    selectedPartitionIds = Set.of(0);
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    // Partition 1 is outside the selection. Its saved offset stays in metadata storage but is not reported.
    final Map<KafkaTopicPartition, Long> storedOffsets = singlePartitionMap(topic, 0, 10L, 1, 20L);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(new SeekableStreamEndSequenceNumbers<>(topic, storedOffsets))
    );
    replayAll();

    Assertions.assertEquals(singlePartitionMap(topic, 0, 10L), supervisor.getOffsetsFromMetadataStorage());
    verifyAll();
  }

  @Test
  public void testMissingSelectedPartitionBlocksStartup() throws Exception
  {
    selectedPartitionIds = Set.of(0, 99);
    supervisor = getTestableSupervisor(1, 2, true, "PT1H", null, null);
    addSomeEvents(1);
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    replayAll();
    supervisor.start();
    supervisor.runInternal();
    supervisor.runInternal();

    Assertions.assertTrue(supervisor.getPartitionGroups().isEmpty());
    Assertions.assertFalse(supervisor.getStateManager().isAtLeastOneSuccessfulRun());
    Assertions.assertTrue(supervisor.getStateManager().getExceptionEvents().toString().contains("99"));
    Assertions.assertThrows(StreamException.class, () -> supervisor.getPartitionCount());
    verifyAll();
  }

  @Test
  public void testNoInitialState() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    Assertions.assertEquals(dataSchema, task.getDataSchema());
    Assertions.assertEquals(tuningConfig.convertToTaskTuningConfig(), task.getTuningConfig());

    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals(kafkaHost, taskConfig.getConsumerProperties().get("bootstrap.servers"));
    Assertions.assertEquals("myCustomValue", taskConfig.getConsumerProperties().get("myCustomKey"));
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertTrue(taskConfig.isUseTransaction(), "isUseTransaction");
    Assertions.assertNull(taskConfig.getMinimumMessageTime(), "minimumMessageTime");
    Assertions.assertNull(taskConfig.getMaximumMessageTime(), "maximumMessageTime");

    Assertions.assertEquals(topic, taskConfig.getStartSequenceNumbers().getStream());
    Assertions.assertEquals(
        0L,
        (long) taskConfig.getStartSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 0))
    );
    Assertions.assertEquals(
        0L,
        (long) taskConfig.getStartSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 1))
    );
    Assertions.assertEquals(
        0L,
        (long) taskConfig.getStartSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 2))
    );

    Assertions.assertEquals(topic, taskConfig.getEndSequenceNumbers().getStream());
    Assertions.assertEquals(
        Long.MAX_VALUE,
        (long) taskConfig.getEndSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 0))
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        (long) taskConfig.getEndSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 1))
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        (long) taskConfig.getEndSequenceNumbers()
                         .getPartitionSequenceNumberMap()
                         .get(new KafkaTopicPartition(false, topic, 2))
    );
  }

  @Test
  public void testSkipOffsetGaps() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testMultiTask() throws Exception
  {
    supervisor = getTestableSupervisor(1, 2, true, "PT1H", null, null);
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<KafkaIndexTask> tasks = captured.getValues();
    tasks.sort(Comparator.comparing(KafkaIndexTask::getId));
    KafkaIndexTask task1 = tasks.get(0);
    Assertions.assertEquals(2, task1.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(2, task1.getIOConfig().getEndSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(
        0L,
        task1.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 0))
             .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        task1.getIOConfig()
             .getEndSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 0))
             .longValue()
    );
    Assertions.assertEquals(
        0L,
        task1.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 2))
             .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        task1.getIOConfig()
             .getEndSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 2))
             .longValue()
    );

    KafkaIndexTask task2 = tasks.get(1);
    Assertions.assertEquals(1, task2.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(1, task2.getIOConfig().getEndSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(
        0L,
        task2.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 1))
             .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        task2.getIOConfig()
             .getEndSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 1))
             .longValue()
    );
  }

  @Test
  public void testReplicas() throws Exception
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, null);
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task1 = captured.getValues().get(0);
    Assertions.assertEquals(3, task1.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(3, task1.getIOConfig().getEndSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(
        0L,
        task1.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 0))
             .longValue()
    );
    Assertions.assertEquals(
        0L,
        task1.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 1))
             .longValue()
    );
    Assertions.assertEquals(
        0L,
        task1.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 2))
             .longValue()
    );

    KafkaIndexTask task2 = captured.getValues().get(1);
    Assertions.assertEquals(3, task2.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(3, task2.getIOConfig().getEndSequenceNumbers().getPartitionSequenceNumberMap().size());
    Assertions.assertEquals(
        0L,
        task2.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 0))
             .longValue()
    );
    Assertions.assertEquals(
        0L,
        task2.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 1))
             .longValue()
    );
    Assertions.assertEquals(
        0L,
        task2.getIOConfig()
             .getStartSequenceNumbers()
             .getPartitionSequenceNumberMap()
             .get(new KafkaTopicPartition(false, topic, 2))
             .longValue()
    );
  }

  @Test
  public void testLateMessageRejectionPeriod() throws Exception
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1H", new Period("PT1H"), null);
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task1 = captured.getValues().get(0);
    KafkaIndexTask task2 = captured.getValues().get(1);

    Assertions.assertTrue(
        task1.getIOConfig().getMinimumMessageTime().plusMinutes(59).isBeforeNow(),
        "minimumMessageTime"
    );
    Assertions.assertTrue(
        task1.getIOConfig().getMinimumMessageTime().plusMinutes(61).isAfterNow(),
        "minimumMessageTime"
    );
    Assertions.assertEquals(
        task1.getIOConfig().getMinimumMessageTime(),
        task2.getIOConfig().getMinimumMessageTime()
    );
  }

  @Test
  public void testEarlyMessageRejectionPeriod() throws Exception
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, new Period("PT1H"));
    addSomeEvents(1);

    Capture<KafkaIndexTask> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task1 = captured.getValues().get(0);
    KafkaIndexTask task2 = captured.getValues().get(1);

    Assertions.assertTrue(
        task1.getIOConfig().getMaximumMessageTime().minusMinutes(59 + 60).isAfterNow(),
        "maximumMessageTime"
    );
    Assertions.assertTrue(
        task1.getIOConfig().getMaximumMessageTime().minusMinutes(61 + 60).isBeforeNow(),
        "maximumMessageTime"
    );
    Assertions.assertEquals(
        task1.getIOConfig().getMaximumMessageTime(),
        task2.getIOConfig().getMaximumMessageTime()
    );
  }

  /**
   * Test generating the starting offsets from the partition high water marks in Kafka.
   */
  @Test
  public void testLatestOffset() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, false, "PT1H", null, null);
    addSomeEvents(1100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    Assertions.assertEquals(
        1101L,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 0))
            .longValue()
    );
    Assertions.assertEquals(
        1101L,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 1))
            .longValue()
    );
    Assertions.assertEquals(
        1101L,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 2))
            .longValue()
    );
  }

  /**
   * Test if partitionIds get updated
   */
  @Test
  public void testPartitionIdsUpdates() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, false, "PT1H", null, null);
    addSomeEvents(1100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    Assertions.assertFalse(supervisor.isPartitionIdsEmpty());
  }


  @Test
  public void testAlwaysUsesEarliestOffsetForNewlyDiscoveredPartitions() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, false, "PT1H", null, null);
    addSomeEvents(9);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();
    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    Assertions.assertEquals(
        10,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 0))
            .longValue()
    );
    Assertions.assertEquals(
        10,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 1))
            .longValue()
    );
    Assertions.assertEquals(
        10,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 2))
            .longValue()
    );

    addMoreEvents(9, 6);
    EasyMock.reset(taskQueue, taskStorage);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    Capture<KafkaIndexTask> tmp = Capture.newInstance();
    EasyMock.expect(taskQueue.add(EasyMock.capture(tmp))).andReturn(true);
    EasyMock.replay(taskStorage, taskQueue);
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(taskQueue, taskStorage);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    Capture<KafkaIndexTask> newcaptured = Capture.newInstance();
    EasyMock.expect(taskQueue.add(EasyMock.capture(newcaptured))).andReturn(true);
    EasyMock.replay(taskStorage, taskQueue);
    supervisor.runInternal();
    verifyAll();

    //check if start from earliest offset
    task = newcaptured.getValue();
    Assertions.assertEquals(
        0,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 3))
            .longValue()
    );
    Assertions.assertEquals(
        0,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 4))
            .longValue()
    );
    Assertions.assertEquals(
        0,
        task.getIOConfig()
            .getStartSequenceNumbers()
            .getPartitionSequenceNumberMap()
            .get(new KafkaTopicPartition(false, topic, 5))
            .longValue()
    );
  }

  /**
   * Test generating the starting offsets for single-topic config from the partition data stored in druid_dataSource which
   * contains the offsets from previous single-topic config of the last built segments, where the previous topic does
   * match the new configuration.
   */
  @Test
  public void testDatasourceMetadataSingleTopicToSingleTopicMatch() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(
                topic,
                singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
                ImmutableSet.of()
            )
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertEquals(
        10L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        20L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        30L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 2))
                  .longValue()
    );
  }

  /**
   * Test generating the starting offsets for multi-topic config from the partition data stored in druid_dataSource which
   * contains the offsets from previous single-topic config of the last built segments, where the previous topic does
   * match the new configuration.
   */
  @Test
  public void testDatasourceMetadataSingleTopicToMultiTopicMatch() throws Exception
  {
    multiTopic = true;
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    ImmutableMap.Builder<KafkaTopicPartition, Long> partitionSequenceNumberMap = ImmutableMap.builder();
    // these should match
    partitionSequenceNumberMap.putAll(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(topic, partitionSequenceNumberMap.build(), ImmutableSet.of())
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertEquals(
        10L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        20L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        30L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 2))
                  .longValue()
    );
    Assertions.assertEquals(3, taskConfig.getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
  }

  /**
   * Test generating the starting offsets for multi-topic config from the partition data stored in druid_dataSource which
   * contains the offsets from previous single-topic config of the last built segments, where the previous topic does
   * not match the new configuration.
   */
  @Test
  public void testDatasourceMetadataSingleTopicToMultiTopicNotMatch() throws Exception
  {
    multiTopic = true;
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    ImmutableMap.Builder<KafkaTopicPartition, Long> partitionSequenceNumberMap = ImmutableMap.builder();
    // these should not match
    partitionSequenceNumberMap.putAll(singlePartitionMap("notMatch", 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>("notMatch", partitionSequenceNumberMap.build(), ImmutableSet.of())
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertEquals(
        0L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        0L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        0L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 2))
                  .longValue()
    );
    Assertions.assertEquals(3, taskConfig.getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
  }

  /**
   * Test generating the starting offsets for single-topic config from the partition data stored in druid_dataSource which
   * contains the offsets from previous multi-topic config of the last built segments.
   */
  @Test
  public void testDatasourceMetadataMultiTopicToSingleTopic() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    ImmutableMap.Builder<KafkaTopicPartition, Long> partitionSequenceNumberMap = ImmutableMap.builder();
    // these should match
    partitionSequenceNumberMap.putAll(multiTopicPartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    // these should not match
    partitionSequenceNumberMap.putAll(multiTopicPartitionMap("notMatch", 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(
                topicPattern,
                partitionSequenceNumberMap.build(),
                ImmutableSet.of()
            )
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertEquals(
        10L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        20L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        30L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 2))
                  .longValue()
    );
    Assertions.assertEquals(3, taskConfig.getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
  }

  /**
   * Test generating the starting offsets for muti-topic config from the partition data stored in druid_dataSource which
   * contains the offsets from previous multi-topic config of the last built segments.
   */
  @Test
  public void testDatasourceMetadataMultiTopicToMultiTopic() throws Exception
  {
    multiTopic = true;
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    ImmutableMap.Builder<KafkaTopicPartition, Long> partitionSequenceNumberMap = ImmutableMap.builder();
    // these should match
    partitionSequenceNumberMap.putAll(multiTopicPartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    // these should not match
    partitionSequenceNumberMap.putAll(multiTopicPartitionMap("notMatch", 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(topic, partitionSequenceNumberMap.build(), ImmutableSet.of())
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertEquals(
        10L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        20L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        30L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(true, topic, 2))
                  .longValue()
    );
    Assertions.assertEquals(3, taskConfig.getStartSequenceNumbers().getPartitionSequenceNumberMap().size());
  }

  @Test
  public void testBadMetadataOffsets() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(1);

    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(ImmutableList.of()).anyTimes();
    // for simplicity in testing the offset availability check, we use negative stored offsets in metadata here,
    // because the stream's earliest offset is 0, although that would not happen in real usage.
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(
                topic,
                singlePartitionMap(topic, 0, -10L, 1, -20L, 2, -30L),
                ImmutableSet.of()
            )
        )
    ).anyTimes();
    replayAll();

    supervisor.start();
    supervisor.runInternal();

    Assertions.assertEquals(
        "org.apache.druid.java.util.common.ISE",
        supervisor.getStateManager().getExceptionEvents().get(0).getExceptionClass()
    );
    AlertEvent alert = serviceEmitter.getAlerts().get(0);
    Assertions.assertTrue(alert.getDescription().startsWith("Exception in supervisor run loop for supervisor[testDS] for dataSource[testDS]"));
  }

  @Test
  public void testDontKillTasksWithMismatchedType() throws Exception
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, null);
    addSomeEvents(1);

    // non KafkaIndexTask (don't kill)
    Task id2 = new NoopTask(
        "id2",
        null,
        dataSchema.getDataSource(),
        100,
        100,
        ImmutableMap.of()
    );

    Map<String, Task> existingTasks = Map.of(id2.getId(), id2);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));

    EasyMock.expect(taskQueue.add(EasyMock.anyObject(Task.class))).andReturn(true).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testKillBadPartitionAssignment() throws Exception
  {
    supervisor = getTestableSupervisor(1, 2, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>("topic", singlePartitionMap(topic, 0, 0L, 2, 0L), ImmutableSet.of()),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );
    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        1,
        new SeekableStreamStartSequenceNumbers<>("topic", singlePartitionMap(topic, 1, 0L), ImmutableSet.of()),
        new SeekableStreamEndSequenceNumbers<>("topic", singlePartitionMap(topic, 1, Long.MAX_VALUE)),
        null,
        null,
        tuningConfig
    );
    Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );
    Task id4 = createKafkaIndexTask(
        "id4",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>("topic", singlePartitionMap(topic, 0, 0L, 1, 0L), ImmutableSet.of()),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );
    Task id5 = createKafkaIndexTask(
        "id5",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>("topic", singlePartitionMap(topic, 1, 0L, 2, 0L), ImmutableSet.of()),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Map<String, Task> existingTasks = toMap(id1, id2, id3, id4, id5);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id4")).andReturn(Optional.of(TaskStatus.running("id4"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id5")).andReturn(Optional.of(TaskStatus.running("id5"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id4")).andReturn(Optional.of(id4)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id5")).andReturn(Optional.of(id5)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.stopAsync("id3", false)).andReturn(Futures.immediateFuture(true));
    EasyMock.expect(taskClient.stopAsync("id4", false)).andReturn(Futures.immediateFuture(false));
    EasyMock.expect(taskClient.stopAsync("id5", false)).andReturn(Futures.immediateFuture(null));

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    taskQueue.shutdown("id4", "Failed to stop in a timely manner");
    taskQueue.shutdown("id5", "Failed to stop in a timely manner");
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }


  @Test
  public void testRequeueTaskWhenFailed() throws Exception
  {
    supervisor = getTestableSupervisor(2, 2, true, "PT1H", null, null);
    addSomeEvents(1);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .anyTimes();
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();

    // test that running the main loop again checks the status of the tasks that were created and does nothing if they
    // are all still running
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);

    supervisor.runInternal();
    verifyAll();

    // test that a task failing causes a new task to be re-queued with the same parameters
    Capture<Task> aNewTaskCapture = Capture.newInstance();
    List<Task> imStillAlive = tasks.subList(0, 3);
    KafkaIndexTask iHaveFailed = (KafkaIndexTask) tasks.get(3);
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(imStillAlive)).anyTimes();
    for (Task task : imStillAlive) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.expect(taskStorage.getStatus(iHaveFailed.getId()))
            .andReturn(Optional.of(TaskStatus.failure(iHaveFailed.getId(), "Dummy task status failure err message")));
    EasyMock.expect(taskStorage.getTask(iHaveFailed.getId())).andReturn(Optional.of(iHaveFailed)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(aNewTaskCapture))).andReturn(true);
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);

    supervisor.runInternal();
    verifyAll();

    Assertions.assertNotEquals(iHaveFailed.getId(), aNewTaskCapture.getValue().getId());
    Assertions.assertEquals(
        iHaveFailed.getIOConfig().getBaseSequenceName(),
        ((KafkaIndexTask) aNewTaskCapture.getValue()).getIOConfig().getBaseSequenceName()
    );
  }

  @Test
  public void testRequeueTaskWithServerPrioritiesWhenFailed() throws Exception
  {
    supervisor = getTestableSupervisor(null, 2, 2, true, true, "PT1H", null, null, false, kafkaHost, null, Map.of(1, 1, 2, 1));
    addSomeEvents(1);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .anyTimes();
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();

    // test that running the main loop again checks the status of the tasks that were created and does nothing if they
    // are all still running
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    final List<Integer> observedServerPriorities = new ArrayList<>();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
      observedServerPriorities.add(((KafkaIndexTask) task).getServerPriority());
    }
    Assertions.assertEquals(4, tasks.size());
    Assertions.assertEquals(List.of(2, 1, 2, 1), observedServerPriorities);

    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);

    supervisor.runInternal();
    verifyAll();

    // test that a task failing causes a new task to be re-queued with the same parameters
    Capture<Task> aNewTaskCapture = Capture.newInstance();
    List<Task> imStillAlive = tasks.subList(0, 3);
    KafkaIndexTask iHaveFailed = (KafkaIndexTask) tasks.get(3);
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(imStillAlive)).anyTimes();
    for (Task task : imStillAlive) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.expect(taskStorage.getStatus(iHaveFailed.getId()))
            .andReturn(Optional.of(TaskStatus.failure(iHaveFailed.getId(), "Dummy task status failure err message")));
    EasyMock.expect(taskStorage.getTask(iHaveFailed.getId())).andReturn(Optional.of(iHaveFailed)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(aNewTaskCapture))).andReturn(true);
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);

    supervisor.runInternal();
    verifyAll();

    Assertions.assertNotEquals(iHaveFailed.getId(), aNewTaskCapture.getValue().getId());
    KafkaIndexTask retriedTask = (KafkaIndexTask) aNewTaskCapture.getValue();
    Assertions.assertEquals(
        iHaveFailed.getIOConfig().getBaseSequenceName(),
        retriedTask.getIOConfig().getBaseSequenceName()
    );
    Assertions.assertEquals(Integer.valueOf(1), retriedTask.getServerPriority());
  }

  /**
   * Regression test: {@link SeekableStreamSupervisor.TaskGroup#tasks} and {@link SeekableStreamSupervisor.TaskGroup#taskIdToServerPriority}
   * must not go out of sync when a newly-submitted task dies before the next supervisor run observes it. Otherwise, the orphan priority entry
   * makes {@link SeekableStreamSupervisor#computeUnassignedServerPriorities} throw on the replacement attempt.
   */
  @Test
  public void testReplacementSubmittedWhenPriorityTaskDiesBeforeDiscovery() throws Exception
  {
    // replicas=2, taskCount=1, priorities {0:1, 1:1}
    supervisor = getTestableSupervisor(null, 2, 1, true, true, "PT1H", null, null, false, kafkaHost, null, Map.of(0, 1, 1, 1));
    addSomeEvents(1);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(null)
    ).anyTimes();
    // Run 1 submits the initial 2 replicas. (Run 2's 1 replacement is programmed after the reset below.)
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);

    // discoverTasks() on run 2 calls verifyAndMergeCheckpoints -> taskClient.getCheckpointsAsync on the survivor.
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(new TreeMap<>()))
            .anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    final List<Task> run1Tasks = captured.getValues();
    Assertions.assertEquals(2, run1Tasks.size());
    final KafkaIndexTask orphan = (KafkaIndexTask) run1Tasks.get(0);
    final KafkaIndexTask survivor = (KafkaIndexTask) run1Tasks.get(1);
    // Sanity check: the two replicas must hold the two configured priorities.
    Assertions.assertEquals(
        Set.of(0, 1),
        Set.of(orphan.getServerPriority(), survivor.getServerPriority())
    );

    // Run 2: the first replica died before discoverTasks() could observe it, so activeTaskMap contains only
    // the survivor. Prior to the fix, createTasksForGroup had already written the orphan's priority into
    // taskIdToServerPriority during run 1, so run 2's computeUnassignedServerPriorities would see both
    // priorities as "assigned" and throw.
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(List.of(survivor)))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus(survivor.getId()))
            .andReturn(Optional.of(TaskStatus.running(survivor.getId())))
            .anyTimes();
    EasyMock.expect(taskStorage.getTask(survivor.getId())).andReturn(Optional.of(survivor)).anyTimes();
    final Capture<Task> replacementCapture = Capture.newInstance();
    EasyMock.expect(taskQueue.add(EasyMock.capture(replacementCapture))).andReturn(true);
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);

    // Must not throw.
    supervisor.runInternal();
    verifyAll();

    // The replacement task should take the orphan's priority, not duplicate the survivor's or block.
    final KafkaIndexTask replacement = (KafkaIndexTask) replacementCapture.getValue();
    Assertions.assertEquals(orphan.getServerPriority(), replacement.getServerPriority());
  }

  @Test
  public void testRequeueAdoptedTaskWhenFailed() throws Exception
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, null);
    addSomeEvents(1);

    DateTime now = DateTimes.nowUtc();
    DateTime maxi = now.plusMinutes(60);
    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>("topic", singlePartitionMap(topic, 0, 0L, 2, 0L), ImmutableSet.of()),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        now,
        maxi,
        supervisor.getTuningConfig()
    );

    final Map<String, Task> existingTasks = Map.of(id1.getId(), id1);

    Capture<Task> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("id1")).andReturn(Futures.immediateFuture(now)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(2);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    // check that replica tasks are created with the same minimumMessageTime as tasks inherited from another supervisor
    Assertions.assertEquals(now, ((KafkaIndexTask) captured.getValue()).getIOConfig().getMinimumMessageTime());

    // test that a task failing causes a new task to be re-queued with the same parameters
    String runningTaskId = captured.getValue().getId();
    Capture<Task> aNewTaskCapture = Capture.newInstance();
    KafkaIndexTask iHaveFailed = (KafkaIndexTask) existingTasks.get(id1.getId());
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.reset(taskClient);

    // for the newly created replica task
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(2);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(captured.getValue().getId(), captured.getValue()))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus(iHaveFailed.getId()))
            .andReturn(Optional.of(TaskStatus.failure(iHaveFailed.getId(), "Dummy task status failure err message")));
    EasyMock.expect(taskStorage.getStatus(runningTaskId))
            .andReturn(Optional.of(TaskStatus.running(runningTaskId)))
            .anyTimes();
    EasyMock.expect(taskStorage.getTask(iHaveFailed.getId())).andReturn(Optional.of(iHaveFailed)).anyTimes();
    EasyMock.expect(taskStorage.getTask(runningTaskId)).andReturn(Optional.of(captured.getValue())).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(runningTaskId)).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync(runningTaskId)).andReturn(Futures.immediateFuture(now)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(aNewTaskCapture))).andReturn(true);
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);
    EasyMock.replay(taskClient);

    supervisor.runInternal();
    verifyAll();

    Assertions.assertNotEquals(iHaveFailed.getId(), aNewTaskCapture.getValue().getId());
    Assertions.assertEquals(
        iHaveFailed.getIOConfig().getBaseSequenceName(),
        ((KafkaIndexTask) aNewTaskCapture.getValue()).getIOConfig().getBaseSequenceName()
    );

    // check that failed tasks are recreated with the same minimumMessageTime as the task it replaced, even if that
    // task came from another supervisor
    Assertions.assertEquals(now, ((KafkaIndexTask) aNewTaskCapture.getValue()).getIOConfig().getMinimumMessageTime());
    Assertions.assertEquals(
        maxi,
        ((KafkaIndexTask) aNewTaskCapture.getValue()).getIOConfig().getMaximumMessageTime()
    );
  }

  @Test
  public void testQueueNextTasksOnSuccess() throws Exception
  {
    supervisor = getTestableSupervisor(2, 2, true, "PT1H", null, null);
    addSomeEvents(1);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));

    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();

    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.reset(taskClient);

    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    // there would be 4 tasks, 2 for each task group
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(2);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(2);

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);
    EasyMock.replay(taskClient);

    supervisor.runInternal();
    verifyAll();

    // test that a task succeeding causes a new task to be re-queued with the next offset range and causes any replica
    // tasks to be shutdown
    Capture<Task> newTasksCapture = Capture.newInstance(CaptureType.ALL);
    Capture<String> shutdownTaskIdCapture = Capture.newInstance();
    List<Task> imStillRunning = tasks.subList(1, 4);
    KafkaIndexTask iAmSuccess = (KafkaIndexTask) tasks.get(0);
    EasyMock.reset(taskStorage);
    EasyMock.reset(taskQueue);
    EasyMock.reset(taskClient);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(imStillRunning)).anyTimes();
    for (Task task : imStillRunning) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.expect(taskStorage.getStatus(iAmSuccess.getId()))
            .andReturn(Optional.of(TaskStatus.success(iAmSuccess.getId())));
    EasyMock.expect(taskStorage.getTask(iAmSuccess.getId())).andReturn(Optional.of(iAmSuccess)).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(newTasksCapture))).andReturn(true).times(2);
    EasyMock.expect(taskClient.stopAsync(EasyMock.capture(shutdownTaskIdCapture), EasyMock.eq(false)))
            .andReturn(Futures.immediateFuture(true));
    EasyMock.replay(taskStorage);
    EasyMock.replay(taskQueue);
    EasyMock.replay(taskClient);

    supervisor.runInternal();
    verifyAll();

    // make sure we killed the right task (sequenceName for replicas are the same)
    Assertions.assertTrue(shutdownTaskIdCapture.getValue().contains(iAmSuccess.getIOConfig().getBaseSequenceName()));
  }

  @Test
  public void testBeginPublishAndQueueNextTasks() throws Exception
  {
    final TaskLocation location = TaskLocation.create("testHost", 1234, -1);

    supervisor = getTestableSupervisor(2, 2, true, "PT1M", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(100);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();
    Collection workItems = new ArrayList<>();
    for (Task task : tasks) {
      workItems.add(new TestTaskRunnerWorkItem(task, null, location));
    }

    EasyMock.reset(taskStorage, taskRunner, taskClient, taskQueue);
    captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(location).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.contains("sequenceName-0")))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc().minusMinutes(2)))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()));
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.contains("sequenceName-1")))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .times(2);
    EasyMock.expect(taskClient.pauseAsync(EasyMock.contains("sequenceName-0")))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 2, 30L)))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 2, 35L)));
    EasyMock.expect(
        taskClient.setEndOffsetsAsync(
            EasyMock.contains("sequenceName-0"),
            EasyMock.eq(singlePartitionMap(topic, 0, 10L, 2, 35L)),
            EasyMock.eq(true)
        )
    ).andReturn(Futures.immediateFuture(true)).times(2);
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(2);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(2);

    EasyMock.replay(taskStorage, taskRunner, taskClient, taskQueue);

    supervisor.runInternal();
    verifyAll();

    for (Task task : captured.getValues()) {
      KafkaIndexTask kafkaIndexTask = (KafkaIndexTask) task;
      Assertions.assertEquals(dataSchema, kafkaIndexTask.getDataSchema());
      Assertions.assertEquals(tuningConfig.convertToTaskTuningConfig(), kafkaIndexTask.getTuningConfig());

      KafkaIndexTaskIOConfig taskConfig = kafkaIndexTask.getIOConfig();
      Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
      Assertions.assertTrue(taskConfig.isUseTransaction(), "isUseTransaction");

      Assertions.assertEquals(topic, taskConfig.getStartSequenceNumbers().getStream());
      Assertions.assertEquals(
          10L,
          (long) taskConfig.getStartSequenceNumbers()
                           .getPartitionSequenceNumberMap()
                           .get(new KafkaTopicPartition(false, topic, 0))
      );
      Assertions.assertEquals(
          35L,
          (long) taskConfig.getStartSequenceNumbers()
                           .getPartitionSequenceNumberMap()
                           .get(new KafkaTopicPartition(false, topic, 2))
      );
    }
  }

  @Test
  public void testDiscoverExistingPublishingTask() throws Exception
  {
    final TaskLocation location = TaskLocation.create("testHost", 1234, -1);

    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Task task = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(task, null, location));

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(task.getId(), task))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(task)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync("id1", false))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L)));
    EasyMock.expect(taskClient.getEndOffsetsAsync("id1"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L)));
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.anyString(), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    supervisor.updateCurrentAndLatestOffsets();
    SupervisorReport<KafkaSupervisorReportPayload> report = supervisor.getStatus();
    verifyAll();

    Assertions.assertEquals(DATASOURCE, report.getId());

    KafkaSupervisorReportPayload payload = report.getPayload();

    Assertions.assertEquals(DATASOURCE, payload.getDataSource());
    Assertions.assertEquals(3600L, payload.getDurationSeconds());
    Assertions.assertEquals(NUM_PARTITIONS, payload.getPartitions());
    Assertions.assertEquals(1, payload.getReplicas());
    Assertions.assertEquals(topic, payload.getStream());
    Assertions.assertEquals(0, payload.getActiveTasks().size());
    Assertions.assertEquals(1, payload.getPublishingTasks().size());
    Assertions.assertEquals(SupervisorStateManager.BasicState.RUNNING, payload.getDetailedState());
    Assertions.assertEquals(0, payload.getRecentErrors().size());

    TaskReportData publishingReport = payload.getPublishingTasks().get(0);

    Assertions.assertEquals("id1", publishingReport.getId());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L), publishingReport.getStartingOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L), publishingReport.getCurrentOffsets());

    KafkaIndexTask capturedTask = captured.getValue();
    Assertions.assertEquals(dataSchema, capturedTask.getDataSchema());
    Assertions.assertEquals(tuningConfig.convertToTaskTuningConfig(), capturedTask.getTuningConfig());

    KafkaIndexTaskIOConfig capturedTaskConfig = capturedTask.getIOConfig();
    Assertions.assertEquals(kafkaHost, capturedTaskConfig.getConsumerProperties().get("bootstrap.servers"));
    Assertions.assertEquals("myCustomValue", capturedTaskConfig.getConsumerProperties().get("myCustomKey"));
    Assertions.assertEquals("sequenceName-0", capturedTaskConfig.getBaseSequenceName());
    Assertions.assertTrue(capturedTaskConfig.isUseTransaction(), "isUseTransaction");

    // check that the new task was created with starting offsets matching where the publishing task finished
    Assertions.assertEquals(topic, capturedTaskConfig.getStartSequenceNumbers().getStream());
    Assertions.assertEquals(
        10L,
        capturedTaskConfig.getStartSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 0))
                          .longValue()
    );
    Assertions.assertEquals(
        20L,
        capturedTaskConfig.getStartSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 1))
                          .longValue()
    );
    Assertions.assertEquals(
        30L,
        capturedTaskConfig.getStartSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 2))
                          .longValue()
    );

    Assertions.assertEquals(topic, capturedTaskConfig.getEndSequenceNumbers().getStream());
    Assertions.assertEquals(
        Long.MAX_VALUE,
        capturedTaskConfig.getEndSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 0))
                          .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        capturedTaskConfig.getEndSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 1))
                          .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        capturedTaskConfig.getEndSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 2))
                          .longValue()
    );
  }

  @Test
  public void testDiscoverExistingPublishingTaskWithDifferentPartitionAllocation() throws Exception
  {
    final TaskLocation location = TaskLocation.create("testHost", 1234, -1);

    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(30);

    Task task = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>("topic", singlePartitionMap(topic, 0, 0L, 2, 0L), ImmutableSet.of()),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(task, null, location));

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(Map.of(task.getId(), task))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(task)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync("id1", false))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 2, 30L)));
    EasyMock.expect(taskClient.getEndOffsetsAsync("id1"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 2, 30L)));
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    supervisor.updateCurrentAndLatestOffsets();
    SupervisorReport<KafkaSupervisorReportPayload> report = supervisor.getStatus();
    verifyAll();

    Assertions.assertEquals(DATASOURCE, report.getId());

    KafkaSupervisorReportPayload payload = report.getPayload();

    Assertions.assertEquals(DATASOURCE, payload.getDataSource());
    Assertions.assertEquals(3600L, payload.getDurationSeconds());
    Assertions.assertEquals(NUM_PARTITIONS, payload.getPartitions());
    Assertions.assertEquals(1, payload.getReplicas());
    Assertions.assertEquals(topic, payload.getStream());
    Assertions.assertEquals(0, payload.getActiveTasks().size());
    Assertions.assertEquals(1, payload.getPublishingTasks().size());
    Assertions.assertEquals(SupervisorStateManager.BasicState.RUNNING, payload.getDetailedState());
    Assertions.assertEquals(0, payload.getRecentErrors().size());

    TaskReportData publishingReport = payload.getPublishingTasks().get(0);

    Assertions.assertEquals("id1", publishingReport.getId());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 0L, 2, 0L), publishingReport.getStartingOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 10L, 2, 30L), publishingReport.getCurrentOffsets());

    KafkaIndexTask capturedTask = captured.getValue();
    Assertions.assertEquals(dataSchema, capturedTask.getDataSchema());
    Assertions.assertEquals(tuningConfig.convertToTaskTuningConfig(), capturedTask.getTuningConfig());

    KafkaIndexTaskIOConfig capturedTaskConfig = capturedTask.getIOConfig();
    Assertions.assertEquals(kafkaHost, capturedTaskConfig.getConsumerProperties().get("bootstrap.servers"));
    Assertions.assertEquals("myCustomValue", capturedTaskConfig.getConsumerProperties().get("myCustomKey"));
    Assertions.assertEquals("sequenceName-0", capturedTaskConfig.getBaseSequenceName());
    Assertions.assertTrue(capturedTaskConfig.isUseTransaction(), "isUseTransaction");

    // check that the new task was created with starting offsets matching where the publishing task finished
    Assertions.assertEquals(topic, capturedTaskConfig.getStartSequenceNumbers().getStream());
    Assertions.assertEquals(
        10L,
        capturedTaskConfig.getStartSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 0))
                          .longValue()
    );
    Assertions.assertEquals(
        0L,
        capturedTaskConfig.getStartSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 1))
                          .longValue()
    );
    Assertions.assertEquals(
        30L,
        capturedTaskConfig.getStartSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 2))
                          .longValue()
    );

    Assertions.assertEquals(topic, capturedTaskConfig.getEndSequenceNumbers().getStream());
    Assertions.assertEquals(
        Long.MAX_VALUE,
        capturedTaskConfig.getEndSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 0))
                          .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        capturedTaskConfig.getEndSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 1))
                          .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        capturedTaskConfig.getEndSequenceNumbers()
                          .getPartitionSequenceNumberMap()
                          .get(new KafkaTopicPartition(false, topic, 2))
                          .longValue()
    );
  }

  @Test
  public void testDiscoverExistingPublishingAndReadingTask() throws Exception
  {
    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    final DateTime startTime = DateTimes.nowUtc();

    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(6);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 1L, 1, 2L, 2, 3L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getStatusAsync("id2")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync("id1", false))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 1L, 1, 2L, 2, 3L)));
    EasyMock.expect(taskClient.getEndOffsetsAsync("id1"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 1L, 1, 2L, 2, 3L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync("id2", false))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 4L, 1, 5L, 2, 6L)));

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));

    // since id1 is publishing, so getCheckpoints wouldn't be called for it
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 1L, 1, 2L, 2, 3L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    replayAll();

    supervisor.start();
    supervisor.runInternal();
    supervisor.updateCurrentAndLatestOffsets();
    SupervisorReport<KafkaSupervisorReportPayload> report = supervisor.getStatus();
    verifyAll();

    Assertions.assertEquals(DATASOURCE, report.getId());

    KafkaSupervisorReportPayload payload = report.getPayload();

    Assertions.assertEquals(DATASOURCE, payload.getDataSource());
    Assertions.assertEquals(3600L, payload.getDurationSeconds());
    Assertions.assertEquals(NUM_PARTITIONS, payload.getPartitions());
    Assertions.assertEquals(1, payload.getReplicas());
    Assertions.assertEquals(topic, payload.getStream());
    Assertions.assertEquals(1, payload.getActiveTasks().size());
    Assertions.assertEquals(1, payload.getPublishingTasks().size());
    Assertions.assertEquals(SupervisorStateManager.BasicState.RUNNING, payload.getDetailedState());
    Assertions.assertEquals(0, payload.getRecentErrors().size());
    Assertions.assertEquals(
        singlePartitionMap(topic, 0, 10000, 1, 5000, 2, 0),
        payload.getMinimumLagMillis()
    );

    TaskReportData activeReport = payload.getActiveTasks().get(0);
    TaskReportData publishingReport = payload.getPublishingTasks().get(0);

    Assertions.assertEquals("id2", activeReport.getId());
    Assertions.assertEquals(startTime, activeReport.getStartTime());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 1L, 1, 2L, 2, 3L), activeReport.getStartingOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 4L, 1, 5L, 2, 6L), activeReport.getCurrentOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 3L, 1, 2L, 2, 1L), activeReport.getLag());

    Assertions.assertEquals("id1", publishingReport.getId());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L), publishingReport.getStartingOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 1L, 1, 2L, 2, 3L), publishingReport.getCurrentOffsets());
    Assertions.assertNull(publishingReport.getLag());

    Assertions.assertEquals(singlePartitionMap(topic, 0, 7L, 1, 7L, 2, 7L), payload.getLatestOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 3L, 1, 2L, 2, 1L), payload.getMinimumLag());
    Assertions.assertEquals(6L, (long) payload.getAggregateLag());
    Assertions.assertTrue(payload.getOffsetsLastUpdated().plusMinutes(1).isAfterNow());
    Assertions.assertEquals(Set.of(), payload.getMissingStreamPartitions());
    Assertions.assertEquals(Set.of(), payload.getMissingTaskPartitions());
  }

  @Test
  public void testReportWhenMultipleActiveTasks() throws Exception
  {
    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);

    supervisor = getTestableSupervisorForIdleBehaviour(1, 2, true, "PT10S", null, null, false, null);

    addSomeEvents(6);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 2L, 2, 1L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, 3L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Map<String, Task> existingTasks = toMap(id1, id2);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1"))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id2"))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        0,
        singlePartitionMap(topic, 0, 0L, 2, 0L),
        null,
        null,
        ImmutableSet.of("id1"),
        ImmutableSet.of(),
        null
    );
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        1,
        singlePartitionMap(topic, 1, 0L),
        null,
        null,
        ImmutableSet.of("id2"),
        ImmutableSet.of(),
        null
    );
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 2L, 2, 1L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 3L)));

    EasyMock.replay(taskClient);

    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    SupervisorReport<KafkaSupervisorReportPayload> report = supervisor.getStatus();
    verifyAll();

    Assertions.assertEquals(DATASOURCE, report.getId());

    KafkaSupervisorReportPayload payload = report.getPayload();

    Assertions.assertEquals(DATASOURCE, payload.getDataSource());
    Assertions.assertEquals(10L, payload.getDurationSeconds());
    Assertions.assertEquals(NUM_PARTITIONS, payload.getPartitions());
    Assertions.assertEquals(1, payload.getReplicas());
    Assertions.assertEquals(topic, payload.getStream());
    Assertions.assertEquals(2, payload.getActiveTasks().size());
    Assertions.assertEquals(SupervisorStateManager.BasicState.RUNNING, payload.getDetailedState());
    Assertions.assertEquals(0, payload.getRecentErrors().size());

    List<? extends TaskReportData> reportData = payload.getActiveTasks();
    reportData.sort(Comparator.comparing(TaskReportData::getId));

    TaskReportData id1TaskReport = reportData.get(0);
    TaskReportData id2TaskReport = reportData.get(1);

    Assertions.assertEquals("id2", id2TaskReport.getId());
    Assertions.assertEquals(singlePartitionMap(topic, 1, 0L), id2TaskReport.getStartingOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 1, 3L), id2TaskReport.getCurrentOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 1, 4L), id2TaskReport.getLag());

    Assertions.assertEquals("id1", id1TaskReport.getId());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 0L, 2, 0L), id1TaskReport.getStartingOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 2L, 2, 1L), id1TaskReport.getCurrentOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 5L, 2, 6L), id1TaskReport.getLag());

    Assertions.assertEquals(singlePartitionMap(topic, 0, 7L, 1, 7L, 2, 7L), payload.getLatestOffsets());
    Assertions.assertEquals(singlePartitionMap(topic, 0, 5L, 1, 4L, 2, 6L), payload.getMinimumLag());
    Assertions.assertEquals(15L, (long) payload.getAggregateLag());
    Assertions.assertTrue(payload.getOffsetsLastUpdated().plusMinutes(1).isAfterNow());
  }

  @Test
  public void testSupervisorIsIdleIfStreamInactive() throws Exception
  {
    supervisor = getTestableSupervisorForIdleBehaviour(
        1,
        2,
        true,
        "PT10S",
        null,
        null,
        false,
        new IdleConfig(true, 200L)
    );

    addSomeEvents(100);

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost", 234, -1);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, 20L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Map<String, Task> existingTasks = toMap(id1, id2);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1"))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id2"))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        0,
        singlePartitionMap(topic, 0, 0L, 2, 0L),
        null,
        null,
        ImmutableSet.of("id1"),
        ImmutableSet.of(),
        null
    );
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        1,
        singlePartitionMap(topic, 1, 0L),
        null,
        null,
        ImmutableSet.of("id2"),
        ImmutableSet.of(),
        null
    );
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 25L, 2, 45L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 45L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 25L, 2, 45L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 45L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertNotEquals(supervisor.getState(), SupervisorStateManager.BasicState.IDLE);

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 101L, 2, 101L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 101L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 101L, 2, 101L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 101L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.IDLE, supervisor.getState());
  }

  @Test
  public void testSupervisorIsIdleIfStreamInactiveWhenNoActiveTasks() throws Exception
  {
    supervisor = getTestableSupervisorForIdleBehaviour(
        1,
        2,
        true,
        "PT10S",
        null,
        null,
        false,
        new IdleConfig(true, 200L)
    );
    addSomeEvents(1);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                topic,
                singlePartitionMap(topic,
                                   0,
                                   2L,
                                   1,
                                   2L,
                                   2,
                                   2L
                )
            )
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();
    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.IDLE, supervisor.getState());
  }

  @Test
  public void testSelectedSupervisorIsIdleWithExcludedStoredOffsets() throws Exception
  {
    selectedPartitionIds = Set.of(0);
    supervisor = getTestableSupervisorForIdleBehaviour(
        1,
        2,
        true,
        "PT10S",
        null,
        null,
        false,
        new IdleConfig(true, 200L)
    );
    addSomeEvents(1);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    // Saved offsets include partitions 1 and 2, which are outside the selection.
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 0, 2L, 1, 2L, 2, 2L))
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    replayAll();
    supervisor.start();
    supervisor.updateCurrentAndLatestOffsets();

    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.IDLE, supervisor.getState());
    verifyAll();
  }

  @Test
  public void testSupervisorNotIdleIfStreamInactiveWhenSuspended() throws Exception
  {
    supervisor = getTestableSupervisorForIdleBehaviour(
        1,
        2,
        true,
        "PT10S",
        null,
        null,
        true,
        new IdleConfig(true, 200L)
    );
    addSomeEvents(1);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                topic,
                singlePartitionMap(topic,
                                   0,
                                   2L,
                                   1,
                                   2L,
                                   2,
                                   2L
                )
            )
        )
    ).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.SUSPENDED, supervisor.getState());
  }

  @Test
  public void testSupervisorIsIdleIfStreamInactiveWhenSuspended() throws Exception
  {
    Map<String, String> config = ImmutableMap.of("idleConfig.enabled", "false",
                                                 "idleConfig.inactiveAfterMillis", "200"
    );
    supervisorConfig = OBJECT_MAPPER.convertValue(config, SupervisorStateManagerConfig.class);
    supervisor = getTestableSupervisorForIdleBehaviour(
        1,
        2,
        true,
        "PT10S",
        null,
        null,
        false,
        new IdleConfig(true, null)
    );
    addSomeEvents(1);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            new SeekableStreamEndSequenceNumbers<>(
                topic,
                singlePartitionMap(topic,
                                   0,
                                   2L,
                                   1,
                                   2L,
                                   2,
                                   2L
                )
            )
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();
    verifyAll();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.IDLE, supervisor.getState());
  }

  @Test
  public void testSupervisorIsIdleIfStreamInactiveWhenNoActiveTasksAndFewPendingTasks() throws Exception
  {
    supervisor = getTestableSupervisorForIdleBehaviour(
        1,
        2,
        true,
        "PT10S",
        null,
        null,
        false,
        new IdleConfig(true, 200L)
    );

    addSomeEvents(100);

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost", 234, -1);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, 20L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 1, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Map<String, Task> existingTasks = toMap(id1, id2);

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1"))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id2"))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    replayAll();

    supervisor.start();
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        0,
        singlePartitionMap(topic, 0, 0L, 2, 0L),
        null,
        null,
        ImmutableSet.of("id1"),
        ImmutableSet.of(),
        null
    );
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        1,
        singlePartitionMap(topic, 1, 0L),
        null,
        null,
        ImmutableSet.of("id2"),
        ImmutableSet.of(),
        null
    );
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 25L, 2, 45L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 45L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 101L, 2, 101L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 101L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 101L, 2, 101L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 101L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.IDLE, supervisor.getState());

    supervisor.moveTaskGroupToPendingCompletion(0);
    supervisor.moveTaskGroupToPendingCompletion(1);

    Assertions.assertEquals(0, supervisor.getActiveTaskGroupsCount());

    EasyMock.reset(taskClient);
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 101L, 2, 101L)));
    EasyMock.expect(taskClient.getCurrentOffsetsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 101L)));

    EasyMock.replay(taskClient);

    Thread.sleep(100);
    supervisor.updateCurrentAndLatestOffsets();
    supervisor.runInternal();

    Assertions.assertEquals(SupervisorStateManager.BasicState.IDLE, supervisor.getState());
  }

  @Test
  public void testKillUnresponsiveTasksWhileGettingStartTime() throws Exception
  {
    supervisor = getTestableSupervisor(2, 2, true, "PT1H", null, null);
    addSomeEvents(1);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();

    EasyMock.reset(taskStorage, taskClient, taskQueue);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(2);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(2);

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
      EasyMock.expect(taskClient.getStatusAsync(task.getId()))
              .andReturn(Futures.immediateFuture(Status.NOT_STARTED));
      EasyMock.expect(taskClient.getStartTimeAsync(task.getId()))
              .andReturn(Futures.immediateFailedFuture(new RuntimeException("killed")));
      taskQueue.shutdown(task.getId(), "Failed to return start time: %s", "killed");
    }
    EasyMock.replay(taskStorage, taskClient, taskQueue);

    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testKillUnresponsiveTasksWhilePausing() throws Exception
  {
    final TaskLocation location = TaskLocation.create("testHost", 1234, -1);

    supervisor = getTestableSupervisor(2, 2, true, "PT1M", null, null);
    addSomeEvents(100);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();
    Collection workItems = new ArrayList<>();
    for (Task task : tasks) {
      workItems.add(new TestTaskRunnerWorkItem(task, null, location));
    }

    EasyMock.reset(taskStorage, taskRunner, taskClient, taskQueue);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(2);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(2);

    captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(location).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.contains("sequenceName-0")))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc().minusMinutes(2)))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()));
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.contains("sequenceName-1")))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .times(2);
    EasyMock.expect(taskClient.pauseAsync(EasyMock.contains("sequenceName-0")))
            .andReturn(Futures.immediateFailedFuture(new RuntimeException())).times(2);
    taskQueue.shutdown(
        EasyMock.contains("sequenceName-0"),
        EasyMock.eq("An exception occurred while waiting for task [%s] to pause: [%s]"),
        EasyMock.contains("sequenceName-0"),
        EasyMock.anyString()
    );
    EasyMock.expectLastCall().times(2);
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);

    EasyMock.replay(taskStorage, taskRunner, taskClient, taskQueue);

    supervisor.runInternal();
    verifyAll();

    for (Task task : captured.getValues()) {
      KafkaIndexTaskIOConfig taskConfig = ((KafkaIndexTask) task).getIOConfig();
      Assertions.assertEquals(
          0L,
          (long) taskConfig.getStartSequenceNumbers()
                           .getPartitionSequenceNumberMap()
                           .get(new KafkaTopicPartition(false, topic, 0))
      );
      Assertions.assertEquals(
          0L,
          (long) taskConfig.getStartSequenceNumbers()
                           .getPartitionSequenceNumberMap()
                           .get(new KafkaTopicPartition(false, topic, 2))
      );
    }
  }

  @Test
  public void testKillUnresponsiveTasksWhileSettingEndOffsets() throws Exception
  {
    final TaskLocation location = TaskLocation.create("testHost", 1234, -1);

    supervisor = getTestableSupervisor(2, 2, true, "PT1M", null, null);
    addSomeEvents(100);

    Capture<Task> captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(4);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    List<Task> tasks = captured.getValues();
    Collection workItems = new ArrayList<>();
    for (Task task : tasks) {
      workItems.add(new TestTaskRunnerWorkItem(task, null, location));
    }

    EasyMock.reset(taskStorage, taskRunner, taskClient, taskQueue);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-0"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(2);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("sequenceName-1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(2);

    captured = Capture.newInstance(CaptureType.ALL);
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(tasks)).anyTimes();
    for (Task task : tasks) {
      EasyMock.expect(taskStorage.getStatus(task.getId()))
              .andReturn(Optional.of(TaskStatus.running(task.getId())))
              .anyTimes();
      EasyMock.expect(taskStorage.getTask(task.getId())).andReturn(Optional.of(task)).anyTimes();
    }
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(location).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.READING))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.contains("sequenceName-0")))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc().minusMinutes(2)))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()));
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.contains("sequenceName-1")))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .times(2);
    EasyMock.expect(taskClient.pauseAsync(EasyMock.contains("sequenceName-0")))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L)))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 15L, 2, 35L)));
    EasyMock.expect(
        taskClient.setEndOffsetsAsync(
            EasyMock.contains("sequenceName-0"),
            EasyMock.eq(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 35L)),
            EasyMock.eq(true)
        )
    ).andReturn(Futures.immediateFailedFuture(new RuntimeException())).times(2);
    taskQueue.shutdown(
        EasyMock.contains("sequenceName-0"),
        EasyMock.eq("Failed to set end offsets, killing task")
    );
    EasyMock.expectLastCall().times(2);
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true).times(2);

    EasyMock.replay(taskStorage, taskRunner, taskClient, taskQueue);

    supervisor.runInternal();
    verifyAll();

    for (Task task : captured.getValues()) {
      KafkaIndexTaskIOConfig taskConfig = ((KafkaIndexTask) task).getIOConfig();
      Assertions.assertEquals(
          0L,
          (long) taskConfig.getStartSequenceNumbers()
                           .getPartitionSequenceNumberMap()
                           .get(new KafkaTopicPartition(false, topic, 0))
      );
      Assertions.assertEquals(
          0L,
          (long) taskConfig.getStartSequenceNumbers()
                           .getPartitionSequenceNumberMap()
                           .get(new KafkaTopicPartition(false, topic, 2))
      );
    }
  }

  @Test
  public void testStopNotStarted()
  {
    assertThrows(IllegalStateException.class, () -> {
      supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
      supervisor.stop(false);
    });
  }

  @Test
  public void testStop()
  {
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    taskClient.close();
    taskRunner.unregisterListener(StringUtils.format("KafkaSupervisor-%s", DATASOURCE));
    replayAll();

    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    supervisor.start();
    supervisor.stop(false);

    verifyAll();
  }

  @Test
  public void testStopGracefully() throws Exception
  {
    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    final DateTime startTime = DateTimes.nowUtc();

    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id2.getId())).andReturn(location2).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id3.getId())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2, id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getStatusAsync("id2")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id3")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id3")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getEndOffsetsAsync("id1"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L)));

    // getCheckpoints will not be called for id1 as it is in publishing state
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(taskRunner, taskClient, taskQueue);
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id2.getId())).andReturn(location2).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id3.getId())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskClient.pauseAsync("id2"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 15L, 1, 25L, 2, 30L)));
    EasyMock.expect(taskClient.setEndOffsetsAsync("id2", singlePartitionMap(topic, 0, 15L, 1, 25L, 2, 30L), true))
            .andReturn(Futures.immediateFuture(true));
    taskQueue.shutdown("id3", "Killing task for graceful shutdown");
    EasyMock.expectLastCall().times(1);
    taskQueue.shutdown("id3", "Killing task [%s] which hasn't been assigned to a worker", "id3");
    EasyMock.expectLastCall().times(1);

    EasyMock.replay(taskRunner, taskClient, taskQueue);

    supervisor.gracefulShutdownInternal();
    verifyAll();
  }

  @Test
  public void testResetNoTasks()
  {
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(null).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.deleteDataSourceMetadata(DATASOURCE)).andReturn(true);
    EasyMock.replay(indexerMetadataStorageCoordinator);

    supervisor.resetInternal(null);
    verifyAll();

  }

  @Test
  public void testResetDataSourceMetadata() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(null).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();
    EasyMock.reset(indexerMetadataStorageCoordinator);

    Capture<String> captureDataSource = EasyMock.newCapture();
    Capture<DataSourceMetadata> captureDataSourceMetadata = EasyMock.newCapture();

    KafkaDataSourceMetadata kafkaDataSourceMetadata = new KafkaDataSourceMetadata(
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 1000L, 1, 1000L, 2, 1000L),
            ImmutableSet.of()
        )
    );

    KafkaDataSourceMetadata resetMetadata = new KafkaDataSourceMetadata(
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 1, 1000L, 2, 1000L),
            ImmutableSet.of()
        )
    );

    KafkaDataSourceMetadata expectedMetadata = new KafkaDataSourceMetadata(
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 0, 1000L), ImmutableSet.of()));

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(kafkaDataSourceMetadata);
    EasyMock.expect(indexerMetadataStorageCoordinator.resetDataSourceMetadata(
        EasyMock.capture(captureDataSource),
        EasyMock.capture(captureDataSourceMetadata)
    )).andReturn(true);
    EasyMock.replay(indexerMetadataStorageCoordinator);

    try {
      supervisor.resetInternal(resetMetadata);
    }
    catch (NullPointerException npe) {
      // Expected as there will be an attempt to EasyMock.reset partitionGroups offsets to NOT_SET
      // however there would be no entries in the map as we have not put nay data in kafka
      Assertions.assertNull(npe.getCause());
    }
    verifyAll();

    Assertions.assertEquals(DATASOURCE, captureDataSource.getValue());
    Assertions.assertEquals(expectedMetadata, captureDataSourceMetadata.getValue());
  }

  @Test
  public void testResetNoDataSourceMetadata()
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(null).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    KafkaDataSourceMetadata resetMetadata = new KafkaDataSourceMetadata(
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 1, 1000L, 2, 1000L),
            ImmutableSet.of()
        )
    );

    EasyMock.reset(indexerMetadataStorageCoordinator);
    // no DataSourceMetadata in metadata store
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(null);
    EasyMock.replay(indexerMetadataStorageCoordinator);

    supervisor.resetInternal(resetMetadata);
    verifyAll();
  }

  @Test
  public void testGetOffsetFromStorageForPartitionWithResetOffsetAutomatically() throws Exception
  {
    addSomeEvents(2);
    supervisor = getTestableSupervisor(1, 1, true, true, "PT1H", null, null);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));

    EasyMock.reset(indexerMetadataStorageCoordinator);
    // unknown DataSourceMetadata in metadata store
    // for simplicity in testing the offset availability check, we use negative stored offsets in metadata here,
    // because the stream's earliest offset is 0, although that would not happen in real usage.
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(
                new KafkaDataSourceMetadata(
                    new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 1, -100L, 2, 200L))
                )
            ).times(4);
    // All unavailable partitions are collected in a single pass and reset together in one resetInternal() call.
    // Only partition 1 (-100L) is unavailable (below earliest=0); partition 2 (200L) is valid since
    // Kafka only checks offset >= earliest.
    EasyMock.expect(
        indexerMetadataStorageCoordinator.resetDataSourceMetadata(
            DATASOURCE,
            new KafkaDataSourceMetadata(
                new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 2, 200L))
            )
        )
    ).andReturn(true);
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    AlertEvent alert = serviceEmitter.getAlerts().get(0);
    Assertions.assertTrue(alert.getDescription().startsWith("Exception in supervisor run loop for supervisor[testDS] for dataSource[testDS]"));
  }

  @Test
  public void testResetRunningTasks() throws Exception
  {
    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    final DateTime startTime = DateTimes.nowUtc();

    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2, id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getStatusAsync("id2")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id3")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id3")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getEndOffsetsAsync("id1"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L)));

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(taskQueue, indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.deleteDataSourceMetadata(DATASOURCE)).andReturn(true);
    taskQueue.shutdown("id2", "DataSourceMetadata is not found while reset");
    taskQueue.shutdown("id3", "DataSourceMetadata is not found while reset");
    EasyMock.replay(taskQueue, indexerMetadataStorageCoordinator);

    supervisor.resetInternal(null);
    verifyAll();
  }

  @Test
  public void testNoDataIngestionTasks()
  {
    final DateTime startTime = DateTimes.nowUtc();
    supervisor = getTestableSupervisor(2, 1, true, "PT1S", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    supervisor.getStateManager().markRunFinished();

    //not adding any events
    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2, id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id2")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id3")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("id1")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id3")).andReturn(Futures.immediateFuture(startTime));

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(taskQueue, indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.deleteDataSourceMetadata(DATASOURCE)).andReturn(true);
    taskQueue.shutdown("id1", "DataSourceMetadata is not found while reset");
    taskQueue.shutdown("id2", "DataSourceMetadata is not found while reset");
    taskQueue.shutdown("id3", "DataSourceMetadata is not found while reset");
    EasyMock.replay(taskQueue, indexerMetadataStorageCoordinator);

    supervisor.resetInternal(null);
    verifyAll();
  }

  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS)
  @Test
  public void testCheckpointForInactiveTaskGroup()
      throws InterruptedException
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1S", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    supervisor.getStateManager().markRunFinished();

    //not adding any events
    final KafkaIndexTask id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    final Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    final Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2, id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(
                indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(new KafkaDataSourceMetadata(null)
            )
            .anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id2")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id3")).andReturn(Futures.immediateFuture(Status.READING));

    final DateTime startTime = DateTimes.nowUtc();
    EasyMock.expect(taskClient.getStartTimeAsync("id1")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id3")).andReturn(Futures.immediateFuture(startTime));

    final TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();

    supervisor.moveTaskGroupToPendingCompletion(0);
    supervisor.checkpoint(
        0,
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(topic, checkpoints.get(0), ImmutableSet.of())
        )
    );

    while (supervisor.getNoticesQueueSize() > 0) {
      Thread.sleep(100);
    }

    verifyAll();

    Assertions.assertTrue(serviceEmitter.getAlerts().isEmpty());
  }

  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS)
  @Test
  public void testCheckpointForUnknownTaskGroup()
      throws InterruptedException
  {
    supervisor = getTestableSupervisor(2, 1, true, "PT1S", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    //not adding any events
    final KafkaIndexTask id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    final Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    final Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2, id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(
                indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(new KafkaDataSourceMetadata(null)
            )
            .anyTimes();

    replayAll();

    supervisor.start();

    supervisor.checkpoint(
        0,
        new KafkaDataSourceMetadata(
            new SeekableStreamStartSequenceNumbers<>(topic, Collections.emptyMap(), ImmutableSet.of())
        )
    );

    while (supervisor.getNoticesQueueSize() > 0) {
      Thread.sleep(100);
    }

    verifyAll();

    while (serviceEmitter.getAlerts().isEmpty()) {
      Thread.sleep(100);
    }

    AlertEvent alert = serviceEmitter.getAlerts().get(0);
    Assertions.assertEquals(
        "Supervisor[testDS] for datasource[testDS] failed to handle notice",
        alert.getDescription()
    );
    Assertions.assertEquals(
        "Cannot find taskGroup [0] among all activelyReadingTaskGroups [{}]",
        alert.getDataMap().get(AlertBuilder.EXCEPTION_MESSAGE_KEY)
    );
  }

  @Test
  public void testSuspendedNoRunningTasks() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null, true, kafkaHost);
    addSomeEvents(1);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    // this asserts that taskQueue.add does not in fact get called because supervisor should be suspended
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andAnswer((IAnswer) () -> {
      Assertions.fail();
      return null;
    }).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testSuspendedRunningTasks() throws Exception
  {
    // graceful shutdown is expected to be called on running tasks since state is suspended

    final TaskLocation location1 = TaskLocation.create("testHost", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 145, -1);
    final DateTime startTime = DateTimes.nowUtc();

    supervisor = getTestableSupervisor(2, 1, true, "PT1H", null, null, true, kafkaHost);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    Task id1 = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 1, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id2 = createKafkaIndexTask(
        "id2",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task id3 = createKafkaIndexTask(
        "id3",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 1, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(id1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(id2, null, location2));

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id2.getId())).andReturn(location2).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(id3.getId())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE))
            .andReturn(toMap(id1, id2, id3))
            .anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id2")).andReturn(Optional.of(TaskStatus.running("id2"))).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id3")).andReturn(Optional.of(TaskStatus.running("id3"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(id1)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id2")).andReturn(Optional.of(id2)).anyTimes();
    EasyMock.expect(taskStorage.getTask("id3")).andReturn(Optional.of(id3)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("id1"))
            .andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getStatusAsync("id2"))
            .andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync("id3"))
            .andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("id2")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync("id3")).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getEndOffsetsAsync("id1"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L)));

    // getCheckpoints will not be called for id1 as it is in publishing state
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, singlePartitionMap(topic, 0, 10L, 1, 20L, 2, 30L));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id2"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id3"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));

    EasyMock.expect(taskClient.pauseAsync("id2"))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 15L, 1, 25L, 2, 30L)));
    EasyMock.expect(taskClient.setEndOffsetsAsync("id2", singlePartitionMap(topic, 0, 15L, 1, 25L, 2, 30L), true))
            .andReturn(Futures.immediateFuture(true));
    taskQueue.shutdown("id3", "Killing task for graceful shutdown");
    EasyMock.expectLastCall().times(1);
    taskQueue.shutdown("id3", "Killing task [%s] which hasn't been assigned to a worker", "id3");
    EasyMock.expectLastCall().times(1);

    replayAll();
    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testResetSuspended()
  {
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(EasyMock.anyString())).andReturn(TaskLocation.unknown()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(null).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null, true, kafkaHost);
    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    EasyMock.reset(indexerMetadataStorageCoordinator);
    EasyMock.expect(indexerMetadataStorageCoordinator.deleteDataSourceMetadata(DATASOURCE)).andReturn(true);
    EasyMock.replay(indexerMetadataStorageCoordinator);

    supervisor.resetInternal(null);
    verifyAll();
  }

  @Test
  public void testFailedInitializationAndRecovery() throws Exception
  {
    // Block the supervisor initialization with a bad hostname config, make sure this doesn't block the lifecycle
    supervisor = getTestableSupervisor(
        1,
        1,
        true,
        "PT1H",
        null,
        null,
        false,
        StringUtils.format("badhostname:%d", kafkaServer.getPort())
    );
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(1);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    replayAll();

    supervisor.start();

    Assertions.assertTrue(supervisor.isLifecycleStarted());
    Assertions.assertFalse(supervisor.isStarted());

    verifyAll();

    while (supervisor.getInitRetryCounter() < 3) {
      Thread.sleep(1000);
    }

    // Portion below is the same test as testNoInitialState(), testing the supervisor after the initialiation is fixed
    resetAll();

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    // Fix the bad hostname during the initialization retries and finish the supervisor start.
    // This is equivalent to supervisor.start() in testNoInitialState().
    // The test supervisor has a P1D period, so we need to manually trigger the initialization retry.
    supervisor.getIoConfig().getConsumerProperties().put("bootstrap.servers", kafkaHost);
    supervisor.tryInit();

    Assertions.assertTrue(supervisor.isLifecycleStarted());
    Assertions.assertTrue(supervisor.isStarted());

    supervisor.runInternal();
    verifyAll();

    KafkaIndexTask task = captured.getValue();
    Assertions.assertEquals(dataSchema, task.getDataSchema());
    Assertions.assertEquals(tuningConfig.convertToTaskTuningConfig(), task.getTuningConfig());

    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals(kafkaHost, taskConfig.getConsumerProperties().get("bootstrap.servers"));
    Assertions.assertEquals("myCustomValue", taskConfig.getConsumerProperties().get("myCustomKey"));
    Assertions.assertEquals("sequenceName-0", taskConfig.getBaseSequenceName());
    Assertions.assertTrue(taskConfig.isUseTransaction(), "isUseTransaction");
    Assertions.assertNull(taskConfig.getMinimumMessageTime(), "minimumMessageTime");
    Assertions.assertNull(taskConfig.getMaximumMessageTime(), "maximumMessageTime");

    Assertions.assertEquals(topic, taskConfig.getStartSequenceNumbers().getStream());
    Assertions.assertEquals(
        0L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        0L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        0L,
        taskConfig.getStartSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 2))
                  .longValue()
    );

    Assertions.assertEquals(topic, taskConfig.getEndSequenceNumbers().getStream());
    Assertions.assertEquals(
        Long.MAX_VALUE,
        taskConfig.getEndSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 0))
                  .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        taskConfig.getEndSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 1))
                  .longValue()
    );
    Assertions.assertEquals(
        Long.MAX_VALUE,
        taskConfig.getEndSequenceNumbers()
                  .getPartitionSequenceNumberMap()
                  .get(new KafkaTopicPartition(false, topic, 2))
                  .longValue()
    );
  }

  @Test
  public void testGetCurrentTotalStats()
  {
    supervisor = getTestableSupervisor(1, 2, true, "PT1H", null, null, false, kafkaHost);
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 0)),
        singlePartitionMap(topic, 0, 0L),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 1)),
        singlePartitionMap(topic, 0, 0L),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    EasyMock.expect(taskClient.getMovingAveragesAsync("task1"))
            .andReturn(Futures.immediateFuture(ImmutableMap.of("prop1", "val1")))
            .times(1);

    EasyMock.expect(taskClient.getMovingAveragesAsync("task2"))
            .andReturn(Futures.immediateFuture(ImmutableMap.of("prop2", "val2")))
            .times(1);

    replayAll();

    Map<String, Map<String, Object>> stats = supervisor.getStats();

    verifyAll();

    Assertions.assertEquals(2, stats.size());
    Assertions.assertEquals(ImmutableSet.of("0", "1"), stats.keySet());
    Assertions.assertEquals(ImmutableMap.of("task1", ImmutableMap.of("prop1", "val1")), stats.get("0"));
    Assertions.assertEquals(ImmutableMap.of("task2", ImmutableMap.of("prop2", "val2")), stats.get("1"));
  }

  @Test
  public void testGetCurrentParseErrors()
  {
    supervisor = getTestableSupervisor(1, 2, true, "PT1H", null, null, false, kafkaHost);
    supervisor.addTaskGroupToActivelyReadingTaskGroup(
        supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 0)),
        singlePartitionMap(topic, 0, 0L),
        null,
        null,
        ImmutableSet.of("task1"),
        ImmutableSet.of(),
        null
    );

    supervisor.addTaskGroupToPendingCompletionTaskGroup(
        supervisor.getTaskGroupIdForPartition(new KafkaTopicPartition(false, topic, 1)),
        singlePartitionMap(topic, 0, 0L),
        null,
        null,
        ImmutableSet.of("task2"),
        ImmutableSet.of(),
        null
    );

    ParseExceptionReport exception1 = new ParseExceptionReport(
        "testInput1",
        "unparseable",
        ImmutableList.of("detail1", "detail2"),
        1000L
    );

    ParseExceptionReport exception2 = new ParseExceptionReport(
        "testInput2",
        "unparseable",
        ImmutableList.of("detail1", "detail2"),
        2000L
    );

    ParseExceptionReport exception3 = new ParseExceptionReport(
        "testInput3",
        "unparseable",
        ImmutableList.of("detail1", "detail2"),
        3000L
    );

    ParseExceptionReport exception4 = new ParseExceptionReport(
        "testInput4",
        "unparseable",
        ImmutableList.of("detail1", "detail2"),
        4000L
    );

    EasyMock.expect(taskClient.getParseErrorsAsync("task1")).andReturn(Futures.immediateFuture(ImmutableList.of(
        exception1,
        exception2
    ))).times(1);

    EasyMock.expect(taskClient.getParseErrorsAsync("task2")).andReturn(Futures.immediateFuture(ImmutableList.of(
        exception3,
        exception4
    ))).times(1);

    replayAll();

    List<ParseExceptionReport> errors = supervisor.getParseErrors();

    verifyAll();

    Assertions.assertEquals(ImmutableList.of(exception4, exception3, exception2, exception1), errors);
  }

  @Test
  public void testDoNotKillCompatibleTasks()
      throws Exception
  {
    // This supervisor always returns true for isTaskCurrent -> it should not kill its tasks
    int numReplicas = 2;
    supervisor = getTestableSupervisorCustomIsTaskCurrent(
        numReplicas,
        1,
        true,
        "PT1H",
        new Period("P1D"),
        new Period("P1D"),
        false,
        true
    );

    addSomeEvents(1);

    Task task = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Map<String, Task> existingTasks = Map.of(task.getId(), task);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(task)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(taskQueue.add(EasyMock.anyObject(Task.class))).andReturn(true);

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L, 2, 0L));

    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.contains("id1"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(numReplicas);

    replayAll();
    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testKillIncompatibleTasks()
      throws Exception
  {
    // This supervisor always returns false for isTaskCurrent -> it should kill its tasks
    int numReplicas = 2;
    supervisor = getTestableSupervisorCustomIsTaskCurrent(
        numReplicas,
        1,
        true,
        "PT1H",
        new Period("P1D"),
        new Period("P1D"),
        false,
        false
    );

    addSomeEvents(1);

    Task task = createKafkaIndexTask(
        "id1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Map<String, Task> existingTasks = Map.of(task.getId(), task);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(existingTasks).anyTimes();
    EasyMock.expect(taskStorage.getStatus("id1")).andReturn(Optional.of(TaskStatus.running("id1"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("id1")).andReturn(Optional.of(task)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED))
            .anyTimes();
    EasyMock.expect(taskClient.getStartTimeAsync(EasyMock.anyString()))
            .andReturn(Futures.immediateFuture(DateTimes.nowUtc()))
            .anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskClient.stopAsync("id1", false)).andReturn(Futures.immediateFuture(true));
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expect(taskQueue.add(EasyMock.anyObject(Task.class))).andReturn(true).times(2);

    replayAll();
    supervisor.start();
    supervisor.runInternal();
    verifyAll();
  }

  @Test
  public void testRestartAdoptsReaderAfterTopicGainsPartitions() throws Exception
  {
    supervisor = getTestableSupervisor(1, 1, true, "PT1H", null, null);
    addSomeEvents(1);
    // The task predates partition 1; restart must adopt it without discarding its uncommitted work.
    final Map<KafkaTopicPartition, Long> originalOffsets = singlePartitionMap(topic, 0, 0L, 2, 0L);
    final KafkaIndexTask existingTask = createKafkaIndexTask(
        "existing",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(topic, originalOffsets, Set.of()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );
    final TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints = new TreeMap<>();
    checkpoints.put(0, originalOffsets);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.absent()).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of("existing", existingTask)).anyTimes();
    EasyMock.expect(taskStorage.getStatus("existing")).andReturn(Optional.of(TaskStatus.running("existing"))).anyTimes();
    EasyMock.expect(taskStorage.getTask("existing")).andReturn(Optional.of(existingTask)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync("existing")).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync("existing")).andReturn(Futures.immediateFuture(DateTimes.nowUtc()));
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.eq("existing"), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints));
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE))
            .andReturn(new KafkaDataSourceMetadata(null)).anyTimes();
    replayAll();
    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    Assertions.assertTrue(supervisor.getStateManager().isAtLeastOneSuccessfulRun());
    Assertions.assertEquals(3, supervisor.getPartitionGroups().get(0).size());
    Assertions.assertEquals(1, supervisor.getActiveTaskGroupsCount());
    // Strict mocks reject stop/pause/publish calls and replacement submissions in the initial restart cycle.
  }

  @Test
  public void testSelectedPartitionTaskCompatibility()
  {
    selectedPartitionIds = Set.of(0, 2);
    final KafkaSupervisor selected = createSupervisor(
        1,
        2,
        true,
        "PT1H",
        null,
        null,
        false,
        kafkaHost,
        dataSchema,
        tuningConfigBuilder().build()
    );
    final Set<KafkaTopicPartition> expected = singlePartitionMap(topic, 0, 0L, 2, 0L).keySet();
    selected.getPartitionGroups().put(0, expected);

    Assertions.assertTrue(selected.isTaskPartitionSetCurrent(0, expected));
    // A task reading fewer, more, or a different group's partitions is not current.
    Assertions.assertFalse(selected.isTaskPartitionSetCurrent(0, singlePartitionMap(topic, 0, 0L).keySet()));
    Assertions.assertFalse(selected.isTaskPartitionSetCurrent(0, singlePartitionMap(topic, 0, 0L, 2, 0L, 4, 0L).keySet()));
    Assertions.assertFalse(selected.isTaskPartitionSetCurrent(1, expected));
  }

  @Test
  public void testSelectedPartitionResetValidation()
  {
    selectedPartitionIds = Set.of(0, 2);
    final KafkaSupervisor selected = createSupervisor(
        1,
        2,
        true,
        "PT1H",
        null,
        null,
        false,
        kafkaHost,
        dataSchema,
        tuningConfigBuilder().build()
    );
    final Set<KafkaTopicPartition> expected = singlePartitionMap(topic, 0, 0L, 2, 0L).keySet();
    selected.getPartitionGroups().put(0, expected);
    final KafkaDataSourceMetadata excluded = new KafkaDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 0, 0L, 4, 0L))
    );

    assertResetRejected(selected, excluded);
    Assertions.assertEquals(expected, selected.getPartitionGroups().get(0));

    // Offsets for selected partitions only, and a full reset (null), are accepted.
    selected.validatePartitionReset(new KafkaDataSourceMetadata(
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 0, 0L))
    ));
    selected.validatePartitionReset(null);
  }

  @Test
  public void testSelectedPartitionResetRejectsTopicQualifiedJsonKeys() throws Exception
  {
    selectedPartitionIds = Set.of(0);
    final KafkaSupervisor selected = createSupervisor(
        1,
        1,
        true,
        "PT1H",
        null,
        null,
        false,
        kafkaHost,
        dataSchema,
        tuningConfigBuilder().build()
    );
    final Set<KafkaTopicPartition> expected = singlePartitionMap(topic, 0, 0L).keySet();
    selected.getPartitionGroups().put(0, expected);
    final ObjectMapper resetMapper = OBJECT_MAPPER.copy();
    resetMapper.registerSubtypes(new NamedType(KafkaDataSourceMetadata.class, "kafka"));
    EasyMock.replay(indexerMetadataStorageCoordinator, taskMaster, taskQueue);
    for (final String key : List.of("other-topic:0", topic + ":0", ":0")) {
      final KafkaDataSourceMetadata metadata = resetMapper.readValue(
          StringUtils.format(
              "{\"type\":\"kafka\",\"partitions\":{\"type\":\"end\",\"stream\":\"%s\","
              + "\"partitionSequenceNumberMap\":{\"0\":5,\"%s\":10}}}",
              topic,
              key
          ),
          KafkaDataSourceMetadata.class
      );

      assertResetRejected(selected, metadata);
      Assertions.assertEquals(expected, selected.getPartitionGroups().get(0));
    }
    // No interactions with storage or tasks are permitted, including for mixed-key requests.
    EasyMock.verify(indexerMetadataStorageCoordinator, taskMaster, taskQueue);
  }

  /** Every reset entry point must reject the request before touching metadata storage or the task queue. */
  private static void assertResetRejected(KafkaSupervisor selected, KafkaDataSourceMetadata metadata)
  {
    Assertions.assertThrows(DruidException.class, () -> selected.reset(metadata));
    Assertions.assertThrows(DruidException.class, () -> selected.resetOffsets(metadata));
    Assertions.assertThrows(DruidException.class, () -> selected.resetInternal(metadata));
    Assertions.assertThrows(DruidException.class, () -> selected.resetOffsetsInternal(metadata));
  }

  @Test
  public void testIsTaskCurrent()
  {
    DateTime minMessageTime = DateTimes.nowUtc();
    DateTime maxMessageTime = DateTimes.nowUtc().plus(10000);

    KafkaSupervisor supervisor = createSupervisor(
        2,
        1,
        true,
        "PT1H",
        new Period("P1D"),
        new Period("P1D"),
        false,
        kafkaHost,
        dataSchema,
        tuningConfigBuilder().build()
    );

    SeekableStreamSupervisor<KafkaTopicPartition, Long, KafkaRecordEntity>.TaskGroup taskGroup = supervisor.addTaskGroupToActivelyReadingTaskGroup(
        42,
        singlePartitionMap(topic, 0, 0L, 2, 0L),
        minMessageTime,
        maxMessageTime,
        ImmutableSet.of("id1", "id2", "id3", "id4"),
        ImmutableSet.of(),
        null
    );

    Assertions.assertNull(supervisor.computeUnassignedServerPriorities(taskGroup, 3));

    DataSchema modifiedDataSchema = getDataSchema("some other datasource");

    KafkaSupervisorTuningConfig modifiedTuningConfig = tuningConfigBuilder()
        .withMaxRowsInMemory(42)
        .build();

    KafkaIndexTask completedTaskFromStorage = createKafkaIndexTaskFromSupervisorTuningConfig(
        "id0",
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        minMessageTime,
        maxMessageTime,
        dataSchema,
        supervisor.getTuningConfig()
    );

    // Expect metadata call only for tasks that are not active
    EasyMock.expect(taskStorage.getTask("id0")).andReturn(Optional.of(completedTaskFromStorage));

    KafkaIndexTask taskFromStorage = createKafkaIndexTaskFromSupervisorTuningConfig(
        "id1",
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        minMessageTime,
        maxMessageTime,
        dataSchema,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask taskFromStorageMismatchedDataSchema = createKafkaIndexTaskFromSupervisorTuningConfig(
        "id2",
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        minMessageTime,
        maxMessageTime,
        modifiedDataSchema,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask taskFromStorageMismatchedTuningConfig = createKafkaIndexTaskFromSupervisorTuningConfig(
        "id3",
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        minMessageTime,
        maxMessageTime,
        dataSchema,
        modifiedTuningConfig
    );

    KafkaIndexTask taskFromStorageMismatchedPartitionsWithTaskGroup =
        createKafkaIndexTaskFromSupervisorTuningConfig(
            "id4",
            0,
            new SeekableStreamStartSequenceNumbers<>(
                "topic",
                singlePartitionMap(topic, 0, 0L, 2, 6L),
                ImmutableSet.of()
            ),
            new SeekableStreamEndSequenceNumbers<>(
                "topic",
                singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
            ),
            minMessageTime,
            maxMessageTime,
            dataSchema,
            supervisor.getTuningConfig()
        );

    Map<String, Task> taskMap = ImmutableMap.of(
        taskFromStorage.getId(), taskFromStorage,
        taskFromStorageMismatchedDataSchema.getId(), taskFromStorageMismatchedDataSchema,
        taskFromStorageMismatchedTuningConfig.getId(), taskFromStorageMismatchedTuningConfig,
        taskFromStorageMismatchedPartitionsWithTaskGroup.getId(), taskFromStorageMismatchedPartitionsWithTaskGroup
    );

    replayAll();

    Assertions.assertTrue(supervisor.isTaskCurrent(42, "id0", taskMap));
    Assertions.assertTrue(supervisor.isTaskCurrent(42, "id1", taskMap));
    Assertions.assertFalse(supervisor.isTaskCurrent(42, "id2", taskMap));
    Assertions.assertFalse(supervisor.isTaskCurrent(42, "id3", taskMap));
    Assertions.assertFalse(supervisor.isTaskCurrent(42, "id4", taskMap));
    verifyAll();
  }

  @Test
  public void testSequenceNameDoesNotChangeWithTaskId()
  {
    final DateTime minMessageTime = DateTimes.nowUtc();
    final DateTime maxMessageTime = DateTimes.nowUtc().plus(10000);

    KafkaSupervisor supervisor = createSupervisor(
        2,
        1,
        true,
        "PT1H",
        new Period("P1D"),
        new Period("P1D"),
        false,
        kafkaHost,
        dataSchema,
        tuningConfigBuilder().build()
    );

    // Create task1 with some start and end offsets
    final KafkaIndexTask task1 = createKafkaIndexTaskFromSupervisorTuningConfig(
        "id0",
        0,
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, 0L, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            "topic",
            singlePartitionMap(topic, 0, Long.MAX_VALUE, 2, Long.MAX_VALUE)
        ),
        minMessageTime,
        maxMessageTime,
        dataSchema,
        supervisor.getTuningConfig()
    );

    // Create task2 with same offsets
    final KafkaIndexTask task2 = createKafkaIndexTaskFromSupervisorTuningConfig(
        "id1",
        0,
        task1.getIOConfig().getStartSequenceNumbers(),
        task1.getIOConfig().getEndSequenceNumbers(),
        task1.getIOConfig().getMinimumMessageTime(),
        task1.getIOConfig().getMaximumMessageTime(),
        dataSchema,
        supervisor.getTuningConfig()
    );

    replayAll();

    final String sequenceTask1 = supervisor.generateSequenceName(
        task1.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap(),
        task1.getIOConfig().getMinimumMessageTime(),
        task1.getIOConfig().getMaximumMessageTime(),
        task1.getDataSchema(),
        task1.getTuningConfig()
    );
    Assertions.assertNotNull(sequenceTask1);

    final String sequenceTask2 = supervisor.generateSequenceName(
        task2.getIOConfig().getStartSequenceNumbers().getPartitionSequenceNumberMap(),
        task2.getIOConfig().getMinimumMessageTime(),
        task2.getIOConfig().getMaximumMessageTime(),
        task2.getDataSchema(),
        task2.getTuningConfig()
    );
    Assertions.assertNotNull(sequenceTask2);

    Assertions.assertNotEquals(task1.getId(), task2.getId());
    Assertions.assertEquals(sequenceTask1, sequenceTask2);

    verifyAll();
  }

  @Test
  public void testResumeAllActivelyReadingTasks() throws Exception
  {
    supervisor = getTestableSupervisor(2, 3, true, "PT1H", null, null);
    // Mock with task based setup for resumeAsync
    EasyMock.reset(taskClient);
    addSomeEvents(100);

    KafkaIndexTask readingTask = createKafkaIndexTask(
        "readingTask",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 0, 0L), Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 0, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask publishingTask = createKafkaIndexTask(
        "publishingTask",
        DATASOURCE,
        1,
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 0, 0L), Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 0, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask pausedTask = createKafkaIndexTask(
        "pausedTask",
        DATASOURCE,
        1,
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 1, 0L), Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 1, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask failsToResumePausedTask = createKafkaIndexTask(
        "failsToResumePausedTask",
        DATASOURCE,
        1,
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 1, 0L), Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 1, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask waitingTask = createKafkaIndexTask(
        "waitingTask",
        DATASOURCE,
        2,
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 2, 0L), Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 2, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );

    KafkaIndexTask pendingTask = createKafkaIndexTask(
        "pendingTask",
        DATASOURCE,
        2,
        new SeekableStreamStartSequenceNumbers<>(topic, singlePartitionMap(topic, 2, 0L), Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(topic, singlePartitionMap(topic, 2, Long.MAX_VALUE)),
        null,
        null,
        supervisor.getTuningConfig()
    );

    Map<String, Task> tasks = toMap(
        readingTask,
        publishingTask,
        pausedTask,
        failsToResumePausedTask,
        waitingTask,
        pendingTask
    );
    Collection taskRunnerWorkItems = ImmutableList.of(
        new TestTaskRunnerWorkItem(readingTask, null, TaskLocation.create("testHost", 1001, -1)),
        new TestTaskRunnerWorkItem(publishingTask, null, TaskLocation.create("testHost", 1002, -1)),
        new TestTaskRunnerWorkItem(pausedTask, null, TaskLocation.create("testHost", 1003, -1)),
        new TestTaskRunnerWorkItem(failsToResumePausedTask, null, TaskLocation.create("testHost", 1004, -1))
    );

    DateTime startTime = DateTimes.nowUtc();

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();

    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(taskRunnerWorkItems).anyTimes();

    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(tasks).anyTimes();

    EasyMock.expect(taskStorage.getStatus(readingTask.getId()))
            .andReturn(Optional.of(TaskStatus.running(readingTask.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(publishingTask.getId()))
            .andReturn(Optional.of(TaskStatus.running(publishingTask.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(pausedTask.getId()))
            .andReturn(Optional.of(TaskStatus.running(pausedTask.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(failsToResumePausedTask.getId()))
            .andReturn(Optional.of(TaskStatus.running(failsToResumePausedTask.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(waitingTask.getId()))
            .andReturn(Optional.of(TaskStatus.running(waitingTask.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(pendingTask.getId()))
            .andReturn(Optional.of(TaskStatus.running(pendingTask.getId()))).anyTimes();

    EasyMock.expect(taskStorage.getTask(readingTask.getId()))
            .andReturn(Optional.of(readingTask)).anyTimes();
    EasyMock.expect(taskStorage.getTask(publishingTask.getId()))
            .andReturn(Optional.of(publishingTask)).anyTimes();
    EasyMock.expect(taskStorage.getTask(pausedTask.getId()))
            .andReturn(Optional.of(pausedTask)).anyTimes();
    EasyMock.expect(taskStorage.getTask(failsToResumePausedTask.getId()))
            .andReturn(Optional.of(failsToResumePausedTask)).anyTimes();
    EasyMock.expect(taskStorage.getTask(waitingTask.getId()))
            .andReturn(Optional.of(waitingTask)).anyTimes();
    EasyMock.expect(taskStorage.getTask(pendingTask.getId()))
            .andReturn(Optional.of(pendingTask)).anyTimes();

    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(
            null
        )
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject(Task.class))).andReturn(true);


    EasyMock.expect(taskClient.getStartTimeAsync(waitingTask.getId()))
            .andReturn(Futures.immediateFuture(null));
    EasyMock.expect(taskClient.getStartTimeAsync(pendingTask.getId()))
            .andReturn(Futures.immediateFuture(null));

    EasyMock.expect(taskClient.getStatusAsync(readingTask.getId()))
            .andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync(publishingTask.getId()))
            .andReturn(Futures.immediateFuture(Status.PUBLISHING));
    EasyMock.expect(taskClient.getStatusAsync(pausedTask.getId()))
            .andReturn(Futures.immediateFuture(Status.PAUSED));
    EasyMock.expect(taskClient.getStatusAsync(failsToResumePausedTask.getId()))
            .andReturn(Futures.immediateFuture(Status.PAUSED));
    EasyMock.expect(taskClient.getStatusAsync(waitingTask.getId()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED));
    EasyMock.expect(taskClient.getStatusAsync(pendingTask.getId()))
            .andReturn(Futures.immediateFuture(Status.NOT_STARTED));

    EasyMock.expect(taskClient.getEndOffsetsAsync(publishingTask.getId()))
            .andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 0L)));

    EasyMock.expect(taskClient.getCheckpointsAsync(readingTask.getId(), true))
            .andReturn(Futures.immediateFuture(new TreeMap<>())).anyTimes();

    EasyMock.expect(taskClient.getCheckpointsAsync(pausedTask.getId(), true))
            .andReturn(Futures.immediateFuture(new TreeMap<>()));

    EasyMock.expect(taskClient.getCheckpointsAsync(failsToResumePausedTask.getId(), true))
            .andReturn(Futures.immediateFuture(new TreeMap<>()));

    EasyMock.expect(taskClient.getCheckpointsAsync(waitingTask.getId(), true))
            .andReturn(Futures.immediateFuture(null));

    EasyMock.expect(taskClient.getCheckpointsAsync(pendingTask.getId(), true))
            .andReturn(Futures.immediateFuture(null));

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));

    // Only the active i.e. non-publishing tasks are resumed
    EasyMock.expect(taskClient.getStartTimeAsync(readingTask.getId())).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.resumeAsync(readingTask.getId())).andReturn(Futures.immediateFuture(true));

    EasyMock.expect(taskClient.getStartTimeAsync(pausedTask.getId())).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.resumeAsync(pausedTask.getId())).andReturn(Futures.immediateFuture(true));

    EasyMock.expect(taskClient.getStartTimeAsync(failsToResumePausedTask.getId()))
            .andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.resumeAsync(failsToResumePausedTask.getId())).andReturn(Futures.immediateFuture(false));

    Capture<String> shutdownTaskId = EasyMock.newCapture();
    // The task which failed to resume is shutdown forcibly.
    taskQueue.shutdown(EasyMock.capture(shutdownTaskId), EasyMock.anyString());
    EasyMock.expectLastCall();

    replayAll();

    supervisor.start();
    supervisor.runInternal();

    Thread.sleep(1000);

    Assertions.assertEquals(failsToResumePausedTask.getId(), shutdownTaskId.getValue());

    verifyAll();
  }

  @Test
  public void test_doesTaskMatchSupervisor()
  {
    supervisor = getTestableSupervisor("supervisorId", 1, 1, true, true, null, new Period("PT1H"), new Period("PT1H"), false, kafkaHost, null, null);

    KafkaIndexTask kafkaTaskMatch = createMock(KafkaIndexTask.class);
    EasyMock.expect(kafkaTaskMatch.getSupervisorId()).andReturn("supervisorId");
    EasyMock.replay(kafkaTaskMatch);

    Assertions.assertTrue(supervisor.doesTaskMatchSupervisor(kafkaTaskMatch));

    KafkaIndexTask kafkaTaskNoMatch = createMock(KafkaIndexTask.class);
    EasyMock.expect(kafkaTaskNoMatch.getSupervisorId()).andReturn(dataSchema.getDataSource());
    EasyMock.replay(kafkaTaskNoMatch);

    Assertions.assertFalse(supervisor.doesTaskMatchSupervisor(kafkaTaskNoMatch));

    SeekableStreamIndexTask differentTaskType = createMock(SeekableStreamIndexTask.class);
    EasyMock.expect(differentTaskType.getSupervisorId()).andReturn("supervisorId");
    EasyMock.replay(differentTaskType);
  }

  @Test
  public void test_autoScaler_doesNotRepeatScaleDownActions_ifTasksAreStillPublishing() throws Exception
  {
    final TaskLocation location1 = TaskLocation.create("testHost1", 1234, -1);
    final TaskLocation location2 = TaskLocation.create("testHost2", 1235, -1);
    final TaskLocation location3 = TaskLocation.create("testHost3", 1236, -1);
    final DateTime startTime = DateTimes.nowUtc();

    // Create supervisor with 3 task groups
    supervisor = getTestableSupervisor(1, 3, true, "PT1H", null, null);
    final KafkaSupervisorTuningConfig tuningConfig = supervisor.getTuningConfig();
    addSomeEvents(100);

    // Manually create 3 tasks (one for each partition/task group)
    Task task1 = createKafkaIndexTask(
        "task1",
        DATASOURCE,
        0,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 0, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task task2 = createKafkaIndexTask(
        "task2",
        DATASOURCE,
        1,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 1, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 1, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Task task3 = createKafkaIndexTask(
        "task3",
        DATASOURCE,
        2,
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 2, 0L),
            ImmutableSet.of()
        ),
        new SeekableStreamEndSequenceNumbers<>(
            topic,
            singlePartitionMap(topic, 2, Long.MAX_VALUE)
        ),
        null,
        null,
        tuningConfig
    );

    Collection workItems = new ArrayList<>();
    workItems.add(new TestTaskRunnerWorkItem(task1, null, location1));
    workItems.add(new TestTaskRunnerWorkItem(task2, null, location2));
    workItems.add(new TestTaskRunnerWorkItem(task3, null, location3));

    // Setup mocks for initial discovery of tasks
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(task1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(task2.getId())).andReturn(location2).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(task3.getId())).andReturn(location3).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(toMap(task1, task2, task3)).anyTimes();
    EasyMock.expect(taskStorage.getStatus(task1.getId())).andReturn(Optional.of(TaskStatus.running(task1.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(task2.getId())).andReturn(Optional.of(TaskStatus.running(task2.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getStatus(task3.getId())).andReturn(Optional.of(TaskStatus.running(task3.getId()))).anyTimes();
    EasyMock.expect(taskStorage.getTask(task1.getId())).andReturn(Optional.of(task1)).anyTimes();
    EasyMock.expect(taskStorage.getTask(task2.getId())).andReturn(Optional.of(task2)).anyTimes();
    EasyMock.expect(taskStorage.getTask(task3.getId())).andReturn(Optional.of(task3)).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(new KafkaDataSourceMetadata(null)).anyTimes();
    EasyMock.expect(taskClient.getStatusAsync(task1.getId())).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync(task2.getId())).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStatusAsync(task3.getId())).andReturn(Futures.immediateFuture(Status.READING));
    EasyMock.expect(taskClient.getStartTimeAsync(task1.getId())).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync(task2.getId())).andReturn(Futures.immediateFuture(startTime));
    EasyMock.expect(taskClient.getStartTimeAsync(task3.getId())).andReturn(Futures.immediateFuture(startTime));

    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints1 = new TreeMap<>();
    checkpoints1.put(0, singlePartitionMap(topic, 0, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints2 = new TreeMap<>();
    checkpoints2.put(0, singlePartitionMap(topic, 1, 0L));
    TreeMap<Integer, Map<KafkaTopicPartition, Long>> checkpoints3 = new TreeMap<>();
    checkpoints3.put(0, singlePartitionMap(topic, 2, 0L));

    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.eq(task1.getId()), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints1))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.eq(task2.getId()), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints2))
            .times(1);
    EasyMock.expect(taskClient.getCheckpointsAsync(EasyMock.eq(task3.getId()), EasyMock.anyBoolean()))
            .andReturn(Futures.immediateFuture(checkpoints3))
            .times(1);

    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    // Start supervisor and discover the 3 existing tasks
    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    // Verify we have 3 actively reading task groups after discovery
    Assertions.assertEquals(
        3,
        supervisor.getActivelyReadingTaskGroupsCount(),
        "Should have 3 actively reading task groups after discovery"
    );

    // Reset and setup mocks for gracefulShutdownInternal
    EasyMock.reset(taskRunner, taskClient, taskQueue);
    EasyMock.expect(taskRunner.getRunningTasks()).andReturn(workItems).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(task1.getId())).andReturn(location1).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(task2.getId())).andReturn(location2).anyTimes();
    EasyMock.expect(taskRunner.getTaskLocation(task3.getId())).andReturn(location3).anyTimes();
    EasyMock.expect(taskClient.pauseAsync(task1.getId())).andReturn(Futures.immediateFuture(singlePartitionMap(topic, 0, 100L)));
    EasyMock.expect(taskClient.pauseAsync(task2.getId())).andReturn(Futures.immediateFuture(singlePartitionMap(topic, 1, 100L)));
    EasyMock.expect(taskClient.pauseAsync(task3.getId())).andReturn(Futures.immediateFuture(singlePartitionMap(topic, 2, 100L)));
    EasyMock.expect(taskClient.setEndOffsetsAsync(EasyMock.eq(task1.getId()), EasyMock.anyObject(), EasyMock.eq(true))).andReturn(Futures.immediateFuture(true));
    EasyMock.expect(taskClient.setEndOffsetsAsync(EasyMock.eq(task2.getId()), EasyMock.anyObject(), EasyMock.eq(true))).andReturn(Futures.immediateFuture(true));
    EasyMock.expect(taskClient.setEndOffsetsAsync(EasyMock.eq(task3.getId()), EasyMock.anyObject(), EasyMock.eq(true))).andReturn(Futures.immediateFuture(true));

    EasyMock.replay(taskRunner, taskClient, taskQueue);

    // Simulate autoscaler scale-down by calling gracefulShutdownInternal()
    // This should move tasks from activelyReadingTaskGroups to pendingCompletionTaskGroups
    supervisor.gracefulShutdownInternal();

    verifyAll();

    // After gracefulShutdownInternal, tasks should be moved to pendingCompletionTaskGroups
    Assertions.assertEquals(
        0,
        supervisor.getActivelyReadingTaskGroupsCount(),
        "activelyReadingTaskGroups should be empty after gracefulShutdownInternal"
    );

    // Verify pendingCompletionTaskGroups is NOT empty (tasks were moved there)
    boolean hasPendingTasks = false;
    for (int groupId = 0; groupId < 3; groupId++) {
      if (supervisor.getPendingCompletionTaskGroupsCount(groupId) > 0) {
        hasPendingTasks = true;
        break;
      }
    }
    Assertions.assertTrue(
        hasPendingTasks,
        "pendingCompletionTaskGroups should contain task groups after gracefulShutdownInternal"
    );

    // Clear the partition assignments (this is called when task count has changed)
    supervisor.clearPartitionAssignmentsForScaling();

    // Verify that pendingCompletionTaskGroups has not been cleared
    boolean stillHasPendingTasks = false;
    for (int groupId = 0; groupId < 3; groupId++) {
      if (supervisor.getPendingCompletionTaskGroupsCount(groupId) > 0) {
        stillHasPendingTasks = true;
        break;
      }
    }
    Assertions.assertTrue(
        stillHasPendingTasks,
        "pendingCompletionTaskGroups should be preserved after clearAllocationInfo() " +
        "to prevent autoscaler from creating duplicate history entries"
    );

    // Verify activelyReadingTaskGroups is still empty
    Assertions.assertEquals(
        0,
        supervisor.getActivelyReadingTaskGroupsCount(),
        "activelyReadingTaskGroups should remain empty after clearAllocationInfo"
    );

    // Verify that partitionOffsets have not been cleared either
    Assertions.assertFalse(supervisor.getPartitionOffsets().isEmpty());
  }

  @Test
  public void testComputeUnassignedServerPriorities_whenMultipleReplicasPerPriorityIsSet()
  {
    final Map<String, Object> consumerProperties = KafkaConsumerConfigs.getConsumerProperties();
    consumerProperties.put("bootstrap.servers", kafkaHost);

    final KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(topic)
        .withInputFormat(INPUT_FORMAT)
        .withTaskCount(1)
        .withTaskDuration(new Period("PT1H"))
        .withConsumerProperties(consumerProperties)
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(true)
        .withCompletionTimeout(new Period("PT30M"))
        .withEmitTimeLagMetrics(true)
        .withServerPriorityToReplicas(Map.of(10, 2, 20, 3))
        .build();

    Assertions.assertEquals(5, (int) kafkaSupervisorIOConfig.getReplicas());

    final KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(null, null);
    final KafkaSupervisorSpec spec = new KafkaSupervisorSpec(
        null,
        null,
        dataSchema,
        KafkaSupervisorTuningConfig.defaultConfig(),
        kafkaSupervisorIOConfig,
        null,
        false,
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new NoopServiceEmitter(),
        new DruidMonitorSchedulerConfig(),
        rowIngestionMetersFactory,
        new SupervisorStateManagerConfig()
    );

    supervisor = new TestableKafkaSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        spec,
        rowIngestionMetersFactory
    );

    final SeekableStreamSupervisor<KafkaTopicPartition, Long, KafkaRecordEntity>.TaskGroup taskGroup1 =
        supervisor.addTaskGroupToActivelyReadingTaskGroup(
            0,
            ImmutableMap.of(new KafkaTopicPartition(false, topic, 0), 0L),
            null,
            null,
            Set.of(),
            Set.of(),
            Map.of()
        );

    Assertions.assertEquals(List.of(20, 20, 20, 10, 10), supervisor.computeUnassignedServerPriorities(taskGroup1, 5));

    final SeekableStreamSupervisor<KafkaTopicPartition, Long, KafkaRecordEntity>.TaskGroup taskGroup2 =
        supervisor.addTaskGroupToActivelyReadingTaskGroup(
            1,
            ImmutableMap.of(new KafkaTopicPartition(false, topic, 0), 0L),
            null,
            null,
            Set.of("task1", "task2"),
            Set.of(),
            Map.of("task1", 10, "task2", 10)
        );

    Assertions.assertEquals(List.of(20, 20, 20), supervisor.computeUnassignedServerPriorities(taskGroup2, 3));

    final SeekableStreamSupervisor<KafkaTopicPartition, Long, KafkaRecordEntity>.TaskGroup taskGroup3 =
        supervisor.addTaskGroupToActivelyReadingTaskGroup(
            2,
            ImmutableMap.of(new KafkaTopicPartition(false, topic, 0), 0L),
            null,
            null,
            Set.of("task1", "task2", "task3"),
            Set.of(),
            Map.of("task1", 10, "task2", 10, "task3", 20)
        );

    Assertions.assertEquals(List.of(20, 20), supervisor.computeUnassignedServerPriorities(taskGroup3, 2));
  }

  @Test
  public void testBoundedModeCreateTasksWithCorrectOffsets() throws JsonProcessingException
  {
    Map<String, Object> startOffsets = ImmutableMap.of(
        topic + ":0", 100,
        topic + ":1", 200,
        topic + ":2", 300
    );
    Map<String, Object> endOffsets = ImmutableMap.of(
        topic + ":0", 500,
        topic + ":1", 600,
        topic + ":2", 700
    );

    final Map<String, Object> consumerProperties = KafkaConsumerConfigs.getConsumerProperties();
    consumerProperties.put("bootstrap.servers", kafkaHost);

    final KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(topic)
        .withInputFormat(INPUT_FORMAT)
        .withReplicas(1)
        .withTaskCount(1)
        .withTaskDuration(new Period("PT1H"))
        .withConsumerProperties(consumerProperties)
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(false)
        .withCompletionTimeout(new Period("PT30M"))
        .withEmitTimeLagMetrics(true)
        .withBoundedStreamConfig(new BoundedStreamConfig(startOffsets, endOffsets))
        .build();

    Assertions.assertTrue(kafkaSupervisorIOConfig.isBounded());

    final KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(null, null);
    final KafkaSupervisorSpec spec = new KafkaSupervisorSpec(
        null,
        null,
        dataSchema,
        KafkaSupervisorTuningConfig.defaultConfig(),
        kafkaSupervisorIOConfig,
        null,
        false,
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new NoopServiceEmitter(),
        new DruidMonitorSchedulerConfig(),
        rowIngestionMetersFactory,
        new SupervisorStateManagerConfig()
    );

    supervisor = new TestableKafkaSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        spec,
        rowIngestionMetersFactory
    );

    // Test type conversion methods
    KafkaTopicPartition partition0 = supervisor.createPartitionIdFromString(topic + ":0");
    Assertions.assertEquals(topic, partition0.topic().get());
    Assertions.assertEquals(0, partition0.partition());

    Long offset = supervisor.createSequenceOffsetFromObject(100);
    Assertions.assertEquals(Long.valueOf(100L), offset);

    offset = supervisor.createSequenceOffsetFromObject("200");
    Assertions.assertEquals(Long.valueOf(200L), offset);

    // Test offset comparison
    Assertions.assertTrue(supervisor.isOffsetAtOrBeyond(500L, 100L));
    Assertions.assertTrue(supervisor.isOffsetAtOrBeyond(100L, 100L));
    Assertions.assertFalse(supervisor.isOffsetAtOrBeyond(50L, 100L));
  }

  @Test
  public void testCreateSequenceOffsetFromObject_invalidType()
  {
    Map<String, Object> startOffsets = ImmutableMap.of("0", 0, "1", 0);
    Map<String, Object> endOffsets = ImmutableMap.of("0", 100, "1", 100);
    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", new BoundedStreamConfig(startOffsets, endOffsets));

    Exception e = Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> supervisor.createSequenceOffsetFromObject(new Object())
    );
    Assertions.assertTrue(e.getMessage().contains("Cannot convert"));
  }

  private void addSomeEvents(int numEventsPerPartition) throws Exception
  {
    // create topic manually
    try (Admin admin = kafkaServer.newAdminClient()) {
      admin.createTopics(
          Collections.singletonList(new NewTopic(topic, NUM_PARTITIONS, (short) 1))
      ).all().get();
    }

    try (final KafkaProducer<byte[], byte[]> kafkaProducer = kafkaServer.newProducer()) {
      kafkaProducer.initTransactions();
      kafkaProducer.beginTransaction();
      Instant time = Instant.now();
      for (int i = 0; i < NUM_PARTITIONS; i++) {
        for (int j = 0; j < numEventsPerPartition; j++) {
          kafkaProducer.send(
              new ProducerRecord<>(
                  topic,
                  i,
                  time.toEpochMilli(),
                  null,
                  StringUtils.toUtf8(StringUtils.format("event-%d", j))
              )
          );
          time = time.plus(5, ChronoUnit.SECONDS);
        }
      }
      kafkaProducer.commitTransaction();
    }
  }

  private void addMoreEvents(int numEventsPerPartition, int num_partitions) throws Exception
  {
    try (Admin admin = kafkaServer.newAdminClient()) {
      admin.createPartitions(Collections.singletonMap(topic, NewPartitions.increaseTo(num_partitions))).all().get();
    }

    try (final KafkaProducer<byte[], byte[]> kafkaProducer = kafkaServer.newProducer()) {
      kafkaProducer.initTransactions();
      kafkaProducer.beginTransaction();
      for (int i = NUM_PARTITIONS; i < num_partitions; i++) {
        for (int j = 0; j < numEventsPerPartition; j++) {
          kafkaProducer.send(
              new ProducerRecord<>(
                  topic,
                  i,
                  null,
                  StringUtils.toUtf8(StringUtils.format("event-%d", j))
              )
          ).get();
        }
      }
      kafkaProducer.commitTransaction();
    }
  }

  private KafkaTuningConfigBuilder tuningConfigBuilder()
  {
    return new KafkaTuningConfigBuilder()
        .withIntermediatePersistPeriod(Period.years(1))
        .withResetOffsetAutomatically(false)
        .withWorkerThreads(numThreads)
        .withShutdownTimeout(TEST_SHUTDOWN_TIMEOUT)
        .withMaxRowsInMemory(1000)
        .withMaxRowsPerSegment(50000)
        .withReportParseExceptions(false)
        .withChatHandlerNumRetries(TEST_CHAT_RETRIES)
        .withChatHandlerTimeout(TEST_HTTP_TIMEOUT.toStandardDuration());
  }

  private TestableKafkaSupervisor getTestableSupervisor(
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod
  )
  {
    return getTestableSupervisor(
        replicas,
        taskCount,
        useEarliestOffset,
        false,
        duration,
        lateMessageRejectionPeriod,
        earlyMessageRejectionPeriod
    );
  }

  private TestableKafkaSupervisor getTestableSupervisor(
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      boolean resetOffsetAutomatically,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod
  )
  {
    return getTestableSupervisor(
        null,
        replicas,
        taskCount,
        useEarliestOffset,
        resetOffsetAutomatically,
        duration,
        lateMessageRejectionPeriod,
        earlyMessageRejectionPeriod,
        false,
        kafkaHost,
        null,
        null
    );
  }

  private TestableKafkaSupervisor getTestableSupervisor(
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod,
      boolean suspended,
      String kafkaHost
  )
  {
    return getTestableSupervisor(
        null,
        replicas,
        taskCount,
        useEarliestOffset,
        false,
        duration,
        lateMessageRejectionPeriod,
        earlyMessageRejectionPeriod,
        suspended,
        kafkaHost,
        null,
        null
    );
  }

  private TestableKafkaSupervisor getTestableSupervisorForIdleBehaviour(
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod,
      boolean suspended,
      IdleConfig idleConfig
  )
  {
    return getTestableSupervisor(
        null,
        replicas,
        taskCount,
        useEarliestOffset,
        false,
        duration,
        lateMessageRejectionPeriod,
        earlyMessageRejectionPeriod,
        suspended,
        kafkaHost,
        idleConfig,
        null
    );
  }

  private TestableKafkaSupervisor getTestableSupervisor(
      @Nullable String id,
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      boolean resetOffsetAutomatically,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod,
      boolean suspended,
      String kafkaHost,
      IdleConfig idleConfig,
      Map<Integer, Integer> serverPriorityToReplicas
  )
  {
    final Map<String, Object> consumerProperties = KafkaConsumerConfigs.getConsumerProperties();
    consumerProperties.put("myCustomKey", "myCustomValue");
    consumerProperties.put("bootstrap.servers", kafkaHost);
    KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(multiTopic ? null : topic)
        .withPartitionIds(selectedPartitionIds)
        .withTopicPattern(multiTopic ? topicPattern : null)
        .withInputFormat(INPUT_FORMAT)
        .withReplicas(replicas)
        .withTaskCount(taskCount)
        .withTaskDuration(new Period(duration))
        .withConsumerProperties(consumerProperties)
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(useEarliestOffset)
        .withCompletionTimeout(new Period("PT30M"))
        .withLateMessageRejectionPeriod(lateMessageRejectionPeriod)
        .withEarlyMessageRejectionPeriod(earlyMessageRejectionPeriod)
        .withIdleConfig(idleConfig)
        .withEmitTimeLagMetrics(true)
        .withServerPriorityToReplicas(serverPriorityToReplicas)
        .build();

    KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(
        null,
        null
    )
    {
      @Override
      public SeekableStreamIndexTaskClient<KafkaTopicPartition, Long> build(
          String dataSource,
          TaskInfoProvider taskInfoProvider,
          SeekableStreamSupervisorTuningConfig tuningConfig,
          ScheduledExecutorService connectExec
      )
      {
        Assertions.assertEquals(TEST_HTTP_TIMEOUT.toStandardDuration(), tuningConfig.getHttpTimeout());
        Assertions.assertEquals(TEST_CHAT_RETRIES, (long) tuningConfig.getChatRetries());
        return taskClient;
      }
    };

    final KafkaSupervisorTuningConfig tuningConfig = tuningConfigBuilder()
        .withMaxSavedParseExceptions(10)
        .withResetOffsetAutomatically(resetOffsetAutomatically)
        .build();

    return new TestableKafkaSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new KafkaSupervisorSpec(
            id,
            null,
            dataSchema,
            tuningConfig,
            kafkaSupervisorIOConfig,
            null,
            suspended,
            taskStorage,
            taskMaster,
            indexerMetadataStorageCoordinator,
            taskClientFactory,
            OBJECT_MAPPER,
            new NoopServiceEmitter(),
            new DruidMonitorSchedulerConfig(),
            rowIngestionMetersFactory,
            supervisorConfig
        ),
        rowIngestionMetersFactory
    );
  }

  /**
   * Use when you want to mock the return value of SeekableStreamSupervisor#isTaskCurrent()
   */
  private TestableKafkaSupervisor getTestableSupervisorCustomIsTaskCurrent(
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod,
      boolean suspended,
      boolean isTaskCurrentReturn
  )
  {
    Map<String, Object> consumerProperties = new HashMap<>();
    consumerProperties.put("myCustomKey", "myCustomValue");
    consumerProperties.put("bootstrap.servers", kafkaHost);
    consumerProperties.put("isolation.level", "read_committed");
    KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(topic)
        .withInputFormat(INPUT_FORMAT)
        .withReplicas(replicas)
        .withTaskCount(taskCount)
        .withTaskDuration(new Period(duration))
        .withConsumerProperties(consumerProperties)
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(useEarliestOffset)
        .withCompletionTimeout(new Period("PT30M"))
        .withLateMessageRejectionPeriod(lateMessageRejectionPeriod)
        .withEarlyMessageRejectionPeriod(earlyMessageRejectionPeriod)
        .build();

    KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(
        null,
        null
    )
    {
      @Override
      public SeekableStreamIndexTaskClient<KafkaTopicPartition, Long> build(
          String dataSource,
          TaskInfoProvider taskInfoProvider,
          SeekableStreamSupervisorTuningConfig tuningConfig,
          ScheduledExecutorService connectExec
      )
      {
        Assertions.assertEquals(TEST_HTTP_TIMEOUT.toStandardDuration(), tuningConfig.getHttpTimeout());
        Assertions.assertEquals(TEST_CHAT_RETRIES, (long) tuningConfig.getChatRetries());
        return taskClient;
      }
    };

    final KafkaSupervisorTuningConfig tuningConfig = tuningConfigBuilder().build();

    return new TestableKafkaSupervisorWithCustomIsTaskCurrent(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new KafkaSupervisorSpec(
            null,
            null,
            dataSchema,
            tuningConfig,
            kafkaSupervisorIOConfig,
            null,
            suspended,
            taskStorage,
            taskMaster,
            indexerMetadataStorageCoordinator,
            taskClientFactory,
            OBJECT_MAPPER,
            new NoopServiceEmitter(),
            new DruidMonitorSchedulerConfig(),
            rowIngestionMetersFactory,
            supervisorConfig
        ),
        rowIngestionMetersFactory,
        isTaskCurrentReturn
    );
  }

  /**
   * Use when you don't want generateSequenceNumber overridden
   */
  private KafkaSupervisor createSupervisor(
      int replicas,
      int taskCount,
      boolean useEarliestOffset,
      String duration,
      Period lateMessageRejectionPeriod,
      Period earlyMessageRejectionPeriod,
      boolean suspended,
      String kafkaHost,
      DataSchema dataSchema,
      KafkaSupervisorTuningConfig tuningConfig
  )
  {
    Map<String, Object> consumerProperties = new HashMap<>();
    consumerProperties.put("myCustomKey", "myCustomValue");
    consumerProperties.put("bootstrap.servers", kafkaHost);
    consumerProperties.put("isolation.level", "read_committed");
    KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(topic)
        .withPartitionIds(selectedPartitionIds)
        .withInputFormat(INPUT_FORMAT)
        .withReplicas(replicas)
        .withTaskCount(taskCount)
        .withTaskDuration(new Period(duration))
        .withConsumerProperties(consumerProperties)
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(useEarliestOffset)
        .withCompletionTimeout(new Period("PT30M"))
        .withLateMessageRejectionPeriod(lateMessageRejectionPeriod)
        .withEarlyMessageRejectionPeriod(earlyMessageRejectionPeriod)
        .build();

    KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(
        null,
        null
    )
    {
      @Override
      public SeekableStreamIndexTaskClient<KafkaTopicPartition, Long> build(
          String dataSource,
          TaskInfoProvider taskInfoProvider,
          SeekableStreamSupervisorTuningConfig tuningConfig,
          ScheduledExecutorService connectExec
      )
      {
        Assertions.assertEquals(TEST_HTTP_TIMEOUT.toStandardDuration(), tuningConfig.getHttpTimeout());
        Assertions.assertEquals(TEST_CHAT_RETRIES, (long) tuningConfig.getChatRetries());
        return taskClient;
      }
    };

    return new KafkaSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new KafkaSupervisorSpec(
            null,
            null,
            dataSchema,
            tuningConfig,
            kafkaSupervisorIOConfig,
            null,
            suspended,
            taskStorage,
            taskMaster,
            indexerMetadataStorageCoordinator,
            taskClientFactory,
            OBJECT_MAPPER,
            new NoopServiceEmitter(),
            new DruidMonitorSchedulerConfig(),
            rowIngestionMetersFactory,
            supervisorConfig
        ),
        rowIngestionMetersFactory
    );
  }

  private static DataSchema getDataSchema(String dataSource)
  {
    List<DimensionSchema> dimensions = new ArrayList<>();
    dimensions.add(StringDimensionSchema.create("dim1"));
    dimensions.add(StringDimensionSchema.create("dim2"));

    return DataSchema.builder()
                     .withDataSource(dataSource)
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

  private KafkaIndexTask createKafkaIndexTask(
      String id,
      String dataSource,
      int taskGroupId,
      SeekableStreamStartSequenceNumbers<KafkaTopicPartition, Long> startPartitions,
      SeekableStreamEndSequenceNumbers<KafkaTopicPartition, Long> endPartitions,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      KafkaSupervisorTuningConfig tuningConfig
  )
  {
    return createKafkaIndexTaskFromSupervisorTuningConfig(
        id,
        taskGroupId,
        startPartitions,
        endPartitions,
        minimumMessageTime,
        maximumMessageTime,
        getDataSchema(dataSource),
        tuningConfig
    );
  }

  private KafkaIndexTask createKafkaIndexTaskFromSupervisorTuningConfig(
      String id,
      int taskGroupId,
      SeekableStreamStartSequenceNumbers<KafkaTopicPartition, Long> startPartitions,
      SeekableStreamEndSequenceNumbers<KafkaTopicPartition, Long> endPartitions,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      DataSchema schema,
      KafkaSupervisorTuningConfig tuningConfig
  )
  {
    return createKafkaIndexTask(
        id,
        taskGroupId,
        startPartitions,
        endPartitions,
        minimumMessageTime,
        maximumMessageTime,
        schema,
        tuningConfig.convertToTaskTuningConfig()
    );
  }

  private KafkaIndexTask createKafkaIndexTask(
      String id,
      int taskGroupId,
      SeekableStreamStartSequenceNumbers<KafkaTopicPartition, Long> startPartitions,
      SeekableStreamEndSequenceNumbers<KafkaTopicPartition, Long> endPartitions,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      DataSchema schema,
      KafkaIndexTaskTuningConfig tuningConfig
  )
  {
    return new KafkaIndexTask(
        id,
        null,
        null,
        schema,
        tuningConfig,
        new KafkaIndexTaskIOConfig(
            taskGroupId,
            "sequenceName-" + taskGroupId,
            startPartitions,
            endPartitions,
            ImmutableMap.of("bootstrap.servers", kafkaHost),
            KafkaSupervisorIOConfig.DEFAULT_POLL_TIMEOUT_MILLIS,
            true,
            minimumMessageTime,
            maximumMessageTime,
            INPUT_FORMAT,
            null,
            Duration.standardHours(2).getStandardMinutes(),
            null
        ),
        Collections.emptyMap(),
        OBJECT_MAPPER,
        null
    );
  }

  private static ImmutableMap<KafkaTopicPartition, Long> singlePartitionMap(String topic, int partition, long offset)
  {
    return ImmutableMap.of(new KafkaTopicPartition(false, topic, partition), offset);
  }

  private static ImmutableMap<KafkaTopicPartition, Long> singlePartitionMap(
      String topic,
      int partition1,
      long offset1,
      int partition2,
      long offset2
  )
  {
    return ImmutableMap.of(new KafkaTopicPartition(false, topic, partition1),
                           offset1,
                           new KafkaTopicPartition(false, topic, partition2),
                           offset2
    );
  }

  private static ImmutableMap<KafkaTopicPartition, Long> singlePartitionMap(
      String topic,
      int partition1,
      long offset1,
      int partition2,
      long offset2,
      int partition3,
      long offset3
  )
  {
    return ImmutableMap.of(new KafkaTopicPartition(false, topic, partition1),
                           offset1,
                           new KafkaTopicPartition(false, topic, partition2),
                           offset2,
                           new KafkaTopicPartition(false, topic, partition3),
                           offset3
    );
  }

  private static ImmutableMap<KafkaTopicPartition, Long> multiTopicPartitionMap(
      String topic,
      int partition1,
      long offset1,
      int partition2,
      long offset2,
      int partition3,
      long offset3
  )
  {
    return ImmutableMap.of(new KafkaTopicPartition(true, topic, partition1),
                           offset1,
                           new KafkaTopicPartition(true, topic, partition2),
                           offset2,
                           new KafkaTopicPartition(true, topic, partition3),
                           offset3
    );
  }

  private static Map<String, Task> toMap(List<Task> tasks)
  {
    return tasks.stream().collect(Collectors.toMap(Task::getId, Function.identity()));
  }

  private static Map<String, Task> toMap(Task... tasks)
  {
    return Arrays.stream(tasks).collect(Collectors.toMap(Task::getId, Function.identity()));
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

  private static class TestableKafkaSupervisor extends KafkaSupervisor
  {
    private final Map<String, Object> consumerProperties;

    public TestableKafkaSupervisor(
        TaskStorage taskStorage,
        TaskMaster taskMaster,
        IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator,
        KafkaIndexTaskClientFactory taskClientFactory,
        ObjectMapper mapper,
        KafkaSupervisorSpec spec,
        RowIngestionMetersFactory rowIngestionMetersFactory
    )
    {
      super(
          taskStorage,
          taskMaster,
          indexerMetadataStorageCoordinator,
          taskClientFactory,
          mapper,
          spec,
          rowIngestionMetersFactory
      );
      this.consumerProperties = spec.getSpec().getIOConfig().getConsumerProperties();
    }

    @Override
    @SuppressForbidden(reason = "Properties#putAll: Kafka config values are not necessarily Strings")
    protected RecordSupplier<KafkaTopicPartition, Long, KafkaRecordEntity> setupRecordSupplier()
    {
      final Map<String, Object> consumerConfigs = KafkaConsumerConfigs.getConsumerProperties();
      consumerConfigs.put("metadata.max.age.ms", "1");
      final Properties props = new Properties();
      KafkaRecordSupplier.addConsumerPropertiesFromConfig(props, sortingMapper, consumerProperties);
      // Kafka config values are not necessarily Strings, so Properties is intentionally used as a Map<String, Object> here.
      //noinspection UseOfPropertiesAsHashtable
      props.putAll(consumerConfigs);
      Deserializer keyDeserializerObject = new ByteArrayDeserializer();
      Deserializer valueDeserializerObject = new ByteArrayDeserializer();
      return new KafkaRecordSupplier(
          new KafkaConsumer<>(props, keyDeserializerObject, valueDeserializerObject),
          getIoConfig().isMultiTopic(),
          null,
          null,
          getIoConfig().getPartitionIds()
      );
    }

    @Override
    public String generateSequenceName(
        Map<KafkaTopicPartition, Long> startPartitions,
        DateTime minimumMessageTime,
        DateTime maximumMessageTime,
        DataSchema dataSchema,
        SeekableStreamIndexTaskTuningConfig tuningConfig
    )
    {
      final int groupId = getTaskGroupIdForPartition(startPartitions.keySet().iterator().next());
      return StringUtils.format("sequenceName-%d", groupId);
    }

    private SeekableStreamSupervisorStateManager getStateManager()
    {
      return stateManager;
    }

    public int getActivelyReadingTaskGroupsCount()
    {
      return getActiveTaskGroupsCount();
    }

    public int getPendingCompletionTaskGroupsCount(int groupId)
    {
      CopyOnWriteArrayList<?> groups = getPendingCompletionTaskGroups(groupId);
      return groups != null ? groups.size() : 0;
    }
  }

  private static class TestableKafkaSupervisorWithCustomIsTaskCurrent extends TestableKafkaSupervisor
  {
    private final boolean isTaskCurrentReturn;

    public TestableKafkaSupervisorWithCustomIsTaskCurrent(
        TaskStorage taskStorage,
        TaskMaster taskMaster,
        IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator,
        KafkaIndexTaskClientFactory taskClientFactory,
        ObjectMapper mapper,
        KafkaSupervisorSpec spec,
        RowIngestionMetersFactory rowIngestionMetersFactory,
        boolean isTaskCurrentReturn
    )
    {
      super(
          taskStorage,
          taskMaster,
          indexerMetadataStorageCoordinator,
          taskClientFactory,
          mapper,
          spec,
          rowIngestionMetersFactory
      );
      this.isTaskCurrentReturn = isTaskCurrentReturn;
    }

    @Override
    public boolean isTaskCurrent(int taskGroupId, String taskId, Map<String, Task> taskMap)
    {
      return isTaskCurrentReturn;
    }
  }

  @Test
  public void testBoundedStreamConfig_tasksIncludeBoundedConfig() throws Exception
  {
    Map<String, Long> startOffsets = ImmutableMap.of("0", 10L, "1", 20L, "2", 30L);
    Map<String, Long> endOffsets = ImmutableMap.of("0", 100L, "1", 100L, "2", 100L);
    BoundedStreamConfig boundedConfig = new BoundedStreamConfig(startOffsets, endOffsets);

    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", boundedConfig);
    addSomeEvents(100);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(null)
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    // Task should be created with bounded config
    KafkaIndexTask task = captured.getValue();
    Assertions.assertNotNull(task);
    Assertions.assertEquals(boundedConfig, task.getIOConfig().getBoundedStreamConfig());

    // Start offsets should come from bounded config
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals(10L, (long) taskConfig.getStartSequenceNumbers()
                                              .getPartitionSequenceNumberMap()
                                              .get(new KafkaTopicPartition(false, topic, 0)));
    Assertions.assertEquals(20L, (long) taskConfig.getStartSequenceNumbers()
                                              .getPartitionSequenceNumberMap()
                                              .get(new KafkaTopicPartition(false, topic, 1)));
    Assertions.assertEquals(30L, (long) taskConfig.getStartSequenceNumbers()
                                              .getPartitionSequenceNumberMap()
                                              .get(new KafkaTopicPartition(false, topic, 2)));

    // End offsets should match bounded config
    Assertions.assertEquals(100L, (long) taskConfig.getEndSequenceNumbers()
                                                .getPartitionSequenceNumberMap()
                                                .get(new KafkaTopicPartition(false, topic, 0)));
  }

  @Test
  public void testBoundedSupervisorReportsLagOnlyForBoundedPartitions() throws Exception
  {
    // The topic has more partitions than the bounded config covers, as in a backfill of a partition selection.
    final BoundedStreamConfig boundedConfig = new BoundedStreamConfig(Map.of("0", 0L), Map.of("0", 100L));
    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", boundedConfig);
    addSomeEvents(100);
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(null)
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.anyObject())).andReturn(true).anyTimes();
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();
    supervisor.start();
    supervisor.runInternal();

    supervisor.updatePartitionLagFromStream();

    // Partitions the bounded run never assigned must not be queried, as reading their positions throws.
    Assertions.assertEquals(Set.of(new KafkaTopicPartition(false, topic, 0)), supervisor.getPartitionRecordLag().keySet());
  }

  @Test
  public void testBoundedStreamConfig_withCheckpoint_resumesFromCheckpoint() throws Exception
  {
    Map<String, Long> startOffsets = ImmutableMap.of("0", 0L, "1", 0L, "2", 0L);
    Map<String, Long> endOffsets = ImmutableMap.of("0", 100L, "1", 100L, "2", 100L);
    BoundedStreamConfig boundedConfig = new BoundedStreamConfig(startOffsets, endOffsets);

    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", boundedConfig);
    addSomeEvents(100);

    // Simulate existing checkpoint from previous run with same bounded config
    SeekableStreamStartSequenceNumbers<KafkaTopicPartition, Long> checkpointSequences =
        new SeekableStreamStartSequenceNumbers<>(
            topic,
            ImmutableMap.of(
                new KafkaTopicPartition(false, topic, 0), 50L,
                new KafkaTopicPartition(false, topic, 1), 60L,
                new KafkaTopicPartition(false, topic, 2), 70L
            ),
            ImmutableSet.of()
        );

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(checkpointSequences, boundedConfig)
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    // Task should be created with bounded config
    KafkaIndexTask task = captured.getValue();
    Assertions.assertNotNull(task);
    Assertions.assertEquals(boundedConfig, task.getIOConfig().getBoundedStreamConfig());

    // Start offsets should resume from checkpoint
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();
    Assertions.assertEquals(50L, (long) taskConfig.getStartSequenceNumbers()
                                              .getPartitionSequenceNumberMap()
                                              .get(new KafkaTopicPartition(false, topic, 0)));
    Assertions.assertEquals(60L, (long) taskConfig.getStartSequenceNumbers()
                                              .getPartitionSequenceNumberMap()
                                              .get(new KafkaTopicPartition(false, topic, 1)));
    Assertions.assertEquals(70L, (long) taskConfig.getStartSequenceNumbers()
                                              .getPartitionSequenceNumberMap()
                                              .get(new KafkaTopicPartition(false, topic, 2)));

    // End offsets should still match bounded config
    Assertions.assertEquals(100L, (long) taskConfig.getEndSequenceNumbers()
                                                .getPartitionSequenceNumberMap()
                                                .get(new KafkaTopicPartition(false, topic, 0)));
  }

  @Test
  public void testBoundedStreamConfig_endOffsetsSetCorrectly() throws Exception
  {
    Map<String, Long> startOffsets = ImmutableMap.of("0", 0L, "1", 0L, "2", 0L);
    Map<String, Long> endOffsets = ImmutableMap.of("0", 150L, "1", 250L, "2", 350L);
    BoundedStreamConfig boundedConfig = new BoundedStreamConfig(startOffsets, endOffsets);

    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", boundedConfig);
    addSomeEvents(350);

    Capture<KafkaIndexTask> captured = Capture.newInstance();
    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(null)
    ).anyTimes();
    EasyMock.expect(taskQueue.add(EasyMock.capture(captured))).andReturn(true);
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    replayAll();

    supervisor.start();
    supervisor.runInternal();
    verifyAll();

    // Task end offsets should match bounded config (not Long.MAX_VALUE)
    KafkaIndexTask task = captured.getValue();
    KafkaIndexTaskIOConfig taskConfig = task.getIOConfig();

    Assertions.assertEquals(150L, (long) taskConfig.getEndSequenceNumbers()
                                                .getPartitionSequenceNumberMap()
                                                .get(new KafkaTopicPartition(false, topic, 0)));
    Assertions.assertEquals(250L, (long) taskConfig.getEndSequenceNumbers()
                                                .getPartitionSequenceNumberMap()
                                                .get(new KafkaTopicPartition(false, topic, 1)));
    Assertions.assertEquals(350L, (long) taskConfig.getEndSequenceNumbers()
                                                .getPartitionSequenceNumberMap()
                                                .get(new KafkaTopicPartition(false, topic, 2)));
  }

  @Test
  public void testBoundedStreamConfig_allPartitionsEmptyRange_completesImmediately() throws Exception
  {
    // All partitions have start == end (nothing to process)
    Map<String, Long> startOffsets = ImmutableMap.of("0", 100L, "1", 100L, "2", 100L);
    Map<String, Long> endOffsets = ImmutableMap.of("0", 100L, "1", 100L, "2", 100L);
    BoundedStreamConfig boundedConfig = new BoundedStreamConfig(startOffsets, endOffsets);

    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", boundedConfig);
    addSomeEvents(100);

    EasyMock.expect(taskMaster.getTaskQueue()).andReturn(Optional.of(taskQueue)).anyTimes();
    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(Optional.of(taskRunner)).anyTimes();
    EasyMock.expect(taskQueue.getActiveTasksForDatasource(DATASOURCE)).andReturn(Map.of()).anyTimes();
    EasyMock.expect(taskStorage.getActiveTasksByDatasource(DATASOURCE)).andReturn(ImmutableList.of()).anyTimes();
    EasyMock.expect(indexerMetadataStorageCoordinator.retrieveDataSourceMetadata(DATASOURCE)).andReturn(
        new KafkaDataSourceMetadata(null)
    ).anyTimes();
    // registerListener may or may not be called depending on when completion is detected
    taskRunner.registerListener(EasyMock.anyObject(TaskRunnerListener.class), EasyMock.anyObject(Executor.class));
    EasyMock.expectLastCall().anyTimes();
    replayAll();

    supervisor.start();
    supervisor.runInternal();

    // With all partitions having empty ranges, supervisor should detect completion
    // State should transition to COMPLETED
    SupervisorReport<KafkaSupervisorReportPayload> report = supervisor.getStatus();
    Assertions.assertEquals(
        SupervisorStateManager.BasicState.COMPLETED,
        report.getPayload().getDetailedState()
    );
  }

  private TestableKafkaSupervisor getTestableSupervisorWithBoundedConfig(
      int replicas,
      int taskCount,
      String duration,
      BoundedStreamConfig boundedConfig
  )
  {
    final Map<String, Object> consumerProperties = KafkaConsumerConfigs.getConsumerProperties();
    consumerProperties.put("myCustomKey", "myCustomValue");
    consumerProperties.put("bootstrap.servers", kafkaHost);
    KafkaSupervisorIOConfig kafkaSupervisorIOConfig = new KafkaIOConfigBuilder()
        .withTopic(topic)
        .withInputFormat(INPUT_FORMAT)
        .withReplicas(replicas)
        .withTaskCount(taskCount)
        .withTaskDuration(new Period(duration))
        .withConsumerProperties(consumerProperties)
        .withStartDelay(new Period("P1D"))
        .withSupervisorRunPeriod(new Period("PT30S"))
        .withUseEarliestSequenceNumber(true)
        .withCompletionTimeout(new Period("PT30M"))
        .withEmitTimeLagMetrics(true)
        .withBoundedStreamConfig(boundedConfig)
        .build();

    KafkaIndexTaskClientFactory taskClientFactory = new KafkaIndexTaskClientFactory(
        null,
        null
    )
    {
      @Override
      public SeekableStreamIndexTaskClient<KafkaTopicPartition, Long> build(
          String dataSource,
          TaskInfoProvider taskInfoProvider,
          SeekableStreamSupervisorTuningConfig tuningConfig,
          ScheduledExecutorService connectExec
      )
      {
        Assertions.assertEquals(TEST_HTTP_TIMEOUT.toStandardDuration(), tuningConfig.getHttpTimeout());
        Assertions.assertEquals(TEST_CHAT_RETRIES, (long) tuningConfig.getChatRetries());
        return taskClient;
      }
    };

    final KafkaSupervisorTuningConfig tuningConfig = tuningConfigBuilder()
        .withMaxSavedParseExceptions(10)
        .build();

    return new TestableKafkaSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        OBJECT_MAPPER,
        new KafkaSupervisorSpec(
            null,
            null,
            dataSchema,
            tuningConfig,
            kafkaSupervisorIOConfig,
            null,
            false,
            taskStorage,
            taskMaster,
            indexerMetadataStorageCoordinator,
            taskClientFactory,
            OBJECT_MAPPER,
            new NoopServiceEmitter(),
            new DruidMonitorSchedulerConfig(),
            rowIngestionMetersFactory,
            supervisorConfig
        ),
        rowIngestionMetersFactory
    );
  }

  @Test
  public void testBoundedMode_equalOffsetsIsEmpty()
  {
    // Kafka has exclusive end offsets, so start == end represents an EMPTY range
    Map<String, Object> startOffsets = ImmutableMap.of("0", 100, "1", 100);
    Map<String, Object> endOffsets = ImmutableMap.of("0", 100, "1", 100);
    supervisor = getTestableSupervisorWithBoundedConfig(1, 1, "PT1H", new BoundedStreamConfig(startOffsets, endOffsets));

    // Kafka uses exclusive end offsets
    Assertions.assertTrue(supervisor.isEndOffsetExclusive(), "Kafka should have exclusive end offsets");

    // Verify that start == end is treated correctly based on offset semantics
    // For exclusive offsets: start == end means ZERO records (empty)
    Long start = 100L;
    Long end = 100L;

    // start >= end is true (they're equal)
    Assertions.assertTrue(supervisor.isOffsetAtOrBeyond(start, end));

    // For Kafka (exclusive), this IS an empty range
    // The empty range check should be: isOffsetAtOrBeyond(start, end)
    // Which evaluates to: true (IS empty)
    boolean shouldBeEmpty = supervisor.isOffsetAtOrBeyond(start, end);

    Assertions.assertTrue(
        shouldBeEmpty,
        "For Kafka with exclusive end offsets, start == end should be considered an empty range"
    );
  }
}
