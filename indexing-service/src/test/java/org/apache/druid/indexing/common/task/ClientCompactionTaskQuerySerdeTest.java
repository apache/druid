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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.introspect.AnnotationIntrospectorPair;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.netty.util.SuppressForbidden;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.coordinator.NoopCoordinatorClient;
import org.apache.druid.client.indexing.ClientCompactionIOConfig;
import org.apache.druid.client.indexing.ClientCompactionIntervalSpec;
import org.apache.druid.client.indexing.ClientCompactionRunnerInfo;
import org.apache.druid.client.indexing.ClientCompactionTaskDimensionsSpec;
import org.apache.druid.client.indexing.ClientCompactionTaskGranularitySpec;
import org.apache.druid.client.indexing.ClientCompactionTaskQuery;
import org.apache.druid.client.indexing.ClientCompactionTaskQueryTuningConfig;
import org.apache.druid.client.indexing.ClientTaskQuery;
import org.apache.druid.data.input.SegmentsSplitHintSpec;
import org.apache.druid.data.input.impl.ClusteredValueGroupsBaseTableProjectionSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.guice.GuiceAnnotationIntrospector;
import org.apache.druid.guice.GuiceInjectableValues;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexing.common.SegmentCacheManagerFactory;
import org.apache.druid.indexing.common.TestUtils;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexTuningConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.rpc.indexing.NoopOverlordClient;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.data.CompressionFactory.LongEncodingStrategy;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.realtime.ChatHandlerProvider;
import org.apache.druid.segment.realtime.appenderator.AppenderatorsManager;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.server.coordinator.InlineSchemaDataSourceCompactionConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskQueryTuningConfig;
import org.apache.druid.server.lookup.cache.LookupLoadingSpec;
import org.apache.druid.server.security.AuthTestUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.joda.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class ClientCompactionTaskQuerySerdeTest
{
  private static final RowIngestionMetersFactory ROW_INGESTION_METERS_FACTORY =
      new TestUtils().getRowIngestionMetersFactory();
  private static final CoordinatorClient COORDINATOR_CLIENT = new NoopCoordinatorClient();
  private static final AppenderatorsManager APPENDERATORS_MANAGER = new TestAppenderatorsManager();
  private static final ObjectMapper MAPPER = setupInjectablesInObjectMapper(new DefaultObjectMapper());

  private static final IndexSpec INDEX_SPEC = IndexSpec.builder()
                                                       .withDimensionCompression(CompressionStrategy.LZ4)
                                                       .withMetricCompression(CompressionStrategy.LZF)
                                                       .withLongEncoding(LongEncodingStrategy.LONGS)
                                                       .build();
  private static final IndexSpec INDEX_SPEC_FOR_INTERMEDIATE_PERSISTS = IndexSpec.builder()
                                                                                 .withDimensionCompression(CompressionStrategy.LZ4)
                                                                                 .withMetricCompression(CompressionStrategy.UNCOMPRESSED)
                                                                                 .withLongEncoding(LongEncodingStrategy.AUTO)
                                                                                 .build();
  private static final ClientCompactionTaskGranularitySpec CLIENT_COMPACTION_TASK_GRANULARITY_SPEC =
      new ClientCompactionTaskGranularitySpec(Granularities.DAY, Granularities.HOUR, true);
  private static final AggregatorFactory[] METRICS_SPEC = new AggregatorFactory[] {new CountAggregatorFactory("cnt")};
  private static final CompactionTransformSpec CLIENT_COMPACTION_TASK_TRANSFORM_SPEC =
      new CompactionTransformSpec(new SelectorDimFilter("dim1", "foo", null), null);
  private static final DynamicPartitionsSpec DYNAMIC_PARTITIONS_SPEC = new DynamicPartitionsSpec(100, 30000L);
  private static final SegmentsSplitHintSpec SEGMENTS_SPLIT_HINT_SPEC = new SegmentsSplitHintSpec(new HumanReadableBytes(100000L), 10);

  @ParameterizedTest
  @CsvSource(value = {
      "5000000, null",
      "5000000, 20000000",
      "null, 20000000",
      "-1, null",
      "5000000, -1",
      "null, null"
  }, nullValues = "null")
  @SuppressForbidden(reason = "ClientCompactionTaskQueryTuningConfig#getMaxRowsPerSegment")
  public void testEarlyLegacyPartitionConversionPreservesNativeExecution(
      final Integer maxRowsPerSegment,
      final Long maxTotalRows
  )
  {
    final UserCompactionTaskQueryTuningConfig tuningConfig = UserCompactionTaskQueryTuningConfig.builder()
        .maxTotalRows(maxTotalRows)
        .maxRowsInMemory(12345)
        .maxNumConcurrentSubTasks(3)
        .build();
    final ObjectNode legacyTuningJson = MAPPER.valueToTree(tuningConfig);
    legacyTuningJson.put("maxRowsPerSegment", maxRowsPerSegment);
    final ObjectNode legacyConfigJson = MAPPER.createObjectNode().put("dataSource", "dataSource")
        .put("maxRowsPerSegment", maxRowsPerSegment);
    legacyConfigJson.set("tuningConfig", MAPPER.valueToTree(tuningConfig));
    final InlineSchemaDataSourceCompactionConfig config = MAPPER.convertValue(
        legacyConfigJson,
        InlineSchemaDataSourceCompactionConfig.class
    );
    final ClientCompactionTaskQueryTuningConfig modernClientConfig = ClientCompactionTaskQueryTuningConfig.from(config);
    Assertions.assertEquals(maxRowsPerSegment, modernClientConfig.getMaxRowsPerSegment());
    final CompactionTask.CompactionTuningConfig legacyTaskConfig = CompactionTask.getTuningConfig(
        MAPPER.convertValue(legacyTuningJson, ParallelIndexTuningConfig.class)
    );
    final CompactionTask.CompactionTuningConfig modernTaskConfig = CompactionTask.getTuningConfig(
        MAPPER.convertValue(modernClientConfig, ParallelIndexTuningConfig.class)
    );
    Assertions.assertEquals(legacyTaskConfig, modernTaskConfig);

    final CompactionTask.CompactionTuningConfig legacyExecutionConfig =
        new NativeCompactionRunner.PartitionConfigurationManager(legacyTaskConfig).computeTuningConfig();
    final CompactionTask.CompactionTuningConfig modernExecutionConfig =
        new NativeCompactionRunner.PartitionConfigurationManager(modernTaskConfig).computeTuningConfig();
    Assertions.assertEquals(legacyExecutionConfig, modernExecutionConfig);
    Assertions.assertEquals(
        maxTotalRows == null || maxTotalRows == -1L ? Long.MAX_VALUE : maxTotalRows,
        ((DynamicPartitionsSpec) modernExecutionConfig.getPartitionsSpec()).getMaxTotalRows()
    );
  }

  @Test
  public void testClientCompactionTaskQueryToCompactionTask() throws IOException
  {
    final ClientCompactionTaskQuery query = createCompactionTaskQuery("id", CLIENT_COMPACTION_TASK_TRANSFORM_SPEC);

    final byte[] json = MAPPER.writeValueAsBytes(query);
    final CompactionTask task = (CompactionTask) MAPPER.readValue(json, Task.class);

    assertQueryToTask(query, task);
  }

  @Test
  public void testClientCompactionTaskQueryToCompactionTaskWithoutTransformSpec() throws IOException
  {
    final ClientCompactionTaskQuery query = createCompactionTaskQuery("id", null);

    final byte[] json = MAPPER.writeValueAsBytes(query);
    final CompactionTask task = (CompactionTask) MAPPER.readValue(json, Task.class);

    // Verify that CompactionTask has added new parameters into the context because transformSpec was null.
    Assertions.assertNotEquals(query.getContext(), task.getContext());
    query.getContext().put(LookupLoadingSpec.CTX_LOOKUP_LOADING_MODE, LookupLoadingSpec.Mode.NONE.toString());
    assertQueryToTask(query, task);
  }

  @Test
  public void testCompactionTaskToClientCompactionTaskQuery() throws IOException
  {
    final CompactionTask task = createCompactionTask(CLIENT_COMPACTION_TASK_TRANSFORM_SPEC);

    final ClientCompactionTaskQuery expected = createCompactionTaskQuery(task.getId(), CLIENT_COMPACTION_TASK_TRANSFORM_SPEC);

    final byte[] json = MAPPER.writeValueAsBytes(task);
    final ClientCompactionTaskQuery actual = (ClientCompactionTaskQuery) MAPPER.readValue(json, ClientTaskQuery.class);

    Assertions.assertEquals(expected, actual);
  }

  @Test
  public void testCompactionTaskToClientCompactionTaskQueryWithoutTransformSpec() throws IOException
  {
    final CompactionTask task = createCompactionTask(null);

    final ClientCompactionTaskQuery expected = createCompactionTaskQuery(task.getId(), null);

    final byte[] json = MAPPER.writeValueAsBytes(task);
    final ClientCompactionTaskQuery actual = (ClientCompactionTaskQuery) MAPPER.readValue(json, ClientTaskQuery.class);

    // Verify that CompactionTask has added new parameters into the context
    Assertions.assertNotEquals(expected, actual);

    expected.getContext().put(LookupLoadingSpec.CTX_LOOKUP_LOADING_MODE, LookupLoadingSpec.Mode.NONE.toString());
    Assertions.assertEquals(expected, actual);
  }

  @Test
  public void testClientCompactionTaskQueryBaseTableSerde() throws IOException
  {
    final ClusteredValueGroupsBaseTableProjectionSpec baseTable =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
                                                   .columns(
                                                       new StringDimensionSchema("tenant"),
                                                       new LongDimensionSchema("__time")
                                                   )
                                                   .clusteringColumns("tenant")
                                                   .build();
    final ClientCompactionTaskQuery query = new ClientCompactionTaskQuery(
        "id",
        "datasource",
        new ClientCompactionIOConfig(
            new ClientCompactionIntervalSpec(Intervals.of("2019/2020"), "testSha256OfSortedSegmentIds"),
            true
        ),
        null,
        null,
        null,
        null,
        null,
        baseTable,
        null,
        null,
        ImmutableMap.of(),
        new ClientCompactionRunnerInfo(CompactionEngine.MSQ)
    );

    final byte[] json = MAPPER.writeValueAsBytes(query);
    final ClientCompactionTaskQuery actual = (ClientCompactionTaskQuery) MAPPER.readValue(json, ClientTaskQuery.class);

    Assertions.assertEquals(baseTable, actual.getBaseTable());
    Assertions.assertEquals(query, actual);
    // A query that says nothing about sealing declares a complete schema, which is what every pre-existing payload
    // means.
    Assertions.assertTrue(actual.isSealed());
  }

  @Test
  public void testClientCompactionTaskQuerySealedSerde() throws IOException
  {
    // 'sealed' has to survive the round trip onto the task's own field, and a payload that omits it (every
    // pre-existing one) has to mean a complete declaration.
    Assertions.assertFalse(roundTripSealed(false));
    Assertions.assertTrue(roundTripSealed(true));
    Assertions.assertTrue(roundTripSealed(null));
  }

  private boolean roundTripSealed(@Nullable Boolean sealed) throws IOException
  {
    final ClientCompactionTaskQuery query = new ClientCompactionTaskQuery(
        "id",
        "datasource",
        new ClientCompactionIOConfig(
            new ClientCompactionIntervalSpec(Intervals.of("2019/2020"), "testSha256OfSortedSegmentIds"),
            true
        ),
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        sealed,
        ImmutableMap.of(),
        new ClientCompactionRunnerInfo(CompactionEngine.NATIVE)
    );

    final byte[] json = MAPPER.writeValueAsBytes(query);
    final boolean fromQuery = ((ClientCompactionTaskQuery) MAPPER.readValue(json, ClientTaskQuery.class)).isSealed();
    final boolean fromTask = ((CompactionTask) MAPPER.readValue(json, Task.class)).isSealed();
    Assertions.assertEquals(fromQuery, fromTask, "query and task must agree on 'sealed'");
    return fromTask;
  }

  private static ObjectMapper setupInjectablesInObjectMapper(ObjectMapper objectMapper)
  {
    final GuiceAnnotationIntrospector guiceIntrospector = new GuiceAnnotationIntrospector();
    objectMapper.setAnnotationIntrospectors(
        new AnnotationIntrospectorPair(
            guiceIntrospector,
            objectMapper.getSerializationConfig().getAnnotationIntrospector()
        ),
        new AnnotationIntrospectorPair(
            guiceIntrospector,
            objectMapper.getDeserializationConfig().getAnnotationIntrospector()
        )
    );
    GuiceInjectableValues injectableValues = new GuiceInjectableValues(
        GuiceInjectors.makeStartupInjectorWithModules(
            ImmutableList.of(
                binder -> {
                  binder.bind(AuthorizerMapper.class).toInstance(AuthTestUtils.TEST_AUTHORIZER_MAPPER);
                  binder.bind(ChatHandlerProvider.class).toInstance(new ChatHandlerProvider());
                  binder.bind(RowIngestionMetersFactory.class).toInstance(ROW_INGESTION_METERS_FACTORY);
                  binder.bind(CoordinatorClient.class).toInstance(COORDINATOR_CLIENT);
                  binder.bind(SegmentCacheManagerFactory.class).toInstance(SegmentCacheManagerFactory.createWithOwnedPool(TestIndex.INDEX_IO, objectMapper));
                  binder.bind(AppenderatorsManager.class).toInstance(APPENDERATORS_MANAGER);
                  binder.bind(OverlordClient.class).toInstance(new NoopOverlordClient());
                }
            )
        )
    );
    objectMapper.setInjectableValues(injectableValues);
    objectMapper.registerSubtypes(new NamedType(ParallelIndexTuningConfig.class, "index_parallel"));
    return objectMapper;
  }

  private void assertQueryToTask(ClientCompactionTaskQuery query, CompactionTask task)
  {
    Assertions.assertEquals(query.getId(), task.getId());
    Assertions.assertEquals(query.getDataSource(), task.getDataSource());
    Assertions.assertTrue(query.getIoConfig().getInputSpec() instanceof ClientCompactionIntervalSpec);
    Assertions.assertTrue(task.getIoConfig().getInputSpec() instanceof CompactionIntervalSpec);
    Assertions.assertEquals(
        query.getIoConfig().getInputSpec().getInterval(),
        ((CompactionIntervalSpec) task.getIoConfig().getInputSpec()).getInterval()
    );
    Assertions.assertEquals(
        ((ClientCompactionIntervalSpec) query.getIoConfig().getInputSpec()).getSha256OfSortedSegmentIds(),
        ((CompactionIntervalSpec) task.getIoConfig().getInputSpec()).getSha256OfSortedSegmentIds()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getMaxRowsInMemory().intValue(),
        task.getTuningConfig().getMaxRowsInMemory()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getMaxBytesInMemory().longValue(),
        task.getTuningConfig().getMaxBytesInMemory()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getSplitHintSpec(),
        task.getTuningConfig().getSplitHintSpec()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getPartitionsSpec(),
        task.getTuningConfig().getPartitionsSpec()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getIndexSpec(),
        task.getTuningConfig().getIndexSpec()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getIndexSpecForIntermediatePersists(),
        task.getTuningConfig().getIndexSpecForIntermediatePersists()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getPushTimeout().longValue(),
        task.getTuningConfig().getPushTimeout()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getSegmentWriteOutMediumFactory(),
        task.getTuningConfig().getSegmentWriteOutMediumFactory()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getMaxNumConcurrentSubTasks().intValue(),
        task.getTuningConfig().getMaxNumConcurrentSubTasks()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getMaxRetry().intValue(),
        task.getTuningConfig().getMaxRetry()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getTaskStatusCheckPeriodMs().longValue(),
        task.getTuningConfig().getTaskStatusCheckPeriodMs()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getChatHandlerTimeout(),
        task.getTuningConfig().getChatHandlerTimeout()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getMaxNumSegmentsToMerge().intValue(),
        task.getTuningConfig().getMaxNumSegmentsToMerge()
    );
    Assertions.assertEquals(
        query.getTuningConfig().getTotalNumMergeTasks().intValue(),
        task.getTuningConfig().getTotalNumMergeTasks()
    );
    Assertions.assertEquals(
        query.getGranularitySpec(),
        task.getGranularitySpec()
    );
    Assertions.assertEquals(
        query.getGranularitySpec().getQueryGranularity(),
        task.getGranularitySpec().getQueryGranularity()
    );
    Assertions.assertEquals(
        query.getGranularitySpec().getSegmentGranularity(),
        task.getGranularitySpec().getSegmentGranularity()
    );
    Assertions.assertEquals(
        query.getGranularitySpec().isRollup(),
        task.getGranularitySpec().isRollup()
    );
    Assertions.assertEquals(
        query.getIoConfig().isDropExisting(),
        task.getIoConfig().isDropExisting()
    );
    Assertions.assertEquals(query.getContext(), task.getContext());
    Assertions.assertEquals(
        query.getDimensionsSpec().getDimensions(),
        task.getDimensionsSpec().getDimensions()
    );
    Assertions.assertEquals(
        query.getTransformSpec(),
        task.getTransformSpec()
    );
    Assertions.assertArrayEquals(
        query.getMetricsSpec(),
        task.getMetricsSpec()
    );
  }

  private ClientCompactionTaskQuery createCompactionTaskQuery(String id, CompactionTransformSpec transformSpec)
  {
    Map<String, Object> context = new HashMap<>();
    context.put("key", "value");
    return new ClientCompactionTaskQuery(
        id,
        "datasource",
        new ClientCompactionIOConfig(
            new ClientCompactionIntervalSpec(Intervals.of("2019/2020"), "testSha256OfSortedSegmentIds"), true
        ),
        new ClientCompactionTaskQueryTuningConfig(
            100,
            new OnheapIncrementalIndex.Spec(true),
            40000,
            2000L,
            30000L,
            SEGMENTS_SPLIT_HINT_SPEC,
            DYNAMIC_PARTITIONS_SPEC,
            INDEX_SPEC,
            INDEX_SPEC_FOR_INTERMEDIATE_PERSISTS,
            2,
            1000L,
            TmpFileSegmentWriteOutMediumFactory.instance(),
            100,
            5,
            1000L,
            new Duration(3000L),
            7,
            1000,
            100,
            2
        ),
        CLIENT_COMPACTION_TASK_GRANULARITY_SPEC,
        new ClientCompactionTaskDimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("ts", "dim"))),
        METRICS_SPEC,
        transformSpec,
        null,
        null,
        null,
        context,
        new ClientCompactionRunnerInfo(CompactionEngine.NATIVE)
    );
  }

  private CompactionTask createCompactionTask(CompactionTransformSpec transformSpec)
  {
    CompactionTask.Builder compactionTaskBuilder = new CompactionTask.Builder(
        "datasource",
        SegmentCacheManagerFactory.createWithOwnedPool(TestIndex.INDEX_IO, MAPPER)
    )
        .inputSpec(new CompactionIntervalSpec(Intervals.of("2019/2020"), "testSha256OfSortedSegmentIds"), true)
        .tuningConfig(
            TuningConfigBuilder
                .forParallelIndexTask()
                .withAppendableIndexSpec(new OnheapIncrementalIndex.Spec(true))
                .withMaxRowsInMemory(40000)
                .withMaxBytesInMemory(2000L)
                .withSplitHintSpec(SEGMENTS_SPLIT_HINT_SPEC)
                .withPartitionsSpec(DYNAMIC_PARTITIONS_SPEC)
                .withIndexSpec(INDEX_SPEC)
                .withIndexSpecForIntermediatePersists(INDEX_SPEC_FOR_INTERMEDIATE_PERSISTS)
                .withMaxPendingPersists(2)
                .withPushTimeout(1000L)
                .withSegmentWriteOutMediumFactory(TmpFileSegmentWriteOutMediumFactory.instance())
                .withMaxNumConcurrentSubTasks(100)
                .withMaxRetry(5)
                .withTaskStatusCheckPeriodMs(1000L)
                .withChatHandlerTimeout(new Duration(3000L))
                .withChatHandlerNumRetries(7)
                .withMaxNumSegmentsToMerge(1000)
                .withTotalNumMergeTasks(100)
                .withMaxColumnsToMerge(2)
                .build()
        )
        .granularitySpec(CLIENT_COMPACTION_TASK_GRANULARITY_SPEC)
        .dimensionsSpec(
            DimensionsSpec.builder()
                          .setDimensions(DimensionsSpec.getDefaultSchemas(ImmutableList.of("ts", "dim")))
                          .setDimensionExclusions(ImmutableList.of("__time", "val"))
                          .build()
        )
        .metricsSpec(METRICS_SPEC)
        .transformSpec(transformSpec)
        .context(ImmutableMap.of("key", "value"));

    return compactionTaskBuilder.build();
  }
}
