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

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.introspect.AnnotationIntrospectorPair;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.coordinator.NoopCoordinatorClient;
import org.apache.druid.client.indexing.ClientCompactionTaskGranularitySpec;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.common.guava.SettableSupplier;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.ClusteredValueGroupsBaseTableProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.RollupTableProjectionSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.GuiceAnnotationIntrospector;
import org.apache.druid.guice.GuiceInjectableValues;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.guice.IndexingServiceTuningConfigModule;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexer.partitions.DimensionRangePartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexing.common.LockGranularity;
import org.apache.druid.indexing.common.SegmentCacheManagerFactory;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.common.TestUtils;
import org.apache.druid.indexing.common.actions.LocalTaskActionClient;
import org.apache.druid.indexing.common.actions.MarkSegmentToUpgradeAction;
import org.apache.druid.indexing.common.actions.RetrieveUsedSegmentsAction;
import org.apache.druid.indexing.common.actions.TaskAction;
import org.apache.druid.indexing.common.actions.TaskActionClient;
import org.apache.druid.indexing.common.actions.TaskActionTestKit;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.indexing.common.config.TaskConfigBuilder;
import org.apache.druid.indexing.common.task.CompactionTask.Builder;
import org.apache.druid.indexing.common.task.CompactionTask.SegmentProvider;
import org.apache.druid.indexing.common.task.IndexTask.IndexTuningConfig;
import org.apache.druid.indexing.common.task.NativeCompactionRunner.PartitionConfigurationManager;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexIOConfig;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexIngestionSpec;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexSupervisorTask;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexTuningConfig;
import org.apache.druid.indexing.input.DruidInputSource;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.granularity.PeriodGranularity;
import org.apache.druid.java.util.common.guava.Comparators;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleMaxAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FloatMinAggregatorFactory;
import org.apache.druid.query.aggregation.LongMaxAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.FloatFirstAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.DoubleLastAggregatorFactory;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.segment.AggregateProjectionMetadata;
import org.apache.druid.segment.AutoTypeColumnSchema;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.IndexMergerV9;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.Metadata;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentUtils;
import org.apache.druid.segment.SimpleQueryableIndex;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.column.BaseColumn;
import org.apache.druid.segment.column.BaseColumnHolder;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.ColumnFormat;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.CompressionFactory.LongEncodingStrategy;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.ListIndexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.indexing.BatchIOConfig;
import org.apache.druid.segment.indexing.CombinedDataSchema;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.indexing.TuningConfig;
import org.apache.druid.segment.join.NoopJoinableFactory;
import org.apache.druid.segment.loading.AcquireMode;
import org.apache.druid.segment.loading.AcquireSegmentAction;
import org.apache.druid.segment.loading.AcquireSegmentResult;
import org.apache.druid.segment.loading.NoopSegmentCacheManager;
import org.apache.druid.segment.loading.SegmentCacheManager;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.segment.projections.AggregateProjectionSchema;
import org.apache.druid.segment.projections.ClusteredValueGroupsBaseTableSchema;
import org.apache.druid.segment.projections.TableClusterGroupSpec;
import org.apache.druid.segment.realtime.ChatHandlerProvider;
import org.apache.druid.segment.realtime.appenderator.AppenderatorsManager;
import org.apache.druid.segment.selector.settable.SettableColumnValueSelector;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.server.coordinator.CompactionConfigValidationResult;
import org.apache.druid.server.lookup.cache.LookupLoadingSpec;
import org.apache.druid.server.security.AuthTestUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentDetail;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@ExtendWith(MockitoExtension.class)
public class CompactionTaskTest
{
  private static final long SEGMENT_SIZE_BYTES = 100;
  private static final int NUM_ROWS_PER_SEGMENT = 10;
  private static final String DATA_SOURCE = "dataSource";
  private static final String TIMESTAMP_COLUMN = "timestamp";
  private static final String MIXED_TYPE_COLUMN = "string_to_double";
  private static final Interval COMPACTION_INTERVAL = Intervals.of("2017-01-01/2017-07-01");
  private static final List<Interval> SEGMENT_INTERVALS = List.of(
      Intervals.of("2017-01-01/2017-02-01"),
      Intervals.of("2017-02-01/2017-03-01"),
      Intervals.of("2017-03-01/2017-04-01"),
      Intervals.of("2017-04-01/2017-05-01"),
      Intervals.of("2017-05-01/2017-06-01"),
      Intervals.of("2017-06-01/2017-07-01"),
      // overlapping intervals
      Intervals.of("2017-06-01/2017-06-02"),
      Intervals.of("2017-06-15/2017-06-16"),
      Intervals.of("2017-06-30/2017-07-01")
  );
  private static final Map<Interval, DimensionSchema> MIXED_TYPE_COLUMN_MAP = new HashMap<>();
  private static final CompactionTask.CompactionTuningConfig TUNING_CONFIG = createTuningConfig();

  private static final TestUtils TEST_UTILS = new TestUtils();
  private static final Map<DataSegment, File> SEGMENT_MAP = new HashMap<>();
  private static final CoordinatorClient COORDINATOR_CLIENT = new TestCoordinatorClient(SEGMENT_MAP);
  private static final ObjectMapper OBJECT_MAPPER = setupInjectablesInObjectMapper(new DefaultObjectMapper());
  private static final String CONFLICTING_SEGMENT_GRANULARITY_FORMAT =
      "Conflicting segment granularities found %s(segmentGranularity) and %s(granularitySpec.segmentGranularity).\n"
      + "Remove `segmentGranularity` and set the `granularitySpec.segmentGranularity` to the expected granularity";

  private static final ServiceMetricEvent.Builder METRIC_BUILDER = new ServiceMetricEvent.Builder();

  private static Map<String, DimensionSchema> DIMENSIONS;
  private static List<AggregatorFactory> AGGREGATORS;
  private static List<DataSegment> SEGMENTS;

  private TaskToolbox toolbox;
  private SegmentCacheManagerFactory segmentCacheManagerFactory;

  @BeforeAll
  public static void setupClass()
  {
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-01-01/2017-02-01"), new StringDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-02-01/2017-03-01"), new StringDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-03-01/2017-04-01"), new StringDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-04-01/2017-05-01"), new StringDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-05-01/2017-06-01"), new DoubleDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-06-01/2017-07-01"), new DoubleDimensionSchema(MIXED_TYPE_COLUMN));

    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-06-01/2017-06-02"), new DoubleDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-06-15/2017-06-16"), new DoubleDimensionSchema(MIXED_TYPE_COLUMN));
    MIXED_TYPE_COLUMN_MAP.put(Intervals.of("2017-06-30/2017-07-01"), new DoubleDimensionSchema(MIXED_TYPE_COLUMN));

    DIMENSIONS = new HashMap<>();
    AGGREGATORS = new ArrayList<>();

    DIMENSIONS.put(ColumnHolder.TIME_COLUMN_NAME, new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME));
    DIMENSIONS.put(TIMESTAMP_COLUMN, new LongDimensionSchema(TIMESTAMP_COLUMN));
    int numUmbrellaIntervals = 6;
    for (int i = 0; i < numUmbrellaIntervals; i++) {
      final StringDimensionSchema schema = new StringDimensionSchema(
          "string_dim_" + i,
          null,
          null
      );
      DIMENSIONS.put(schema.getName(), schema);
    }
    for (int i = 0; i < numUmbrellaIntervals; i++) {
      final LongDimensionSchema schema = new LongDimensionSchema("long_dim_" + i);
      DIMENSIONS.put(schema.getName(), schema);
    }
    for (int i = 0; i < numUmbrellaIntervals; i++) {
      final FloatDimensionSchema schema = new FloatDimensionSchema("float_dim_" + i);
      DIMENSIONS.put(schema.getName(), schema);
    }
    for (int i = 0; i < numUmbrellaIntervals; i++) {
      final DoubleDimensionSchema schema = new DoubleDimensionSchema("double_dim_" + i);
      DIMENSIONS.put(schema.getName(), schema);
    }

    AGGREGATORS.add(new CountAggregatorFactory("agg_0"));
    AGGREGATORS.add(new LongSumAggregatorFactory("agg_1", "long_dim_1"));
    AGGREGATORS.add(new LongMaxAggregatorFactory("agg_2", "long_dim_2"));
    AGGREGATORS.add(new FloatFirstAggregatorFactory("agg_3", "float_dim_3", null));
    AGGREGATORS.add(new DoubleLastAggregatorFactory("agg_4", "double_dim_4", null));

    for (int i = 0; i < SEGMENT_INTERVALS.size(); i++) {
      SEGMENT_MAP.put(
          DataSegment.builder(SegmentId.of(DATA_SOURCE, SEGMENT_INTERVALS.get(i), "version_" + i, 0))
                     .loadSpec(Map.of())
                     .dimensions(findDimensions(i, SEGMENT_INTERVALS.get(i)))
                     .metrics(AGGREGATORS.stream().map(AggregatorFactory::getName).collect(Collectors.toList()))
                     .shardSpec(new NumberedShardSpec(0, 1))
                     .binaryVersion(0)
                     .size(SEGMENT_SIZE_BYTES)
                     .build(),
          new File("file_" + i)
      );
    }
    SEGMENTS = new ArrayList<>(SEGMENT_MAP.keySet());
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
            List.of(
                binder -> {
                  binder.bind(AuthorizerMapper.class).toInstance(AuthTestUtils.TEST_AUTHORIZER_MAPPER);
                  binder.bind(ChatHandlerProvider.class).toInstance(new ChatHandlerProvider());
                  binder.bind(RowIngestionMetersFactory.class).toInstance(TEST_UTILS.getRowIngestionMetersFactory());
                  binder.bind(CoordinatorClient.class).toInstance(COORDINATOR_CLIENT);
                  binder.bind(SegmentCacheManagerFactory.class)
                        .toInstance(SegmentCacheManagerFactory.createWithOwnedPool(TestIndex.INDEX_IO, objectMapper));
                  binder.bind(AppenderatorsManager.class).toInstance(new TestAppenderatorsManager());
                  binder.bind(ExprMacroTable.class).toInstance(TestExprMacroTable.INSTANCE);
                }
            )
        )
    );
    objectMapper.setInjectableValues(injectableValues);
    objectMapper.registerModule(
        new SimpleModule().registerSubtypes(new NamedType(NumberedShardSpec.class, "NumberedShardSpec"))
    );
    objectMapper.registerModules(new IndexingServiceTuningConfigModule().getJacksonModules());
    return objectMapper;
  }

  private static List<String> findDimensions(int startIndex, Interval segmentInterval)
  {
    final List<String> dimensions = new ArrayList<>();
    dimensions.add(TIMESTAMP_COLUMN);
    for (int i = 0; i < 6; i++) {
      int postfix = i + startIndex;
      postfix = postfix % 6;
      dimensions.add("string_dim_" + postfix);
      dimensions.add("long_dim_" + postfix);
      dimensions.add("float_dim_" + postfix);
      dimensions.add("double_dim_" + postfix);
    }
    dimensions.add(MIXED_TYPE_COLUMN_MAP.get(segmentInterval).getName());
    return dimensions;
  }

  /**
   * A clustered base table over two of the columns the test segments carry, so a non-sealed compaction has real
   * undeclared columns to discover.
   */
  private static final ClusteredValueGroupsBaseTableProjectionSpec TENANT_BASE_TABLE =
      ClusteredValueGroupsBaseTableProjectionSpec.builder()
          .columns(
              new StringDimensionSchema("string_dim_0"),
              new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME)
          )
          .clusteringColumns("string_dim_0")
          .build();

  /**
   * A rollup base table over the same two columns, declaring no aggregators of its own so that the ones the segments
   * carry have to be absorbed.
   */
  private static final RollupTableProjectionSpec ROLLUP_BASE_TABLE =
      RollupTableProjectionSpec.builder()
          .groupingColumns(
              new StringDimensionSchema("string_dim_0"),
              new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME)
          )
          .build();

  private static CompactionTask.CompactionTuningConfig createTuningConfig()
  {
    return TuningConfigBuilder.forCompactionTask()
        .withMaxRowsInMemory(500_000)
        .withMaxBytesInMemory(1_000_000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .withPushTimeout(5000L)
        .build();
  }

  @RegisterExtension
  public TaskActionTestKit taskActionTestKit = new TaskActionTestKit();

  private StubServiceEmitter emitter;

  @BeforeEach
  public void setup()
  {
    final TestIndexIO testIndexIO = new TestIndexIO(OBJECT_MAPPER, SEGMENT_MAP);
    emitter = new StubServiceEmitter();
    toolbox = makeTaskToolbox(
        new TestTaskActionClient(new ArrayList<>(SEGMENT_MAP.keySet())),
        testIndexIO,
        SEGMENT_MAP
    );
    segmentCacheManagerFactory = SegmentCacheManagerFactory.createWithOwnedPool(TestIndex.INDEX_IO, OBJECT_MAPPER);
  }

  @Test
  public void testCreateCompactionTaskWithGranularitySpec()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder.tuningConfig(createTuningConfig());
    builder.segmentGranularity(Granularities.HOUR);
    final CompactionTask taskCreatedWithSegmentGranularity = builder.build();

    final Builder builder2 = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder2.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder2.tuningConfig(createTuningConfig());
    builder2.granularitySpec(new ClientCompactionTaskGranularitySpec(Granularities.HOUR, Granularities.DAY, null));
    final CompactionTask taskCreatedWithGranularitySpec = builder2.build();
    Assertions.assertEquals(
        taskCreatedWithGranularitySpec.getSegmentGranularity(),
        taskCreatedWithSegmentGranularity.getSegmentGranularity()
    );
  }

  @Test
  public void testCreateCompactionTaskWithConflictingGranularitySpecAndSegmentGranularityShouldThrowIAE()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder.tuningConfig(createTuningConfig());
    builder.segmentGranularity(Granularities.HOUR);
    builder.granularitySpec(new ClientCompactionTaskGranularitySpec(Granularities.MINUTE, Granularities.DAY, null));
    final IAE exception = Assertions.assertThrows(IAE.class, builder::build);
    Assertions.assertEquals(
        StringUtils.format(
            CONFLICTING_SEGMENT_GRANULARITY_FORMAT,
            Granularities.HOUR,
            Granularities.MINUTE
        ),
        exception.getMessage()
    );
  }

  @Test
  public void testCreateCompactionTaskWithTransformSpec()
  {
    CompactionTransformSpec transformSpec =
        new CompactionTransformSpec(new SelectorDimFilter("dim1", "foo", null), null);
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder.tuningConfig(createTuningConfig());
    builder.transformSpec(transformSpec);
    final CompactionTask taskCreatedWithTransformSpec = builder.build();
    Assertions.assertEquals(
        transformSpec,
        taskCreatedWithTransformSpec.getTransformSpec()
    );
  }

  @Test
  public void testCreateCompactionTaskWithMetricsSpec()
  {
    AggregatorFactory[] aggregatorFactories = new AggregatorFactory[]{new CountAggregatorFactory("cnt")};
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder.tuningConfig(createTuningConfig());
    builder.metricsSpec(aggregatorFactories);
    final CompactionTask taskCreatedWithTransformSpec = builder.build();
    Assertions.assertArrayEquals(
        aggregatorFactories,
        taskCreatedWithTransformSpec.getMetricsSpec()
    );
  }

  @Test
  public void testCreateCompactionTaskWithNullSegmentGranularityInGranularitySpecAndSegmentGranularityShouldSucceed()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder.tuningConfig(createTuningConfig());
    builder.segmentGranularity(Granularities.HOUR);
    builder.granularitySpec(new ClientCompactionTaskGranularitySpec(null, Granularities.DAY, null));
    final IAE exception = Assertions.assertThrows(IAE.class, builder::build);
    Assertions.assertEquals(
        StringUtils.format(
            CONFLICTING_SEGMENT_GRANULARITY_FORMAT,
            Granularities.HOUR,
            null
        ),
        exception.getMessage()
    );
  }

  @Test
  public void testCreateCompactionTaskWithSameGranularitySpecAndSegmentGranularityShouldSucceed()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)));
    builder.tuningConfig(createTuningConfig());
    builder.segmentGranularity(Granularities.HOUR);
    builder.granularitySpec(new ClientCompactionTaskGranularitySpec(Granularities.HOUR, Granularities.DAY, null));
    final CompactionTask taskCreatedWithSegmentGranularity = builder.build();
    Assertions.assertEquals(Granularities.HOUR, taskCreatedWithSegmentGranularity.getSegmentGranularity());
  }

  @Test
  public void testSerdeWithInterval() throws IOException
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    final CompactionTask task = builder
        .inputSpec(
            new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS))
        )
        .tuningConfig(createTuningConfig())
        .context(Map.of("testKey", "testContext"))
        .build();

    final byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(task);
    final CompactionTask fromJson = OBJECT_MAPPER.readValue(bytes, CompactionTask.class);
    assertEquals(task, fromJson);
  }

  @Test
  public void testSerdeWithSegments() throws IOException
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    final CompactionTask task = builder
        .segments(SEGMENTS)
        .tuningConfig(createTuningConfig())
        .context(Map.of("testKey", "testContext"))
        .build();

    final byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(task);
    final CompactionTask fromJson = OBJECT_MAPPER.readValue(bytes, CompactionTask.class);
    assertEquals(task, fromJson);
  }

  @Test
  public void testSerdeWithDimensions() throws IOException
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );

    final CompactionTask task = builder
        .segments(SEGMENTS)
        .dimensionsSpec(
            new DimensionsSpec(
                List.of(
                    new StringDimensionSchema("dim1"),
                    new StringDimensionSchema("dim2"),
                    new StringDimensionSchema("dim3")
                )
            )
        )
        .tuningConfig(createTuningConfig())
        .context(Map.of("testKey", "testVal"))
        .build();

    final byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(task);
    final CompactionTask fromJson = OBJECT_MAPPER.readValue(bytes, CompactionTask.class);
    assertEquals(task, fromJson);
  }

  @Test
  public void testSerdeWithProjections() throws IOException
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    final List<AggregateProjectionSpec> projections = List.of(
        AggregateProjectionSpec.builder("test")
                               .groupingColumns(
                                   new StringDimensionSchema("dim1"),
                                   new StringDimensionSchema("dim2"),
                                   new StringDimensionSchema("dim3")
                               )
                               .aggregators(
                                   new CountAggregatorFactory("count"),
                                   new LongSumAggregatorFactory("sum_long_dim_1", "long_dim_1")
                               )
                               .build()
    );

    final CompactionTask task = builder
        .segments(SEGMENTS)
        .projections(projections)
        .tuningConfig(createTuningConfig())
        .build();

    final byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(task);
    final CompactionTask fromJson = OBJECT_MAPPER.readValue(bytes, CompactionTask.class);
    Assertions.assertEquals(projections, fromJson.getProjections());
    assertEquals(task, fromJson);
  }

  @Test
  public void testSerdeWithOldTuningConfigSuccessfullyDeserializeToNewOne() throws IOException
  {
    final OldCompactionTaskWithAnyTuningConfigType oldTask = new OldCompactionTaskWithAnyTuningConfigType(
        null,
        null,
        DATA_SOURCE,
        null,
        SEGMENTS,
        null,
        null,
        null,
        null,
        null,
        TuningConfigBuilder
            .forIndexTask()
            .withMaxRowsInMemory(500000)
            .withIndexSpec(
                IndexSpec.builder()
                         .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                         .withDimensionCompression(CompressionStrategy.LZ4)
                         .withMetricCompression(CompressionStrategy.LZF)
                         .withLongEncoding(LongEncodingStrategy.LONGS)
                         .build()
            )
            .withForceGuaranteedRollup(true)
            .withReportParseExceptions(false)
            .withPublishTimeout(5000L)
            .build(),
        null,
        toolbox.getJsonMapper(),
        AuthTestUtils.TEST_AUTHORIZER_MAPPER,
        toolbox.getChatHandlerProvider(),
        toolbox.getRowIngestionMetersFactory(),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory,
        toolbox.getAppenderatorsManager()
    );

    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );

    final CompactionTask expectedFromJson = builder
        .segments(SEGMENTS)
        .tuningConfig(CompactionTask.getTuningConfig(oldTask.getTuningConfig()))
        .build();

    final ObjectMapper mapper = new DefaultObjectMapper((DefaultObjectMapper) OBJECT_MAPPER);
    mapper.registerSubtypes(new NamedType(OldCompactionTaskWithAnyTuningConfigType.class, "compact"));
    final byte[] bytes = mapper.writeValueAsBytes(oldTask);
    final CompactionTask fromJson = mapper.readValue(bytes, CompactionTask.class);
    assertEquals(expectedFromJson, fromJson);
  }

  @Test
  public void testInputSourceResources()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    final CompactionTask task = builder
        .inputSpec(
            new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS))
        )
        .tuningConfig(createTuningConfig())
        .context(Map.of("testKey", "testContext"))
        .build();

    Assertions.assertTrue(task.getInputSourceResources().isEmpty());
  }

  @Test
  public void testGetTuningConfigWithIndexTuningConfig()
  {
    IndexTuningConfig indexTuningConfig = TuningConfigBuilder
        .forIndexTask()
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .build();

    CompactionTask.CompactionTuningConfig compactionTuningConfig = TuningConfigBuilder
        .forCompactionTask()
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .build();

    Assertions.assertEquals(compactionTuningConfig, CompactionTask.getTuningConfig(indexTuningConfig));

  }

  @Test
  public void testGetTuningConfigWithParallelIndexTuningConfig()
  {
    ParallelIndexTuningConfig parallelIndexTuningConfig = TuningConfigBuilder
        .forParallelIndexTask()
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .withPushTimeout(5000L)
        .build();

    CompactionTask.CompactionTuningConfig compactionTuningConfig = TuningConfigBuilder
        .forCompactionTask()
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .withPushTimeout(5000L)
        .build();

    Assertions.assertEquals(compactionTuningConfig, CompactionTask.getTuningConfig(parallelIndexTuningConfig));
  }

  private static void assertEquals(CompactionTask expected, CompactionTask actual)
  {
    Assertions.assertEquals(expected.getType(), actual.getType());
    Assertions.assertEquals(expected.getDataSource(), actual.getDataSource());
    Assertions.assertEquals(expected.getIoConfig(), actual.getIoConfig());
    Assertions.assertEquals(expected.getDimensionsSpec(), actual.getDimensionsSpec());
    Assertions.assertArrayEquals(expected.getMetricsSpec(), actual.getMetricsSpec());
    Assertions.assertEquals(expected.getTuningConfig(), actual.getTuningConfig());
    Assertions.assertEquals(expected.getContext(), actual.getContext());
  }

  @Test
  public void testSegmentProviderFindSegmentsWithEmptySegmentsThrowException()
  {
    final SegmentProvider provider = new SegmentProvider(
        "datasource",
        new CompactionIntervalSpec(Intervals.of("2021-01-01/P1D"), null)
    );

    final IllegalStateException exception = Assertions.assertThrows(
        IllegalStateException.class,
        () -> provider.checkSegments(LockGranularity.TIME_CHUNK, List.of())
    );
    Assertions.assertEquals(
        "No segments found for compaction. Please check that datasource name and interval are correct.",
        exception.getMessage()
    );
  }

  @Test
  public void testCreateIngestionSchema() throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithSealedBaseTableSkipsSegmentAnalysis() throws IOException
  {
    // A sealed base table is the complete declaration of the datasource, so the schema is exactly what was declared
    // and the existing segments are never read.
    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            TENANT_BASE_TABLE,
            true,
            false,
            METRIC_BUILDER,
            false
        ).values()
    );

    Assertions.assertEquals(
        ImmutableList.of("string_dim_0", ColumnHolder.TIME_COLUMN_NAME),
        dataSchema.getDimensionsSpec().getDimensionNames()
    );
    Assertions.assertEquals(TENANT_BASE_TABLE, dataSchema.getBaseTable());
  }

  @Test
  public void testAnalyzerAccumulatesProjectionsAcrossSegments()
  {
    // Two segments defining different projections. Taking either segment's set wholesale would silently drop the
    // other's, so compaction would rewrite the data without a projection it had before.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.<Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>>>of(
            segmentWithProjections(Intervals.of("2017-02-01/2017-03-01"), "newer_only"),
            segmentWithProjections(Intervals.of("2017-01-01/2017-02-01"), "older_only")
        ),
        false,
        false,
        true,
        false,
        true,
        false
    );
    analyzer.fetchAndProcessIfNeeded();

    Assertions.assertEquals(
        ImmutableSet.of("newer_only", "older_only"),
        analyzer.getProjections().stream().map(AggregateProjectionSpec::getName).collect(Collectors.toSet())
    );
  }

  @Test
  public void testSegmentProviderRetrievesTheProjectionsAlongWithTheSegments() throws IOException
  {
    // Retrieval strips every detail the caller did not ask for, so a task that reads projections off a segment has to
    // request them. Without that they come back null and compaction cannot tell a datasource that holds projections
    // from one that holds none, which is the whole basis for deciding whether to read the segments.
    final List<DataSegment> storedWithProjections =
        SEGMENTS.stream()
                .map(segment -> segment.withProjections(ImmutableList.of("daily_summary")))
                .collect(Collectors.toList());

    final List<DataSegment> retrieved =
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null))
            .findSegments(new TestTaskActionClient(storedWithProjections));

    Assertions.assertFalse(retrieved.isEmpty());
    for (DataSegment segment : retrieved) {
      Assertions.assertEquals(
          ImmutableList.of("daily_summary"),
          segment.getProjections(),
          segment.getId().toString()
      );
      // and the load spec is still there, since the segments have to be fetchable too
      Assertions.assertNotNull(segment.getLoadSpec(), segment.getId().toString());
    }
  }

  @Test
  public void testAnalyzerReadsSegmentsForProjectionsAlone()
  {
    // A config that declares a dimensionsSpec, a metricsSpec and a granularitySpec but no projections asks only for
    // projections. Without projections counting towards reading the segments, nothing would be read, the analyzer
    // would report none, and compaction would rewrite the segments without the projections they came with.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.of(
            segmentWithProjections(COMPACTION_INTERVAL, "daily_summary")
        ),
        false,
        false,
        false,
        false,
        true,
        false
    );
    analyzer.fetchAndProcessIfNeeded();

    final List<AggregateProjectionSpec> projections = analyzer.getProjections();
    Assertions.assertNotNull(projections, "segments were not read, so their projections would be dropped");
    Assertions.assertEquals(
        ImmutableList.of("daily_summary"),
        projections.stream().map(AggregateProjectionSpec::getName).collect(Collectors.toList())
    );
  }

  @Test
  public void testAnalyzerDoesNotReadSegmentsThatHaveNoProjections()
  {
    // The flip side: the segments say what projections they hold without being opened, so a datasource that has none
    // is not made to pay for a read that could only come back empty.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.<Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>>>of(
            segmentWithProjections(COMPACTION_INTERVAL)
        ),
        false,
        false,
        false,
        false,
        true,
        false
    );
    analyzer.fetchAndProcessIfNeeded();

    Assertions.assertNull(analyzer.getProjections());
  }

  @Test
  public void testAnalyzerPrefersTheNewestDefinitionOfAProjection()
  {
    // Same name in both; the newer segment is visited first and its definition is the one kept, matching how a
    // dimension's schema is resolved across segments.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.<Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>>>of(
            segmentWithProjections(Intervals.of("2017-02-01/2017-03-01"), "shared"),
            segmentWithProjections(Intervals.of("2017-01-01/2017-02-01"), "shared")
        ),
        false,
        false,
        true,
        false,
        true,
        false
    );
    analyzer.fetchAndProcessIfNeeded();

    final List<AggregateProjectionSpec> projections = analyzer.getProjections();
    Assertions.assertEquals(1, projections.size());
    Assertions.assertEquals("shared", projections.get(0).getName());
  }

  @Test
  public void testAnalyzerFindsTheClusteringColumnsOfAClusteredSegment()
  {
    // A clustered segment stores a clustering column once per cluster group as part of the group's value tuple, not
    // as a column, so the group sub-index leaves it out of the dimensions and ordering it advertises and carries it
    // only as a constant column holder. Reading the schema from a group alone would therefore never see 'tenant', and
    // an unsealed compaction would drop it from a layout that no longer declares it.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.<Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>>>of(
            clusteredSegment(COMPACTION_INTERVAL)
        ),
        false,
        false,
        true,
        false,
        false,
        true
    );
    analyzer.fetchAndProcessIfNeeded();

    Assertions.assertEquals(
        ImmutableList.of("tenant", ColumnHolder.TIME_COLUMN_NAME, "value"),
        analyzer.getDimensionsSpec()
                .getDimensions()
                .stream()
                .map(DimensionSchema::getName)
                .collect(Collectors.toList())
    );
    // 'value' is multi-valued in the group; 'tenant' is one value for the whole group, so it never is.
    Assertions.assertEquals(ImmutableSet.of("value"), analyzer.getMultiValuedDimensions());
  }

  @Test
  public void testAnalyzerSkipsDeclaredMetricsWhoseTypeChanged()
  {
    // 'total' was longSum when the older segment was written and doubleSum when the newer one was, because the
    // declaration changed in between. Merging the two is impossible, but it is also pointless: the declaration is
    // what the compacted segments will use, so the name is dropped before the merge instead of blowing it up.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.<Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>>>of(
            segmentWithAggregators(
                Intervals.of("2017-02-01/2017-03-01"),
                new DoubleSumAggregatorFactory("total", "total"),
                new LongSumAggregatorFactory("hits", "hits")
            ),
            segmentWithAggregators(
                Intervals.of("2017-01-01/2017-02-01"),
                new LongSumAggregatorFactory("total", "total"),
                new LongSumAggregatorFactory("hits", "hits")
            )
        ),
        false,
        false,
        false,
        true,
        false,
        false
    );
    analyzer.fetchAndProcessIfNeeded();

    // Only the undeclared 'hits' comes back, and the irreconcilable 'total' is simply absent.
    Assertions.assertEquals(
        ImmutableList.of("hits"),
        Arrays.stream(analyzer.getMetricsSpec(Set.of("total")))
              .map(AggregatorFactory::getName)
              .collect(Collectors.toList())
    );
  }

  @Test
  public void testAnalyzerStillFailsOnUndeclaredMetricsWhoseTypeChanged()
  {
    // The same segments, with nothing declared: an undeclared name has no replacement waiting for it, so there is
    // still no answer to give and the merge failure stands.
    final CompactionTask.ExistingSegmentAnalyzer analyzer = new CompactionTask.ExistingSegmentAnalyzer(
        ImmutableList.<Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>>>of(
            segmentWithAggregators(
                Intervals.of("2017-02-01/2017-03-01"),
                new DoubleSumAggregatorFactory("total", "total")
            ),
            segmentWithAggregators(
                Intervals.of("2017-01-01/2017-02-01"),
                new LongSumAggregatorFactory("total", "total")
            )
        ),
        false,
        false,
        false,
        true,
        false,
        false
    );
    analyzer.fetchAndProcessIfNeeded();

    Assertions.assertThrows(ISE.class, analyzer::getMetricsSpec);
  }

  @Test
  public void testCreateIngestionSchemaWithSealedBaseTableDeclaresNoMultiValuedDimensionsWhenRangePartitioning()
      throws IOException
  {
    // MSQ cannot range partition over a multi-valued column, and only the segments know which columns are. A sealed
    // table answers from its declaration instead of reading them: every declared string column holds one value per
    // row. If the data disagrees the shuffle finds out and the task fails there.
    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            TENANT_BASE_TABLE,
            true,
            true,
            METRIC_BUILDER,
            true
        ).values()
    );

    // Empty, not null: null would mean "unknown", which makes the runner treat every string column as possibly
    // multi-valued and wrap it as an array.
    Assertions.assertEquals(Set.of(), ((CombinedDataSchema) dataSchema).getMultiValuedDimensions());
    Assertions.assertEquals(
        ImmutableList.of("string_dim_0", ColumnHolder.TIME_COLUMN_NAME),
        dataSchema.getDimensionsSpec().getDimensionNames()
    );
  }

  @Test
  public void testCreateIngestionSchemaWithSealedBaseTableSkipsAnalysisWithoutRangePartitioning() throws IOException
  {
    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            TENANT_BASE_TABLE,
            true,
            false,
            METRIC_BUILDER,
            true
        ).values()
    );

    Assertions.assertEquals(Set.of(), ((CombinedDataSchema) dataSchema).getMultiValuedDimensions());
  }

  @Test
  public void testCreateIngestionSchemaWithSealedRollupBaseTableSkipsAnalysisWithoutRangePartitioning()
      throws IOException
  {
    // A rollup layout groups by its string columns, and grouping by a real multi-valued one needs it converted to an
    // array first. A sealed table declares that none of them are, rather than fetching every segment on every run to
    // find out, so nothing is converted. A table whose data disagrees fails at the groupBy.
    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            ROLLUP_BASE_TABLE,
            true,
            false,
            METRIC_BUILDER,
            true
        ).values()
    );

    Assertions.assertEquals(Set.of(), ((CombinedDataSchema) dataSchema).getMultiValuedDimensions());
  }

  @Test
  public void testCreateIngestionSchemaWithUnsealedBaseTableAnalyzesMultiValuedDimensions() throws IOException
  {
    // A rollup base table partitioned dynamically: nothing here is range partitioned, but the task still asked which
    // columns are multi-valued, and a rollup runner that is not told assumes every string column might be and groups
    // them all as arrays. A non-sealed table is reading its segments anyway, so the real answer is free.
    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            ROLLUP_BASE_TABLE,
            false,
            false,
            METRIC_BUILDER,
            true
        ).values()
    );

    Assertions.assertNotNull(((CombinedDataSchema) dataSchema).getMultiValuedDimensions());
  }

  @Test
  public void testCreateIngestionSchemaWithUnsealedBaseTableRejectsSegmentMetrics()
  {
    // The segments store metric columns, but a clustered base table has nowhere to keep them. Dropping them would
    // delete data the table never said it did not want, so the task refuses instead.
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            TENANT_BASE_TABLE,
            false,
            false,
            METRIC_BUILDER,
            false
        )
    );
    Assertions.assertTrue(e.getMessage().contains("agg_0"), e.getMessage());
    Assertions.assertTrue(e.getMessage().contains("neither declares them nor"), e.getMessage());
  }

  @Test
  public void testCreateIngestionSchemaWithUnsealedRollupBaseTableDoesNotAbsorbAColumnItDeclaresAsAMetric()
      throws IOException
  {
    // 'long_dim_1' is an ordinary column in the segments and a metric column in the declaration. Only the grouping
    // columns appear in a rollup layout's dimensionsSpec, so without counting the aggregators as declared columns it
    // would be appended as another grouping column and then collide with the aggregator of the same name.
    final RollupTableProjectionSpec declaresADimensionAsAMetric =
        RollupTableProjectionSpec.builder()
            .groupingColumns(
                new StringDimensionSchema("string_dim_0"),
                new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME)
            )
            .aggregators(new LongSumAggregatorFactory("long_dim_1", "long_dim_1"))
            .build();

    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            declaresADimensionAsAMetric,
            false,
            false,
            METRIC_BUILDER,
            false
        ).values()
    );

    // It stays the metric the table declared, and is not also a dimension.
    Assertions.assertTrue(
        Arrays.stream(dataSchema.getAggregators())
              .anyMatch(aggregator -> "long_dim_1".equals(aggregator.getName()))
    );
    Assertions.assertFalse(dataSchema.getDimensionsSpec().getDimensionNames().contains("long_dim_1"));
  }

  @Test
  public void testCreateIngestionSchemaWithUnsealedBaseTableAbsorbsSegmentMetricsItDeclaresAsColumns()
      throws IOException
  {
    // A non-rollup layout has no metric columns, but it does declare every name the segments store a metric under.
    // Those are not homeless: compaction writes each one into the ordinary column the table declares for it, which
    // is what sealing the table would have done anyway.
    final ClusteredValueGroupsBaseTableProjectionSpec declaresTheMetrics =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
            .columns(
                ImmutableList.<DimensionSchema>builder()
                    .add(new StringDimensionSchema("string_dim_0"))
                    .add(new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME))
                    .addAll(
                        AGGREGATORS.stream()
                                   .map(aggregator -> new DoubleDimensionSchema(aggregator.getName()))
                                   .collect(Collectors.toList())
                    )
                    .build()
            )
            .clusteringColumns("string_dim_0")
            .build();

    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            declaresTheMetrics,
            false,
            false,
            METRIC_BUILDER,
            false
        ).values()
    );

    // They are stored as the declared columns, not as metrics: the layout has none.
    final List<String> dimensions = dataSchema.getDimensionsSpec().getDimensionNames();
    for (AggregatorFactory aggregator : AGGREGATORS) {
      Assertions.assertTrue(dimensions.contains(aggregator.getName()), aggregator.getName());
    }
    Assertions.assertEquals(0, dataSchema.getAggregators().length);
  }

  @Test
  public void testCreateIngestionSchemaWithUnsealedRollupBaseTableAbsorbsColumnsAndMetrics() throws IOException
  {
    // A rollup base table can store metrics, so a partial declaration absorbs both the undeclared dimensions and the
    // undeclared aggregators rather than refusing or silently dropping them.
    final DataSchema dataSchema = Iterables.getOnlyElement(
        CompactionTask.createInputDataSchemas(
            toolbox,
            LockGranularity.TIME_CHUNK,
            new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
            null,
            null,
            null,
            new ClientCompactionTaskGranularitySpec(Granularities.MONTH, null, null),
            null,
            ROLLUP_BASE_TABLE,
            false,
            false,
            METRIC_BUILDER,
            false
        ).values()
    );

    final List<String> dimensions = dataSchema.getDimensionsSpec().getDimensionNames();
    // The declared grouping shape is untouched and leads.
    Assertions.assertEquals(
        ImmutableList.of("string_dim_0", ColumnHolder.TIME_COLUMN_NAME),
        dimensions.subList(0, 2)
    );
    // Every other dimension of the existing segments came along, each exactly once.
    for (String dimension : findDimensions(0, SEGMENT_INTERVALS.get(0))) {
      Assertions.assertTrue(dimensions.contains(dimension), dimension);
    }
    Assertions.assertEquals(new HashSet<>(dimensions).size(), dimensions.size(), dimensions.toString());
    // And so did the metric columns, which the clustered layout above has no room for.
    final List<String> metricNames = Arrays.stream(dataSchema.getAggregators())
                                           .map(AggregatorFactory::getName)
                                           .collect(Collectors.toList());
    Assertions.assertEquals(
        AGGREGATORS.stream().map(AggregatorFactory::getName).collect(Collectors.toList()),
        metricNames
    );
  }

  @Test
  public void testCreateIngestionSchemaWithTargetPartitionSize() throws IOException
  {
    final CompactionTask.CompactionTuningConfig tuningConfig = TuningConfigBuilder
        .forCompactionTask()
        .withTargetPartitionSize(100000)
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .withMaxNumConcurrentSubTasks(10)
        .build();

    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(tuningConfig),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        tuningConfig,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithMaxTotalRows() throws IOException
  {
    final CompactionTask.CompactionTuningConfig tuningConfig = TuningConfigBuilder
        .forCompactionTask()
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withMaxTotalRows(1000000L)
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(false)
        .withReportParseExceptions(false)
        .withPushTimeout(5000L)
        .build();

    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(tuningConfig),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        tuningConfig,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithNumShards() throws IOException
  {
    final CompactionTask.CompactionTuningConfig tuningConfig = TuningConfigBuilder
        .forCompactionTask()
        .withMaxRowsInMemory(500000)
        .withMaxBytesInMemory(1000000L)
        .withPartitionsSpec(new HashedPartitionsSpec(null, 3, null))
        .withIndexSpec(
            IndexSpec.builder()
                     .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                     .withDimensionCompression(CompressionStrategy.LZ4)
                     .withMetricCompression(CompressionStrategy.LZF)
                     .withLongEncoding(LongEncodingStrategy.LONGS)
                     .build()
        )
        .withForceGuaranteedRollup(true)
        .withReportParseExceptions(false)
        .withPushTimeout(5000L)
        .withMaxNumConcurrentSubTasks(10)
        .build();

    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(tuningConfig),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );
    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        tuningConfig,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithCustomDimensionsSpec() throws IOException
  {
    final DimensionsSpec customSpec = new DimensionsSpec(
        Lists.newArrayList(
            new LongDimensionSchema("timestamp"),
            new StringDimensionSchema("string_dim_0"),
            new StringDimensionSchema("string_dim_1"),
            new StringDimensionSchema("string_dim_2"),
            new StringDimensionSchema("string_dim_3"),
            new StringDimensionSchema("string_dim_4"),
            new LongDimensionSchema("long_dim_0"),
            new LongDimensionSchema("long_dim_1"),
            new LongDimensionSchema("long_dim_2"),
            new LongDimensionSchema("long_dim_3"),
            new LongDimensionSchema("long_dim_4"),
            new FloatDimensionSchema("float_dim_0"),
            new FloatDimensionSchema("float_dim_1"),
            new FloatDimensionSchema("float_dim_2"),
            new FloatDimensionSchema("float_dim_3"),
            new FloatDimensionSchema("float_dim_4"),
            new DoubleDimensionSchema("double_dim_0"),
            new DoubleDimensionSchema("double_dim_1"),
            new DoubleDimensionSchema("double_dim_2"),
            new DoubleDimensionSchema("double_dim_3"),
            new DoubleDimensionSchema("double_dim_4"),
            new StringDimensionSchema(MIXED_TYPE_COLUMN)
        )
    );

    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        customSpec,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    final List<DimensionsSpec> dimensionsSpecs = new ArrayList<>(6);
    IntStream.range(0, 6).forEach(i -> dimensionsSpecs.add(customSpec));
    assertIngestionSchema(
        ingestionSpecs,
        dimensionsSpecs,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithCustomMetricsSpec() throws IOException
  {
    final AggregatorFactory[] customMetricsSpec = new AggregatorFactory[]{
        new CountAggregatorFactory("custom_count"),
        new LongSumAggregatorFactory("custom_long_sum", "agg_1"),
        new FloatMinAggregatorFactory("custom_float_min", "agg_3"),
        new DoubleMaxAggregatorFactory("custom_double_max", "agg_4")
    };

    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        customMetricsSpec,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        Arrays.asList(customMetricsSpec),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithCustomSegments() throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testCreateIngestionSchemaWithDifferentSegmentSet() throws IOException
  {
    final List<DataSegment> segments = new ArrayList<>(SEGMENTS);
    Collections.sort(segments);
    // Remove one segment in the middle
    segments.remove(segments.size() / 2);
    final IllegalStateException exception = Assertions.assertThrows(
        IllegalStateException.class,
        () -> {
          final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
              toolbox,
              LockGranularity.TIME_CHUNK,
              new SegmentProvider(DATA_SOURCE, SpecificSegmentsSpec.fromSegments(segments)),
              null,
              null,
              null,
              null,
              null,
              null,
              true,
              false,
              METRIC_BUILDER,
              false
          );

          NativeCompactionRunner.createIngestionSpecs(
              inputSchemas,
              toolbox,
              new CompactionIOConfig(null, false, null),
              new PartitionConfigurationManager(TUNING_CONFIG),
              COORDINATOR_CLIENT,
              segmentCacheManagerFactory
          );
        }
    );
    Assertions.assertTrue(exception.getMessage().contains("are different from the current used segments"));
  }

  @Test
  public void testMissingMetadata() throws IOException
  {
    final TestIndexIO indexIO = (TestIndexIO) toolbox.getIndexIO();
    indexIO.removeMetadata(Iterables.getFirst(indexIO.getQueryableIndexMap().keySet(), null));
    final RuntimeException exception = Assertions.assertThrows(
        RuntimeException.class,
        () -> {
          final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
              toolbox,
              LockGranularity.TIME_CHUNK,
              new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
              null,
              null,
              null,
              null,
              null,
              null,
              true,
              false,
              METRIC_BUILDER,
              false
          );

          NativeCompactionRunner.createIngestionSpecs(
              inputSchemas,
              toolbox,
              new CompactionIOConfig(null, false, null),
              new PartitionConfigurationManager(TUNING_CONFIG),
              COORDINATOR_CLIENT,
              segmentCacheManagerFactory
          );
        }
    );
    Assertions.assertTrue(exception.getMessage().startsWith("Index metadata doesn't exist for segment"));
  }

  @Test
  public void testEmptyInterval()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );

    final IllegalArgumentException exception = Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> builder.interval(Intervals.of("2000-01-01/2000-01-01")).build()
    );
    Assertions.assertTrue(exception.getMessage().contains("must specify a nonempty interval"));
  }

  @Test
  public void testSegmentGranularityAndNullQueryGranularity() throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(new PeriodGranularity(Period.months(3), null, null), null, null),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );
    final List<DimensionsSpec> expectedDimensionsSpec = List.of(
        new DimensionsSpec(getDimensionSchema(new DoubleDimensionSchema("string_to_double")))
    );

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(1, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        Collections.singletonList(COMPACTION_INTERVAL),
        new PeriodGranularity(Period.months(3), null, null),
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testQueryGranularityAndNullSegmentGranularity() throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(null, new PeriodGranularity(Period.months(3), null, null), null),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );
    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );
    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        new PeriodGranularity(Period.months(3), null, null),
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testQueryGranularityAndSegmentGranularityNonNull() throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(
            new PeriodGranularity(Period.months(3), null, null),
            new PeriodGranularity(Period.months(3), null, null),
            null
        ),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );


    final List<DimensionsSpec> expectedDimensionsSpec = List.of(
        new DimensionsSpec(getDimensionSchema(new DoubleDimensionSchema("string_to_double")))
    );

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(1, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        Collections.singletonList(COMPACTION_INTERVAL),
        new PeriodGranularity(Period.months(3), null, null),
        new PeriodGranularity(Period.months(3), null, null),
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
    emitter.verifyEmitted("compact/segmentAnalyzer/fetchAndProcessMillis", 1);
  }

  @Test
  public void testNullGranularitySpec() throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );


    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testGranularitySpecWithNullQueryGranularityAndNullSegmentGranularity()
      throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(null, null, null),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );


    final List<DimensionsSpec> expectedDimensionsSpec = getExpectedDimensionsSpecForAutoGeneration();

    ingestionSpecs.sort(
        (s1, s2) -> Comparators.intervalsByStartThenEnd().compare(
            s1.getDataSchema().getGranularitySpec().inputIntervals().get(0),
            s2.getDataSchema().getGranularitySpec().inputIntervals().get(0)
        )
    );
    Assertions.assertEquals(6, ingestionSpecs.size());
    assertIngestionSchema(
        ingestionSpecs,
        expectedDimensionsSpec,
        AGGREGATORS.stream().map(AggregatorFactory::getCombiningFactory).collect(Collectors.toList()),
        SEGMENT_INTERVALS,
        Granularities.MONTH,
        Granularities.NONE,
        BatchIOConfig.DEFAULT_DROP_EXISTING
    );
  }

  @Test
  public void testGranularitySpecWithNotNullRollup()
      throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(null, null, true),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    Assertions.assertEquals(6, ingestionSpecs.size());
    for (ParallelIndexIngestionSpec indexIngestionSpec : ingestionSpecs) {
      Assertions.assertTrue(indexIngestionSpec.getDataSchema().getGranularitySpec().isRollup());
    }
  }

  @Test
  public void testGranularitySpecWithNullRollup()
      throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(null, null, null),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        false
    );

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        inputSchemas,
        toolbox,
        new CompactionIOConfig(null, false, null),
        new PartitionConfigurationManager(TUNING_CONFIG),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );


    Assertions.assertEquals(6, ingestionSpecs.size());
    for (ParallelIndexIngestionSpec indexIngestionSpec : ingestionSpecs) {
      //Expect false since rollup value in metadata of existing segments are null
      Assertions.assertFalse(indexIngestionSpec.getDataSchema().getGranularitySpec().isRollup());
    }
  }

  @Test
  public void testMultiValuedDimensionsProcessing()
      throws IOException
  {
    final Map<QuerySegmentSpec, DataSchema> inputSchemas = CompactionTask.createInputDataSchemas(
        toolbox,
        LockGranularity.TIME_CHUNK,
        new SegmentProvider(DATA_SOURCE, new CompactionIntervalSpec(COMPACTION_INTERVAL, null)),
        null,
        null,
        null,
        new ClientCompactionTaskGranularitySpec(null, null, null),
        null,
        null,
        true,
        false,
        METRIC_BUILDER,
        true
    );
    for (DataSchema dataSchema : inputSchemas.values()) {
      Assertions.assertTrue(dataSchema instanceof CombinedDataSchema);
      Assertions.assertTrue(((CombinedDataSchema) dataSchema).getMultiValuedDimensions().isEmpty());
    }
  }

  @Test
  public void testMSQRollupWithNoDimensionsSpecNeedsMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());
    final CompactionTask compactionTask = builder.build();
    // granularitySpec=null should assume a possible rollup
    Assertions.assertTrue(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQRangePartitionWithNoDimensionsSpecNeedsMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());
    builder.tuningConfig(TuningConfigBuilder.forCompactionTask()
                                            .withForceGuaranteedRollup(true)
                                            .withPartitionsSpec(
                                                new DimensionRangePartitionsSpec(
                                                    3,
                                                    null,
                                                    List.of(
                                                        "string_dim_1"),
                                                    false
                                                ))
                                            .build());
    final CompactionTask compactionTask = builder.build();
    Assertions.assertTrue(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQRollupOnStringNeedsMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());
    builder.granularitySpec(new ClientCompactionTaskGranularitySpec(null, null, true));

    DimensionSchema stringDim = new StringDimensionSchema("string_dim_1", null, null);
    builder.dimensionsSpec(new DimensionsSpec(List.of(stringDim)));
    final CompactionTask compactionTask = builder.build();
    // A string dimension with rollup=true should need MVD info
    Assertions.assertTrue(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQRangePartitionOnStringNeedsMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());

    DimensionSchema stringDim = new StringDimensionSchema("string_dim_1", null, null);
    builder.tuningConfig(TuningConfigBuilder.forCompactionTask()
                                            .withForceGuaranteedRollup(true)
                                            .withPartitionsSpec(
                                                new DimensionRangePartitionsSpec(
                                                    3,
                                                    null,
                                                    List.of(
                                                        stringDim.getName()),
                                                    false
                                                ))
                                            .build());
    builder.dimensionsSpec(new DimensionsSpec(List.of(stringDim)));
    CompactionTask compactionTask = builder.build();
    Assertions.assertTrue(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQClusteredBaseTableDoesNotNeedMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());
    builder.baseTable(TENANT_BASE_TABLE);
    final CompactionTask compactionTask = builder.build();
    // A base table spec says outright whether the layout rolls up, so a clustered one needs no segment analysis to
    // rule out grouping, where a null granularitySpec would have had to assume a possible rollup.
    Assertions.assertFalse(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQRollupBaseTableOnStringNeedsMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());
    builder.baseTable(ROLLUP_BASE_TABLE);
    final CompactionTask compactionTask = builder.build();
    // A rollup layout groups, and one of its declared grouping columns is a string, which can hold multiple values.
    Assertions.assertTrue(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQRollupBaseTableOnNonStringDoesNotNeedMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());
    builder.baseTable(
        RollupTableProjectionSpec.builder()
            .groupingColumns(
                new LongDimensionSchema("long_dim_0"),
                new LongDimensionSchema(ColumnHolder.TIME_COLUMN_NAME)
            )
            .build()
    );
    final CompactionTask compactionTask = builder.build();
    // Grouping only by columns that cannot hold multiple values, so there is nothing a download could discover.
    Assertions.assertFalse(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testMSQRangePartitionOnAutoStringDoesNotNeedMVDInfo()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    builder.inputSpec(new CompactionIntervalSpec(COMPACTION_INTERVAL, SegmentUtils.hashIds(SEGMENTS)), true);
    builder.compactionRunner(new TestMSQCompactionRunner());

    DimensionSchema stringDim = new AutoTypeColumnSchema("string_dim_1", ColumnType.STRING, null);
    builder.tuningConfig(TuningConfigBuilder.forCompactionTask()
                                            .withForceGuaranteedRollup(true)
                                            .withPartitionsSpec(
                                                new DimensionRangePartitionsSpec(
                                                    3,
                                                    null,
                                                    List.of(stringDim.getName()),
                                                    false
                                                )
                                            )
                                            .build());
    builder.dimensionsSpec(new DimensionsSpec(List.of(stringDim)));
    CompactionTask compactionTask = builder.build();
    Assertions.assertFalse(compactionTask.identifyMultiValuedDimensions());
  }

  @Test
  public void testChooseFinestGranularityWithNulls()
  {
    List<Granularity> input = Arrays.asList(
        Granularities.DAY,
        Granularities.SECOND,
        Granularities.MINUTE,
        Granularities.SIX_HOUR,
        Granularities.EIGHT_HOUR,
        Granularities.DAY,
        null,
        Granularities.ALL,
        Granularities.MINUTE
    );
    Assertions.assertEquals(Granularities.SECOND, chooseFinestGranularityHelper(input));
  }

  @Test
  public void testChooseFinestGranularityNone()
  {
    List<Granularity> input = List.of(
        Granularities.DAY,
        Granularities.SECOND,
        Granularities.MINUTE,
        Granularities.SIX_HOUR,
        Granularities.EIGHT_HOUR,
        Granularities.NONE,
        Granularities.DAY,
        Granularities.NONE,
        Granularities.MINUTE
    );
    Assertions.assertEquals(Granularities.NONE, chooseFinestGranularityHelper(input));
  }

  @Test
  public void testChooseFinestGranularityAllNulls()
  {
    List<Granularity> input = Arrays.asList(
        null,
        null,
        null,
        null
    );
    Assertions.assertNull(chooseFinestGranularityHelper(input));
  }

  @Test
  public void testGetDefaultLookupLoadingSpec()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    final CompactionTask task = builder
        .interval(Intervals.of("2000-01-01/2000-01-02"))
        .build();
    Assertions.assertEquals(LookupLoadingSpec.NONE, task.getLookupLoadingSpec());
  }

  @Test
  public void testGetDefaultLookupLoadingSpecWithTransformSpec()
  {
    final Builder builder = new Builder(
        DATA_SOURCE,
        segmentCacheManagerFactory
    );
    final CompactionTask task = builder
        .interval(Intervals.of("2000-01-01/2000-01-02"))
        .transformSpec(new CompactionTransformSpec(new SelectorDimFilter("dim1", "foo", null), null))
        .build();
    Assertions.assertEquals(LookupLoadingSpec.ALL, task.getLookupLoadingSpec());
  }

  private Granularity chooseFinestGranularityHelper(List<Granularity> granularities)
  {
    SettableSupplier<Granularity> queryGranularity = new SettableSupplier<>();
    for (Granularity current : granularities) {
      queryGranularity.set(CompactionTask.ExistingSegmentAnalyzer.compareWithCurrent(queryGranularity.get(), current));
    }
    return queryGranularity.get();
  }


  private static List<DimensionsSpec> getExpectedDimensionsSpecForAutoGeneration()
  {
    return List.of(
        new DimensionsSpec(getDimensionSchema(new StringDimensionSchema("string_to_double", DimensionSchema.MultiValueHandling.ARRAY, null))),
        new DimensionsSpec(getDimensionSchema(new StringDimensionSchema("string_to_double", DimensionSchema.MultiValueHandling.ARRAY, null))),
        new DimensionsSpec(getDimensionSchema(new StringDimensionSchema("string_to_double", DimensionSchema.MultiValueHandling.ARRAY, null))),
        new DimensionsSpec(getDimensionSchema(new StringDimensionSchema("string_to_double", DimensionSchema.MultiValueHandling.ARRAY, null))),
        new DimensionsSpec(getDimensionSchema(new DoubleDimensionSchema("string_to_double"))),
        new DimensionsSpec(getDimensionSchema(new DoubleDimensionSchema("string_to_double")))
    );
  }

  private static List<DimensionSchema> getDimensionSchema(DimensionSchema mixedTypeColumn)
  {
    return Lists.newArrayList(
        new LongDimensionSchema("timestamp"),
        new StringDimensionSchema("string_dim_4", DimensionSchema.MultiValueHandling.ARRAY, null),
        new LongDimensionSchema("long_dim_4"),
        new FloatDimensionSchema("float_dim_4"),
        new DoubleDimensionSchema("double_dim_4"),
        new StringDimensionSchema("string_dim_0", DimensionSchema.MultiValueHandling.ARRAY, null),
        new LongDimensionSchema("long_dim_0"),
        new FloatDimensionSchema("float_dim_0"),
        new DoubleDimensionSchema("double_dim_0"),
        new StringDimensionSchema("string_dim_1", DimensionSchema.MultiValueHandling.ARRAY, null),
        new LongDimensionSchema("long_dim_1"),
        new FloatDimensionSchema("float_dim_1"),
        new DoubleDimensionSchema("double_dim_1"),
        new StringDimensionSchema("string_dim_2", DimensionSchema.MultiValueHandling.ARRAY, null),
        new LongDimensionSchema("long_dim_2"),
        new FloatDimensionSchema("float_dim_2"),
        new DoubleDimensionSchema("double_dim_2"),
        new StringDimensionSchema("string_dim_3", DimensionSchema.MultiValueHandling.ARRAY, null),
        new LongDimensionSchema("long_dim_3"),
        new FloatDimensionSchema("float_dim_3"),
        new DoubleDimensionSchema("double_dim_3"),
        new StringDimensionSchema("string_dim_5", DimensionSchema.MultiValueHandling.ARRAY, null),
        new LongDimensionSchema("long_dim_5"),
        new FloatDimensionSchema("float_dim_5"),
        new DoubleDimensionSchema("double_dim_5"),
        mixedTypeColumn
    );
  }

  private void assertIngestionSchema(
      List<ParallelIndexIngestionSpec> ingestionSchemas,
      List<DimensionsSpec> expectedDimensionsSpecs,
      List<AggregatorFactory> expectedMetricsSpec,
      List<Interval> expectedSegmentIntervals,
      Granularity expectedSegmentGranularity,
      Granularity expectedQueryGranularity,
      boolean expectedDropExisting
  )
  {
    assertIngestionSchema(
        ingestionSchemas,
        expectedDimensionsSpecs,
        expectedMetricsSpec,
        expectedSegmentIntervals,
        TuningConfigBuilder
            .forCompactionTask()
            .withMaxRowsInMemory(500000)
            .withMaxBytesInMemory(1000000L)
            .withMaxTotalRows(Long.MAX_VALUE)
            .withPartitionsSpec(new HashedPartitionsSpec(5000000, null, null))
            .withIndexSpec(
                IndexSpec.builder()
                         .withBitmapSerdeFactory(RoaringBitmapSerdeFactory.getInstance())
                         .withDimensionCompression(CompressionStrategy.LZ4)
                         .withMetricCompression(CompressionStrategy.LZF)
                         .withLongEncoding(LongEncodingStrategy.LONGS)
                         .build()
            )
            .withForceGuaranteedRollup(true)
            .withReportParseExceptions(false)
            .withPushTimeout(5000L)
            .build(),
        expectedSegmentGranularity,
        expectedQueryGranularity,
        expectedDropExisting
    );
  }

  private void assertIngestionSchema(
      List<ParallelIndexIngestionSpec> ingestionSchemas,
      List<DimensionsSpec> expectedDimensionsSpecs,
      List<AggregatorFactory> expectedMetricsSpec,
      List<Interval> expectedSegmentIntervals,
      CompactionTask.CompactionTuningConfig expectedTuningConfig,
      Granularity expectedSegmentGranularity,
      Granularity expectedQueryGranularity,
      boolean expectedDropExisting
  )
  {
    Preconditions.checkArgument(
        ingestionSchemas.size() == expectedDimensionsSpecs.size(),
        "ingesionSchemas.size()[%s] should be same with expectedDimensionsSpecs.size()[%s]",
        ingestionSchemas.size(),
        expectedDimensionsSpecs.size()
    );

    for (int i = 0; i < ingestionSchemas.size(); i++) {
      final ParallelIndexIngestionSpec ingestionSchema = ingestionSchemas.get(i);
      final DimensionsSpec expectedDimensionsSpec = expectedDimensionsSpecs.get(i);

      // assert dataSchema
      final DataSchema dataSchema = ingestionSchema.getDataSchema();
      Assertions.assertEquals(DATA_SOURCE, dataSchema.getDataSource());

      Assertions.assertEquals(
          new TimestampSpec(ColumnHolder.TIME_COLUMN_NAME, "millis", null),
          dataSchema.getTimestampSpec()
      );

      Assertions.assertEquals(
          new HashSet<>(expectedDimensionsSpec.getDimensions()),
          new HashSet<>(dataSchema.getDimensionsSpec().getDimensions())
      );

      // metrics
      Assertions.assertEquals(expectedMetricsSpec, Arrays.asList(dataSchema.getAggregators()));
      Assertions.assertEquals(
          new UniformGranularitySpec(
              expectedSegmentGranularity,
              expectedQueryGranularity,
              false,
              Collections.singletonList(expectedSegmentIntervals.get(i))
          ),
          dataSchema.getGranularitySpec()
      );

      // assert ioConfig
      final ParallelIndexIOConfig ioConfig = ingestionSchema.getIOConfig();
      Assertions.assertFalse(ioConfig.isAppendToExisting());
      Assertions.assertEquals(
          expectedDropExisting,
          ioConfig.isDropExisting()
      );
      final InputSource inputSource = ioConfig.getInputSource();
      Assertions.assertTrue(inputSource instanceof DruidInputSource);
      final DruidInputSource druidInputSource = (DruidInputSource) inputSource;
      Assertions.assertEquals(DATA_SOURCE, druidInputSource.getDataSource());
      Assertions.assertEquals(expectedSegmentIntervals.get(i), druidInputSource.getInterval());
      Assertions.assertNull(druidInputSource.getDimFilter());

      // assert tuningConfig
      Assertions.assertEquals(expectedTuningConfig, ingestionSchema.getTuningConfig());
    }
  }

  private static class TestCoordinatorClient extends NoopCoordinatorClient
  {
    private final Map<DataSegment, File> segmentMap;

    TestCoordinatorClient(Map<DataSegment, File> segmentMap)
    {
      this.segmentMap = segmentMap;
    }

    @Override
    public ListenableFuture<List<DataSegment>> fetchUsedSegments(
        String dataSource,
        List<Interval> intervals
    )
    {
      return Futures.immediateFuture(List.copyOf(segmentMap.keySet()));
    }
  }

  private TaskToolbox makeTaskToolbox(
      TaskActionClient taskActionClient,
      TestIndexIO indexIO,
      Map<DataSegment, File> segments
  )
  {
    final SegmentCacheManager segmentCacheManager = new NoopSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment segment)
      {
        return segment;
      }

      @Override
      public Optional<Segment> acquireCachedSegment(SegmentId segmentId, AcquireMode acquireMode)
      {
        for (Map.Entry<DataSegment, File> entry : segments.entrySet()) {
          if (entry.getKey().getId().equals(segmentId)) {
            return Optional.of(
                new QueryableIndexSegment(indexIO.loadIndex(entry.getValue()), segmentId)
            );
          }
        }
        return Optional.empty();
      }

      @Override
      public AcquireSegmentAction acquireSegment(DataSegment dataSegment, AcquireMode acquireMode)
      {
        final Segment segment =
            new QueryableIndexSegment(indexIO.loadIndex(segments.get(dataSegment)), dataSegment.getId());
        final ReferenceCountedSegmentProvider provider = ReferenceCountedSegmentProvider.of(segment);
        return AcquireSegmentAction.completed(AcquireSegmentResult.of(provider.acquireReference()));
      }

      @Override
      public void drop(DataSegment segment)
      {
        // Do nothing.
      }
    };

    final TaskConfig config = new TaskConfigBuilder()
        .build();
    return new TaskToolbox.Builder()
        .config(config)
        .taskActionClient(taskActionClient)
        .joinableFactory(NoopJoinableFactory.INSTANCE)
        .indexIO(indexIO)
        .indexMerger(new IndexMergerV9(
            OBJECT_MAPPER,
            indexIO,
            OffHeapMemorySegmentWriteOutMediumFactory.instance(),
            true
        ))
        .taskReportFileWriter(new NoopTestTaskReportFileWriter())
        .authorizerMapper(AuthTestUtils.TEST_AUTHORIZER_MAPPER)
        .chatHandlerProvider(new ChatHandlerProvider())
        .rowIngestionMetersFactory(TEST_UTILS.getRowIngestionMetersFactory())
        .appenderatorsManager(new TestAppenderatorsManager())
        .coordinatorClient(COORDINATOR_CLIENT)
        .segmentCacheManager(segmentCacheManager)
        .taskLogPusher(null)
        .attemptId("1")
        .emitter(emitter)
        .centralizedTableSchemaConfig(CentralizedDatasourceSchemaConfig.create())
        .build();
  }

  @Test
  public void testMinorCompactionChecksIfSegmentsToCompactIsEmpty()
  {
    Assertions.assertThrows(
        DruidException.class,
        () -> new MinorCompactionInputSpec(COMPACTION_INTERVAL, List.of())
    );
  }

  @Test
  public void testMinorCompactionShouldAlwaysUseReplaceIngestionMode()
  {
    final Interval testInterval = Intervals.of("2024-11-18T00:00:00.000Z/2024-11-25T00:00:00.000Z");
    final String version = "2024-11-17T23:49:06.823Z";
    final DataSegment segment = createSegmentWithPartition(testInterval, version, 1);

    final MinorCompactionInputSpec minorSpec = new MinorCompactionInputSpec(
        testInterval,
        List.of(segment.toDescriptor())
    );

    Assertions.assertThrows(
        DruidException.class,
        // Setting dropExisting == false disables REPLACE mode.
        () -> new Builder(DATA_SOURCE, segmentCacheManagerFactory)
            .inputSpec(minorSpec, false)
            .context(Map.of(Tasks.USE_CONCURRENT_LOCKS, true)).build()
    );
  }

  @Test
  public void testMinorCompactionUsesTimeChunkLockWithConcurrentLocks() throws Exception
  {
    final Interval testInterval = Intervals.of("2024-11-18T00:00:00.000Z/2024-11-25T00:00:00.000Z");
    final List<DataSegment> segments = List.of(
        createSegmentWithPartition(testInterval, "v1", 0),
        createSegmentWithPartition(testInterval, "v1", 1)
    );
    final MinorCompactionInputSpec spec = new MinorCompactionInputSpec(
        testInterval,
        segments.stream().map(DataSegment::toDescriptor).collect(Collectors.toList())
    );

    final CompactionTask task = new Builder(DATA_SOURCE, segmentCacheManagerFactory)
        .inputSpec(spec, true)
        .context(Map.of(Tasks.USE_CONCURRENT_LOCKS, true))
        .build();

    taskActionTestKit.getTaskLockbox().add(task);
    final TaskActionClient taskActionClient = new LocalTaskActionClient(
        task,
        taskActionTestKit.getTaskActionToolbox()
    );
    // Use a client that returns segments for RetrieveUsedSegmentsAction - wrap to inject segments
    final TaskActionClient segmentAwareClient = new TaskActionClient()
    {
      @Override
      public <RetType> RetType submit(TaskAction<RetType> action) throws IOException
      {
        if (action instanceof RetrieveUsedSegmentsAction) {
          @SuppressWarnings("unchecked")
          RetType retVal = (RetType) segments;
          return retVal;
        }
        return taskActionClient.submit(action);
      }
    };

    task.determineLockGranularityAndTryLock(segmentAwareClient, List.of(testInterval));
    Assertions.assertEquals(LockGranularity.TIME_CHUNK, task.getTaskLockHelper().getLockGranularityToUse());
  }

  @Test
  public void testNativeMinorCompactionSubtaskUsesTimeChunkLock() throws Exception
  {
    final Interval testInterval = Intervals.of("2024-11-18T00:00:00.000Z/2024-11-25T00:00:00.000Z");
    final List<DataSegment> segments = List.of(
        createSegmentWithPartition(testInterval, "v1", 0),
        createSegmentWithPartition(testInterval, "v1", 1)
    );
    final MinorCompactionInputSpec spec = new MinorCompactionInputSpec(
        testInterval,
        segments.stream().map(DataSegment::toDescriptor).collect(Collectors.toList())
    );

    final CompactionTask compactionTask = new Builder(DATA_SOURCE, segmentCacheManagerFactory)
        .inputSpec(spec, true)
        .context(Map.of(Tasks.USE_CONCURRENT_LOCKS, true))
        .build();

    final NativeCompactionRunner runner = new NativeCompactionRunner(segmentCacheManagerFactory);
    final Map<String, Object> subtaskContext = runner.createContextForSubtask(compactionTask);

    final DataSchema dataSchema = DataSchema.builder()
        .withDataSource(DATA_SOURCE)
        .withTimestamp(new TimestampSpec(TIMESTAMP_COLUMN, null, null))
        .withDimensions(
            new DimensionsSpec(List.of(new StringDimensionSchema("dim1"), new StringDimensionSchema("dim2")))
        )
        .withGranularity(
            new UniformGranularitySpec(Granularities.DAY, Granularities.HOUR, false, List.of(testInterval))
        )
        .build();

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        Map.of(new MultipleIntervalSegmentSpec(List.of(testInterval)), dataSchema),
        toolbox,
        new CompactionIOConfig(spec, false, null),
        new PartitionConfigurationManager(null),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    final ParallelIndexSupervisorTask subtask = new ParallelIndexSupervisorTask(
        "test_subtask",
        "test_group",
        null,
        ingestionSpecs.get(0),
        "base_0",
        subtaskContext,
        true
    );

    taskActionTestKit.getTaskLockbox().add(subtask);
    final TaskActionClient taskActionClient = new LocalTaskActionClient(
        subtask,
        taskActionTestKit.getTaskActionToolbox()
    );
    final TaskActionClient segmentAwareClient = new TaskActionClient()
    {
      @Override
      public <RetType> RetType submit(TaskAction<RetType> action) throws IOException
      {
        if (action instanceof RetrieveUsedSegmentsAction) {
          @SuppressWarnings("unchecked")
          RetType retVal = (RetType) segments;
          return retVal;
        }
        return taskActionClient.submit(action);
      }
    };
    subtask.determineLockGranularityAndTryLock(segmentAwareClient, List.of(testInterval));

    Assertions.assertEquals(
        LockGranularity.TIME_CHUNK,
        subtask.getTaskLockHelper().getLockGranularityToUse()
    );
  }

  @Test
  public void testSubtaskReusesTimeChunkLockWhenCompactionTaskUsesTimeChunkLock() throws Exception
  {
    final Interval fullInterval = Intervals.of("2021-01-01T00:00:00.000Z/2021-01-02T00:00:00.000Z");
    final Interval hour0 = Intervals.of("2021-01-01T00:00:00.000Z/2021-01-01T01:00:00.000Z");
    final Interval hour1 = Intervals.of("2021-01-01T01:00:00.000Z/2021-01-01T02:00:00.000Z");
    final Interval minuteInHour1 = Intervals.of("2021-01-01T01:00:00.000Z/2021-01-01T01:01:00.000Z");
    final Interval hour2 = Intervals.of("2021-01-01T02:00:00.000Z/2021-01-01T03:00:00.000Z");

    final List<DataSegment> segments = List.of(
        createSegmentWithPartition(hour0, "v1", 0),
        createSegmentWithPartition(hour1, "v1", 0),
        createSegmentWithPartition(minuteInHour1, "v2", 0),
        createSegmentWithPartition(hour2, "v1", 0)
    );

    final CompactionTask compactionTask = new Builder(DATA_SOURCE, segmentCacheManagerFactory)
        .inputSpec(new CompactionIntervalSpec(fullInterval, null), false)
        .context(Map.of(Tasks.FORCE_TIME_CHUNK_LOCK_KEY, false))
        .build();

    final NativeCompactionRunner runner = new NativeCompactionRunner(segmentCacheManagerFactory);
    Assertions.assertNull(compactionTask.getLockGranularityToUse());
    Assertions.assertEquals(
        Boolean.FALSE,
        runner.createContextForSubtask(compactionTask).get(Tasks.FORCE_TIME_CHUNK_LOCK_KEY)
    );

    taskActionTestKit.getTaskLockbox().add(compactionTask);
    final TaskActionClient localClient = new LocalTaskActionClient(
        compactionTask,
        taskActionTestKit.getTaskActionToolbox()
    );
    final TaskActionClient segmentAwareClient = createSegmentFilteringTaskActionClient(localClient, segments);

    Assertions.assertTrue(compactionTask.isReady(segmentAwareClient));
    Assertions.assertEquals(LockGranularity.TIME_CHUNK, compactionTask.getLockGranularityToUse());

    final Map<String, Object> subtaskContext = runner.createContextForSubtask(compactionTask);
    Assertions.assertEquals(Boolean.TRUE, subtaskContext.get(Tasks.FORCE_TIME_CHUNK_LOCK_KEY));

    final ParallelIndexSupervisorTask subtask = createSubtaskForInterval(compactionTask, hour0, subtaskContext);
    Assertions.assertTrue(subtask.isReady(segmentAwareClient));
    Assertions.assertEquals(LockGranularity.TIME_CHUNK, subtask.getTaskLockHelper().getLockGranularityToUse());
  }

  @Test
  public void testSubtaskPreservesSegmentLockWhenCompactionTaskUsesSegmentLock() throws Exception
  {
    final Interval fullInterval = Intervals.of("2021-01-01T00:00:00.000Z/2021-01-02T00:00:00.000Z");
    final Interval hour0 = Intervals.of("2021-01-01T00:00:00.000Z/2021-01-01T01:00:00.000Z");
    final Interval hour1 = Intervals.of("2021-01-01T01:00:00.000Z/2021-01-01T02:00:00.000Z");

    final List<DataSegment> segments = List.of(
        createSegmentWithPartition(hour0, "v1", 0),
        createSegmentWithPartition(hour1, "v1", 0)
    );

    final CompactionTask compactionTask = new Builder(DATA_SOURCE, segmentCacheManagerFactory)
        .inputSpec(new CompactionIntervalSpec(fullInterval, null), false)
        .context(Map.of(Tasks.FORCE_TIME_CHUNK_LOCK_KEY, false))
        .build();

    taskActionTestKit.getTaskLockbox().add(compactionTask);
    final TaskActionClient localClient = new LocalTaskActionClient(
        compactionTask,
        taskActionTestKit.getTaskActionToolbox()
    );
    final TaskActionClient segmentAwareClient = createSegmentFilteringTaskActionClient(localClient, segments);

    Assertions.assertTrue(compactionTask.isReady(segmentAwareClient));
    Assertions.assertEquals(LockGranularity.SEGMENT, compactionTask.getLockGranularityToUse());

    final NativeCompactionRunner runner = new NativeCompactionRunner(segmentCacheManagerFactory);
    final Map<String, Object> subtaskContext = runner.createContextForSubtask(compactionTask);
    Assertions.assertEquals(Boolean.FALSE, subtaskContext.get(Tasks.FORCE_TIME_CHUNK_LOCK_KEY));

    final ParallelIndexSupervisorTask subtask = createSubtaskForInterval(compactionTask, hour0, subtaskContext);
    Assertions.assertTrue(subtask.isReady(segmentAwareClient));
    Assertions.assertEquals(LockGranularity.SEGMENT, subtask.getTaskLockHelper().getLockGranularityToUse());
  }

  private TaskActionClient createSegmentFilteringTaskActionClient(
      final TaskActionClient delegate,
      final List<DataSegment> segments
  )
  {
    return new TaskActionClient()
    {
      @Override
      public <RetType> RetType submit(final TaskAction<RetType> action) throws IOException
      {
        if (action instanceof RetrieveUsedSegmentsAction) {
          final List<Interval> requestedIntervals = ((RetrieveUsedSegmentsAction) action).getIntervals();
          final List<DataSegment> matching = segments
              .stream()
              .filter(s -> requestedIntervals.stream().anyMatch(interval -> interval.overlaps(s.getInterval())))
              .collect(Collectors.toList());
          @SuppressWarnings("unchecked")
          final RetType retVal = (RetType) matching;
          return retVal;
        }
        return delegate.submit(action);
      }
    };
  }

  private ParallelIndexSupervisorTask createSubtaskForInterval(
      final CompactionTask compactionTask,
      final Interval interval,
      final Map<String, Object> subtaskContext
  )
  {
    final DataSchema dataSchema = DataSchema.builder()
        .withDataSource(DATA_SOURCE)
        .withTimestamp(new TimestampSpec(TIMESTAMP_COLUMN, null, null))
        .withDimensions(new DimensionsSpec(List.of(new StringDimensionSchema("dim1"))))
        .withGranularity(
            new UniformGranularitySpec(Granularities.HOUR, Granularities.MINUTE, false, List.of(interval))
        )
        .build();

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        Map.of(new MultipleIntervalSegmentSpec(List.of(interval)), dataSchema),
        toolbox,
        compactionTask.getIoConfig(),
        new PartitionConfigurationManager(compactionTask.getTuningConfig()),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    return new ParallelIndexSupervisorTask(
        compactionTask.getId(),
        compactionTask.getGroupId(),
        compactionTask.getTaskResource(),
        ingestionSpecs.get(0),
        compactionTask.getId() + "_0",
        subtaskContext,
        true
    );
  }

  @Test
  public void testSegmentProviderCheckSegmentsAllowsSubsetForTimeChunk() throws Exception
  {
    final Interval testInterval = Intervals.of("2024-11-18T00:00:00.000Z/2024-11-25T00:00:00.000Z");
    final List<DataSegment> allSegments = List.of(
        createSegmentWithPartition(testInterval, "v1", 0),
        createSegmentWithPartition(testInterval, "v1", 1),
        createSegmentWithPartition(testInterval, "v1", 2)
    );
    final MinorCompactionInputSpec spec = new MinorCompactionInputSpec(
        testInterval,
        List.of(allSegments.get(0).toDescriptor(), allSegments.get(1).toDescriptor())
    );

    final SegmentProvider provider = new SegmentProvider(DATA_SOURCE, spec);
    final TestTaskActionClient client = new TestTaskActionClient(allSegments);
    provider.findSegments(client);

    // Should not throw: specified segments (0,1) exist; segment 2 is not in spec but is in interval (will be upgraded)
    provider.checkSegments(LockGranularity.TIME_CHUNK, allSegments);
  }

  @Test
  public void testDruidInputSourceReceivesSegmentIdsForMinorCompaction()
  {
    final Interval interval = Intervals.of("2024-01-01/2024-01-02");
    final List<DataSegment> segments = List.of(
        createSegmentWithPartition(interval, "v1", 0),
        createSegmentWithPartition(interval, "v1", 1)
    );
    final MinorCompactionInputSpec spec = new MinorCompactionInputSpec(
        interval,
        segments.stream().map(DataSegment::toDescriptor).collect(Collectors.toList())
    );

    final DataSchema dataSchema = DataSchema.builder()
        .withDataSource(DATA_SOURCE)
        .withTimestamp(new TimestampSpec(TIMESTAMP_COLUMN, null, null))
        .withDimensions(
            new DimensionsSpec(
                List.of(
                    new StringDimensionSchema("dim1"),
                    new StringDimensionSchema("dim2")
                )
            )
        )
        .withGranularity(
            new UniformGranularitySpec(
                Granularities.DAY,
                Granularities.HOUR,
                false,
                List.of(interval)
            )
        )
        .build();

    final List<ParallelIndexIngestionSpec> ingestionSpecs = NativeCompactionRunner.createIngestionSpecs(
        Map.of(new MultipleIntervalSegmentSpec(List.of(interval)), dataSchema),
        toolbox,
        new CompactionIOConfig(spec, false, null),
        new PartitionConfigurationManager(null),
        COORDINATOR_CLIENT,
        segmentCacheManagerFactory
    );

    Assertions.assertEquals(1, ingestionSpecs.size());
    final InputSource inputSource = ingestionSpecs.get(0).getIOConfig().getInputSource();
    Assertions.assertTrue(inputSource instanceof DruidInputSource);
    final DruidInputSource druidInputSource = (DruidInputSource) inputSource;
    Assertions.assertNotNull(druidInputSource.getSegmentIds());
    Assertions.assertEquals(2, druidInputSource.getSegmentIds().size());
  }

  private DataSegment createSegmentWithPartition(Interval interval, String version, int partitionNum)
  {
    return DataSegment.builder(SegmentId.of(DATA_SOURCE, interval, version, partitionNum))
        .shardSpec(new NumberedShardSpec(partitionNum, 0))
        .size(100)
        .build();
  }

  /**
   * A segment whose index reports the given projections and nothing else, so only projection analysis does any work.
   */
  private static Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>> segmentWithProjections(
      Interval interval,
      String... projectionNames
  )
  {
    final List<AggregateProjectionMetadata> projectionMetadata = new ArrayList<>();
    for (String projectionName : projectionNames) {
      projectionMetadata.add(
          new AggregateProjectionMetadata(
              new AggregateProjectionSchema(
                  projectionName,
                  null,
                  null,
                  null,
                  ImmutableList.of("string_dim_0"),
                  new AggregatorFactory[]{new CountAggregatorFactory("cnt")},
                  ImmutableList.of(OrderBy.ascending("string_dim_0"))
              ),
              1
          )
      );
    }

    final ColumnFormat columnFormat = Mockito.mock(ColumnFormat.class);
    Mockito.lenient().when(columnFormat.getColumnSchema(ArgumentMatchers.anyString()))
           .thenAnswer(invocation -> new StringDimensionSchema(invocation.getArgument(0)));
    final BaseColumnHolder columnHolder = Mockito.mock(BaseColumnHolder.class);
    Mockito.lenient().when(columnHolder.getColumnFormat()).thenReturn(columnFormat);

    final QueryableIndex projectionIndex = Mockito.mock(QueryableIndex.class);
    Mockito.lenient().when(projectionIndex.getColumnHolder(ArgumentMatchers.anyString())).thenReturn(columnHolder);

    final QueryableIndex index = Mockito.mock(QueryableIndex.class);
    Mockito.lenient().when(index.getMetadata())
           .thenReturn(new Metadata(null, null, null, null, null, null, projectionMetadata, null));
    Mockito.lenient().when(index.getOrdering()).thenReturn(ImmutableList.of());
    Mockito.lenient().when(index.getAvailableDimensions()).thenReturn(new ListIndexed<>());
    Mockito.lenient().when(index.getProjectionQueryableIndex(ArgumentMatchers.anyString())).thenReturn(projectionIndex);

    final DataSegment segment = DataSegment.builder(SegmentId.of(DATA_SOURCE, interval, "version", 0))
                                           .size(SEGMENT_SIZE_BYTES)
                                           // a real segment names its projections here as well, which is how
                                           // compaction can tell whether opening it could find any
                                           .projections(ImmutableList.copyOf(projectionNames))
                                           .build();
    return Pair.of(segment, () -> new ReferenceCountingResourceHolder<>(index, () -> {}));
  }

  /**
   * A segment whose metadata declares the given aggregators, for exercising how they merge across segments.
   */
  private static Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>> segmentWithAggregators(
      Interval interval,
      AggregatorFactory... aggregators
  )
  {
    final QueryableIndex index = Mockito.mock(QueryableIndex.class);
    Mockito.lenient().when(index.getMetadata())
           .thenReturn(new Metadata(null, aggregators, null, null, null, null, null, null));

    final DataSegment segment = DataSegment.builder(SegmentId.of(DATA_SOURCE, interval, "version", 0))
                                           .size(SEGMENT_SIZE_BYTES)
                                           .build();
    return Pair.of(segment, () -> new ReferenceCountingResourceHolder<>(index, () -> {}));
  }

  /**
   * A clustered segment with one cluster group, shaped the way {@code SimpleQueryableIndex} builds one: the group
   * sub-index advertises only its own columns and ordering, while the clustering column resolves through the constant
   * column holder injected into it. The full column list and ordering live on the segment-level clustered schema.
   */
  private static Pair<DataSegment, java.util.function.Supplier<ResourceHolder<QueryableIndex>>> clusteredSegment(
      Interval interval
  )
  {
    final ColumnFormat columnFormat = Mockito.mock(ColumnFormat.class);
    Mockito.lenient().when(columnFormat.getColumnSchema(ArgumentMatchers.anyString()))
           .thenAnswer(invocation -> new StringDimensionSchema(invocation.getArgument(0)));
    final BaseColumnHolder columnHolder = Mockito.mock(BaseColumnHolder.class);
    Mockito.lenient().when(columnHolder.getColumnFormat()).thenReturn(columnFormat);

    final QueryableIndex groupIndex = Mockito.mock(QueryableIndex.class);
    Mockito.lenient().when(groupIndex.getAvailableDimensions()).thenReturn(new ListIndexed<>("value"));
    Mockito.lenient().when(groupIndex.getOrdering())
           .thenReturn(ImmutableList.of(OrderBy.ascending(ColumnHolder.TIME_COLUMN_NAME), OrderBy.ascending("value")));
    Mockito.lenient().when(groupIndex.getColumnHolder(ArgumentMatchers.anyString())).thenReturn(columnHolder);
    Mockito.lenient().when(groupIndex.getColumnCapabilities("value"))
           .thenReturn(ColumnCapabilitiesImpl.createDefault().setType(ColumnType.STRING).setHasMultipleValues(true));
    Mockito.lenient().when(groupIndex.getColumnCapabilities("tenant"))
           .thenReturn(ColumnCapabilitiesImpl.createDefault().setType(ColumnType.STRING).setHasMultipleValues(false));

    final TableClusterGroupSpec group = Mockito.mock(TableClusterGroupSpec.class);
    final ClusteredValueGroupsBaseTableSchema clusteredBaseTable =
        Mockito.mock(ClusteredValueGroupsBaseTableSchema.class);
    Mockito.lenient().when(clusteredBaseTable.getClusterGroups()).thenReturn(ImmutableList.of(group));
    final List<OrderBy> segmentOrdering = ImmutableList.of(
        OrderBy.ascending("tenant"),
        OrderBy.ascending(ColumnHolder.TIME_COLUMN_NAME),
        OrderBy.ascending("value")
    );
    Mockito.lenient().when(clusteredBaseTable.getOrdering()).thenReturn(segmentOrdering);
    Mockito.lenient().when(clusteredBaseTable.getDimensionNames()).thenReturn(ImmutableList.of("tenant", "value"));

    final QueryableIndex index = Mockito.mock(QueryableIndex.class);
    Mockito.lenient().when(index.getMetadata())
           .thenReturn(new Metadata(null, null, null, null, null, null, null, clusteredBaseTable));
    Mockito.lenient()
           .when(index.getClusterGroupQueryableIndex(ArgumentMatchers.any(), ArgumentMatchers.anyBoolean()))
           .thenReturn(groupIndex);

    final DataSegment segment = DataSegment.builder(SegmentId.of(DATA_SOURCE, interval, "version", 0))
                                           .size(SEGMENT_SIZE_BYTES)
                                           .build();
    return Pair.of(segment, () -> new ReferenceCountingResourceHolder<>(index, () -> {}));
  }

  private static class TestTaskActionClient implements TaskActionClient
  {
    private final List<DataSegment> segments;

    TestTaskActionClient(List<DataSegment> segments)
    {
      this.segments = segments;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <RetType> RetType submit(TaskAction<RetType> taskAction)
    {
      if (taskAction instanceof RetrieveUsedSegmentsAction) {
        // Strip what the caller did not ask for, as the real action does. Returning whole segments regardless would
        // let a task read a field it never requested and have it be there in tests and null in production.
        final Set<SegmentDetail> details = ((RetrieveUsedSegmentsAction) taskAction).getDetails();
        return (RetType) segments.stream()
                                 .map(segment -> segment.retainOnlyDetails(details))
                                 .collect(Collectors.toList());
      }
      if (taskAction instanceof MarkSegmentToUpgradeAction) {
        return (RetType) Integer.valueOf(0);
      }
      throw new ISE("action[%s] is not supported", taskAction);
    }
  }

  private static class TestIndexIO extends IndexIO
  {
    private final Map<File, QueryableIndex> queryableIndexMap;

    TestIndexIO(
        ObjectMapper mapper,
        Map<DataSegment, File> segmentFileMap
    )
    {
      super(mapper, ColumnConfig.DEFAULT);

      queryableIndexMap = Maps.newHashMapWithExpectedSize(segmentFileMap.size());
      for (Entry<DataSegment, File> entry : segmentFileMap.entrySet()) {
        final DataSegment segment = entry.getKey();
        final List<String> columnNames = new ArrayList<>(segment.getDimensions().size() + segment.getMetrics().size());
        columnNames.add(ColumnHolder.TIME_COLUMN_NAME);
        columnNames.addAll(segment.getDimensions());
        columnNames.addAll(segment.getMetrics());
        final Map<String, Supplier<BaseColumnHolder>> columnMap = Maps.newHashMapWithExpectedSize(columnNames.size());
        final List<AggregatorFactory> aggregatorFactories = new ArrayList<>(segment.getMetrics().size());

        for (String columnName : columnNames) {
          if (MIXED_TYPE_COLUMN.equals(columnName)) {
            BaseColumnHolder columnHolder = createColumn(MIXED_TYPE_COLUMN_MAP.get(segment.getInterval()));
            columnMap.put(columnName, () -> columnHolder);
          } else if (DIMENSIONS.containsKey(columnName)) {
            BaseColumnHolder columnHolder = createColumn(DIMENSIONS.get(columnName));
            columnMap.put(columnName, () -> columnHolder);
          } else {
            final Optional<AggregatorFactory> maybeMetric = AGGREGATORS.stream()
                                                                       .filter(agg -> agg.getName().equals(columnName))
                                                                       .findAny();
            if (maybeMetric.isPresent()) {
              BaseColumnHolder columnHolder = createColumn(maybeMetric.get());
              columnMap.put(columnName, () -> columnHolder);
              aggregatorFactories.add(maybeMetric.get());
            }
          }
        }

        queryableIndexMap.put(
            entry.getValue(),
            new SimpleQueryableIndex(
                segment.getInterval(),
                new ListIndexed<>(segment.getDimensions()),
                null,
                columnMap,
                null
            )
            {
              @Override
              public Metadata getMetadata()
              {
                return new Metadata(
                    null,
                    aggregatorFactories.toArray(new AggregatorFactory[0]),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null
                );
              }
            }
        );
      }
    }

    @Override
    public QueryableIndex loadIndex(File file)
    {
      return queryableIndexMap.get(file);
    }

    void removeMetadata(File file)
    {
      final SimpleQueryableIndex index = (SimpleQueryableIndex) queryableIndexMap.get(file);
      if (index != null) {
        queryableIndexMap.put(
            file,
            new SimpleQueryableIndex(
                index.getDataInterval(),
                index.getAvailableDimensions(),
                index.getBitmapFactoryForDimensions(),
                index.getColumns(),
                index.getFileMapper()
            )
            {
              @Override
              public Metadata getMetadata()
              {
                return null;
              }
            });
      }
    }

    Map<File, QueryableIndex> getQueryableIndexMap()
    {
      return queryableIndexMap;
    }
  }

  private static BaseColumnHolder createColumn(DimensionSchema dimensionSchema)
  {
    return new TestColumn(dimensionSchema.getColumnType());
  }

  private static BaseColumnHolder createColumn(AggregatorFactory aggregatorFactory)
  {
    return new TestColumn(aggregatorFactory.getIntermediateType());
  }

  private static class TestColumn implements BaseColumnHolder
  {
    private final ColumnCapabilities columnCapabilities;

    TestColumn(ColumnType type)
    {
      columnCapabilities = new ColumnCapabilitiesImpl()
          .setType(type)
          .setDictionaryEncoded(type.is(ValueType.STRING)) // set a fake value to make string columns
          .setHasBitmapIndexes(type.is(ValueType.STRING))
          .setHasSpatialIndexes(false)
          .setHasMultipleValues(false);
    }

    @Override
    public ColumnCapabilities getCapabilities()
    {
      return columnCapabilities;
    }

    @Override
    public int getLength()
    {
      return NUM_ROWS_PER_SEGMENT;
    }

    @Override
    public BaseColumn getColumn()
    {
      return null;
    }

    @Nullable
    @Override
    public ColumnIndexSupplier getIndexSupplier()
    {
      return null;
    }

    @Override
    public SettableColumnValueSelector<?> makeNewSettableColumnValueSelector()
    {
      return null;
    }

  }

  /**
   * A class to mimic validations with MSQCompactionRunner behaviour, since the actual class resides in the MSQ extn.
   * Since validations just depend on the type of runner, all overrideen functions just return null.
   */
  private static class TestMSQCompactionRunner implements CompactionRunner
  {
    @Override
    public TaskStatus runCompactionTasks(
        CompactionTask compactionTask,
        Map<QuerySegmentSpec, DataSchema> inputSchemas,
        TaskToolbox taskToolbox
    )
    {
      return null;
    }

    @Override
    public CurrentSubTaskHolder getCurrentSubTaskHolder()
    {
      return null;
    }

    @Override
    public CompactionConfigValidationResult validateCompactionTask(
        CompactionTask compactionTask,
        Map<QuerySegmentSpec, DataSchema> inputSchemas
    )
    {
      return null;
    }
  }

  /**
   * The compaction task spec in 0.16.0 except for the tuningConfig.
   * The original spec accepts only {@link IndexTuningConfig}, but this class acceps any type of tuningConfig for
   * testing.
   */
  private static class OldCompactionTaskWithAnyTuningConfigType extends AbstractTask
  {
    private final Interval interval;
    private final List<DataSegment> segments;
    @Nullable
    private final DimensionsSpec dimensionsSpec;
    @Nullable
    private final AggregatorFactory[] metricsSpec;
    @Nullable
    private final Granularity segmentGranularity;
    @Nullable
    private final Long targetCompactionSizeBytes;
    @Nullable
    private final TuningConfig tuningConfig;

    @JsonCreator
    public OldCompactionTaskWithAnyTuningConfigType(
        @JsonProperty("id") final String id,
        @JsonProperty("resource") final TaskResource taskResource,
        @JsonProperty("dataSource") final String dataSource,
        @JsonProperty("interval") @Nullable final Interval interval,
        @JsonProperty("segments") @Nullable final List<DataSegment> segments,
        @JsonProperty("dimensions") @Nullable final DimensionsSpec dimensions,
        @JsonProperty("dimensionsSpec") @Nullable final DimensionsSpec dimensionsSpec,
        @JsonProperty("metricsSpec") @Nullable final AggregatorFactory[] metricsSpec,
        @JsonProperty("segmentGranularity") @Nullable final Granularity segmentGranularity,
        @JsonProperty("targetCompactionSizeBytes") @Nullable final Long targetCompactionSizeBytes,
        @JsonProperty("tuningConfig") @Nullable final TuningConfig tuningConfig,
        @JsonProperty("context") @Nullable final Map<String, Object> context,
        @JacksonInject ObjectMapper jsonMapper,
        @JacksonInject AuthorizerMapper authorizerMapper,
        @JacksonInject ChatHandlerProvider chatHandlerProvider,
        @JacksonInject RowIngestionMetersFactory rowIngestionMetersFactory,
        @JacksonInject CoordinatorClient coordinatorClient,
        @JacksonInject SegmentCacheManagerFactory segmentCacheManagerFactory,
        @JacksonInject AppenderatorsManager appenderatorsManager
    )
    {
      super(
          getOrMakeId(id, "compact", dataSource),
          null,
          taskResource,
          dataSource,
          context,
          IngestionMode.REPLACE_LEGACY
      );
      this.interval = interval;
      this.segments = segments;
      this.dimensionsSpec = dimensionsSpec;
      this.metricsSpec = metricsSpec;
      this.segmentGranularity = segmentGranularity;
      this.targetCompactionSizeBytes = targetCompactionSizeBytes;
      this.tuningConfig = tuningConfig;
    }

    @Override
    public String getType()
    {
      return "compact";
    }

    @Nonnull
    @JsonIgnore
    @Override
    public Set<ResourceAction> getInputSourceResources()
    {
      return Set.of();
    }

    @JsonProperty
    public Interval getInterval()
    {
      return interval;
    }

    @JsonProperty
    public List<DataSegment> getSegments()
    {
      return segments;
    }

    @JsonProperty
    @Nullable
    public DimensionsSpec getDimensionsSpec()
    {
      return dimensionsSpec;
    }

    @JsonProperty
    @Nullable
    public AggregatorFactory[] getMetricsSpec()
    {
      return metricsSpec;
    }

    @JsonProperty
    @Nullable
    public Granularity getSegmentGranularity()
    {
      return segmentGranularity;
    }

    @Nullable
    @JsonProperty
    public Long getTargetCompactionSizeBytes()
    {
      return targetCompactionSizeBytes;
    }

    @Nullable
    @JsonProperty
    public TuningConfig getTuningConfig()
    {
      return tuningConfig;
    }

    @Override
    public boolean isReady(TaskActionClient taskActionClient)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public void stopGracefully(TaskConfig taskConfig)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public TaskStatus runTask(TaskToolbox toolbox)
    {
      throw new UnsupportedOperationException();
    }
  }
}
