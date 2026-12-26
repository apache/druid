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

package org.apache.druid.indexing.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.ValueInstantiationException;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.PeonProcessingModule;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.NoopQueryRunner;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.spec.MultipleSpecificSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.realtime.appenderator.Appenderator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Unit tests for {@link ShareGroupIndexTask} focusing on task type,
 * serialization/deserialization, and basic properties.
 */
public class ShareGroupIndexTaskTest
{
  private static final SegmentDescriptor SEGMENT = new SegmentDescriptor(Intervals.of("2026-01-01/2026-01-02"), "v1", 0);

  private ObjectMapper mapper;

  @BeforeEach
  public void setUp()
  {
    mapper = new DefaultObjectMapper();
    mapper.registerSubtypes(
        new NamedType(ShareGroupIndexTask.class, "index_kafka_share_group"),
        new NamedType(ShareGroupIndexTaskIOConfig.class, "kafka_share_group"),
        new NamedType(KafkaIndexTaskTuningConfig.class, "KafkaTuningConfig")
    );
    // Inject the ObjectMapper itself since ShareGroupIndexTask uses @JacksonInject
    mapper.setInjectableValues(new com.fasterxml.jackson.databind.InjectableValues.Std()
        .addValue(ObjectMapper.class, mapper));
  }

  @Test
  public void testTaskType()
  {
    final ShareGroupIndexTask task = createTask("task_1");
    Assertions.assertEquals("index_kafka_share_group", task.getType());
  }

  @Test
  public void testTaskIsAlwaysReady() throws Exception
  {
    final ShareGroupIndexTask task = createTask("task_2");
    Assertions.assertTrue(task.isReady(null));
  }

  @Test
  public void testTaskDataSource()
  {
    final ShareGroupIndexTask task = createTask("task_3");
    Assertions.assertEquals("test_datasource", task.getDataSource());
  }

  @Test
  public void testTaskIdGeneration()
  {
    final ShareGroupIndexTask task = createTask(null);
    Assertions.assertNotNull(task.getId());
    Assertions.assertTrue(task.getId().contains("index_kafka_share_group"));
  }

  @Test
  public void testGracefulStop()
  {
    final ShareGroupIndexTask task = createTask("task_4");
    Assertions.assertFalse(task.isStopRequested());
    task.stopGracefully(null);
    Assertions.assertTrue(task.isStopRequested());
  }

  @Test
  public void testIOConfigAccessor()
  {
    final ShareGroupIndexTask task = createTask("task_5");
    final ShareGroupIndexTaskIOConfig ioConfig = task.getIOConfig();
    Assertions.assertEquals("test-topic", ioConfig.getTopic());
    Assertions.assertEquals("test-share-group", ioConfig.getGroupId());
  }

  @Test
  public void testSerdeRoundTrip() throws IOException
  {
    final ShareGroupIndexTask task = createTask("task_serde");
    final String json = mapper.writeValueAsString(task);

    // Verify the type field is present
    Assertions.assertTrue(json.contains("index_kafka_share_group"));

    final ShareGroupIndexTask deserialized = mapper.readValue(json, ShareGroupIndexTask.class);
    Assertions.assertEquals(task.getId(), deserialized.getId());
    Assertions.assertEquals(task.getDataSource(), deserialized.getDataSource());
    Assertions.assertEquals(task.getType(), deserialized.getType());
    Assertions.assertEquals(task.getIOConfig().getTopic(), deserialized.getIOConfig().getTopic());
    Assertions.assertEquals(task.getIOConfig().getGroupId(), deserialized.getIOConfig().getGroupId());
    Assertions.assertEquals(
        PartitionsSpec.DEFAULT_MAX_ROWS_PER_SEGMENT,
        deserialized.getTuningConfig().getMaxRowsPerSegment()
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"maxRowsPerSegment", "maxTotalRows"})
  public void testRejectsRowLimitOverrides(String field)
  {
    final ObjectNode spec = mapper.valueToTree(createTask("task_row_limit"));
    ((ObjectNode) spec.get("tuningConfig")).put(field, 10);

    final ValueInstantiationException exception = Assertions.assertThrows(
        ValueInstantiationException.class,
        () -> mapper.treeToValue(spec, ShareGroupIndexTask.class)
    );
    final DruidException error = Assertions.assertInstanceOf(DruidException.class, exception.getCause());
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, error.getCategory());
    Assertions.assertTrue(error.getMessage().contains(field));
  }

  @Test
  public void testInputSourceResources()
  {
    final ShareGroupIndexTask task = createTask("task_6");
    Assertions.assertNotNull(task.getInputSourceResources());
    Assertions.assertFalse(task.getInputSourceResources().isEmpty());
  }

  @Test
  public void testDefaultPriorityIsRealtime()
  {
    final ShareGroupIndexTask task = createTask("task_priority_default");
    Assertions.assertEquals(Tasks.DEFAULT_REALTIME_TASK_PRIORITY, task.getPriority());
  }

  @Test
  public void testContextPriorityOverridesDefault()
  {
    final ShareGroupIndexTask task = createTask(
        "task_priority_override",
        ImmutableMap.of(Tasks.PRIORITY_KEY, 99)
    );
    Assertions.assertEquals(99, task.getPriority());
  }

  @Test
  public void testStringContextPriority()
  {
    final ShareGroupIndexTask task = createTask(
        "task_priority_string",
        ImmutableMap.of(Tasks.PRIORITY_KEY, "99")
    );
    Assertions.assertEquals(99, task.getPriority());
  }

  @Test
  public void testDecimalContextPriority()
  {
    final ShareGroupIndexTask task = createTask(
        "task_priority_decimal",
        ImmutableMap.of(Tasks.PRIORITY_KEY, 99.0)
    );
    Assertions.assertEquals(99, task.getPriority());
  }

  @Test
  public void testRejectsUnsupportedLocks()
  {
    Assertions.assertThrows(
        DruidException.class,
        () -> createTask("task_exclusive", Map.of(Tasks.USE_CONCURRENT_LOCKS, false))
    );
    Assertions.assertThrows(
        DruidException.class,
        () -> createTask("task_segment", Map.of(Tasks.FORCE_TIME_CHUNK_LOCK_KEY, false))
    );
  }

  @Test
  public void testQueryRunnerIsNoopBeforeAppenderatorStarts()
  {
    Assertions.assertInstanceOf(NoopQueryRunner.class, createTask("task").getQueryRunner(segmentQuery()));
  }

  @Test
  public void testQueryRunnerUsesAppenderator()
  {
    final ShareGroupIndexTask task = createTask("task");
    final Appenderator appenderator = Mockito.mock(Appenderator.class);
    Mockito.when(appenderator.getQueryRunnerForSegments(Mockito.any(), Mockito.any())).thenReturn(new NoopQueryRunner<>());
    task.setAppenderator(appenderator);

    final TimeseriesQuery query = segmentQuery();
    task.getQueryRunner(query).run(QueryPlus.wrap(query), ResponseContext.createEmpty());

    Mockito.verify(appenderator).getQueryRunnerForSegments(query, List.of(SEGMENT));
  }

  @Test
  public void testPeonProvidesQueryProcessingResources()
  {
    final PeonProcessingModule.Config config = createTask("task").getPeonProcessingModuleConfig();
    Assertions.assertTrue(config.hasProcessingThreads());
    Assertions.assertTrue(config.hasProcessingBuffers());
    Assertions.assertTrue(config.hasMergeBuffers());
  }

  private static TimeseriesQuery segmentQuery()
  {
    return Druids.newTimeseriesQueryBuilder()
                 .dataSource("test_datasource")
                 .intervals(new MultipleSpecificSegmentSpec(List.of(SEGMENT)))
                 .granularity(Granularities.ALL)
                 .aggregators(new CountAggregatorFactory("rows"))
                 .build();
  }

  private ShareGroupIndexTask createTask(String id)
  {
    return createTask(id, null);
  }

  private ShareGroupIndexTask createTask(String id, Map<String, Object> context)
  {
    final DataSchema dataSchema = DataSchema.builder()
        .withDataSource("test_datasource")
        .withTimestamp(new TimestampSpec("__time", null, null))
        .withDimensions(DimensionsSpec.EMPTY)
        .build();

    final Map<String, Object> consumerProps = ImmutableMap.of(
        "bootstrap.servers", "localhost:9092"
    );

    final ShareGroupIndexTaskIOConfig ioConfig = new ShareGroupIndexTaskIOConfig(
        "test-topic",
        "test-share-group",
        consumerProps,
        new JsonInputFormat(null, null, null, null, null),
        null
    );

    final KafkaIndexTaskTuningConfig tuningConfig = new KafkaIndexTaskTuningConfig(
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
    );

    return new ShareGroupIndexTask(
        id,
        null,
        dataSchema,
        tuningConfig,
        ioConfig,
        context,
        mapper
    );
  }
}
