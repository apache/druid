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

package org.apache.druid.timeline;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.indexer.granularity.GranularitySpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.timeline.DataSegment.PruneSpecsHolder;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;
import org.apache.druid.timeline.partition.TombstoneShardSpec;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Unit tests for {@link DataSegment}, covering construction, serialization, and utility methods.
 */
public class DataSegmentTest
{
  private static final ObjectMapper MAPPER = new DefaultObjectMapper();
  private static final int TEST_VERSION = 0x9;

  @BeforeEach
  public void setUp()
  {
    InjectableValues.Std injectableValues = new InjectableValues.Std();
    injectableValues.addValue(PruneSpecsHolder.class, PruneSpecsHolder.DEFAULT);
    injectableValues.addValue(ExprMacroTable.class, TestExprMacroTable.INSTANCE);
    MAPPER.setInjectableValues(injectableValues);
  }

  @Test
  public void testSerializationWithLatestFormat() throws Exception
  {
    // arrange
    final Interval interval = Intervals.of("2011-10-01/2011-10-02");
    final ShardSpec shardSpec = new NumberedShardSpec(3, 0);
    final SegmentId segmentId = SegmentId.of("something", interval, "1", shardSpec);

    final ImmutableMap<String, Object> loadSpec = ImmutableMap.of("something", "or_other");
    final CompactionState compactionState =
        CompactionState.builder()
                       .partitionsSpec(new HashedPartitionsSpec(100000, null, ImmutableList.of("dim1")))
                       .dimensionsSpec(new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of(
                           "dim1",
                           "bar",
                           "foo"
                       ))))
                       .metricsSpec(ImmutableList.of(new CountAggregatorFactory("count")))
                       .transformSpec(new CompactionTransformSpec(
                           new SelectorDimFilter("dim1", "foo", null),
                           VirtualColumns.create(
                               new ExpressionVirtualColumn(
                                   "isRobotFiltered",
                                   "concat(isRobot, '_filtered')",
                                   ColumnType.STRING,
                                   ExprMacroTable.nil()
                               )
                           )
                       ))
                       .indexSpec(MAPPER.convertValue(ImmutableMap.of(), IndexSpec.class))
                       .granularitySpec(MAPPER.convertValue(ImmutableMap.of(), GranularitySpec.class))
                       .build();
    final DataSegment segment = DataSegment.builder(segmentId)
                                           .loadSpec(loadSpec)
                                           .dimensions(Arrays.asList("dim1", "dim2"))
                                           .metrics(Arrays.asList("met1", "met2"))
                                           .projections(Arrays.asList("proj1", "proj2"))
                                           .shardSpec(shardSpec)
                                           .lastCompactionState(compactionState)
                                           .binaryVersion(TEST_VERSION)
                                           .size(123L)
                                           .totalRows(12)
                                           .build();
    // act & assert
    final Map<String, Object> objectMap = MAPPER.readValue(
        MAPPER.writeValueAsString(segment),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );
    Assertions.assertEquals(13, objectMap.size());
    Assertions.assertEquals("something_2011-10-01T00:00:00.000Z_2011-10-02T00:00:00.000Z_1_3", objectMap.get("identifier"));
    Assertions.assertEquals("something", objectMap.get("dataSource"));
    Assertions.assertEquals(interval.toString(), objectMap.get("interval"));
    Assertions.assertEquals("1", objectMap.get("version"));
    Assertions.assertEquals(loadSpec, objectMap.get("loadSpec"));
    Assertions.assertEquals("dim1,dim2", objectMap.get("dimensions"));
    Assertions.assertEquals("met1,met2", objectMap.get("metrics"));
    Assertions.assertEquals("proj1,proj2", objectMap.get("projections"));
    Assertions.assertEquals(
        ImmutableMap.of("type", "numbered", "partitionNum", 3, "partitions", 0),
        objectMap.get("shardSpec")
    );
    Assertions.assertEquals(TEST_VERSION, objectMap.get("binaryVersion"));
    Assertions.assertEquals(123, objectMap.get("size"));
    Assertions.assertEquals(12, objectMap.get("totalRows"));
    Assertions.assertEquals(6, ((Map) objectMap.get("lastCompactionState")).size());
    // another act & assert
    DataSegment deserializedSegment = MAPPER.readValue(MAPPER.writeValueAsString(segment), DataSegment.class);
    Assertions.assertEquals(segment.toString(), deserializedSegment.toString());
    Assertions.assertEquals(segment, deserializedSegment);
    Assertions.assertEquals(0, segment.compareTo(deserializedSegment));
    Assertions.assertEquals(0, deserializedSegment.compareTo(segment));
    Assertions.assertEquals(segment.hashCode(), deserializedSegment.hashCode());
  }

  @Test
  public void testV1Serialization() throws Exception
  {

    final Interval interval = Intervals.of("2011-10-01/2011-10-02");
    final ImmutableMap<String, Object> loadSpec = ImmutableMap.of("something", "or_other");

    DataSegment segment = DataSegment.builder(SegmentId.of("something", interval, "1", new NumberedShardSpec(3, 0)))
                                     .loadSpec(loadSpec)
                                     .dimensions(Arrays.asList("dim1", "dim2"))
                                     .metrics(Arrays.asList("met1", "met2"))
                                     .shardSpec(new NumberedShardSpec(3, 0))
                                     .lastCompactionState(
                                         CompactionState.builder()
                                                        .partitionsSpec(new HashedPartitionsSpec(
                                                            100000,
                                                            null,
                                                            ImmutableList.of("dim1")
                                                        ))
                                                        .dimensionsSpec(new DimensionsSpec(
                                                            DimensionsSpec.getDefaultSchemas(ImmutableList.of(
                                                                "dim1",
                                                                "bar",
                                                                "foo"
                                                            ))
                                                        ))
                                                        .metricsSpec(ImmutableList.of(new CountAggregatorFactory("count")))
                                                        .transformSpec(new CompactionTransformSpec(
                                                            new SelectorDimFilter("dim1", "foo", null),
                                                            VirtualColumns.create(
                                                                new ExpressionVirtualColumn(
                                                                    "isRobotFiltered",
                                                                    "concat(isRobot, '_filtered')",
                                                                    ColumnType.STRING,
                                                                    ExprMacroTable.nil()
                                                                )
                                                            )
                                                        ))
                                                        .indexSpec(MAPPER.convertValue(
                                                            ImmutableMap.of(),
                                                            IndexSpec.class
                                                        ))
                                                        .granularitySpec(MAPPER.convertValue(
                                                            ImmutableMap.of(),
                                                            GranularitySpec.class
                                                        ))
                                                        .build()
                                     )
                                     .binaryVersion(TEST_VERSION)
                                     .size(1)
                                     .build();

    final Map<String, Object> objectMap = MAPPER.readValue(
        MAPPER.writeValueAsString(segment),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );

    Assertions.assertEquals(11, objectMap.size());
    Assertions.assertEquals("something", objectMap.get("dataSource"));
    Assertions.assertEquals(interval.toString(), objectMap.get("interval"));
    Assertions.assertEquals("1", objectMap.get("version"));
    Assertions.assertEquals(loadSpec, objectMap.get("loadSpec"));
    Assertions.assertEquals("dim1,dim2", objectMap.get("dimensions"));
    Assertions.assertEquals("met1,met2", objectMap.get("metrics"));
    Assertions.assertEquals(
        ImmutableMap.of("type", "numbered", "partitionNum", 3, "partitions", 0),
        objectMap.get("shardSpec")
    );
    Assertions.assertEquals(TEST_VERSION, objectMap.get("binaryVersion"));
    Assertions.assertEquals(1, objectMap.get("size"));
    Assertions.assertEquals(6, ((Map) objectMap.get("lastCompactionState")).size());

    DataSegment deserializedSegment = MAPPER.readValue(MAPPER.writeValueAsString(segment), DataSegment.class);
    Assertions.assertEquals(segment.toString(), deserializedSegment.toString());
    Assertions.assertEquals(segment, deserializedSegment);
    Assertions.assertEquals(0, segment.compareTo(deserializedSegment));
    Assertions.assertEquals(0, deserializedSegment.compareTo(segment));
    Assertions.assertEquals(segment.hashCode(), deserializedSegment.hashCode());
  }

  @Test
  public void testDeserializationDataSegmentLastCompactionStateWithNullSpecs() throws Exception
  {
    final Interval interval = Intervals.of("2011-10-01/2011-10-02");
    final ImmutableMap<String, Object> loadSpec = ImmutableMap.of("something", "or_other");
    DataSegment segment = DataSegment.builder(SegmentId.of("something", interval, "1", new NumberedShardSpec(3, 0)))
                                     .loadSpec(loadSpec)
                                     .dimensions(Arrays.asList("dim1", "dim2"))
                                     .metrics(Arrays.asList("met1", "met2"))
                                     .shardSpec(new NumberedShardSpec(3, 0))
                                     .lastCompactionState(
                                         CompactionState.builder()
                                                        .partitionsSpec(new HashedPartitionsSpec(
                                                            100000,
                                                            null,
                                                            ImmutableList.of("dim1")
                                                        ))
                                                        .indexSpec(MAPPER.convertValue(
                                                            ImmutableMap.of(),
                                                            IndexSpec.class
                                                        ))
                                                        .granularitySpec(MAPPER.convertValue(
                                                            ImmutableMap.of(),
                                                            GranularitySpec.class
                                                        ))
                                                        .build()
                                     )
                                     .binaryVersion(TEST_VERSION)
                                     .size(1)
                                     .build();
    // lastCompactionState has null specs for dimensionSpec and transformSpec
    String lastCompactionStateWithNullSpecs = "{"
                                              + "\"dataSource\": \"something\","
                                              + "\"interval\": \"2011-10-01T00:00:00.000Z/2011-10-02T00:00:00.000Z\","
                                              + "\"version\": \"1\","
                                              + "\"loadSpec\": {"
                                              + " \"something\": \"or_other\""
                                              + "},"
                                              + "\"dimensions\": \"dim1,dim2\","
                                              + "\"metrics\": \"met1,met2\","
                                              + "\"shardSpec\": {"
                                              + " \"type\": \"numbered\","
                                              + " \"partitionNum\": 3,"
                                              + " \"partitions\": 0"
                                              + "},"
                                              + "\"lastCompactionState\": {"
                                              + " \"partitionsSpec\": {"
                                              + "  \"type\": \"hashed\","
                                              + "  \"numShards\": null,"
                                              + "  \"partitionDimensions\": [\"dim1\"],"
                                              + "  \"partitionFunction\": \"murmur3_32_abs\","
                                              + "  \"maxRowsPerSegment\": 100000"
                                              + " },"
                                              + " \"indexSpec\": {},"
                                              + " \"granularitySpec\": {}"
                                              + "},"
                                              + "\"binaryVersion\": 9,"
                                              + "\"size\": 1,"
                                              + "\"identifier\": \"something_2011-10-01T00:00:00.000Z_2011-10-02T00:00:00.000Z_1_3\""
                                              + "}";

    final Map<String, Object> objectMap = MAPPER.readValue(
        lastCompactionStateWithNullSpecs,
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );
    Assertions.assertEquals(11, objectMap.size());
    Assertions.assertEquals("something", objectMap.get("dataSource"));
    Assertions.assertEquals(interval.toString(), objectMap.get("interval"));
    Assertions.assertEquals("1", objectMap.get("version"));
    Assertions.assertEquals(loadSpec, objectMap.get("loadSpec"));
    Assertions.assertEquals("dim1,dim2", objectMap.get("dimensions"));
    Assertions.assertEquals("met1,met2", objectMap.get("metrics"));
    Assertions.assertEquals(
        ImmutableMap.of("type", "numbered", "partitionNum", 3, "partitions", 0),
        objectMap.get("shardSpec")
    );
    Assertions.assertEquals(TEST_VERSION, objectMap.get("binaryVersion"));
    Assertions.assertEquals(1, objectMap.get("size"));
    Assertions.assertEquals(3, ((Map) objectMap.get("lastCompactionState")).size());

    DataSegment deserializedSegment = MAPPER.readValue(lastCompactionStateWithNullSpecs, DataSegment.class);
    Assertions.assertEquals(segment.toString(), deserializedSegment.toString());
    Assertions.assertEquals(segment, deserializedSegment);
    Assertions.assertNotNull(segment.getLastCompactionState());
    Assertions.assertNull(segment.getLastCompactionState().getDimensionsSpec());
    Assertions.assertNull(segment.getLastCompactionState().getTransformSpec());
    Assertions.assertNull(segment.getLastCompactionState().getMetricsSpec());
    Assertions.assertNotNull(deserializedSegment.getLastCompactionState());
    Assertions.assertNull(deserializedSegment.getLastCompactionState().getDimensionsSpec());

    Assertions.assertEquals(0, segment.compareTo(deserializedSegment));
    Assertions.assertEquals(0, deserializedSegment.compareTo(segment));
    Assertions.assertEquals(segment.hashCode(), deserializedSegment.hashCode());
  }

  @Test
  public void testIdentifier()
  {
    final DataSegment segment = DataSegment.builder(SegmentId.of(
                                               "foo",
                                               Intervals.of("2012-01-01/2012-01-02"),
                                               DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                               NoneShardSpec.instance()
                                           ))
                                           .shardSpec(NoneShardSpec.instance())
                                           .build();

    Assertions.assertEquals(
        "foo_2012-01-01T00:00:00.000Z_2012-01-02T00:00:00.000Z_2012-01-01T11:22:33.444Z",
        segment.getId().toString()
    );
  }

  @Test
  public void testIdentifierWithZeroPartition()
  {
    final DataSegment segment = DataSegment.builder(SegmentId.of(
                                               "foo",
                                               Intervals.of("2012-01-01/2012-01-02"),
                                               DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                               new NumberedShardSpec(0, 0)
                                           ))
                                           .shardSpec(new NumberedShardSpec(0, 0))
                                           .build();

    Assertions.assertEquals(
        "foo_2012-01-01T00:00:00.000Z_2012-01-02T00:00:00.000Z_2012-01-01T11:22:33.444Z",
        segment.getId().toString()
    );
  }

  @Test
  public void testIdentifierWithNonzeroPartition()
  {
    final DataSegment segment = DataSegment.builder(SegmentId.of(
                                               "foo",
                                               Intervals.of("2012-01-01/2012-01-02"),
                                               DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                               new NumberedShardSpec(7, 0)
                                           ))
                                           .shardSpec(new NumberedShardSpec(7, 0))
                                           .build();

    Assertions.assertEquals(
        "foo_2012-01-01T00:00:00.000Z_2012-01-02T00:00:00.000Z_2012-01-01T11:22:33.444Z_7",
        segment.getId().toString()
    );
  }

  @Test
  public void testV1SerializationNullMetrics() throws Exception
  {
    final DataSegment segment = DataSegment.builder(SegmentId.of(
        "foo",
        Intervals.of("2012-01-01/2012-01-02"),
        DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
        null
    )).build();

    final DataSegment segment2 = MAPPER.readValue(MAPPER.writeValueAsString(segment), DataSegment.class);
    Assertions.assertEquals(ImmutableList.of(), segment2.getDimensions(), "empty dimensions");
    Assertions.assertEquals(ImmutableList.of(), segment2.getMetrics(), "empty metrics");
  }

  @Test
  public void testWithLastCompactionState()
  {
    final CompactionState compactionState =
        CompactionState.builder()
                       .partitionsSpec(new DynamicPartitionsSpec(null, null))
                       .dimensionsSpec(new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of(
                           "bar",
                           "foo"
                       ))))
                       .metricsSpec(ImmutableList.of(new CountAggregatorFactory("count")))
                       .transformSpec(new CompactionTransformSpec(
                           new SelectorDimFilter("dim1", "foo", null),
                           VirtualColumns.create(
                               new ExpressionVirtualColumn(
                                   "isRobotFiltered",
                                   "concat(isRobot, '_filtered')",
                                   ColumnType.STRING,
                                   ExprMacroTable.nil()
                               )
                           )
                       ))
                       .indexSpec(MAPPER.convertValue(Map.of("test", "map"), IndexSpec.class))
                       .granularitySpec(MAPPER.convertValue(Map.of("test2", "map2"), GranularitySpec.class))
                       .build();
    final DataSegment segment1 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                0
                                            ))
                                            .lastCompactionState(compactionState)
                                            .build();
    final DataSegment segment2 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                0
                                            ))
                                            .build();
    Assertions.assertEquals(segment1.toString(), segment2.withLastCompactionState(compactionState).toString());
  }

  @Test
  public void testAnnotateWithLastCompactionState()
  {
    DynamicPartitionsSpec dynamicPartitionsSpec = new DynamicPartitionsSpec(null, null);
    DimensionsSpec dimensionsSpec = new DimensionsSpec(DimensionsSpec.getDefaultSchemas(List.of("bar", "foo")));
    List<AggregatorFactory> metricsSpec = ImmutableList.of(new CountAggregatorFactory("count"));
    CompactionTransformSpec transformSpec = new CompactionTransformSpec(
        new SelectorDimFilter("dim1", "foo", null),
        VirtualColumns.create(
            new ExpressionVirtualColumn(
                "isRobotFiltered",
                "concat(isRobot, '_filtered')",
                ColumnType.STRING,
                ExprMacroTable.nil()
            )
        )
    );
    IndexSpec indexSpec = MAPPER.convertValue(Map.of("test", "map"), IndexSpec.class).getEffectiveSpec();
    GranularitySpec granularitySpec = MAPPER.convertValue(Map.of("test2", "map"), GranularitySpec.class);

    final CompactionState compactionState =
        CompactionState.builder()
                       .partitionsSpec(dynamicPartitionsSpec)
                       .dimensionsSpec(dimensionsSpec)
                       .metricsSpec(metricsSpec)
                       .transformSpec(transformSpec)
                       .indexSpec(indexSpec)
                       .granularitySpec(granularitySpec)
                       .build();

    final Function<Set<DataSegment>, Set<DataSegment>> addCompactionStateFunction =
        CompactionState.addCompactionStateToSegments(
            dynamicPartitionsSpec,
            dimensionsSpec,
            metricsSpec,
            transformSpec,
            indexSpec,
            granularitySpec,
            null,
            null,
            null
        );

    final DataSegment segment1 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                0
                                            ))
                                            .lastCompactionState(compactionState)
                                            .build();
    final DataSegment segment2 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                0
                                            ))
                                            .build();
    final DataSegment annotatedSegment = Iterables.getOnlyElement(addCompactionStateFunction.apply(Set.of(segment2)));
    Assertions.assertEquals(segment1.toString(), annotatedSegment.toString());
  }

  @Test
  public void testTombstoneType()
  {

    final DataSegment segment1 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                new TombstoneShardSpec()
                                            ))
                                            .shardSpec(new TombstoneShardSpec())
                                            .loadSpec(Map.of("type", DataSegment.TOMBSTONE_LOADSPEC_TYPE))
                                            .build();
    Assertions.assertTrue(segment1.isTombstone());
    Assertions.assertFalse(segment1.hasData());

    final DataSegment segment2 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                new NumberedShardSpec(7, 0)
                                            ))
                                            .shardSpec(new NumberedShardSpec(7, 0))
                                            .loadSpec(Map.of("type", "foo"))
                                            .build();

    Assertions.assertFalse(segment2.isTombstone());
    Assertions.assertTrue(segment2.hasData());

    final DataSegment segment3 = DataSegment.builder(SegmentId.of(
                                                "foo",
                                                Intervals.of("2012-01-01/2012-01-02"),
                                                DateTimes.of("2012-01-01T11:22:33.444Z").toString(),
                                                new NumberedShardSpec(7, 0)
                                            ))
                                            .shardSpec(new NumberedShardSpec(7, 0))
                                            .build();

    Assertions.assertFalse(segment3.isTombstone());
    Assertions.assertTrue(segment3.hasData());

  }

  @Test
  public void testSerializationWithIndexingStateFingerprint() throws Exception
  {
    final Interval interval = Intervals.of("2011-10-01/2011-10-02");
    final ImmutableMap<String, Object> loadSpec = ImmutableMap.of("something", "or_other");
    final String fingerprint = "abc123def456";
    final SegmentId segmentId = SegmentId.of("something", interval, "1", new NumberedShardSpec(3, 0));

    DataSegment segment = DataSegment.builder(segmentId)
                                     .loadSpec(loadSpec)
                                     .dimensions(Arrays.asList("dim1", "dim2"))
                                     .metrics(Arrays.asList("met1", "met2"))
                                     .indexingStateFingerprint(fingerprint)
                                     .binaryVersion(TEST_VERSION)
                                     .size(1)
                                     .build();

    // Verify fingerprint is present in serialized JSON
    final Map<String, Object> objectMap = MAPPER.readValue(
        MAPPER.writeValueAsString(segment),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );
    Assertions.assertEquals(fingerprint, objectMap.get("indexingStateFingerprint"));

    // Verify deserialization preserves fingerprint
    DataSegment deserializedSegment = MAPPER.readValue(MAPPER.writeValueAsString(segment), DataSegment.class);
    Assertions.assertEquals(fingerprint, deserializedSegment.getIndexingStateFingerprint());
    Assertions.assertEquals(segment.hashCode(), deserializedSegment.hashCode());
  }

  @Test
  public void testSerializationWithNullIndexingStateFingerprint() throws Exception
  {
    final Interval interval = Intervals.of("2011-10-01/2011-10-02");
    final ImmutableMap<String, Object> loadSpec = ImmutableMap.of("something", "or_other");
    final SegmentId segmentId = SegmentId.of("something", interval, "1", new NumberedShardSpec(3, 0));

    DataSegment segment = DataSegment.builder(segmentId)
                                     .loadSpec(loadSpec)
                                     .dimensions(Arrays.asList("dim1", "dim2"))
                                     .metrics(Arrays.asList("met1", "met2"))
                                     .indexingStateFingerprint(null)
                                     .binaryVersion(TEST_VERSION)
                                     .size(1)
                                     .build();

    // Verify fingerprint is NOT present in serialized JSON (due to @JsonInclude(NON_NULL))
    final Map<String, Object> objectMap = MAPPER.readValue(
        MAPPER.writeValueAsString(segment),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );
    Assertions.assertFalse(
        objectMap.containsKey("indexingStateFingerprint"),
        "indexingStateFingerprint should not be in JSON when null"
    );

    // Verify deserialization handles missing fingerprint
    DataSegment deserializedSegment = MAPPER.readValue(MAPPER.writeValueAsString(segment), DataSegment.class);
    Assertions.assertNull(deserializedSegment.getIndexingStateFingerprint());
    Assertions.assertEquals(segment.hashCode(), deserializedSegment.hashCode());
  }

  @Test
  public void testDeserializationBackwardCompatibility_missingIndexingStateFingerprint() throws Exception
  {
    // Simulate JSON from old Druid version without indexingStateFingerprint field
    String jsonWithoutFingerprint = "{"
                                    + "\"dataSource\": \"something\","
                                    + "\"interval\": \"2011-10-01T00:00:00.000Z/2011-10-02T00:00:00.000Z\","
                                    + "\"version\": \"1\","
                                    + "\"loadSpec\": {\"something\": \"or_other\"},"
                                    + "\"dimensions\": \"dim1,dim2\","
                                    + "\"metrics\": \"met1,met2\","
                                    + "\"shardSpec\": {\"type\": \"numbered\", \"partitionNum\": 3, \"partitions\": 0},"
                                    + "\"binaryVersion\": 9,"
                                    + "\"size\": 1"
                                    + "}";

    DataSegment deserializedSegment = MAPPER.readValue(jsonWithoutFingerprint, DataSegment.class);
    Assertions.assertNull(
        deserializedSegment.getIndexingStateFingerprint(),
        "indexingStateFingerprint should be null for backward compatibility"
    );
    Assertions.assertEquals("something", deserializedSegment.getDataSource());
    Assertions.assertEquals(Intervals.of("2011-10-01/2011-10-02"), deserializedSegment.getInterval());
  }

  @Test
  public void testWithIndexingStateFingerprint()
  {
    final String fingerprint = "test_fingerprint_12345";
    final Interval interval = Intervals.of("2012-01-01/2012-01-02");
    final String version = DateTimes.of("2012-01-01T11:22:33.444Z").toString();
    final ShardSpec shardSpec = new NumberedShardSpec(7, 0);
    final SegmentId segmentId = SegmentId.of("foo", interval, version, shardSpec);

    final DataSegment segment1 = DataSegment.builder(segmentId)
                                            .size(0)
                                            .indexingStateFingerprint(fingerprint)
                                            .build();
    final DataSegment segment2 = DataSegment.builder(segmentId)
                                            .size(0)
                                            .build();

    DataSegment withFingerprint = segment2.withIndexingStateFingerprint(fingerprint);
    Assertions.assertEquals(fingerprint, withFingerprint.getIndexingStateFingerprint());
    Assertions.assertEquals(segment1, withFingerprint);
  }

  @Test
  public void testCopyConstructorSharesEveryField() throws IllegalAccessException
  {
    final ShardSpec shardSpec = new NumberedShardSpec(3, 0);
    final DataSegment segment =
        DataSegment.builder(SegmentId.of("something", Intervals.of("2011-10-01/2011-10-02"), "1", shardSpec))
                   .loadSpec(ImmutableMap.of("type", "local", "path", "/tmp/segment"))
                   .dimensions(List.of("dim1", "dim2"))
                   .metrics(List.of("met1"))
                   .projections(List.of("proj1"))
                   .clusterGroups(
                       new ClusterGroupTuples(
                           RowSignature.builder().add("tenant", ColumnType.STRING).build(),
                           List.of(List.of("acme"))
                       )
                   )
                   .shardSpec(shardSpec)
                   .lastCompactionState(
                       CompactionState.builder().partitionsSpec(new DynamicPartitionsSpec(null, null)).build()
                   )
                   .binaryVersion(TEST_VERSION)
                   .size(123L)
                   .totalRows(12)
                   .indexingStateFingerprint("fingerprint")
                   .bloomFilterFingerprint("bloomFingerprint")
                   .build();

    // a decorating subclass that uses the copy constructor
    final DataSegment copy = new DataSegment(segment)
    {
    };

    // reflective, so a field added to DataSegment but not to the copy constructor fails here
    for (Field field : DataSegment.class.getDeclaredFields()) {
      if (Modifier.isStatic(field.getModifiers())) {
        continue;
      }
      field.setAccessible(true);
      final Object original = field.get(segment);
      Assertions.assertNotNull(original, "field[" + field.getName() + "] must be set for this test to check it");
      if (field.getType().isPrimitive()) {
        Assertions.assertEquals(original, field.get(copy), field.getName());
      } else {
        Assertions.assertSame(original, field.get(copy), field.getName());
      }
    }
    Assertions.assertEquals(segment, copy);
    Assertions.assertEquals(segment.toString(), copy.toString());
  }
}
