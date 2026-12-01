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

package org.apache.druid.server.coordination;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.indexer.granularity.GranularitySpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.timeline.CompactionState;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class LoadableDataSegmentTest
{
  private static final ObjectMapper MAPPER;

  static {
    MAPPER = new DefaultObjectMapper();
    MAPPER.setInjectableValues(
        new InjectableValues.Std().addValue(ExprMacroTable.class, TestExprMacroTable.INSTANCE)
    );
  }

  private static final int TEST_VERSION = 0x9;

  @Test
  public void testSerde_LoadableDataSegment() throws Exception
  {
    final Interval interval = Intervals.of("2011-10-01/2011-10-02");
    final ShardSpec shardSpec = new NumberedShardSpec(3, 0);
    final SegmentId segmentId = SegmentId.of("something", interval, "1", shardSpec);

    final Map<String, Object> loadSpec = Map.of("something", "or_other");
    final CompactionState compactionState =
        CompactionState.builder()
                       .partitionsSpec(new HashedPartitionsSpec(100000, null, List.of("dim1")))
                       .dimensionsSpec(new DimensionsSpec(DimensionsSpec.getDefaultSchemas(List.of(
                           "dim1",
                           "bar",
                           "foo"
                       ))))
                       .metricsSpec(List.of(new CountAggregatorFactory("count")))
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
                       .indexSpec(MAPPER.convertValue(Map.of(), IndexSpec.class))
                       .granularitySpec(MAPPER.convertValue(Map.of(), GranularitySpec.class))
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
    final LoadableDataSegment loadableDataSegment = MAPPER.readValue(
        MAPPER.writeValueAsString(segment),
        LoadableDataSegment.class
    );
    Assertions.assertEquals(segment.toString(), loadableDataSegment.toString());

    final Map<String, SegmentBloomFilter> bloomFilters = Map.of(
        "dim1",
        SegmentBloomFilter.fromValues("dim1", List.of("present"), 256)
    );
    final String bloomFingerprint = SegmentBloomFilter.fingerprint(bloomFilters);
    final DataSegment withBloom = segment.toBuilder()
                                         .bloomFilterFingerprint(bloomFingerprint)
                                         .build();
    final var persistedDescriptor = MAPPER.readTree(MAPPER.writeValueAsBytes(withBloom));
    Assertions.assertEquals(bloomFingerprint, persistedDescriptor.get("bloomFilterFingerprint").asText());
    Assertions.assertFalse(persistedDescriptor.has("segmentBloomFilters"));
    Assertions.assertFalse(persistedDescriptor.has("publishedBloomFilters"));
    Assertions.assertFalse(persistedDescriptor.has("bloomFilterMaxInValues"));
    final Map<String, Integer> limits = Map.of("dim1", bloomFilters.get("dim1").maxUsefulInValues());
    final SegmentChangeRequestLoad announcement = MAPPER.readValue(
        MAPPER.writeValueAsBytes(SegmentChangeRequestLoad.forAnnouncement(
            withBloom.toBuilder().bloomFilterMaxInValues(limits).build()
        )),
        SegmentChangeRequestLoad.class
    );
    Assertions.assertEquals(bloomFingerprint, announcement.getSegment().getBloomFilterFingerprint());
    Assertions.assertEquals(limits, announcement.getSegment().getBloomFilterMaxInValues());
    final DataSegment moved = announcement.getSegment().withLoadSpec(Map.of("type", "local", "path", "/other"));
    Assertions.assertNull(moved.getBloomFilterFingerprint());
    Assertions.assertTrue(moved.getBloomFilterMaxInValues().isEmpty());
  }
}
