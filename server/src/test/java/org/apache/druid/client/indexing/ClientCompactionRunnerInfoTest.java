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

package org.apache.druid.client.indexing;

import com.google.common.collect.ImmutableList;
import org.apache.druid.data.input.SegmentsSplitHintSpec;
import org.apache.druid.data.input.impl.ClusteredValueGroupsBaseTableProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.partitions.DimensionRangePartitionsSpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.server.coordinator.CompactionConfigValidationResult;
import org.apache.druid.server.coordinator.DataSourceCompactionConfig;
import org.apache.druid.server.coordinator.InlineSchemaDataSourceCompactionConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskDimensionsConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskGranularityConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskQueryTuningConfig;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public class ClientCompactionRunnerInfoTest
{
  @Test
  public void testMSQEngineWithHashedPartitionsSpecIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new HashedPartitionsSpec(100, null, null),
        Collections.emptyMap(),
        null,
        null,
        null
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: Invalid partitioning type[HashedPartitionsSpec]. Must be either 'dynamic' or 'range'",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithMaxTotalRowsIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(100, 100L),
        Collections.emptyMap(),
        null,
        null,
        null
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: 'maxTotalRows' not supported with 'dynamic' partitioning",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithNullPartitionsSpecIsInvalid()
  {
    final DataSourceCompactionConfig compactionConfig = InlineSchemaDataSourceCompactionConfig.builder()
        .forDataSource("dataSource")
        .withEngine(CompactionEngine.MSQ)
        .withTuningConfig(UserCompactionTaskQueryTuningConfig.builder().build())
        .build();
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: tuningConfig.partitionsSpec must be specified",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithDynamicPartitionsSpecIsValid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(100, null),
        Collections.emptyMap(),
        null,
        null,
        null
    );
    Assertions.assertTrue(ClientCompactionRunnerInfo.validateCompactionConfig(compactionConfig, CompactionEngine.NATIVE)
                                         .isValid());
  }

  @Test
  public void testMSQEngineWithStringDimensionsInRangePartitionsSpecIsValid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DimensionRangePartitionsSpec(100, null, ImmutableList.of("partitionDim"), false),
        Collections.emptyMap(),
        null,
        null,
        null
    );
    Assertions.assertTrue(ClientCompactionRunnerInfo.validateCompactionConfig(compactionConfig, CompactionEngine.NATIVE)
                                         .isValid());
  }

  @Test
  public void testMSQEngineWithLongDimensionsInRangePartitionsSpecIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DimensionRangePartitionsSpec(100, null, ImmutableList.of("partitionDim"), false),
        Collections.emptyMap(),
        null,
        null,
        ImmutableList.of(new LongDimensionSchema("partitionDim"))
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: Non-string partition dimension[partitionDim] of type[LONG] not supported with 'range' partition spec",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithQueryGranularityAllIsValid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(3, null),
        Collections.emptyMap(),
        new UserCompactionTaskGranularityConfig(Granularities.ALL, Granularities.ALL, false),
        null,
        null
    );
    Assertions.assertTrue(ClientCompactionRunnerInfo.validateCompactionConfig(compactionConfig, CompactionEngine.NATIVE)
                                          .isValid());
  }

  @Test
  public void testMSQEngineWithRollupFalseWithMetricsSpecIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(3, null),
        Collections.emptyMap(),
        new UserCompactionTaskGranularityConfig(null, null, false),
        new AggregatorFactory[]{new LongSumAggregatorFactory("sum", "sum")},
        null
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: 'granularitySpec.rollup' must be true if and only if 'metricsSpec' is specified",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithRollupTrueWithoutMetricsSpecIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(3, null),
        Collections.emptyMap(),
        new UserCompactionTaskGranularityConfig(null, null, true),
        null,
        null
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: 'granularitySpec.rollup' must be true if and only if 'metricsSpec' is specified",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithUnsupportedMetricsSpecIsInvalid()
  {
    // Aggregators having combiningFactory different from the aggregatorFactory are unsupported.
    final String inputColName = "added";
    final String outputColName = "sum_added";
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(3, null),
        Collections.emptyMap(),
        new UserCompactionTaskGranularityConfig(null, null, true),
        new AggregatorFactory[]{new LongSumAggregatorFactory(outputColName, inputColName)},
        null
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: Aggregator[sum_added] not supported in 'metricsSpec'",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithRollupNullWithMetricsSpecIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createMSQCompactionConfig(
        new DynamicPartitionsSpec(3, null),
        Collections.emptyMap(),
        new UserCompactionTaskGranularityConfig(null, null, null),
        new AggregatorFactory[]{new LongSumAggregatorFactory("sum", "sum")},
        null
    );
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.NATIVE
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: 'granularitySpec.rollup' must be true if and only if 'metricsSpec' is specified",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithBaseTableIsValid()
  {
    DataSourceCompactionConfig compactionConfig = createBaseTableCompactionConfig(CompactionEngine.MSQ);
    Assertions.assertTrue(
        ClientCompactionRunnerInfo.validateCompactionConfig(compactionConfig, CompactionEngine.NATIVE).isValid()
    );
  }

  @Test
  public void testNativeEngineWithBaseTableIsInvalid()
  {
    DataSourceCompactionConfig compactionConfig = createBaseTableCompactionConfig(CompactionEngine.NATIVE);
    CompactionConfigValidationResult validationResult = ClientCompactionRunnerInfo.validateCompactionConfig(
        compactionConfig,
        CompactionEngine.MSQ
    );
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "Compaction engine[native] does not support 'baseTable'; use the MSQ compaction engine.",
        validationResult.getReason()
    );
  }

  @Test
  public void testMSQEngineWithBaseTableStringRangePartitionDimensionIsValid()
  {
    final ClusteredValueGroupsBaseTableProjectionSpec baseTable =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
                                                   .columns(
                                                       new StringDimensionSchema("tenant"),
                                                       new LongDimensionSchema("__time")
                                                   )
                                                   .clusteringColumns("tenant")
                                                   .build();
    final DataSourceCompactionConfig compactionConfig = createBaseTableCompactionConfig(
        CompactionEngine.MSQ,
        new DimensionRangePartitionsSpec(100, null, ImmutableList.of("tenant"), false),
        baseTable
    );
    Assertions.assertTrue(
        ClientCompactionRunnerInfo.validateCompactionConfig(compactionConfig, CompactionEngine.NATIVE).isValid()
    );
  }

  @Test
  public void testMSQEngineWithBaseTableLongRangePartitionDimensionIsInvalid()
  {
    // baseTable configs carry their columns on the baseTable spec (no legacy dimensionsSpec); the range-partition
    // column-type check must still run at config time against those columns, not be silently skipped.
    final ClusteredValueGroupsBaseTableProjectionSpec baseTable =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
                                                   .columns(
                                                       new StringDimensionSchema("tenant"),
                                                       new LongDimensionSchema("region_id"),
                                                       new LongDimensionSchema("__time")
                                                   )
                                                   .clusteringColumns("tenant")
                                                   .build();
    final DataSourceCompactionConfig compactionConfig = createBaseTableCompactionConfig(
        CompactionEngine.MSQ,
        new DimensionRangePartitionsSpec(100, null, ImmutableList.of("region_id"), false),
        baseTable
    );
    final CompactionConfigValidationResult validationResult =
        ClientCompactionRunnerInfo.validateCompactionConfig(compactionConfig, CompactionEngine.NATIVE);
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertEquals(
        "MSQ: Non-string partition dimension[region_id] of type[LONG] not supported with 'range' partition spec",
        validationResult.getReason()
    );
  }

  private static DataSourceCompactionConfig createBaseTableCompactionConfig(CompactionEngine engine)
  {
    final ClusteredValueGroupsBaseTableProjectionSpec baseTable =
        ClusteredValueGroupsBaseTableProjectionSpec.builder()
                                                   .columns(
                                                       new StringDimensionSchema("tenant"),
                                                       new LongDimensionSchema("__time")
                                                   )
                                                   .clusteringColumns("tenant")
                                                   .build();
    return createBaseTableCompactionConfig(engine, new DynamicPartitionsSpec(100, null), baseTable);
  }

  private static DataSourceCompactionConfig createBaseTableCompactionConfig(
      CompactionEngine engine,
      PartitionsSpec partitionsSpec,
      ClusteredValueGroupsBaseTableProjectionSpec baseTable
  )
  {
    return InlineSchemaDataSourceCompactionConfig.builder()
                                                 .forDataSource("dataSource")
                                                 .withInputSegmentSizeBytes(500L)
                                                 .withSkipOffsetFromLatest(new Period(3600))
                                                 .withTuningConfig(createTuningConfig(partitionsSpec))
                                                 .withBaseTable(baseTable)
                                                 .withEngine(engine)
                                                 .build();
  }

  private static DataSourceCompactionConfig createMSQCompactionConfig(
      PartitionsSpec partitionsSpec,
      Map<String, Object> context,
      @Nullable UserCompactionTaskGranularityConfig granularitySpec,
      @Nullable AggregatorFactory[] metricsSpec,
      List<DimensionSchema> dimensions
  )
  {
    return InlineSchemaDataSourceCompactionConfig.builder()
                                                 .forDataSource("dataSource")
                                                 .withInputSegmentSizeBytes(500L)
                                                 .withSkipOffsetFromLatest(new Period(3600))
                                                 .withTuningConfig(createTuningConfig(partitionsSpec))
                                                 .withGranularitySpec(granularitySpec)
                                                 .withDimensionsSpec(new UserCompactionTaskDimensionsConfig(dimensions))
                                                 .withMetricsSpec(metricsSpec)
                                                 .withEngine(CompactionEngine.MSQ)
                                                 .withTaskContext(context)
                                                 .build();
  }

  private static UserCompactionTaskQueryTuningConfig createTuningConfig(PartitionsSpec partitionsSpec)
  {
    return new UserCompactionTaskQueryTuningConfig(
        40000,
        null,
        2000L,
        null,
        new SegmentsSplitHintSpec(new HumanReadableBytes(100000L), null),
        partitionsSpec,
        IndexSpec.builder()
                 .withDimensionCompression(CompressionStrategy.LZ4)
                 .withMetricCompression(CompressionStrategy.LZF)
                 .withLongEncoding(CompressionFactory.LongEncodingStrategy.LONGS)
                 .build(),
        IndexSpec.builder()
                 .withDimensionCompression(CompressionStrategy.LZ4)
                 .withMetricCompression(CompressionStrategy.UNCOMPRESSED)
                 .withLongEncoding(CompressionFactory.LongEncodingStrategy.AUTO)
                 .build(),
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
    );
  }

  @Test
  public void testMalformedMaxNumTasksIsAValidationFailure()
  {
    final CompactionConfigValidationResult validationResult =
        ClientCompactionRunnerInfo.validateMaxNumTasksForMSQ(Map.of("maxNumTasks", 2.5));
    Assertions.assertFalse(validationResult.isValid());
    Assertions.assertTrue(validationResult.getReason().startsWith("MSQ: "), validationResult.getReason());
    Assertions.assertTrue(
        ClientCompactionRunnerInfo.validateMaxNumTasksForMSQ(Map.of("maxNumTasks", "3")).isValid()
    );
  }
}
