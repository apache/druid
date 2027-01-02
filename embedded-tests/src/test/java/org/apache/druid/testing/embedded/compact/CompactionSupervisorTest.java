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

package org.apache.druid.testing.embedded.compact;

import org.apache.druid.catalog.guice.CatalogClientModule;
import org.apache.druid.catalog.guice.CatalogCoordinatorModule;
import org.apache.druid.client.indexing.ClientCompactionTaskQuery;
import org.apache.druid.client.indexing.TaskPayloadResponse;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.StringTuple;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.InlineInputSource;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexer.partitions.DimensionRangePartitionsSpec;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.indexing.common.task.TuningConfigBuilder;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexIOConfig;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexIngestionSpec;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexSupervisorTask;
import org.apache.druid.indexing.compact.CascadingReindexingTemplate;
import org.apache.druid.indexing.compact.CompactionSupervisorSpec;
import org.apache.druid.indexing.overlord.Segments;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Numbers;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.msq.indexing.MSQWorkerTask;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.rpc.UpdateResponse;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.metadata.DefaultIndexingStateFingerprintMapper;
import org.apache.druid.segment.metadata.IndexingStateCache;
import org.apache.druid.segment.metadata.IndexingStateFingerprintMapper;
import org.apache.druid.segment.transform.CompactionTransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.server.compaction.CompactionCandidateSearchPolicy;
import org.apache.druid.server.compaction.InlineReindexingRuleProvider;
import org.apache.druid.server.compaction.MostFragmentedIntervalFirstPolicy;
import org.apache.druid.server.compaction.ReindexingDeletionRule;
import org.apache.druid.server.compaction.ReindexingIndexSpecRule;
import org.apache.druid.server.compaction.ReindexingPartitioningRule;
import org.apache.druid.server.coordinator.ClusterCompactionConfig;
import org.apache.druid.server.coordinator.DataSourceCompactionConfig;
import org.apache.druid.server.coordinator.InlineSchemaDataSourceCompactionConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskDimensionsConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskGranularityConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskIOConfig;
import org.apache.druid.server.coordinator.UserCompactionTaskQueryTuningConfig;
import org.apache.druid.server.metrics.LatchableEmitter;
import org.apache.druid.server.metrics.StorageMonitor;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.indexing.MoreResources;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.testing.embedded.tools.EventSerializer;
import org.apache.druid.testing.embedded.tools.JsonEventSerializer;
import org.apache.druid.testing.embedded.tools.StreamGenerator;
import org.apache.druid.testing.embedded.tools.WikipediaStreamEventStreamGenerator;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.DimensionRangeShardSpec;
import org.hamcrest.Matcher;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Embedded test that runs compaction supervisors of various types.
 */
public class CompactionSupervisorTest extends EmbeddedClusterTestBase
{
  private final EmbeddedBroker broker = new EmbeddedBroker();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer()
      .setServerMemory(2_000_000_000L)
      .addProperty("druid.worker.capacity", "20");
  private final EmbeddedOverlord overlord = new EmbeddedOverlord()
      .addProperty("druid.manager.segments.pollDuration", "PT1s")
      .addProperty("druid.manager.segments.useIncrementalCache", "always");
  private final EmbeddedHistorical historical = new EmbeddedHistorical();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator()
      .addProperty("druid.manager.segments.useIncrementalCache", "always");

  @Override
  public EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .useLatchableEmitter()
                               .useDefaultTimeoutForLatchableEmitter(600)
                               .addCommonProperty("druid.auth.authorizers", "[\"allowAll\"]")
                               .addCommonProperty("druid.auth.authorizer.allowAll.type", "allowAll")
                               .addCommonProperty("druid.auth.authorizer.allowAll.policy.type", "noRestriction")
                               .addCommonProperty(
                                   "druid.policy.enforcer.allowedPolicies",
                                   "[\"org.apache.druid.query.policy.NoRestrictionPolicy\"]"
                               )
                               .addCommonProperty("druid.policy.enforcer.type", "restrictAllTables")
                               .addExtensions(CatalogClientModule.class, CatalogCoordinatorModule.class)
                               .addServer(coordinator)
                               .addServer(overlord)
                               .addServer(indexer)
                               .addServer(historical)
                               .addServer(broker)
                               .addServer(new EmbeddedRouter());
  }

  @MethodSource("getEngine")
  @ParameterizedTest(name = "compactionEngine={0}")
  public void test_ingestDayGranularity_andCompactToMonthGranularity_andCompactToYearGranularity_withInlineConfig(
      CompactionEngine compactionEngine
  )
  {
    configureCompaction(compactionEngine, null);

    // Ingest data at DAY granularity and verify
    runIngestionAtGranularity(
        "DAY",
        "2025-06-01T00:00:00.000Z,shirt,105"
        + "\n2025-06-02T00:00:00.000Z,trousers,210"
        + "\n2025-06-03T00:00:00.000Z,jeans,150"
    );
    Assertions.assertEquals(3, getNumSegmentsWith(Granularities.DAY));

    // Create a compaction config with MONTH granularity
    InlineSchemaDataSourceCompactionConfig monthGranularityConfig =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(
                new UserCompactionTaskGranularityConfig(Granularities.MONTH, null, null)
            )
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DimensionRangePartitionsSpec(null, 5000, List.of("item"), false))
                    .build()
            )
            .build();

    runCompactionWithSpec(monthGranularityConfig);
    waitForAllCompactionTasksToFinish();

    Assertions.assertEquals(0, getNumSegmentsWith(Granularities.DAY));
    Assertions.assertEquals(1, getNumSegmentsWith(Granularities.MONTH));

    verifyCompactedSegmentsHaveFingerprints(monthGranularityConfig);

    InlineSchemaDataSourceCompactionConfig yearGranConfig =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(
                new UserCompactionTaskGranularityConfig(Granularities.YEAR, null, null)
            )
            .withTuningConfig(
                  UserCompactionTaskQueryTuningConfig
                      .builder()
                      .partitionsSpec(new DimensionRangePartitionsSpec(null, 5000, List.of("item"), false))
                      .build()
            )
            .build();

    overlord.latchableEmitter().flush(); // flush events so wait for works correctly on the next round of compaction
    runCompactionWithSpec(yearGranConfig);
    waitForAllCompactionTasksToFinish();

    Assertions.assertEquals(0, getNumSegmentsWith(Granularities.DAY));
    Assertions.assertEquals(0, getNumSegmentsWith(Granularities.MONTH));
    Assertions.assertEquals(1, getNumSegmentsWith(Granularities.YEAR));

    verifyCompactedSegmentsHaveFingerprints(yearGranConfig);
  }

  @Test
  public void test_msqCompaction_sizesMaxNumTasksFromCandidateInputBytes()
  {
    configureCompaction(CompactionEngine.MSQ, null);

    // A tiny amount of data, far smaller than the default maxInputBytesPerWorker (512MiB).
    runIngestionAtGranularity(
        "DAY",
        "2025-06-01T00:00:00.000Z,shirt,105"
        + "\n2025-06-02T00:00:00.000Z,trousers,210"
    );
    Assertions.assertEquals(2, getNumSegmentsWith(Granularities.DAY));

    // Configure a generous maxNumTasks that this tiny job doesn't actually need.
    InlineSchemaDataSourceCompactionConfig monthGranularityConfig =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(
                new UserCompactionTaskGranularityConfig(Granularities.MONTH, null, null)
            )
            .withTaskContext(Map.of(QueryContextParameters.MAX_NUM_TASKS.getName(), 10))
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DynamicPartitionsSpec(null, null))
                    .build()
            )
            .build();

    runCompactionWithSpec(monthGranularityConfig);
    waitForAllCompactionTasksToFinish();

    Assertions.assertEquals(1, getNumSegmentsWith(Granularities.MONTH));

    // The single worker that ran must still have read and written all the rows, not just fewer of them.
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    Assertions.assertEquals(2, getTotalRowCount());

    ClientCompactionTaskQuery compactionTask = getLatestCompactionTaskPayload();
    Assertions.assertEquals(
        2,
        compactionTask.getContext().get(QueryContextParameters.MAX_NUM_TASKS.getName()),
        "maxNumTasks should be sized down from the configured 10 to fit this tiny job"
    );
    Assertions.assertEquals(
        "auto",
        compactionTask.getContext().get(QueryContextParameters.TASK_ASSIGNMENT_STRATEGY.getName())
    );

    // The sized-down maxNumTasks and taskAssignment=auto should mean only 1 worker task actually ran for this
    // tiny job, not the 9 workers the originally configured maxNumTasks:10 would have allowed.
    long numWorkerTasks = cluster.callApi()
                                 .getTasks(dataSource, "complete")
                                 .stream()
                                 .filter(task -> MSQWorkerTask.TYPE.equals(task.getType()))
                                 .count();
    Assertions.assertEquals(1, numWorkerTasks, "expected exactly 1 MSQ worker task to be launched for this tiny job");
  }

  @Test
  public void test_msqCompaction_largeAvgSegmentSize_usesMaxStrategy()
  {
    configureCompaction(CompactionEngine.MSQ, null);

    // 2 segments (one per day), 5 rows each. Average rows/segment (5) exceeds the maxRowsPerSegment target (2)
    // configured below, so this should pick MAX over AUTO regardless of actual segment byte sizes.
    runIngestionAtGranularity(
        "DAY",
        "2025-06-01T00:00:00.000Z,shirt,105\n"
        + "2025-06-01T01:00:00.000Z,hat,110\n"
        + "2025-06-01T02:00:00.000Z,shirt,115\n"
        + "2025-06-01T03:00:00.000Z,hat,120\n"
        + "2025-06-01T04:00:00.000Z,shirt,125\n"
        + "2025-06-02T00:00:00.000Z,trousers,210\n"
        + "2025-06-02T01:00:00.000Z,hat,215\n"
        + "2025-06-02T02:00:00.000Z,trousers,220\n"
        + "2025-06-02T03:00:00.000Z,hat,225\n"
        + "2025-06-02T04:00:00.000Z,trousers,230"
    );
    Assertions.assertEquals(2, getNumSegmentsWith(Granularities.DAY));

    InlineSchemaDataSourceCompactionConfig monthGranularityConfig =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(
                new UserCompactionTaskGranularityConfig(Granularities.MONTH, null, null)
            )
            .withTaskContext(Map.of(
                QueryContextParameters.MAX_NUM_TASKS.getName(), 10,
                QueryContextParameters.TASK_ASSIGNMENT_STRATEGY.getName(), "auto"
            ))
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DynamicPartitionsSpec(2, null))
                    .build()
            )
            .build();

    runCompactionWithSpec(monthGranularityConfig);
    waitForAllCompactionTasksToFinish();

    // The job still completes correctly: all rows survive, just not sized down to a tight worker count.
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    Assertions.assertEquals(10, getTotalRowCount());

    ClientCompactionTaskQuery compactionTask = getLatestCompactionTaskPayload();
    Assertions.assertEquals(
        10,
        compactionTask.getContext().get(QueryContextParameters.MAX_NUM_TASKS.getName()),
        "maxNumTasks should be left as configured since the output partition count can't be predicted"
    );
    Assertions.assertEquals(
        "max",
        compactionTask.getContext().get(QueryContextParameters.TASK_ASSIGNMENT_STRATEGY.getName())
    );
  }

  @MethodSource("getPolicyAndPartition")
  @ParameterizedTest(name = "partitionsSpec={0}")
  public void test_minorCompactionWithMSQ(MostFragmentedIntervalFirstPolicy policy, PartitionsSpec partitionsSpec)
  {
    configureCompaction(CompactionEngine.MSQ, policy);

    ingest1kRecords();
    ingest1kRecords();

    overlord.latchableEmitter().waitForNextEvent(event -> event.hasMetricName("segment/metadataCache/sync/time"));
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    Assertions.assertEquals(2, getNumSegmentsWith(Granularities.DAY));
    Assertions.assertEquals(2000, getTotalRowCount());

    // Create a compaction config with DAY granularity
    InlineSchemaDataSourceCompactionConfig dayGranularityConfig =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(new UserCompactionTaskGranularityConfig(Granularities.DAY, null, false))
            .withDimensionsSpec(new UserCompactionTaskDimensionsConfig(
                WikipediaStreamEventStreamGenerator.dimensions()
                                                   .stream()
                                                   .map(StringDimensionSchema::new)
                                                   .collect(Collectors.toUnmodifiableList())))
            .withTaskContext(Map.of("useConcurrentLocks", true))
            .withIoConfig(new UserCompactionTaskIOConfig(true))
            .withTuningConfig(UserCompactionTaskQueryTuningConfig.builder().partitionsSpec(partitionsSpec).build())
            .build();

    runCompactionWithSpec(dayGranularityConfig);
    waitForAllCompactionTasksToFinish();

    pauseCompaction(dayGranularityConfig);

    overlord.latchableEmitter().waitForNextEvent(event -> event.hasMetricName("segment/metadataCache/sync/time"));
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    Assertions.assertEquals(1, getNumSegmentsWith(Granularities.DAY));
    Assertions.assertEquals(2000, getTotalRowCount());

    verifyCompactedSegmentsHaveFingerprints(dayGranularityConfig);

    // ingest another 2k
    ingest1kRecords();
    ingest1kRecords();

    overlord.latchableEmitter().waitForNextEvent(event -> event.hasMetricName("segment/metadataCache/sync/time"));
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    Assertions.assertEquals(3, getNumSegmentsWith(Granularities.DAY));
    Assertions.assertEquals(4000, getTotalRowCount());

    long totalUsed = overlord.latchableEmitter().getMetricValues(
        "segment/metadataCache/used/count",
        Map.of(DruidMetrics.DATASOURCE, dataSource)
    ).stream().reduce((first, second) -> second).orElse(0).longValue();

    runCompactionWithSpec(dayGranularityConfig);
    waitForAllCompactionTasksToFinish();

    // wait for new segments have been updated to the cache
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("segment/metadataCache/used/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasValueMatching(Matchers.greaterThan(totalUsed)));

    // performed minor compaction: 1 previously compacted segment + 1 recently compacted segment from minor compaction
    Assertions.assertEquals(2, getNumSegmentsWith(Granularities.DAY));
    Assertions.assertEquals(4000, getTotalRowCount());
  }

  @MethodSource("getEngine")
  @ParameterizedTest(name = "compactionEngine={0}")
  public void test_compaction_withPersistLastCompactionStateFalse_storesOnlyFingerprint(CompactionEngine compactionEngine)
  {
    // Configure cluster with storeCompactionStatePerSegment=false
    final UpdateResponse updateResponse = cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(
            new ClusterCompactionConfig(1.0, 100, null, true, compactionEngine, false)
        )
    );
    Assertions.assertTrue(updateResponse.isSuccess());

    // Ingest data at DAY granularity
    runIngestionAtGranularity(
        "DAY",
        "2025-06-01T00:00:00.000Z,shirt,105\n"
        + "2025-06-02T00:00:00.000Z,trousers,210"
    );
    Assertions.assertEquals(2, getNumSegmentsWith(Granularities.DAY));

    // Create compaction config to compact to MONTH granularity
    InlineSchemaDataSourceCompactionConfig monthConfig =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(
                new UserCompactionTaskGranularityConfig(Granularities.MONTH, null, null)
            )
            .withTuningConfig(
                  UserCompactionTaskQueryTuningConfig
                      .builder()
                      .partitionsSpec(new DimensionRangePartitionsSpec(1000, null, List.of("item"), false))
                      .build()
            )
            .build();

    runCompactionWithSpec(monthConfig);
    waitForAllCompactionTasksToFinish();

    verifySegmentsHaveNullLastCompactionStateAndNonNullFingerprint();
  }

  @Test
  public void test_cascadingCompactionTemplate_multiplePeriodsApplyDifferentCompactionRules()
  {
    // Configure cluster with MSQ engine and storeCompactionStatePerSegment=false
    final UpdateResponse updateResponse = cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(
            new ClusterCompactionConfig(1.0, 100, null, true, CompactionEngine.MSQ, false)
        )
    );
    Assertions.assertTrue(updateResponse.isSuccess());


    DateTime now = DateTimes.nowUtc();

    // Note that we are purposely creating events in intervals like this to make the test deterministic regardless of when it is run.
    // The supervisor will use the current time as reference time to determine which rules apply to which segments so we take extra
    // care to create segments that fall cleanly into the different rule periods that we are testing.
    String freshEvents = generateEventsInInterval(
        new Interval(now.minusHours(4), now),
        4,
        Duration.ofMinutes(30).toMillis()
    );
    String hourRuleEvents = generateEventsInInterval(
        new Interval(now.minusDays(3), now.minusDays(2)),
        5,
        Duration.ofMinutes(90).toMillis()
    );
    String dayRuleEvents = generateEventsInInterval(
        new Interval(now.minusDays(31), now.minusDays(14)),
        7,
        Duration.ofHours(25).toMillis()
    );

    String allData = freshEvents + "\n" + hourRuleEvents + "\n" + dayRuleEvents;

    runIngestionAtGranularity(
        "FIFTEEN_MINUTE",
        allData
    );
    Assertions.assertEquals(16, getNumSegmentsWith(Granularities.FIFTEEN_MINUTE));

    ReindexingPartitioningRule hourRule = new ReindexingPartitioningRule(
        "hourRule",
        "Compact to HOUR granularity for data older than 1 days",
        Period.days(1),
        Granularities.HOUR,
        new DimensionRangePartitionsSpec(1000, null, List.of("item"), false),
        null
    );
    ReindexingPartitioningRule dayRule = new ReindexingPartitioningRule(
        "dayRule",
        "Compact to DAY granularity for data older than 7 days",
        Period.days(7),
        Granularities.DAY,
        new DimensionRangePartitionsSpec(1000, null, List.of("item"), false),
        null
    );

    ReindexingDeletionRule deletionRule = new ReindexingDeletionRule(
        "deletionRule",
        "Drop rows where item is 'hat'",
        Period.days(7),
        new EqualityFilter("item", ColumnType.STRING, "hat", null),
        null
    );

    ReindexingIndexSpecRule indexSpecRule = new ReindexingIndexSpecRule(
        "indexSpecRule",
        null,
        Period.days(7),
        new IndexSpec.Builder().withDimensionCompression(CompressionStrategy.ZSTD).build()
    );

    InlineReindexingRuleProvider ruleProvider = InlineReindexingRuleProvider
        .builder()
        .partitioningRules(List.of(hourRule, dayRule))
        .deletionRules(List.of(deletionRule))
        .indexSpecRules(List.of(indexSpecRule))
        .build();

    CascadingReindexingTemplate cascadingReindexingTemplate = CascadingReindexingTemplate.builder()
        .forDataSource(dataSource)
        .withRuleProvider(ruleProvider)
        .withDefaultSegmentGranularity(Granularities.HOUR)
        .withDefaultPartitionsSpec(new DynamicPartitionsSpec(null, null))
        .build();
    runCompactionWithSpec(cascadingReindexingTemplate);
    waitForAllCompactionTasksToFinish();
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(4, getNumSegmentsWith(Granularities.FIFTEEN_MINUTE));
    Assertions.assertEquals(5, getNumSegmentsWith(Granularities.HOUR));
    Assertions.assertEquals(4, getNumSegmentsWith(Granularities.DAY));
    verifyEventCountOlderThan(Period.days(7), "item", "hat", 0);
  }

  @Test
  public void test_cascadingCompactionTemplate_skipIntervalsExcludeConfiguredWindow()
  {
    // Configure cluster with MSQ engine
    final UpdateResponse updateResponse = cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(
            new ClusterCompactionConfig(1.0, 100, null, true, CompactionEngine.MSQ, false)
        )
    );
    Assertions.assertTrue(updateResponse.isSuccess());

    DateTime now = DateTimes.nowUtc();

    // Both windows are older than the 1-day partitioning rule threshold below, so the rule would
    // normally apply to both. skipIntervals is the only thing that should stop compactedWindow's
    // sibling, skippedWindow, from being compacted.
    Interval compactedWindow = new Interval(now.minusDays(31), now.minusDays(14));
    Interval skippedWindow = new Interval(now.minusDays(3), now.minusDays(2));

    String compactedWindowEvents = generateEventsInInterval(compactedWindow, 7, Duration.ofHours(25).toMillis());
    String skippedWindowEvents = generateEventsInInterval(skippedWindow, 5, Duration.ofMinutes(90).toMillis());

    runIngestionAtGranularity("FIFTEEN_MINUTE", compactedWindowEvents + "\n" + skippedWindowEvents);

    final Set<SegmentId> segmentIdsInSkippedWindowBeforeCompaction = getSegmentIdsOverlapping(skippedWindow);
    Assertions.assertFalse(segmentIdsInSkippedWindowBeforeCompaction.isEmpty());

    ReindexingPartitioningRule hourRule = new ReindexingPartitioningRule(
        "hourRule",
        "Compact to HOUR granularity for data older than 1 day",
        Period.days(1),
        Granularities.HOUR,
        new DynamicPartitionsSpec(null, null),
        null
    );

    InlineReindexingRuleProvider ruleProvider = InlineReindexingRuleProvider
        .builder()
        .partitioningRules(List.of(hourRule))
        .build();

    CascadingReindexingTemplate cascadingReindexingTemplate = CascadingReindexingTemplate.builder()
        .forDataSource(dataSource)
        .withRuleProvider(ruleProvider)
        .withSkipIntervals(List.of(skippedWindow))
        .withDefaultSegmentGranularity(Granularities.HOUR)
        .withDefaultPartitionsSpec(new DynamicPartitionsSpec(null, null))
        .build();
    runCompactionWithSpec(cascadingReindexingTemplate);
    waitForAllCompactionTasksToFinish();
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    // Sanity check that the supervisor actually ran compaction on the non-skipped window, so this
    // test would fail if the supervisor skipped everything rather than just the configured window.
    Assertions.assertTrue(
        allSegmentsOverlappingAreAlignedTo(compactedWindow, Granularities.HOUR),
        "expected segments in the non-skipped window to be aligned to HOUR granularity after compaction"
    );

    // If compaction had touched skippedWindow, it would replace the original segments with new
    // ones (new version and/or interval). Identical segment IDs before and after prove the
    // configured skipIntervals window was never compacted.
    Assertions.assertEquals(
        segmentIdsInSkippedWindowBeforeCompaction,
        getSegmentIdsOverlapping(skippedWindow),
        "segments in the configured skipIntervals window should be untouched by compaction"
    );
  }

  @Test
  public void test_cascadingReindexing_withVirtualColumnOnNestedData_filtersCorrectly()
  {
    // Virtual Columns on nested data is only supported with MSQ compaction engine right now.
    CompactionEngine compactionEngine = CompactionEngine.MSQ;
    configureCompaction(compactionEngine, null);

    String jsonDataWithNestedColumn =
        "{\"timestamp\":\"2025-06-01T00:00:00.000Z\",\"item\":\"shirt\",\"value\":105,"
        + "\"extraInfo\":{\"fieldA\":\"valueA\",\"fieldB\":\"valueB\"}}\n"
        + "{\"timestamp\":\"2025-06-02T00:00:00.000Z\",\"item\":\"trousers\",\"value\":210,"
        + "\"extraInfo\":{\"fieldA\":\"valueC\",\"fieldB\":\"valueD\"}}\n"
        + "{\"timestamp\":\"2025-06-03T00:00:00.000Z\",\"item\":\"jeans\",\"value\":150,"
        + "\"extraInfo\":{\"fieldA\":\"valueA\",\"fieldB\":\"valueE\"}}\n"
        + "{\"timestamp\":\"2025-06-04T00:00:00.000Z\",\"item\":\"hat\",\"value\":50,"
        + "\"extraInfo\":{\"fieldA\":\"valueF\",\"fieldB\":\"valueG\"}}";

    final TaskBuilder.Index task = TaskBuilder
        .ofTypeIndex()
        .dataSource(dataSource)
        .jsonInputFormat()
        .inlineInputSourceWithData(jsonDataWithNestedColumn)
        .isoTimestampColumn("timestamp")
        .schemaDiscovery()
        .segmentGranularity("DAY");

    cluster.callApi().runTask(task.withId(IdUtils.getRandomId()), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(4, getTotalRowCount());

    VirtualColumns virtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn(
            "extractedFieldA",
            "json_value(extraInfo, '$.fieldA')",
            ColumnType.STRING,
            TestExprMacroTable.INSTANCE
        )
    );

    ReindexingDeletionRule deletionRule = new ReindexingDeletionRule(
        "deleteByNestedField",
        "Remove rows where extraInfo.fieldA = 'valueA'",
        Period.days(7),
        new EqualityFilter("extractedFieldA", ColumnType.STRING, "valueA", null),
        virtualColumns
    );

    CascadingReindexingTemplate cascadingTemplate = CascadingReindexingTemplate.builder()
        .forDataSource(dataSource)
        .withRuleProvider(InlineReindexingRuleProvider.builder()
                                    .deletionRules(List.of(deletionRule))
                                    .build())
        .withDefaultSegmentGranularity(Granularities.DAY)
        .withDefaultPartitionsSpec(new DynamicPartitionsSpec(null, null))
        .build();

    runCompactionWithSpec(cascadingTemplate);

    // vsf storage monitor metrics are only emitted for MSQ ingestion, so picked this compaction test at random to test
    LatchableEmitter emitter = indexer.latchableEmitter();
    emitter.waitForNextEvent(event -> event.hasMetricName(StorageMonitor.VSF_LOAD_COUNT));

    waitForAllCompactionTasksToFinish();

    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    // Verify: Should have 2 rows left (valueA appeared in 2 rows, both filtered out)
    Assertions.assertEquals(2, getTotalRowCount());

    // Verify the correct rows were filtered
    verifyNoRowsWithNestedValue("extraInfo", "fieldA", "valueA");

    List<ServiceMetricEvent> loadBeginEvents = emitter.getMetricEvents(StorageMonitor.VSF_LOAD_BEGIN_COUNT);
    List<ServiceMetricEvent> loadEvents = emitter.getMetricEvents(StorageMonitor.VSF_LOAD_COUNT);
    long loadBeginCount = 0, loadCount = 0;
    for (ServiceMetricEvent event : loadBeginEvents) {
      loadBeginCount += event.getValue().longValue();
      Assertions.assertNotNull(event.getUserDims().get("taskId"));
      Assertions.assertNotNull(event.getUserDims().get("groupId"));
    }
    for (ServiceMetricEvent event : loadEvents) {
      loadCount += event.getValue().longValue();
      Assertions.assertNotNull(event.getUserDims().get("taskId"));
      Assertions.assertNotNull(event.getUserDims().get("groupId"));
    }
    MatcherAssert.assertThat(loadBeginCount, Matchers.greaterThan(0L));
    MatcherAssert.assertThat(loadCount, Matchers.greaterThan(0L));
  }

  @Test
  public void test_compaction_cluster_by_virtualcolumn()
  {
    // Virtual Columns on nested data is only supported with MSQ compaction engine right now.
    CompactionEngine compactionEngine = CompactionEngine.MSQ;
    configureCompaction(compactionEngine, null);

    String jsonDataWithNestedColumn =
        """
            {"timestamp": "2023-01-01T00:00:00", "str":"a",    "obj":{"a": "ll"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"",     "obj":{"a": "mm"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"null", "obj":{"a": "nn"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"b",    "obj":{"a": "oo"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"c",    "obj":{"a": "pp"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"d",    "obj":{"a": "qq"}}
            {"timestamp": "2023-01-01T00:00:00", "str":null,   "obj":{"a": "rr"}}
            """;

    final TaskBuilder.Index task = TaskBuilder
        .ofTypeIndex()
        .dataSource(dataSource)
        .jsonInputFormat()
        .inlineInputSourceWithData(jsonDataWithNestedColumn)
        .isoTimestampColumn("timestamp")
        .schemaDiscovery()
        .granularitySpec("DAY", null, false);

    cluster.callApi().runTask(task.withId(IdUtils.getRandomId()), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(7, getTotalRowCount());

    VirtualColumns virtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v0", "json_value(obj, '$.a')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    InlineSchemaDataSourceCompactionConfig config =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withTransformSpec(
                new CompactionTransformSpec(
                    null,
                    virtualColumns
                )
            )
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DimensionRangePartitionsSpec(4, null, List.of("v0"), false))
                    .build()
            )
            .build();

    runCompactionWithSpec(config);
    waitForAllCompactionTasksToFinish();

    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    List<DataSegment> segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord).stream().toList();
    Assertions.assertEquals(2, segments.size());
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v0"),
            virtualColumns,
            null,
            StringTuple.create("oo"),
            0,
            2
        ),
        segments.get(0).getShardSpec()
    );
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v0"),
            virtualColumns,
            StringTuple.create("oo"),
            null,
            1,
            2
        ),
        segments.get(1).getShardSpec()
    );
  }

  @Test
  public void test_compaction_cluster_by_virtualcolumn_rollup()
  {
    // Virtual Columns on nested data is only supported with MSQ compaction engine right now.
    CompactionEngine compactionEngine = CompactionEngine.MSQ;
    configureCompaction(compactionEngine, null);

    String jsonDataWithNestedColumn =
        """
            {"timestamp": "2023-01-01T00:00:00", "str":"a",    "obj":{"a": "ll"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"",     "obj":{"a": "mm"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"null", "obj":{"a": "nn"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"b",    "obj":{"a": "oo"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"c",    "obj":{"a": "pp"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"d",    "obj":{"a": "qq"}}
            {"timestamp": "2023-01-01T00:00:00", "str":null,   "obj":{"a": "rr"}}
            """;

    final TaskBuilder.Index task = TaskBuilder
        .ofTypeIndex()
        .dataSource(dataSource)
        .jsonInputFormat()
        .inlineInputSourceWithData(jsonDataWithNestedColumn)
        .isoTimestampColumn("timestamp")
        .schemaDiscovery()
        .dataSchema(builder -> builder.withAggregators(new CountAggregatorFactory("count")))
        .granularitySpec("DAY", "MINUTE", true);

    cluster.callApi().runTask(task.withId(IdUtils.getRandomId()), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(7, getTotalRowCount());

    VirtualColumns virtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn(
            "v0",
            "json_value(obj, '$.a')",
            ColumnType.STRING,
            TestExprMacroTable.INSTANCE
        )
    );

    InlineSchemaDataSourceCompactionConfig config =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withTransformSpec(
                new CompactionTransformSpec(
                    null,
                    virtualColumns
                )
            )
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DimensionRangePartitionsSpec(4, null, List.of("v0"), false))
                    .build()
            )
            .build();

    runCompactionWithSpec(config);
    waitForAllCompactionTasksToFinish();

    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    List<DataSegment> segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord).stream().toList();
    Assertions.assertEquals(2, segments.size());
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v0"),
            virtualColumns,
            null,
            StringTuple.create("oo"),
            0,
            2
        ),
        segments.get(0).getShardSpec()
    );
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v0"),
            virtualColumns,
            StringTuple.create("oo"),
            null,
            1,
            2
        ),
        segments.get(1).getShardSpec()
    );
  }

  @Test
  public void test_compaction_cluster_by_nested_virtualcolumn()
  {
    // Virtual Columns on nested data is only supported with MSQ compaction engine right now.
    CompactionEngine compactionEngine = CompactionEngine.MSQ;
    configureCompaction(compactionEngine, null);

    String jsonDataWithNestedColumn =
        """
            {"timestamp": "2023-01-01T00:00:00", "str":"a",    "obj":{"a": "LL"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"",     "obj":{"a": "MM"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"null", "obj":{"a": "NN"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"b",    "obj":{"a": "OO"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"c",    "obj":{"a": "PP"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"d",    "obj":{"a": "QQ"}}
            {"timestamp": "2023-01-01T00:00:00", "str":null,   "obj":{"a": "RR"}}
            """;

    final TaskBuilder.Index task = TaskBuilder
        .ofTypeIndex()
        .dataSource(dataSource)
        .jsonInputFormat()
        .inlineInputSourceWithData(jsonDataWithNestedColumn)
        .isoTimestampColumn("timestamp")
        .schemaDiscovery()
        .granularitySpec("DAY", null, false);

    cluster.callApi().runTask(task.withId(IdUtils.getRandomId()), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(7, getTotalRowCount());

    // getClusterByVirtualColumnMappings does the order 'backwards' since it finds the column referenced by the
    // clustered by expression and then adds its dependencies after when collecting virtual columns. this test will
    // fail if that ever changes (unless we do something like make equals on VirtualColumns not care about order)
    VirtualColumns virtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v1", "lower(\"v0\")", ColumnType.STRING, TestExprMacroTable.INSTANCE),
        new NestedFieldVirtualColumn("obj", "$.a", "v0", ColumnType.STRING)
    );

    InlineSchemaDataSourceCompactionConfig config =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withTransformSpec(
                new CompactionTransformSpec(
                    null,
                    virtualColumns
                )
            )
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DimensionRangePartitionsSpec(4, null, List.of("v1"), false))
                    .build()
            )
            .build();

    runCompactionWithSpec(config);
    waitForAllCompactionTasksToFinish();

    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    List<DataSegment> segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord).stream().toList();
    Assertions.assertEquals(2, segments.size());
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v1"),
            virtualColumns,
            null,
            StringTuple.create("oo"),
            0,
            2
        ),
        segments.get(0).getShardSpec()
    );
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v1"),
            virtualColumns,
            StringTuple.create("oo"),
            null,
            1,
            2
        ),
        segments.get(1).getShardSpec()
    );
  }

  @Test
  public void test_compaction_cluster_by_nested_virtualcolumn_rollup()
  {
    // Virtual Columns on nested data is only supported with MSQ compaction engine right now.
    CompactionEngine compactionEngine = CompactionEngine.MSQ;
    configureCompaction(compactionEngine, null);

    String jsonDataWithNestedColumn =
        """
            {"timestamp": "2023-01-01T00:00:00", "str":"a",    "obj":{"a": "LL"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"",     "obj":{"a": "MM"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"null", "obj":{"a": "NN"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"b",    "obj":{"a": "OO"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"c",    "obj":{"a": "PP"}}
            {"timestamp": "2023-01-01T00:00:00", "str":"d",    "obj":{"a": "QQ"}}
            {"timestamp": "2023-01-01T00:00:00", "str":null,   "obj":{"a": "RR"}}
            """;

    final TaskBuilder.Index task = TaskBuilder
        .ofTypeIndex()
        .dataSource(dataSource)
        .jsonInputFormat()
        .inlineInputSourceWithData(jsonDataWithNestedColumn)
        .isoTimestampColumn("timestamp")
        .schemaDiscovery()
        .dataSchema(builder -> builder.withAggregators(new CountAggregatorFactory("count")))
        .granularitySpec("DAY", "MINUTE", true);

    cluster.callApi().runTask(task.withId(IdUtils.getRandomId()), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    Assertions.assertEquals(7, getTotalRowCount());

    // getClusterByVirtualColumnMappings does the order 'backwards' since it finds the column referenced by the
    // clustered by expression and then adds its dependencies after when collecting virtual columns. this test will
    // fail if that ever changes (unless we do something like make equals on VirtualColumns not care about order)
    VirtualColumns virtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v1", "lower(\"v0\")", ColumnType.STRING, TestExprMacroTable.INSTANCE),
        new NestedFieldVirtualColumn("obj", "$.a", "v0", ColumnType.STRING)
    );

    InlineSchemaDataSourceCompactionConfig config =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withTransformSpec(
                new CompactionTransformSpec(
                    null,
                    virtualColumns
                )
            )
            .withTuningConfig(
                UserCompactionTaskQueryTuningConfig
                    .builder()
                    .partitionsSpec(new DimensionRangePartitionsSpec(4, null, List.of("v1"), false))
                    .build()
            )
            .build();

    runCompactionWithSpec(config);
    waitForAllCompactionTasksToFinish();

    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    List<DataSegment> segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord).stream().toList();
    Assertions.assertEquals(2, segments.size());
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v1"),
            virtualColumns,
            null,
            StringTuple.create("oo"),
            0,
            2
        ),
        segments.get(0).getShardSpec()
    );
    Assertions.assertEquals(
        new DimensionRangeShardSpec(
            List.of("v1"),
            virtualColumns,
            StringTuple.create("oo"),
            null,
            1,
            2
        ),
        segments.get(1).getShardSpec()
    );
  }

  /**
   * Tests that when a compaction task filters out all rows using a transform spec,
   * tombstones are created to properly drop the old segments. This test covers both
   * hash and range partitioning strategies.
   * <p>
   * This regression test addresses a bug where compaction with transforms that filter
   * all rows would succeed but not create tombstones, leaving old segments visible
   * and causing indefinite compaction retries.
   */
  @MethodSource("getEngineAndPartitionType")
  @ParameterizedTest(name = "compactionEngine={0}, partitionType={1}")
  public void test_compactionWithTransformFilteringAllRows_createsTombstones(
      CompactionEngine compactionEngine,
      String partitionType
  )
  {
    configureCompaction(compactionEngine, null);

    runIngestionAtGranularity(
        "DAY",
        "2025-06-01T00:00:00.000Z,hat,105"
        + "\n2025-06-02T00:00:00.000Z,shirt,210"
        + "\n2025-06-03T00:00:00.000Z,shirt,150"
    );

    int initialSegmentCount = getNumSegmentsWith(Granularities.DAY);
    Assertions.assertEquals(3, initialSegmentCount, "Should have 3 initial segments");

    InlineSchemaDataSourceCompactionConfig.Builder builder = InlineSchemaDataSourceCompactionConfig
        .builder()
        .forDataSource(dataSource)
        .withSkipOffsetFromLatest(Period.seconds(0))
        .withGranularitySpec(
            new UserCompactionTaskGranularityConfig(Granularities.DAY, null, null)
        )
        .withTransformSpec(
            // This filter drops all rows: expression "false" always evaluates to false
            new CompactionTransformSpec(
                new NotDimFilter(new EqualityFilter("item", ColumnType.STRING, "shirt", null)),
                null
            )
        );

    if (compactionEngine == CompactionEngine.NATIVE) {
      builder = builder.withIoConfig(
          // Enable REPLACE mode to create tombstones when no segments are produced
          new UserCompactionTaskIOConfig(true)
      );
    }

    if ("range".equals(partitionType)) {
      builder.withTuningConfig(
          UserCompactionTaskQueryTuningConfig
              .builder()
              .partitionsSpec(new DimensionRangePartitionsSpec(null, 5000, List.of("item"), false))
              .maxNumConcurrentSubTasks(2)
              .build()
      );
    } else {
      builder.withTuningConfig(
          UserCompactionTaskQueryTuningConfig
              .builder()
              .partitionsSpec(new HashedPartitionsSpec(null, null, null))
              .maxNumConcurrentSubTasks(2)
              .build()
      );
    }

    InlineSchemaDataSourceCompactionConfig compactionConfig = builder.build();

    runCompactionWithSpec(compactionConfig);
    waitForAllCompactionTasksToFinish();
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    int finalSegmentCount = getNumSegmentsWith(Granularities.DAY);
    Assertions.assertEquals(
        1,
        finalSegmentCount,
        "2 of 3 segments should be dropped via tombstones when transform filters all rows where item = 'shirt'"
    );
  }

  @MethodSource("getEngine")
  @ParameterizedTest(name = "compactionEngine={0}")
  public void test_compaction_legacy_string_discovery_sparse_column(
      CompactionEngine compactionEngine
  )
  {
    // test for a bug encountered where ordering contained columns not in dimensions list
    configureCompaction(compactionEngine, null);
    String jsonallnull =
        """
            {"timestamp": "2026-03-04T00:00:00", "string":[], "another_string": "a"}
            {"timestamp": "2026-03-04T00:00:00", "string":[], "another_string": "b"}
            """;

    final TaskBuilder.Index task = TaskBuilder
        .ofTypeIndex()
        .dataSource(dataSource)
        .jsonInputFormat()
        .inlineInputSourceWithData(jsonallnull)
        .isoTimestampColumn("timestamp")
        .dataSchema(builder -> builder.withDimensions(DimensionsSpec.builder().build()))
        .segmentGranularity("DAY");

    cluster.callApi().runTask(task.withId(IdUtils.getRandomId()), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);

    List<DataSegment> segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord).stream().toList();
    Assertions.assertEquals(1, segments.size());
    Assertions.assertEquals(1, segments.get(0).getDimensions().size());

    // switch to year granularity to trigger compaction
    InlineSchemaDataSourceCompactionConfig config =
        InlineSchemaDataSourceCompactionConfig
            .builder()
            .forDataSource(dataSource)
            .withSkipOffsetFromLatest(Period.seconds(0))
            .withGranularitySpec(
                new UserCompactionTaskGranularityConfig(Granularities.YEAR, null, null)
            )
            .withTuningConfig(
                  UserCompactionTaskQueryTuningConfig
                      .builder()
                      .partitionsSpec(new DynamicPartitionsSpec(null, null))
                      .build()
            )
            .build();

    runCompactionWithSpec(config);
    waitForAllCompactionTasksToFinish();

    segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord).stream().toList();
    Assertions.assertEquals(1, segments.size());
    Assertions.assertEquals(1, segments.get(0).getDimensions().size());
  }

  private void configureCompaction(CompactionEngine compactionEngine, @Nullable CompactionCandidateSearchPolicy policy)
  {
    final UpdateResponse updateResponse = cluster.callApi().onLeaderOverlord(
        o -> o.updateClusterCompactionConfig(new ClusterCompactionConfig(
            1.0,
            100,
            policy,
            true,
            compactionEngine,
            true
        ))
    );
    Assertions.assertTrue(updateResponse.isSuccess());
  }

  protected void ingest1kRecords()
  {
    final EventSerializer serializer = new JsonEventSerializer(overlord.bindings().jsonMapper());
    final StreamGenerator streamGenerator = new WikipediaStreamEventStreamGenerator(serializer, 500, 100);
    List<byte[]> records = streamGenerator.generateEvents(2);

    final InlineInputSource input = new InlineInputSource(
        records.stream().map(b -> new String(b, StandardCharsets.UTF_8)).collect(Collectors.joining("\n")));
    final ParallelIndexIOConfig ioConfig = new ParallelIndexIOConfig(
        input,
        new JsonInputFormat(null, null, null, null, null),
        true,
        null
    );
    final ParallelIndexIngestionSpec indexIngestionSpec = new ParallelIndexIngestionSpec(
        DataSchema.builder()
                  .withDataSource(dataSource)
                  .withTimestamp(new TimestampSpec("timestamp", "iso", null))
                  .withDimensions(DimensionsSpec.builder().useSchemaDiscovery(true).build())
                  .build(),
        ioConfig,
        TuningConfigBuilder.forParallelIndexTask().build()
    );
    final String taskId = EmbeddedClusterApis.newTaskId(dataSource);
    final ParallelIndexSupervisorTask task = new ParallelIndexSupervisorTask(
        taskId,
        null,
        null,
        indexIngestionSpec,
        null
    );
    cluster.callApi().submitTask(task);
    cluster.callApi().waitForTaskToSucceed(taskId, overlord);
  }

  private int getTotalRowCount()
  {
    return Numbers.parseInt(cluster.runSql("SELECT COUNT(*) as cnt FROM \"%s\"", dataSource));
  }

  private void verifyNoRowsWithNestedValue(String nestedColumn, String field, String value)
  {
    String result = cluster.runSql(
        "SELECT COUNT(*) as cnt FROM \"%s\" WHERE json_value(%s, '$.%s') = '%s'",
        dataSource,
        nestedColumn,
        field,
        value
    );
    Assertions.assertEquals(
        0,
        Numbers.parseInt(result),
        StringUtils.format("Expected no rows where %s.%s = '%s'", nestedColumn, field, value)
    );
  }

  private String generateEventsInInterval(Interval interval, int numEvents, long spacingMillis)
  {
    List<String> events = new ArrayList<>();

    for (int i = 1; i <= numEvents; i++) {
      DateTime eventTime = interval.getStart().plus(spacingMillis * i);
      if (eventTime.isAfter(interval.getEnd())) {
        throw new IAE("Interval cannot fit [%d] events with spacing of [%d] millis", numEvents, spacingMillis);
      }
      String item = i % 2 == 0 ? "hat" : "shirt";
      int metricValue = 100 + i * 5;
      events.add(eventTime + "," + item + "," + metricValue);
    }

    return String.join("\n", events);
  }

  private void verifySegmentsHaveNullLastCompactionStateAndNonNullFingerprint()
  {
    overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.ONLY_VISIBLE)
        .forEach(segment -> {
          Assertions.assertNull(
              segment.getLastCompactionState(),
              "Segment " + segment.getId() + " should have null lastCompactionState"
          );
          Assertions.assertNotNull(
              segment.getIndexingStateFingerprint(),
              "Segment " + segment.getId() + " should have non-null indexingStateFingerprint"
          );
        });
  }

  private void verifyCompactedSegmentsHaveFingerprints(DataSourceCompactionConfig compactionConfig)
  {
    IndexingStateCache cache = overlord.bindings().getInstance(IndexingStateCache.class);
    IndexingStateFingerprintMapper fingerprintMapper = new DefaultIndexingStateFingerprintMapper(
        cache,
        new DefaultObjectMapper()
    );
    String expectedFingerprint = fingerprintMapper.generateFingerprint(
        dataSource,
        compactionConfig.toCompactionState()
    );

    overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.ONLY_VISIBLE)
        .forEach(segment -> {
          Assertions.assertEquals(
              expectedFingerprint,
              segment.getIndexingStateFingerprint(),
              "Segment " + segment.getId() + " fingerprint should match expected fingerprint"
          );
        });
  }

  private void runCompactionWithSpec(DataSourceCompactionConfig config)
  {
    cluster.callApi().postSupervisor(new CompactionSupervisorSpec(config, false, null));
  }

  /**
   * Fetches the payload of the most recently completed "compact" task for {@link #dataSource}.
   */
  private ClientCompactionTaskQuery getLatestCompactionTaskPayload()
  {
    List<TaskStatusPlus> tasks = cluster.callApi().getTasks(dataSource, "complete");
    String compactTaskId = tasks.stream()
                                 .filter(task -> "compact".equals(task.getType()))
                                 .map(TaskStatusPlus::getId)
                                 .findFirst()
                                 .orElseThrow();
    TaskPayloadResponse response = cluster.callApi().onLeaderOverlord(o -> o.taskPayload(compactTaskId));
    return (ClientCompactionTaskQuery) response.getPayload();
  }

  private void pauseCompaction(DataSourceCompactionConfig config)
  {
    cluster.callApi().postSupervisor(new CompactionSupervisorSpec(config, true, null));
  }

  private void waitForAllCompactionTasksToFinish()
  {
    // Wait for all intervals to be compacted
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("interval/waitCompact/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
                      .hasValueMatching(Matchers.equalTo(0L))
    );

    // Wait for all submitted compaction jobs to finish
    int numSubmittedTasks = overlord.latchableEmitter().getMetricValues(
        "compact/task/count",
        Map.of(DruidMetrics.DATASOURCE, dataSource)
    ).stream().mapToInt(Number::intValue).sum();

    final Matcher<Object> taskTypeMatcher = Matchers.anyOf(
        Matchers.equalTo("query_controller"),
        Matchers.equalTo("compact")
    );
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("task/run/time")
                      .hasDimensionMatching(DruidMetrics.TASK_TYPE, taskTypeMatcher)
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasCountAtLeast(numSubmittedTasks)
    );
  }

  private int getNumSegmentsWith(Granularity granularity)
  {
    return (int) overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.ONLY_VISIBLE)
        .stream()
        .filter(segment -> !segment.isTombstone())
        .filter(segment -> granularity.isAligned(segment.getInterval()))
        .count();
  }

  private Set<SegmentId> getSegmentIdsOverlapping(Interval interval)
  {
    return overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.ONLY_VISIBLE)
        .stream()
        .filter(segment -> !segment.isTombstone())
        .filter(segment -> interval.overlaps(segment.getInterval()))
        .map(DataSegment::getId)
        .collect(Collectors.toSet());
  }

  private boolean allSegmentsOverlappingAreAlignedTo(Interval interval, Granularity granularity)
  {
    return overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.ONLY_VISIBLE)
        .stream()
        .filter(segment -> !segment.isTombstone())
        .filter(segment -> interval.overlaps(segment.getInterval()))
        .allMatch(segment -> granularity.isAligned(segment.getInterval()));
  }

  private void runIngestionAtGranularity(
      String granularity,
      String inlineDataCsv
  )
  {
    final IndexTask task = MoreResources.Task.BASIC_INDEX
        .get()
        .segmentGranularity(granularity)
        .inlineInputSourceWithData(inlineDataCsv)
        .dataSource(dataSource)
        .withId(IdUtils.getRandomId());
    cluster.callApi().runTask(task, overlord);
  }

  public static List<Object[]> getPolicyAndPartition()
  {
    return List.of(
        new Object[]{
            // decides minor compaction based on bytes percent
            new MostFragmentedIntervalFirstPolicy(2, new HumanReadableBytes("1KiB"), null, 80, null, null),
            new DimensionRangePartitionsSpec(null, 10_000, List.of("page"), false)
        },
        new Object[]{
            // decides minor compaction based on rows percent
            new MostFragmentedIntervalFirstPolicy(2, new HumanReadableBytes("1KiB"), null, null, 51, null),
            new DynamicPartitionsSpec(null, null)
        }
    );
  }

  public static List<CompactionEngine> getEngine()
  {
    return List.of(CompactionEngine.NATIVE, CompactionEngine.MSQ);
  }

  /**
   * Provides test parameters for both compaction engines and partition types.
   */
  public static List<Object[]> getEngineAndPartitionType()
  {
    List<Object[]> params = new ArrayList<>();
    for (CompactionEngine engine : List.of(CompactionEngine.NATIVE, CompactionEngine.MSQ)) {
      for (String partitionType : List.of("range", "hash")) {
        if (engine == CompactionEngine.MSQ && "hash".equals(partitionType)) {
          // MSQ does not support hash partitioning in this context
          continue;
        }
        params.add(new Object[]{engine, partitionType});
      }
    }
    return params;
  }

  private void verifyEventCountOlderThan(Period period, String dimension, String value, int expectedCount)
  {
    DateTime now = DateTimes.nowUtc();
    DateTime threshold = now.minus(period);

    String result = cluster.runSql(
        "SELECT COUNT(*) as cnt FROM \"%s\" WHERE %s = '%s' AND __time < MILLIS_TO_TIMESTAMP(%d)",
        dataSource,
        dimension,
        value,
        threshold.getMillis()
    );
    Assertions.assertEquals(
        expectedCount,
        Numbers.parseInt(result),
        StringUtils.format(
            "Expected %d events where %s='%s' older than %s",
            expectedCount,
            dimension,
            value,
            period
        )
    );
  }
}
