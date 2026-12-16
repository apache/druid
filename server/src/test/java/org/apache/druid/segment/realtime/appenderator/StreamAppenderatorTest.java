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

package org.apache.druid.segment.realtime.appenderator;

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.druid.data.input.Committer;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.metadata.PendingSegmentRecord;
import org.apache.druid.query.DefaultQueryMetrics;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Order;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.RestrictedDataSource;
import org.apache.druid.query.Result;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.policy.NoRestrictionPolicy;
import org.apache.druid.query.policy.RestrictAllTablesPolicyEnforcer;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.spec.MultipleSpecificSegmentSpec;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesResultValue;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.segment.realtime.SegmentGenerationMetrics;
import org.apache.druid.segment.realtime.sink.Committers;
import org.apache.druid.server.coordination.DataSegmentAnnouncer;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class StreamAppenderatorTest extends InitializedNullHandlingTest
{
  private static final List<SegmentIdWithShardSpec> IDENTIFIERS = ImmutableList.of(
      si("2000/2001", "A", 0),
      si("2000/2001", "A", 1),
      si("2001/2002", "A", 0)
  );

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void testSimpleIngestion() throws Exception
  {
    try (final StreamAppenderatorTester tester =
             new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                   .basePersistDirectory(temporaryFolder.newFolder())
                                                   .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      boolean thrown;

      final ConcurrentMap<String, String> commitMetadata = new ConcurrentHashMap<>();
      final Supplier<Committer> committerSupplier = committerSupplierFromConcurrentMap(commitMetadata);

      // startJob
      Assertions.assertEquals(null, appenderator.startJob());

      // getDataSource
      Assertions.assertEquals(StreamAppenderatorTester.DATASOURCE, appenderator.getDataSource());

      // add
      commitMetadata.put("x", "1");
      Assertions.assertEquals(
          1,
          appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier)
                      .getNumRowsInSegment()
      );

      commitMetadata.put("x", "2");
      Assertions.assertEquals(
          2,
          appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar", 2), committerSupplier)
                      .getNumRowsInSegment()
      );

      commitMetadata.put("x", "3");
      Assertions.assertEquals(
          1,
          appenderator.add(IDENTIFIERS.get(1), ir("2000", "qux", 4), committerSupplier)
                      .getNumRowsInSegment()
      );

      // getSegments
      Assertions.assertEquals(IDENTIFIERS.subList(0, 2), sorted(appenderator.getSegments()));

      // getRowCount
      Assertions.assertEquals(2, appenderator.getRowCount(IDENTIFIERS.get(0)));
      Assertions.assertEquals(1, appenderator.getRowCount(IDENTIFIERS.get(1)));
      thrown = false;
      try {
        appenderator.getRowCount(IDENTIFIERS.get(2));
      }
      catch (IllegalStateException e) {
        thrown = true;
      }
      Assertions.assertTrue(thrown);

      // push all
      final SegmentsAndCommitMetadata segmentsAndCommitMetadata = appenderator.push(
          appenderator.getSegments(),
          committerSupplier.get(),
          false
      ).get();
      Assertions.assertEquals(
          ImmutableMap.of("x", "3"),
          segmentsAndCommitMetadata.getCommitMetadata()
      );
      final List<String> segments = Lists.transform(
          sorted(segmentsAndCommitMetadata.getSegments()),
          DataSegment::toString
      );
      Assertions.assertEquals(
          List.of(
              DataSegment.builder(IDENTIFIERS.get(0).asSegmentId())
                         .shardSpec(IDENTIFIERS.get(0).getShardSpec())
                         .dimensions(List.of("dim"))
                         .metrics(List.of("count", "met"))
                         .totalRows(2)
                         .build()
                         .toString(),
              DataSegment.builder(IDENTIFIERS.get(1).asSegmentId())
                         .shardSpec(IDENTIFIERS.get(1).getShardSpec())
                         .dimensions(List.of("dim"))
                         .metrics(List.of("count", "met"))
                         .totalRows(1)
                         .build()
                         .toString()
          ), segments);
      Assertions.assertEquals(Lists.transform(sorted(tester.getPushedSegments()), DataSegment::toString), segments);

      SegmentGenerationMetrics segmentGenerationMetrics = tester.getMetrics();
      Assertions.assertEquals(2, segmentGenerationMetrics.numPersists());
      Assertions.assertEquals(3, segmentGenerationMetrics.rowOutput());
      Assertions.assertTrue(segmentGenerationMetrics.persistTimeNanos() > 0);
      Assertions.assertEquals(
          segmentGenerationMetrics.persistTimeNanos() / 1_000_000,
          segmentGenerationMetrics.persistTimeMillis()
      );
      Assertions.assertTrue(segmentGenerationMetrics.persistCpuTime() > 0);

      Assertions.assertTrue(segmentGenerationMetrics.mergeTimeNanos() > 0);
      Assertions.assertEquals(
          segmentGenerationMetrics.mergeTimeNanos() / 1_000_000,
          segmentGenerationMetrics.mergeTimeMillis()
      );
      Assertions.assertTrue(segmentGenerationMetrics.mergeCpuTime() > 0);

      // clear
      appenderator.clear();
      Assertions.assertTrue(appenderator.getSegments().isEmpty());
    }
  }

  @Test
  public void testPushFailure() throws Exception
  {
    try (final StreamAppenderatorTester tester =
             new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                   .basePersistDirectory(temporaryFolder.newFolder())
                                                   .enablePushFailure(true)
                                                   .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      boolean thrown;

      final ConcurrentMap<String, String> commitMetadata = new ConcurrentHashMap<>();
      final Supplier<Committer> committerSupplier = committerSupplierFromConcurrentMap(commitMetadata);

      // startJob
      Assertions.assertEquals(null, appenderator.startJob());

      // getDataSource
      Assertions.assertEquals(StreamAppenderatorTester.DATASOURCE, appenderator.getDataSource());

      // add
      commitMetadata.put("x", "1");
      Assertions.assertEquals(
          1,
          appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier)
                      .getNumRowsInSegment()
      );

      commitMetadata.put("x", "2");
      Assertions.assertEquals(
          2,
          appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar", 2), committerSupplier)
                      .getNumRowsInSegment()
      );

      commitMetadata.put("x", "3");
      Assertions.assertEquals(
          1,
          appenderator.add(IDENTIFIERS.get(1), ir("2000", "qux", 4), committerSupplier)
                      .getNumRowsInSegment()
      );

      // getSegments
      Assertions.assertEquals(IDENTIFIERS.subList(0, 2), sorted(appenderator.getSegments()));

      // getRowCount
      Assertions.assertEquals(2, appenderator.getRowCount(IDENTIFIERS.get(0)));
      Assertions.assertEquals(1, appenderator.getRowCount(IDENTIFIERS.get(1)));
      thrown = false;
      try {
        appenderator.getRowCount(IDENTIFIERS.get(2));
      }
      catch (IllegalStateException e) {
        thrown = true;
      }
      Assertions.assertTrue(thrown);

      // push all
      final ListenableFuture<SegmentsAndCommitMetadata> segmentsAndCommitMetadata = appenderator.push(
          appenderator.getSegments(),
          committerSupplier.get(),
          false
      );

      final ExecutionException e = Assertions.assertThrows(
          ExecutionException.class,
          segmentsAndCommitMetadata::get
      );

      final Throwable nestedCause = e.getCause().getCause();
      Assertions.assertTrue(nestedCause instanceof IOException);
      Assertions.assertTrue(nestedCause.getMessage().startsWith("Push failure test"));
      SegmentGenerationMetrics segmentGenerationMetrics = tester.getMetrics();
      Assertions.assertEquals(1, segmentGenerationMetrics.failedHandoffs());
    }
  }

  @Test
  public void testMaxBytesInMemoryWithSkipBytesInMemoryOverheadCheckConfig() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(1024)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .skipBytesInMemoryOverheadCheck(true)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      int nullHandlingOverhead = 1;
      Assertions.assertEquals(
          190 + nullHandlingOverhead,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);
      Assertions.assertEquals(
          190 + nullHandlingOverhead,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(1))
      );
      appenderator.close();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
    }
  }

  @Test
  public void testMaxBytesInMemoryInMultipleSinksWithSkipBytesInMemoryOverheadCheckConfig() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(1024)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .skipBytesInMemoryOverheadCheck(true)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      //expectedSizeInBytes = 44(map overhead) + 28 (TimeAndDims overhead) + 56 (aggregator metrics) + 54 (dimsKeySize) = 190
      int nullHandlingOverhead = 1;
      Assertions.assertEquals(190 + nullHandlingOverhead, ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);
      Assertions.assertEquals(
          380 + 2 * nullHandlingOverhead,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
      appenderator.close();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
    }
  }

  @Test
  public void testMaxBytesInMemory() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(15000)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      // Still under maxSizeInBytes after the add. Hence, we do not persist yet
      //expectedSizeInBytes = 44(map overhead) + 28 (TimeAndDims overhead) + 56 (aggregator metrics) + 54 (dimsKeySize) = 190 + 1 byte when null handling is enabled
      int nullHandlingOverhead = 1;
      int currentInMemoryIndexSize = 190 + nullHandlingOverhead;
      int sinkSizeOverhead = 1 * StreamAppenderator.ROUGH_OVERHEAD_PER_SINK;
      // currHydrant in the sink still has > 0 bytesInMemory since we do not persist yet
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // We do multiple more adds to the same sink to cause persist.
      for (int i = 0; i < 50; i++) {
        appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar_" + i, 1), committerSupplier);
      }
      sinkSizeOverhead = 1 * StreamAppenderator.ROUGH_OVERHEAD_PER_SINK;
      // currHydrant size is 0 since we just persist all indexes to disk.
      currentInMemoryIndexSize = 0;
      // We are now over maxSizeInBytes after the add. Hence, we do a persist.
      // currHydrant in the sink has 0 bytesInMemory since we just did a persist
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      // Mapped index size is the memory still needed after we persisted indexes. Note that the segments have
      // 1 dimension columns, 2 metric column, 1 time column.
      int mappedIndexSize = 1012 + (2 * StreamAppenderator.ROUGH_OVERHEAD_PER_METRIC_COLUMN_HOLDER) +
                            StreamAppenderator.ROUGH_OVERHEAD_PER_DIMENSION_COLUMN_HOLDER +
                            StreamAppenderator.ROUGH_OVERHEAD_PER_TIME_COLUMN_HOLDER;
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // Add a single row after persisted
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bob", 1), committerSupplier);
      // currHydrant in the sink still has > 0 bytesInMemory since we do not persist yet
      currentInMemoryIndexSize = 190 + nullHandlingOverhead;
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // We do multiple more adds to the same sink to cause persist.
      for (int i = 0; i < 30; i++) {
        appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar_" + i, 1), committerSupplier);
      }
      // currHydrant size is 0 since we just persist all indexes to disk.
      currentInMemoryIndexSize = 0;
      // We are now over maxSizeInBytes after the add. Hence, we do a persist.
      // currHydrant in the sink has 0 bytesInMemory since we just did a persist
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      // Mapped index size is the memory still needed after we persisted indexes. Note that the segments have
      // 1 dimension columns, 2 metric column, 1 time column. However, we have two indexes now from the two pervious
      // persists.
      mappedIndexSize = 2 * (1012 + (2 * StreamAppenderator.ROUGH_OVERHEAD_PER_METRIC_COLUMN_HOLDER) +
                             StreamAppenderator.ROUGH_OVERHEAD_PER_DIMENSION_COLUMN_HOLDER +
                             StreamAppenderator.ROUGH_OVERHEAD_PER_TIME_COLUMN_HOLDER);
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
      appenderator.close();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory());
    }
  }

  @Test
  public void testUnreleasedPersistBytesStayUntilQueryReleasesIndex() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      final SegmentGenerationMetrics metrics = tester.getMetrics();
      final TimeseriesQuery query = countQuery();

      appenderator.startJob();

      // No query holds the index, so it is closed as soon as the persist swaps it out.
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.persistAll(null).get();
      Assertions.assertEquals(0, metrics.unreleasedPersistBytes());

      // A query that starts before the persist holds the index, so its bytes stay counted until the query finishes.
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar", 1), Suppliers.ofInstance(Committers.nil()));
      final long liveIndexBytes = appenderator.getBytesInMemory(IDENTIFIERS.get(0));
      Assertions.assertTrue(liveIndexBytes > 0);
      final Sequence<Result<TimeseriesResultValue>> startedBeforePersist =
          QueryPlus.wrap(query).run(appenderator, ResponseContext.createEmpty());

      appenderator.persistAll(null).get();
      Assertions.assertEquals(0, appenderator.getBytesInMemory(IDENTIFIERS.get(0)));
      Assertions.assertEquals(liveIndexBytes, metrics.unreleasedPersistBytes());

      Assertions.assertEquals(countResult(2L), startedBeforePersist.toList());
      Assertions.assertEquals(0, metrics.unreleasedPersistBytes());
      appenderator.close();
    }
  }

  @Test
  public void testSwappedIndexReleaseGateClosesWhileQueriesHoldMoreSwappedIndexesThanBudgeted() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      final SwappedIndexReleaseGate gate = appenderator.getSwappedIndexReleaseGate();
      appenderator.startJob();

      // With maxPendingPersists of 0, the budget has room for one persist held by queries besides the active index.
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      final Sequence<Result<TimeseriesResultValue>> holdingFirst =
          QueryPlus.wrap(countQuery()).run(appenderator, ResponseContext.createEmpty());
      appenderator.persistAll(null).get();
      Assertions.assertTrue(gate.isWithinLimit());

      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), Suppliers.ofInstance(Committers.nil()));
      final Sequence<Result<TimeseriesResultValue>> holdingSecond =
          QueryPlus.wrap(countQuery()).run(appenderator, ResponseContext.createEmpty());
      appenderator.persistAll(null).get();
      Assertions.assertFalse(gate.isWithinLimit());

      Assertions.assertEquals(countResult(1L), holdingFirst.toList());
      Assertions.assertTrue(gate.isWithinLimit());
      Assertions.assertEquals(countResult(2L), holdingSecond.toList());
      appenderator.close();
    }
  }

  @Test
  public void testSwappedIndexReleaseGateBudgetGrowsWithNumPersistThreads() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .numPersistThreads(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      final SwappedIndexReleaseGate gate = appenderator.getSwappedIndexReleaseGate();
      appenderator.startJob();

      // With maxPendingPersists of 0, the budget has room for one persist held by queries per persist thread.
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      final Sequence<Result<TimeseriesResultValue>> holdingFirst =
          QueryPlus.wrap(countQuery()).run(appenderator, ResponseContext.createEmpty());
      appenderator.persistAll(null).get();
      Assertions.assertTrue(gate.isWithinLimit());

      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), Suppliers.ofInstance(Committers.nil()));
      final Sequence<Result<TimeseriesResultValue>> holdingSecond =
          QueryPlus.wrap(countQuery()).run(appenderator, ResponseContext.createEmpty());
      appenderator.persistAll(null).get();
      Assertions.assertTrue(gate.isWithinLimit());

      appenderator.add(IDENTIFIERS.get(1), ir("2000", "baz", 1), Suppliers.ofInstance(Committers.nil()));
      final Sequence<Result<TimeseriesResultValue>> holdingThird =
          QueryPlus.wrap(countQuery()).run(appenderator, ResponseContext.createEmpty());
      appenderator.persistAll(null).get();
      Assertions.assertFalse(gate.isWithinLimit());

      Assertions.assertEquals(countResult(1L), holdingFirst.toList());
      Assertions.assertTrue(gate.isWithinLimit());
      Assertions.assertEquals(countResult(2L), holdingSecond.toList());
      Assertions.assertEquals(countResult(3L), holdingThird.toList());
      appenderator.close();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS)
  public void testGateStaysOpenWhileOnePersistCoversManySinks() throws Exception
  {
    final CountDownLatch persistStarted = new CountDownLatch(1);
    final CountDownLatch persistMayFinish = new CountDownLatch(1);
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .beforePersist(() -> {
                                                    persistStarted.countDown();
                                                    Uninterruptibles.awaitUninterruptibly(persistMayFinish);
                                                  })
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      final SwappedIndexReleaseGate gate = appenderator.getSwappedIndexReleaseGate();
      appenderator.startJob();

      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "baz", 1), Suppliers.ofInstance(Committers.nil()));
      final ListenableFuture<?> persist = appenderator.persistAll(null);
      Assertions.assertTrue(persistStarted.await(30, TimeUnit.SECONDS));

      try {
        Assertions.assertEquals(0, tester.getMetrics().unreleasedPersistBytes());
        Assertions.assertTrue(
            gate.isWithinLimit(),
            "No query holds an index and nothing is swapped out yet, but the gate is closed"
        );
      }
      finally {
        persistMayFinish.countDown();
      }
      persist.get();
      appenderator.close();
    }
  }

  @Test
  public void testGateStaysOpenWhenQueryHoldsOnePersistOfManySinks() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      final SwappedIndexReleaseGate gate = appenderator.getSwappedIndexReleaseGate();
      appenderator.startJob();

      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), Suppliers.ofInstance(Committers.nil()));
      final Sequence<Result<TimeseriesResultValue>> holdingBoth =
          QueryPlus.wrap(countQuery()).run(appenderator, ResponseContext.createEmpty());
      appenderator.persistAll(null).get();

      final long heldBytes = tester.getMetrics().unreleasedPersistBytes();
      Assertions.assertTrue(heldBytes > 0);
      Assertions.assertTrue(heldBytes < tester.getTuningConfig().getMaxBytesInMemoryOrDefault());
      Assertions.assertTrue(
          gate.isWithinLimit(),
          "A query holds only " + heldBytes + " bytes of swapped out indexes, but the gate is closed"
      );

      Assertions.assertEquals(countResult(2L), holdingBoth.toList());
      appenderator.close();
    }
  }

  private static TimeseriesQuery countQuery()
  {
    return Druids.newTimeseriesQueryBuilder()
                 .dataSource(StreamAppenderatorTester.DATASOURCE)
                 .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                 .aggregators(new LongSumAggregatorFactory("count", "count"))
                 .granularity(Granularities.ALL)
                 .build();
  }

  private static List<Result<TimeseriesResultValue>> countResult(final long count)
  {
    return ImmutableList.of(
        new Result<>(DateTimes.of("2000"), new TimeseriesResultValue(ImmutableMap.of("count", count)))
    );
  }

  @Test
  public void testTaskFailAsPersistCannotFreeAnyMoreMemory() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(5180)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      Assertions.assertThrows(
          RuntimeException.class,
          () -> appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier)
      );
    }
  }

  @Test
  public void testTaskDoesNotFailAsExceededMemoryWithSkipBytesInMemoryOverheadCheckConfig() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(10)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .skipBytesInMemoryOverheadCheck(true)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      // Expected 0 since we persisted after the add
      Assertions.assertEquals(
          0,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      // Expected 0 since we persisted after the add
      Assertions.assertEquals(
          0,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
    }
  }

  @Test
  public void testTaskCleanupInMemoryCounterAfterCloseWithRowInMemory() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(10000)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);

      // Still under maxSizeInBytes after the add. Hence, we do not persist yet
      int nullHandlingOverhead = 1;
      int currentInMemoryIndexSize = 190 + nullHandlingOverhead;
      int sinkSizeOverhead = 1 * StreamAppenderator.ROUGH_OVERHEAD_PER_SINK;
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // Close with row still in memory (no persist)
      appenderator.close();

      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory());
    }
  }

  @Test
  public void testMaxBytesInMemoryInMultipleSinks() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(31100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);

      // Still under maxSizeInBytes after the add. Hence, we do not persist yet
      //expectedSizeInBytes = 44(map overhead) + 28 (TimeAndDims overhead) + 56 (aggregator metrics) + 54 (dimsKeySize) = 190 + 1 byte when null handling is enabled
      int nullHandlingOverhead = 1;
      int currentInMemoryIndexSize = 190 + nullHandlingOverhead;
      int sinkSizeOverhead = 2 * StreamAppenderator.ROUGH_OVERHEAD_PER_SINK;
      // currHydrant in the sink still has > 0 bytesInMemory since we do not persist yet
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(1))
      );
      Assertions.assertEquals(
          (2 * currentInMemoryIndexSize) + sinkSizeOverhead,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // We do multiple more adds to the same sink to cause persist.
      for (int i = 0; i < 49; i++) {
        appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar_" + i, 1), committerSupplier);
        appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar_" + i, 1), committerSupplier);
      }
      sinkSizeOverhead = 2 * StreamAppenderator.ROUGH_OVERHEAD_PER_SINK;
      // currHydrant size is 0 since we just persist all indexes to disk.
      currentInMemoryIndexSize = 0;
      // We are now over maxSizeInBytes after the add. Hence, we do a persist.
      // currHydrant in the sink has 0 bytesInMemory since we just did a persist
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(1))
      );
      // Mapped index size is the memory still needed after we persisted indexes. Note that the segments have
      // 1 dimension columns, 2 metric column, 1 time column.
      int mappedIndexSize = 2 * (1012 + (2 * StreamAppenderator.ROUGH_OVERHEAD_PER_METRIC_COLUMN_HOLDER) +
                                 StreamAppenderator.ROUGH_OVERHEAD_PER_DIMENSION_COLUMN_HOLDER +
                                 StreamAppenderator.ROUGH_OVERHEAD_PER_TIME_COLUMN_HOLDER);
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // Add a single row after persisted to sink 0
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bob", 1), committerSupplier);
      // currHydrant in the sink still has > 0 bytesInMemory since we do not persist yet
      currentInMemoryIndexSize = 190 + nullHandlingOverhead;
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          0,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(1))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
      // Now add a single row to sink 1
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bob", 1), committerSupplier);
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(1))
      );
      Assertions.assertEquals(
          (2 * currentInMemoryIndexSize) + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );

      // We do multiple more adds to the both sink to cause persist.
      for (int i = 0; i < 33; i++) {
        appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar_" + i, 1), committerSupplier);
        if (i < 32) {
          // adding the last one puts us over the limit,
          appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar_" + i, 1), committerSupplier);
        }
      }
      // currHydrant size is 0 since we just persist all indexes to disk.
      currentInMemoryIndexSize = 0;
      // We are now over maxSizeInBytes after the add. Hence, we do a persist.
      // currHydrant in the sink has 0 bytesInMemory since we just did a persist
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(
          currentInMemoryIndexSize,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(1))
      );
      // Mapped index size is the memory still needed after we persisted indexes. Note that the segments have
      // 1 dimension columns, 2 metric column, 1 time column. However, we have two indexes now from the two pervious
      // persists.
      mappedIndexSize = 2 * (2 * (1012 + (2 * StreamAppenderator.ROUGH_OVERHEAD_PER_METRIC_COLUMN_HOLDER) +
                                  StreamAppenderator.ROUGH_OVERHEAD_PER_DIMENSION_COLUMN_HOLDER +
                                  StreamAppenderator.ROUGH_OVERHEAD_PER_TIME_COLUMN_HOLDER));
      Assertions.assertEquals(
          currentInMemoryIndexSize + sinkSizeOverhead + mappedIndexSize,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
      appenderator.close();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory());
    }
  }

  @Test
  public void testIgnoreMaxBytesInMemory() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .maxSizeInBytes(-1)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of(eventCount, eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            //Do nothing
          }
        };
      };

      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.startJob();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      //we still calculate the size even when ignoring it to make persist decision
      int nullHandlingOverhead = 1;
      Assertions.assertEquals(
          190 + nullHandlingOverhead,
          ((StreamAppenderator) appenderator).getBytesInMemory(IDENTIFIERS.get(0))
      );
      Assertions.assertEquals(1, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);
      int sinkSizeOverhead = 2 * StreamAppenderator.ROUGH_OVERHEAD_PER_SINK;
      Assertions.assertEquals(
          (380 + 2 * nullHandlingOverhead) + sinkSizeOverhead,
          ((StreamAppenderator) appenderator).getBytesCurrentlyInMemory()
      );
      Assertions.assertEquals(2, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.close();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
    }
  }

  @Test
  public void testMaxRowsInMemory() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(3)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = new Supplier<>()
      {
        @Override
        public Committer get()
        {
          final Object metadata = ImmutableMap.of("eventCount", eventCount.get());

          return new Committer()
          {
            @Override
            public Object getMetadata()
            {
              return metadata;
            }

            @Override
            public void run()
            {
              // Do nothing
            }
          };
        }
      };

      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.startJob();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      Assertions.assertEquals(1, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);
      Assertions.assertEquals(2, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);
      Assertions.assertEquals(2, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "baz", 1), committerSupplier);
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "qux", 1), committerSupplier);
      Assertions.assertEquals(1, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bob", 1), committerSupplier);
      Assertions.assertEquals(2, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.persistAll(committerSupplier.get());
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.close();
    }
  }

  @Test
  public void testMaxRowsInMemoryDisallowIncrementalPersists() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(3)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = () -> {
        final Object metadata = ImmutableMap.of("eventCount", eventCount.get());

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return metadata;
          }

          @Override
          public void run()
          {
            // Do nothing
          }
        };
      };

      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.startJob();
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier, false);
      Assertions.assertEquals(1, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier, false);
      Assertions.assertEquals(2, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier, false);
      Assertions.assertEquals(2, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "baz", 1), committerSupplier, false);
      Assertions.assertEquals(3, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "qux", 1), committerSupplier, false);
      Assertions.assertEquals(4, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bob", 1), committerSupplier, false);
      Assertions.assertEquals(5, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.persistAll(committerSupplier.get());
      Assertions.assertEquals(0, ((StreamAppenderator) appenderator).getRowsInMemory());
      appenderator.close();
    }
  }

  @Test
  public void testRestoreFromDisk() throws Exception
  {
    final AppenderatorConfig tuningConfig;
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      tuningConfig = tester.getTuningConfig();

      final AtomicInteger eventCount = new AtomicInteger(0);
      final Supplier<Committer> committerSupplier = new Supplier<>()
      {
        @Override
        public Committer get()
        {
          final Object metadata = ImmutableMap.of("eventCount", eventCount.get());

          return new Committer()
          {
            @Override
            public Object getMetadata()
            {
              return metadata;
            }

            @Override
            public void run()
            {
              // Do nothing
            }
          };
        }
      };

      appenderator.startJob();
      eventCount.incrementAndGet();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      eventCount.incrementAndGet();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar", 2), committerSupplier);
      eventCount.incrementAndGet();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "baz", 3), committerSupplier);
      eventCount.incrementAndGet();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "qux", 4), committerSupplier);
      eventCount.incrementAndGet();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bob", 5), committerSupplier);
      appenderator.close();

      try (
          final StreamAppenderatorTester tester2 =
              new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                    .basePersistDirectory(tuningConfig.getBasePersistDirectory())
                                                     .build()) {
        final Appenderator appenderator2 = tester2.getAppenderator();
        Assertions.assertEquals(ImmutableMap.of("eventCount", 4), appenderator2.startJob());
        Assertions.assertEquals(ImmutableList.of(IDENTIFIERS.get(0)), appenderator2.getSegments());
        Assertions.assertEquals(4, appenderator2.getRowCount(IDENTIFIERS.get(0)));
      }
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS)
  public void testTotalRowCount() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(3)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      final ConcurrentMap<String, String> commitMetadata = new ConcurrentHashMap<>();
      final Supplier<Committer> committerSupplier = committerSupplierFromConcurrentMap(commitMetadata);

      Assertions.assertEquals(0, appenderator.getTotalRowCount());
      appenderator.startJob();
      Assertions.assertEquals(0, appenderator.getTotalRowCount());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);
      Assertions.assertEquals(1, appenderator.getTotalRowCount());
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "bar", 1), committerSupplier);
      Assertions.assertEquals(2, appenderator.getTotalRowCount());

      appenderator.persistAll(committerSupplier.get()).get();
      Assertions.assertEquals(2, appenderator.getTotalRowCount());
      appenderator.drop(IDENTIFIERS.get(0)).get();
      Assertions.assertEquals(1, appenderator.getTotalRowCount());
      appenderator.drop(IDENTIFIERS.get(1)).get();
      Assertions.assertEquals(0, appenderator.getTotalRowCount());

      appenderator.add(IDENTIFIERS.get(2), ir("2001", "bar", 1), committerSupplier);
      Assertions.assertEquals(1, appenderator.getTotalRowCount());
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "baz", 1), committerSupplier);
      Assertions.assertEquals(2, appenderator.getTotalRowCount());
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "qux", 1), committerSupplier);
      Assertions.assertEquals(3, appenderator.getTotalRowCount());
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "bob", 1), committerSupplier);
      Assertions.assertEquals(4, appenderator.getTotalRowCount());

      appenderator.persistAll(committerSupplier.get()).get();
      Assertions.assertEquals(4, appenderator.getTotalRowCount());
      appenderator.drop(IDENTIFIERS.get(2)).get();
      Assertions.assertEquals(0, appenderator.getTotalRowCount());

      appenderator.close();
      Assertions.assertEquals(0, appenderator.getTotalRowCount());
    }
  }

  @Test
  public void testVerifyRowIngestionMetrics() throws Exception
  {
    final RowIngestionMeters rowIngestionMeters = new SimpleRowIngestionMeters();
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(5)
                                                  .maxSizeInBytes(10000L)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .rowIngestionMeters(rowIngestionMeters)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", "invalid_met"), Committers.nilSupplier());
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Committers.nilSupplier());

      Assertions.assertEquals(1, rowIngestionMeters.getProcessed());
      Assertions.assertEquals(1, rowIngestionMeters.getProcessedWithError());
      Assertions.assertEquals(0, rowIngestionMeters.getUnparseable());
      Assertions.assertEquals(0, rowIngestionMeters.getThrownAway());
    }
  }

  @Test
  public void testDelayedDrop() throws Exception
  {
    class TestScheduledThreadPoolExecutor extends ScheduledThreadPoolExecutor
    {
      ScheduledFuture<?> scheduledFuture;

      public TestScheduledThreadPoolExecutor()
      {
        super(1);
      }

      @Override
      public ScheduledFuture<?> schedule(
          Runnable command,
          long delay, TimeUnit unit
      )
      {
        ScheduledFuture<?> future = super.schedule(command, delay, unit);
        scheduledFuture = future;
        return future;
      }

      ScheduledFuture<?> getLastScheduledFuture()
      {
        return scheduledFuture;
      }
    }

    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .withSegmentDropDelayInMilli(1000)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();
      TestScheduledThreadPoolExecutor testExec = new TestScheduledThreadPoolExecutor();
      ((StreamAppenderator) appenderator).setExec(testExec);

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 2), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "foo", 4), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "foo", 8), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T01", "foo", 16), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T02", "foo", 32), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T03", "foo", 64), Suppliers.ofInstance(Committers.nil()));

      // Query1: 2000/2001
      final TimeseriesQuery query1 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      appenderator.drop(IDENTIFIERS.get(0)).get();

      // segment 0 won't be dropped immediately
      final List<Result<TimeseriesResultValue>> results1 =
          QueryPlus.wrap(query1).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              )
          ),
          results1,
          "query1"
      );

      // segment 0 would eventually be dropped at some time after 1 secs drop delay
      testExec.getLastScheduledFuture().get(5000, TimeUnit.MILLISECONDS);

      final List<Result<TimeseriesResultValue>> results = QueryPlus.wrap(query1)
                                                                   .run(appenderator, ResponseContext.createEmpty())
                                                                   .toList();
      List<Result<TimeseriesResultValue>> expectedResults =
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 4L))
              )
          );
      Assertions.assertEquals(expectedResults, results, "query after dropped");
    }
  }

  @Test
  public void testRegisterUpgradedPendingSegmentReturnsAnnouncedWhenBaseSinkExists() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      appenderator.startJob();
      // Create the base sink for IDENTIFIERS.get(0) so the upgrade can be announced against it.
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));

      final StreamAppenderator.PendingSegmentUpgradeResult outcome = appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2000/2001", "B", 1),
              si("2000/2001", "B", 1).asSegmentId().toString(),
              IDENTIFIERS.get(0).asSegmentId().toString(),
              IDENTIFIERS.get(0).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );

      Assertions.assertEquals(StreamAppenderator.PendingSegmentUpgradeResult.ANNOUNCED, outcome);
    }
  }

  @Test
  public void testRegisterUpgradedPendingSegmentReturnsSkippedUnknownBaseWhenBaseNotHeld() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      appenderator.startJob();

      // No sink has ever been created for the upgradedFromSegmentId below, so this task cannot announce it.
      // This is the case where the upgrade request reached the wrong task.
      final StreamAppenderator.PendingSegmentUpgradeResult outcome = appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2050/2051", "Z", 1),
              si("2050/2051", "Z", 1).asSegmentId().toString(),
              si("2050/2051", "Y", 0).asSegmentId().toString(),
              si("2050/2051", "Y", 0).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );

      Assertions.assertEquals(StreamAppenderator.PendingSegmentUpgradeResult.SKIPPED_UNKNOWN_BASE, outcome);
    }
  }

  @Test
  public void testQueryBySegments_withSegmentVersionUpgrades() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {

      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();
      appenderator.startJob();

      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 2), Suppliers.ofInstance(Committers.nil()));
      // Segment0 for interval upgraded after appends
      appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2000/2001", "B", 1),
              si("2000/2001", "B", 1).asSegmentId().toString(),
              IDENTIFIERS.get(0).asSegmentId().toString(),
              IDENTIFIERS.get(0).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );

      // Segment1 allocated for version B
      appenderator.add(si("2000/2001", "B", 2), ir("2000", "foo", 4), Suppliers.ofInstance(Committers.nil()));

      appenderator.add(IDENTIFIERS.get(2), ir("2001", "foo", 8), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T01", "foo", 16), Suppliers.ofInstance(Committers.nil()));
      // Concurrent replace registers a segment version upgrade for the second interval
      appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2001/2002", "B", 1),
              si("2001/2002", "B", 1).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );
      appenderator.add(IDENTIFIERS.get(2), ir("2001T02", "foo", 32), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T03", "foo", 64), Suppliers.ofInstance(Committers.nil()));
      // Another Concurrent replace registers upgrade with version C for the second interval
      appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2001/2002", "C", 7),
              si("2001/2002", "C", 7).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );


      // Query1: segment #2
      final TimeseriesQuery query1 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           IDENTIFIERS.get(2).getInterval(),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       )
                                                   )
                                               )
                                           )
                                           .build();
      final TimeseriesQuery query1_B = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           IDENTIFIERS.get(2).getInterval(),
                                                           "B",
                                                           1
                                                       )
                                                   )
                                               )
                                           )
                                           .build();
      final TimeseriesQuery query1_C = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           IDENTIFIERS.get(2).getInterval(),
                                                           "C",
                                                           7
                                                       )
                                                   )
                                               )
                                           )
                                           .build();

      final List<Result<TimeseriesResultValue>> results1 =
          QueryPlus.wrap(query1).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 4L, "met", 120L))
              )
          ),
          results1,
          "query1"
      );
      final List<Result<TimeseriesResultValue>> results1_B =
          QueryPlus.wrap(query1_B).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 4L, "met", 120L))
              )
          ),
          results1_B,
          "query1_B"
      );
      final List<Result<TimeseriesResultValue>> results1_C =
          QueryPlus.wrap(query1_C).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 4L, "met", 120L))
              )
          ),
          results1_C,
          "query1_C"
      );

      // Query2: segment #2, partial
      final TimeseriesQuery query2 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       )
                                                   )
                                               )
                                           )
                                           .build();
      final TimeseriesQuery query2_B = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           "B",
                                                           1
                                                       )
                                                   )
                                               )
                                           )
                                           .build();
      final TimeseriesQuery query2_C = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           "C",
                                                           7
                                                       )
                                                   )
                                               )
                                           )
                                           .build();

      final List<Result<TimeseriesResultValue>> results2 =
          QueryPlus.wrap(query2).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          results2,
          "query2"
      );
      final List<Result<TimeseriesResultValue>> results2_B =
          QueryPlus.wrap(query2_B).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          results2_B,
          "query2_B"
      );
      final List<Result<TimeseriesResultValue>> results2_C =
          QueryPlus.wrap(query2_C).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          results2_C,
          "query2_C"
      );

      // Query3: segment #2, two disjoint intervals
      final TimeseriesQuery query3 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       ),
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001T03/PT1H"),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       )
                                                   )
                                               )
                                           )
                                           .build();
      final TimeseriesQuery query3_B = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           "B",
                                                           1
                                                       ),
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001T03/PT1H"),
                                                           "B",
                                                           1
                                                       )
                                                   )
                                               )
                                           )
                                           .build();
      final TimeseriesQuery query3_C = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           "C",
                                                           7
                                                       ),
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001T03/PT1H"),
                                                           "C",
                                                           7
                                                       )
                                                   )
                                               )
                                           )
                                           .build();

      final List<Result<TimeseriesResultValue>> results3 =
          QueryPlus.wrap(query3).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          results3,
          "query3"
      );
      final List<Result<TimeseriesResultValue>> results3_B =
          QueryPlus.wrap(query3_B).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          results3_B,
          "query3_B"
      );
      final List<Result<TimeseriesResultValue>> results3_C =
          QueryPlus.wrap(query3_C).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          results3_C,
          "query3_C"
      );

      final ScanQuery query4 = Druids.newScanQueryBuilder()
                                     .dataSource(StreamAppenderatorTester.DATASOURCE)
                                     .intervals(
                                         new MultipleSpecificSegmentSpec(
                                             ImmutableList.of(
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001/PT1H"),
                                                     IDENTIFIERS.get(2).getVersion(),
                                                     IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                 ),
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001T03/PT1H"),
                                                     IDENTIFIERS.get(2).getVersion(),
                                                     IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                 )
                                             )
                                         )
                                     )
                                     .order(Order.ASCENDING)
                                     .batchSize(10)
                                     .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                     .build();
      final ScanQuery query4_B = Druids.newScanQueryBuilder()
                                     .dataSource(StreamAppenderatorTester.DATASOURCE)
                                     .intervals(
                                         new MultipleSpecificSegmentSpec(
                                             ImmutableList.of(
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001/PT1H"),
                                                     "B",
                                                     1
                                                 ),
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001T03/PT1H"),
                                                     "B",
                                                     1
                                                 )
                                             )
                                         )
                                     )
                                     .order(Order.ASCENDING)
                                     .batchSize(10)
                                     .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                     .build();
      final ScanQuery query4_C = Druids.newScanQueryBuilder()
                                     .dataSource(StreamAppenderatorTester.DATASOURCE)
                                     .intervals(
                                         new MultipleSpecificSegmentSpec(
                                             ImmutableList.of(
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001/PT1H"),
                                                     "C",
                                                     7
                                                 ),
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001T03/PT1H"),
                                                     "C",
                                                     7
                                                 )
                                             )
                                         )
                                     )
                                     .order(Order.ASCENDING)
                                     .batchSize(10)
                                     .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                     .build();
      final List<ScanResultValue> results4 =
          QueryPlus.wrap(query4).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(2, results4.size()); // 2 segments, 1 row per segment
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001").getMillis(), "foo", 1L, 8L},
          ((List<Object>) ((List<Object>) results4.get(0).getEvents()).get(0)).toArray()
      );
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001T03").getMillis(), "foo", 1L, 64L},
          ((List<Object>) ((List<Object>) results4.get(1).getEvents()).get(0)).toArray()
      );
      final List<ScanResultValue> results4_B =
          QueryPlus.wrap(query4_B).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(2, results4_B.size()); // 2 segments, 1 row per segment
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4_B.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001").getMillis(), "foo", 1L, 8L},
          ((List<Object>) ((List<Object>) results4_B.get(0).getEvents()).get(0)).toArray()
      );
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4_B.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001T03").getMillis(), "foo", 1L, 64L},
          ((List<Object>) ((List<Object>) results4_B.get(1).getEvents()).get(0)).toArray()
      );
      final List<ScanResultValue> results4_C =
          QueryPlus.wrap(query4_C).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(2, results4_C.size()); // 2 segments, 1 row per segment
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4_C.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001").getMillis(), "foo", 1L, 8L},
          ((List<Object>) ((List<Object>) results4_C.get(0).getEvents()).get(0)).toArray()
      );
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4_C.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001T03").getMillis(), "foo", 1L, 64L},
          ((List<Object>) ((List<Object>) results4_C.get(1).getEvents()).get(0)).toArray()
      );
    }
  }

  @Test
  public void testQueryByIntervals_withSegmentVersionUpgrades() throws Exception
  {
    try (
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .build()) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();

      appenderator.startJob();

      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 2), Suppliers.ofInstance(Committers.nil()));
      // Segment0 for interval upgraded after appends
      appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2000/2001", "B", 1),
              si("2000/2001", "B", 1).asSegmentId().toString(),
              IDENTIFIERS.get(0).asSegmentId().toString(),
              IDENTIFIERS.get(0).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );

      // Segment1 allocated for version B
      appenderator.add(si("2000/2001", "B", 2), ir("2000", "foo", 4), Suppliers.ofInstance(Committers.nil()));

      appenderator.add(IDENTIFIERS.get(2), ir("2001", "foo", 8), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T01", "foo", 16), Suppliers.ofInstance(Committers.nil()));
      // Concurrent replace registers a segment version upgrade for the second interval
      appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2001/2002", "B", 1),
              si("2001/2002", "B", 1).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );
      appenderator.add(IDENTIFIERS.get(2), ir("2001T02", "foo", 32), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T03", "foo", 64), Suppliers.ofInstance(Committers.nil()));
      // Another Concurrent replace registers upgrade with version C for the second interval
      appenderator.registerUpgradedPendingSegment(
          PendingSegmentRecord.create(
              si("2001/2002", "C", 7),
              si("2001/2002", "C", 7).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              IDENTIFIERS.get(2).asSegmentId().toString(),
              StreamAppenderatorTester.DATASOURCE
          )
      );

      // Query1: 2000/2001
      final TimeseriesQuery query1 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results1 =
          QueryPlus.wrap(query1).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              )
          ),
          results1,
          "query1"
      );

      // Query2: 2000/2002
      final TimeseriesQuery query2 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(ImmutableList.of(Intervals.of("2000/2002")))
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results2 =
          QueryPlus.wrap(query2).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 4L, "met", 120L))
              )
          ),
          results2,
          "query2"
      );

      // Query3: 2000/2001T01
      final TimeseriesQuery query3 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(ImmutableList.of(Intervals.of("2000/2001T01")))
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results3 =
          QueryPlus.wrap(query3).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          results3
      );

      // Query4: 2000/2001T01, 2001T03/2001T04
      final TimeseriesQuery query4 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(
                                               ImmutableList.of(
                                                   Intervals.of("2000/2001T01"),
                                                   Intervals.of("2001T03/2001T04")
                                               )
                                           )
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results4 =
          QueryPlus.wrap(query4).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          results4
      );

      // Drop segment
      appenderator.drop(IDENTIFIERS.get(0)).get();
      // Drop its upgraded version (Drop happens for each version on handoff)
      appenderator.drop(si("2000/2001", "B", 1)).get();

      final List<Result<TimeseriesResultValue>> resultsAfterDrop1 =
          QueryPlus.wrap(query1).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 4L))
              )
          ),
          resultsAfterDrop1
      );

      final List<Result<TimeseriesResultValue>> resultsAfterDrop2 =
          QueryPlus.wrap(query2).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 4L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 4L, "met", 120L))
              )
          ),
          resultsAfterDrop2,
          "query2"
      );

      final List<Result<TimeseriesResultValue>> resultsAfterDrop3 =
          QueryPlus.wrap(query3).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 4L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          resultsAfterDrop3
      );

      final List<Result<TimeseriesResultValue>> resultsAfterDrop4 =
          QueryPlus.wrap(query4).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 4L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          resultsAfterDrop4
      );
    }
  }

  @Test
  public void testQueryFailWithSecurityValidation() throws Exception
  {
    final StubServiceEmitter serviceEmitter = new StubServiceEmitter();
    final StreamAppenderatorTester tester =
        new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                              .basePersistDirectory(temporaryFolder.newFolder())
                                              .withServiceEmitter(serviceEmitter)
                                              .withPolicyEnforcer(new RestrictAllTablesPolicyEnforcer(null))
                                              .build();
    final Appenderator appenderator = tester.getAppenderator();

    appenderator.startJob();
    appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));

    // Query1: no policy restriction, fail
    final TimeseriesQuery query1 = Druids.newTimeseriesQueryBuilder()
                                         .dataSource(StreamAppenderatorTester.DATASOURCE)
                                         .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                         .aggregators(ImmutableList.of(new LongSumAggregatorFactory("count", "count")))
                                         .granularity(Granularities.DAY)
                                         .build();
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> QueryPlus.wrap(query1)
                       .run(appenderator, ResponseContext.createEmpty())
                       .toList()
    );
    Assertions.assertEquals(DruidException.Category.FORBIDDEN, e.getCategory());
    Assertions.assertEquals(DruidException.Persona.OPERATOR, e.getTargetPersona());
    Assertions.assertEquals(
        "Failed security validation with segment [foo_2000-01-01T00:00:00.000Z_2001-01-01T00:00:00.000Z_A]",
        e.getMessage()
    );

    // Query2: with policy restriction, success
    RestrictedDataSource restrictedDataSource = RestrictedDataSource.create(
        TableDataSource.create(StreamAppenderatorTester.DATASOURCE), NoRestrictionPolicy.instance());
    final TimeseriesQuery query2 = Druids.newTimeseriesQueryBuilder()
                                         .dataSource(restrictedDataSource)
                                         .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                         .aggregators(ImmutableList.of(new LongSumAggregatorFactory("count", "count")))
                                         .granularity(Granularities.DAY)
                                         .build();
    QueryPlus.wrap(query2).run(appenderator, ResponseContext.createEmpty()).toList();
  }

  @Test
  public void testQueryByIntervals() throws Exception
  {
    try (
        final StubServiceEmitter serviceEmitter = new StubServiceEmitter();
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .withServiceEmitter(serviceEmitter)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 2), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "foo", 4), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "foo", 8), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T01", "foo", 16), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T02", "foo", 32), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T03", "foo", 64), Suppliers.ofInstance(Committers.nil()));

      // Query1: 2000/2001
      final TimeseriesQuery query1 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results1 =
          QueryPlus.wrap(query1).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              )
          ),
          results1,
          "query1"
      );

      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Arrays.asList(
                  IDENTIFIERS.get(0).asSegmentId().toString(),
                  IDENTIFIERS.get(1).asSegmentId().toString()
              )
          )
      );

      serviceEmitter.flush();

      // Query3: 2000/2001T01
      final TimeseriesQuery query3 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(ImmutableList.of(Intervals.of("2000/2001T01")))
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results3 =
          QueryPlus.wrap(query3).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          results3
      );

      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Arrays.asList(
                  IDENTIFIERS.get(0).asSegmentId().toString(),
                  IDENTIFIERS.get(1).asSegmentId().toString(),
                  IDENTIFIERS.get(2).asSegmentId().toString()
              )
          )
      );

      serviceEmitter.flush();

      // Query4: 2000/2001T01, 2001T03/2001T04
      final TimeseriesQuery query4 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .intervals(
                                               ImmutableList.of(
                                                   Intervals.of("2000/2001T01"),
                                                   Intervals.of("2001T03/2001T04")
                                               )
                                           )
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .build();

      final List<Result<TimeseriesResultValue>> results4 =
          QueryPlus.wrap(query4).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2000"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 3L, "met", 7L))
              ),
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          results4
      );
      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Arrays.asList(
                  IDENTIFIERS.get(0).asSegmentId().toString(),
                  IDENTIFIERS.get(1).asSegmentId().toString(),
                  IDENTIFIERS.get(2).asSegmentId().toString()
              )
          )
      );
    }
  }

  @Test
  public void testQueryBySegments() throws Exception
  {
    try (
        StubServiceEmitter serviceEmitter = new StubServiceEmitter();
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .withServiceEmitter(serviceEmitter)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 2), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "foo", 4), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001", "foo", 8), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T01", "foo", 16), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T02", "foo", 32), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(2), ir("2001T03", "foo", 64), Suppliers.ofInstance(Committers.nil()));

      // Query1: segment #2
      final TimeseriesQuery query1 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           IDENTIFIERS.get(2).getInterval(),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       )
                                                   )
                                               )
                                           )
                                           .build();

      final List<Result<TimeseriesResultValue>> results1 =
          QueryPlus.wrap(query1).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 4L, "met", 120L))
              )
          ),
          results1,
          "query1"
      );

      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Collections.singletonList(
                  IDENTIFIERS.get(2).asSegmentId().toString()
              )
          )
      );

      serviceEmitter.flush();

      // Query2: segment #2, partial
      final TimeseriesQuery query2 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       )
                                                   )
                                               )
                                           )
                                           .build();

      final List<Result<TimeseriesResultValue>> results2 =
          QueryPlus.wrap(query2).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 1L, "met", 8L))
              )
          ),
          results2,
          "query2"
      );

      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Collections.singletonList(
                  IDENTIFIERS.get(2).asSegmentId().toString()
              )
          )
      );

      serviceEmitter.flush();

      // Query3: segment #2, two disjoint intervals
      final TimeseriesQuery query3 = Druids.newTimeseriesQueryBuilder()
                                           .dataSource(StreamAppenderatorTester.DATASOURCE)
                                           .aggregators(
                                               Arrays.asList(
                                                   new LongSumAggregatorFactory("count", "count"),
                                                   new LongSumAggregatorFactory("met", "met")
                                               )
                                           )
                                           .granularity(Granularities.DAY)
                                           .intervals(
                                               new MultipleSpecificSegmentSpec(
                                                   ImmutableList.of(
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001/PT1H"),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       ),
                                                       new SegmentDescriptor(
                                                           Intervals.of("2001T03/PT1H"),
                                                           IDENTIFIERS.get(2).getVersion(),
                                                           IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                       )
                                                   )
                                               )
                                           )
                                           .build();

      final List<Result<TimeseriesResultValue>> results3 =
          QueryPlus.wrap(query3).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(
          ImmutableList.of(
              new Result<>(
                  DateTimes.of("2001"),
                  new TimeseriesResultValue(ImmutableMap.of("count", 2L, "met", 72L))
              )
          ),
          results3,
          "query3"
      );

      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Collections.singletonList(
                  IDENTIFIERS.get(2).asSegmentId().toString()
              )
          )
      );

      serviceEmitter.flush();

      final ScanQuery query4 = Druids.newScanQueryBuilder()
                                     .dataSource(StreamAppenderatorTester.DATASOURCE)
                                     .intervals(
                                         new MultipleSpecificSegmentSpec(
                                             ImmutableList.of(
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001/PT1H"),
                                                     IDENTIFIERS.get(2).getVersion(),
                                                     IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                 ),
                                                 new SegmentDescriptor(
                                                     Intervals.of("2001T03/PT1H"),
                                                     IDENTIFIERS.get(2).getVersion(),
                                                     IDENTIFIERS.get(2).getShardSpec().getPartitionNum()
                                                 )
                                             )
                                         )
                                     )
                                     .order(Order.ASCENDING)
                                     .batchSize(10)
                                     .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                     .build();
      final List<ScanResultValue> results4 =
          QueryPlus.wrap(query4).run(appenderator, ResponseContext.createEmpty()).toList();
      Assertions.assertEquals(2, results4.size()); // 2 segments, 1 row per segment
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001").getMillis(), "foo", 1L, 8L},
          ((List<Object>) ((List<Object>) results4.get(0).getEvents()).get(0)).toArray()
      );
      Assertions.assertArrayEquals(new String[]{"__time", "dim", "count", "met"}, results4.get(0).getColumns().toArray());
      Assertions.assertArrayEquals(
          new Object[]{DateTimes.of("2001T03").getMillis(), "foo", 1L, 64L},
          ((List<Object>) ((List<Object>) results4.get(1).getEvents()).get(0)).toArray()
      );

      verifySinkMetrics(
          serviceEmitter,
          new HashSet<>(
              Collections.singletonList(
                  IDENTIFIERS.get(2).asSegmentId().toString()
              )
          )
      );

      serviceEmitter.flush();
    }
  }

  @Test
  public void testQueryByIntervalsEmitsQueriedSegmentCountMetric() throws Exception
  {
    try (
        StubServiceEmitter serviceEmitter = new StubServiceEmitter();
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .withServiceEmitter(serviceEmitter)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();

      appenderator.startJob();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "foo", 4), Suppliers.ofInstance(Committers.nil()));

      final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                          .dataSource(StreamAppenderatorTester.DATASOURCE)
                                          .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                          .aggregators(
                                              Collections.singletonList(
                                                  new LongSumAggregatorFactory("count", "count")
                                              )
                                          )
                                          .granularity(Granularities.DAY)
                                          .build();

      QueryPlus.wrap(query).run(appenderator, ResponseContext.createEmpty()).toList();

      serviceEmitter.verifyEmitted(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 1);
      serviceEmitter.verifyValue(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 2L);
    }
  }

  @Test
  public void testQueryEmitsQueriedSegmentCountCountsSinksNotHydrants() throws Exception
  {
    try (
        StubServiceEmitter serviceEmitter = new StubServiceEmitter();
        final StreamAppenderatorTester tester =
            new StreamAppenderatorTester.Builder().maxRowsInMemory(100)
                                                  .basePersistDirectory(temporaryFolder.newFolder())
                                                  .withServiceEmitter(serviceEmitter)
                                                  .build()) {
      final Appenderator appenderator = tester.getAppenderator();

      appenderator.startJob();
      // Persisting between adds to the same identifier swaps the current FireHydrant for a new one, so this single
      // Sink ends up with multiple hydrants. query/segments/count must report 1 (the Sink/segment), not the hydrant count.
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), Suppliers.ofInstance(Committers.nil()));
      appenderator.persistAll(Committers.nil()).get();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar", 2), Suppliers.ofInstance(Committers.nil()));
      appenderator.persistAll(Committers.nil()).get();
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "baz", 3), Suppliers.ofInstance(Committers.nil()));

      final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                          .dataSource(StreamAppenderatorTester.DATASOURCE)
                                          .intervals(ImmutableList.of(Intervals.of("2000/2001")))
                                          .aggregators(
                                              Collections.singletonList(
                                                  new LongSumAggregatorFactory("count", "count")
                                              )
                                          )
                                          .granularity(Granularities.DAY)
                                          .build();

      QueryPlus.wrap(query).run(appenderator, ResponseContext.createEmpty()).toList();

      serviceEmitter.verifyEmitted(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 1);
      serviceEmitter.verifyValue(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 1L);
    }
  }

  private void verifySinkMetrics(StubServiceEmitter emitter, Set<String> segmentIds)
  {
    final int segments = segmentIds.size();
    emitter.verifyEmitted(DefaultQueryMetrics.QUERY_CPU_TIME, 1);
    emitter.verifyEmitted(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 1);
    Assertions.assertEquals(segments, emitter.getMetricEvents(DefaultQueryMetrics.QUERY_SEGMENT_TIME).size());
    Assertions.assertEquals(segments, emitter.getMetricEvents(DefaultQueryMetrics.QUERY_SEGMENT_AND_CACHE_TIME).size());
    Assertions.assertEquals(segments, emitter.getMetricEvents(DefaultQueryMetrics.QUERY_WAIT_TIME).size());
    for (String id : segmentIds) {
      Assertions.assertTrue(emitter.getMetricEvents(DefaultQueryMetrics.QUERY_SEGMENT_TIME).stream().anyMatch(value -> value.getUserDims().containsValue(id)));
      Assertions.assertTrue(emitter.getMetricEvents(DefaultQueryMetrics.QUERY_SEGMENT_AND_CACHE_TIME).stream().anyMatch(value -> value.getUserDims().containsValue(id)));
      Assertions.assertTrue(emitter.getMetricEvents(DefaultQueryMetrics.QUERY_WAIT_TIME).stream().anyMatch(value -> value.getUserDims().containsValue(id)));
    }
  }

  @Test
  public void testSchemaAnnouncement() throws Exception
  {
    TestSchemaAnnouncer dataSegmentAnnouncer = new TestSchemaAnnouncer();

    try (final StreamAppenderatorTester tester =
             new StreamAppenderatorTester.Builder().maxRowsInMemory(2)
                                                   .basePersistDirectory(temporaryFolder.newFolder())
                                                   .build(dataSegmentAnnouncer, CentralizedDatasourceSchemaConfig.create())) {
      final StreamAppenderator appenderator = (StreamAppenderator) tester.getAppenderator();

      final ConcurrentMap<String, String> commitMetadata = new ConcurrentHashMap<>();
      final Supplier<Committer> committerSupplier = committerSupplierFromConcurrentMap(commitMetadata);
      StreamAppenderator.SinkSchemaAnnouncer sinkSchemaAnnouncer = appenderator.getSinkSchemaAnnouncer();

      // startJob
      Assertions.assertEquals(null, appenderator.startJob());

      // getDataSource
      Assertions.assertEquals(StreamAppenderatorTester.DATASOURCE, appenderator.getDataSource());

      // add first row
      commitMetadata.put("x", "1");
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "foo", 1), committerSupplier);

      // trigger schema computation
      sinkSchemaAnnouncer.computeAndAnnounce();

      // verify schema
      List<Pair<String, SegmentSchemas>> announcedAbsoluteSchema = dataSegmentAnnouncer.getAnnouncedAbsoluteSchema();
      List<Pair<String, SegmentSchemas>> announcedDeltaSchema = dataSegmentAnnouncer.getAnnouncedDeltaSchema();

      Assertions.assertEquals(1, announcedAbsoluteSchema.size());
      Assertions.assertEquals(1, announcedDeltaSchema.size());

      // verify absolute schema
      Assertions.assertEquals(appenderator.getId(), announcedAbsoluteSchema.get(0).lhs);
      List<SegmentSchemas.SegmentSchema> segmentSchemas = announcedAbsoluteSchema.get(0).rhs.getSegmentSchemaList();
      Assertions.assertEquals(1, segmentSchemas.size());
      SegmentSchemas.SegmentSchema absoluteSchemaId1Row1 = segmentSchemas.get(0);
      Assertions.assertEquals(IDENTIFIERS.get(0).asSegmentId().toString(), absoluteSchemaId1Row1.getSegmentId());
      Assertions.assertEquals(1, absoluteSchemaId1Row1.getNumRows().intValue());
      Assertions.assertFalse(absoluteSchemaId1Row1.isDelta());
      Assertions.assertEquals(Collections.emptyList(), absoluteSchemaId1Row1.getUpdatedColumns());
      Assertions.assertEquals(Lists.newArrayList("__time", "dim", "count", "met"), absoluteSchemaId1Row1.getNewColumns());
      Assertions.assertEquals(
          ImmutableMap.of("__time", ColumnType.LONG, "count", ColumnType.LONG, "dim", ColumnType.STRING, "met", ColumnType.LONG),
          absoluteSchemaId1Row1.getColumnTypeMap());

      // verify delta schema
      Assertions.assertEquals(appenderator.getId(), announcedDeltaSchema.get(0).lhs);
      segmentSchemas = announcedDeltaSchema.get(0).rhs.getSegmentSchemaList();
      SegmentSchemas.SegmentSchema deltaSchemaId1Row1 = segmentSchemas.get(0);
      Assertions.assertEquals(1, segmentSchemas.size());
      Assertions.assertEquals(IDENTIFIERS.get(0).asSegmentId().toString(), deltaSchemaId1Row1.getSegmentId());
      Assertions.assertEquals(1, deltaSchemaId1Row1.getNumRows().intValue());
      // absolute schema is sent for a new sink
      Assertions.assertFalse(deltaSchemaId1Row1.isDelta());
      Assertions.assertEquals(Collections.emptyList(), deltaSchemaId1Row1.getUpdatedColumns());
      Assertions.assertEquals(Lists.newArrayList("__time", "dim", "count", "met"), deltaSchemaId1Row1.getNewColumns());
      Assertions.assertEquals(
          ImmutableMap.of("__time", ColumnType.LONG, "count", ColumnType.LONG, "dim", ColumnType.STRING, "met", ColumnType.LONG),
          deltaSchemaId1Row1.getColumnTypeMap());

      dataSegmentAnnouncer.clear();

      // add second row
      commitMetadata.put("x", "2");
      appenderator.add(IDENTIFIERS.get(0), ir("2000", "bar", 2), committerSupplier);

      // trigger schema computation
      sinkSchemaAnnouncer.computeAndAnnounce();

      // verify schema
      announcedAbsoluteSchema = dataSegmentAnnouncer.getAnnouncedAbsoluteSchema();
      announcedDeltaSchema = dataSegmentAnnouncer.getAnnouncedDeltaSchema();

      Assertions.assertEquals(1, announcedAbsoluteSchema.size());
      Assertions.assertEquals(1, announcedDeltaSchema.size());

      // verify absolute schema
      Assertions.assertEquals(appenderator.getId(), announcedAbsoluteSchema.get(0).lhs);
      segmentSchemas = announcedAbsoluteSchema.get(0).rhs.getSegmentSchemaList();
      Assertions.assertEquals(1, segmentSchemas.size());
      SegmentSchemas.SegmentSchema absoluteSchemaId1Row2 = segmentSchemas.get(0);
      Assertions.assertEquals(IDENTIFIERS.get(0).asSegmentId().toString(), absoluteSchemaId1Row2.getSegmentId());
      Assertions.assertEquals(2, absoluteSchemaId1Row2.getNumRows().intValue());
      Assertions.assertFalse(absoluteSchemaId1Row2.isDelta());
      Assertions.assertEquals(Collections.emptyList(), absoluteSchemaId1Row2.getUpdatedColumns());
      Assertions.assertEquals(Lists.newArrayList("__time", "dim", "count", "met"), absoluteSchemaId1Row2.getNewColumns());
      Assertions.assertEquals(
          ImmutableMap.of("__time", ColumnType.LONG, "count", ColumnType.LONG, "dim", ColumnType.STRING, "met", ColumnType.LONG),
          absoluteSchemaId1Row2.getColumnTypeMap());

      // verify delta
      Assertions.assertEquals(appenderator.getId(), announcedDeltaSchema.get(0).lhs);
      segmentSchemas = announcedDeltaSchema.get(0).rhs.getSegmentSchemaList();
      SegmentSchemas.SegmentSchema deltaSchemaId1Row2 = segmentSchemas.get(0);
      Assertions.assertEquals(1, segmentSchemas.size());
      Assertions.assertEquals(IDENTIFIERS.get(0).asSegmentId().toString(), deltaSchemaId1Row2.getSegmentId());
      Assertions.assertEquals(2, deltaSchemaId1Row2.getNumRows().intValue());
      Assertions.assertTrue(deltaSchemaId1Row2.isDelta());
      Assertions.assertEquals(Collections.emptyList(), deltaSchemaId1Row2.getUpdatedColumns());
      Assertions.assertEquals(Collections.emptyList(), deltaSchemaId1Row2.getNewColumns());
      Assertions.assertEquals(Collections.emptyMap(), deltaSchemaId1Row2.getColumnTypeMap());

      dataSegmentAnnouncer.clear();

      // add first row for second segment
      commitMetadata.put("x", "3");
      appenderator.add(IDENTIFIERS.get(1), ir("2000", "qux", 4), committerSupplier);

      sinkSchemaAnnouncer.computeAndAnnounce();

      // verify schema
      announcedAbsoluteSchema = dataSegmentAnnouncer.getAnnouncedAbsoluteSchema();
      announcedDeltaSchema = dataSegmentAnnouncer.getAnnouncedDeltaSchema();

      Assertions.assertEquals(1, announcedAbsoluteSchema.size());
      Assertions.assertEquals(1, announcedDeltaSchema.size());

      // verify absolute schema
      Assertions.assertEquals(appenderator.getId(), announcedAbsoluteSchema.get(0).lhs);
      segmentSchemas = announcedAbsoluteSchema.get(0).rhs.getSegmentSchemaList();
      Assertions.assertEquals(2, segmentSchemas.size());
      SegmentSchemas.SegmentSchema absoluteSchemaId2Row1 =
          segmentSchemas.stream()
                        .filter(v -> v.getSegmentId().equals(IDENTIFIERS.get(1).asSegmentId().toString()))
                        .findFirst()
                        .get();
      Assertions.assertEquals(IDENTIFIERS.get(1).asSegmentId().toString(), absoluteSchemaId2Row1.getSegmentId());
      Assertions.assertEquals(1, absoluteSchemaId2Row1.getNumRows().intValue());
      Assertions.assertFalse(absoluteSchemaId2Row1.isDelta());
      Assertions.assertEquals(Collections.emptyList(), absoluteSchemaId2Row1.getUpdatedColumns());
      Assertions.assertEquals(Lists.newArrayList("__time", "dim", "count", "met"), absoluteSchemaId2Row1.getNewColumns());
      Assertions.assertEquals(
          ImmutableMap.of("__time", ColumnType.LONG, "count", ColumnType.LONG, "dim", ColumnType.STRING, "met", ColumnType.LONG),
          absoluteSchemaId2Row1.getColumnTypeMap());

      // verify delta
      Assertions.assertEquals(appenderator.getId(), announcedDeltaSchema.get(0).lhs);
      segmentSchemas = announcedDeltaSchema.get(0).rhs.getSegmentSchemaList();
      SegmentSchemas.SegmentSchema deltaSchemaId2Row1 =
          segmentSchemas.stream()
                        .filter(v -> v.getSegmentId().equals(IDENTIFIERS.get(1).asSegmentId().toString()))
                        .findFirst()
                        .get();
      Assertions.assertEquals(1, segmentSchemas.size());
      Assertions.assertEquals(IDENTIFIERS.get(1).asSegmentId().toString(), deltaSchemaId2Row1.getSegmentId());
      Assertions.assertEquals(1, deltaSchemaId2Row1.getNumRows().intValue());
      Assertions.assertFalse(deltaSchemaId2Row1.isDelta());
      Assertions.assertEquals(Collections.emptyList(), deltaSchemaId2Row1.getUpdatedColumns());
      Assertions.assertEquals(Lists.newArrayList("__time", "dim", "count", "met"), deltaSchemaId2Row1.getNewColumns());
      Assertions.assertEquals(
          ImmutableMap.of("__time", ColumnType.LONG, "count", ColumnType.LONG, "dim", ColumnType.STRING, "met", ColumnType.LONG),
          deltaSchemaId2Row1.getColumnTypeMap());
    }
  }


  @Test
  public void test_dropSegment_unlocksInterval() throws Exception
  {
    final List<Interval> unlockedIntervals = Collections.synchronizedList(new ArrayList<>());
    final TaskIntervalUnlocker intervalUnlocker = unlockedIntervals::add;

    try (final StreamAppenderatorTester tester = new StreamAppenderatorTester.Builder()
        .basePersistDirectory(temporaryFolder.newFolder())
        .maxRowsInMemory(2)
        .releaseLocksOnHandoff(true)
        .taskIntervalUnlocker(intervalUnlocker)
        .build()) {
      final Appenderator appenderator = tester.getAppenderator();

      appenderator.startJob();

      final SegmentIdWithShardSpec segmentId1 = si("2000-01-01T00:00/2000-01-01T01:00", "version1", 0);
      final SegmentIdWithShardSpec segmentId2 = si("2000-01-01T01:00/2000-01-01T02:00", "version1", 0);

      final InputRow row1 = new MapBasedInputRow(
          DateTimes.of("2000"),
          List.of("dim1"),
          Map.of("dim1", "bar", "met1", 1)
      );

      final InputRow row2 = new MapBasedInputRow(
          DateTimes.of("2000-01-01T02:30"),
          List.of("dim1"),
          Map.of("dim1", "baz", "met1", 1)
      );

      appenderator.add(segmentId1, row1, Suppliers.ofInstance(Committers.nil()), false);
      appenderator.add(segmentId2, row2, Suppliers.ofInstance(Committers.nil()), false);

      Assertions.assertEquals(2, appenderator.getSegments().size());

      appenderator.drop(segmentId1).get();

      synchronized (unlockedIntervals) {
        Assertions.assertEquals(1, unlockedIntervals.size());
        Assertions.assertEquals(segmentId1.getInterval(), unlockedIntervals.get(0));
      }

      Assertions.assertEquals(1, appenderator.getSegments().size());
      Assertions.assertTrue(appenderator.getSegments().contains(segmentId2));
    }
  }

  @Test
  public void test_dropSegment_skipsUnlockInterval_ifOverlappingSinkIsActive() throws Exception
  {
    final List<Interval> unlockedIntervals = Collections.synchronizedList(new ArrayList<>());
    final TaskIntervalUnlocker intervalUnlocker = unlockedIntervals::add;

    try (final StreamAppenderatorTester tester = new StreamAppenderatorTester.Builder()
        .basePersistDirectory(temporaryFolder.newFolder())
        .maxRowsInMemory(2)
        .releaseLocksOnHandoff(true)
        .taskIntervalUnlocker(intervalUnlocker)
        .build()) {
      final Appenderator appenderator = tester.getAppenderator();

      appenderator.startJob();

      final SegmentIdWithShardSpec segmentId1 = si("2000-01-01T00:00/2000-01-01T01:00", "version1", 0);
      final SegmentIdWithShardSpec segmentId2 = si("2000-01-01T00:30/2000-01-01T01:30", "version2", 0);

      final InputRow row1 = new MapBasedInputRow(
          DateTimes.of("2000"),
          List.of("dim1"),
          Map.of("dim1", "bar", "met1", 1)
      );

      final InputRow row2 = new MapBasedInputRow(
          DateTimes.of("2000-01-01T02:30"),
          List.of("dim1"),
          Map.of("dim1", "baz", "met1", 1)
      );

      appenderator.add(segmentId1, row1, Suppliers.ofInstance(Committers.nil()), false);
      appenderator.add(segmentId2, row2, Suppliers.ofInstance(Committers.nil()), false);

      Assertions.assertEquals(2, appenderator.getSegments().size());

      appenderator.drop(segmentId1).get();

      synchronized (unlockedIntervals) {
        Assertions.assertEquals(0, unlockedIntervals.size());
      }

      Assertions.assertEquals(1, appenderator.getSegments().size());
      Assertions.assertTrue(appenderator.getSegments().contains(segmentId2));
    }
  }

  private static SegmentIdWithShardSpec si(String interval, String version, int partitionNum)
  {
    return new SegmentIdWithShardSpec(
        StreamAppenderatorTester.DATASOURCE,
        Intervals.of(interval),
        version,
        new LinearShardSpec(partitionNum)
    );
  }

  static InputRow ir(String ts, String dim, Object met)
  {
    return new MapBasedInputRow(
        DateTimes.of(ts).getMillis(),
        ImmutableList.of("dim"),
        ImmutableMap.of(
            "dim",
            dim,
            "met",
            met
        )
    );
  }

  private static Supplier<Committer> committerSupplierFromConcurrentMap(final ConcurrentMap<String, String> map)
  {
    return new Supplier<>()
    {
      @Override
      public Committer get()
      {
        final Map<String, String> mapCopy = ImmutableMap.copyOf(map);

        return new Committer()
        {
          @Override
          public Object getMetadata()
          {
            return mapCopy;
          }

          @Override
          public void run()
          {
            // Do nothing
          }
        };
      }
    };
  }

  private static <T> List<T> sorted(final List<T> xs)
  {
    final List<T> xsSorted = Lists.newArrayList(xs);
    Collections.sort(
        xsSorted,
        (T a, T b) -> {
          if (a instanceof SegmentIdWithShardSpec && b instanceof SegmentIdWithShardSpec) {
            return ((SegmentIdWithShardSpec) a).compareTo(((SegmentIdWithShardSpec) b));
          } else if (a instanceof DataSegment && b instanceof DataSegment) {
            return ((DataSegment) a).getId().compareTo(((DataSegment) b).getId());
          } else {
            throw new IllegalStateException("BAD");
          }
        }
    );
    return xsSorted;
  }

  static class TestSchemaAnnouncer implements DataSegmentAnnouncer
  {
    private List<Pair<String, SegmentSchemas>> announcedAbsoluteSchema = new ArrayList<>();
    private List<Pair<String, SegmentSchemas>> announcedDeltaSchema = new ArrayList<>();
    private List<String> unnanouncementEvents = new ArrayList<>();

    @Override
    public void announceSegment(DataSegment segment)
    {
      // noop
    }

    @Override
    public void unannounceSegment(DataSegment segment)
    {
      // noop
    }

    @Override
    public void announceSegments(Iterable<DataSegment> segments)
    {
      // noop
    }

    @Override
    public void unannounceSegments(Iterable<DataSegment> segments)
    {
      // noop
    }

    @Override
    public void announceSegmentSchemas(
        String taskId,
        SegmentSchemas segmentSchemas,
        @Nullable SegmentSchemas segmentSchemasChange
    )
    {
      announcedAbsoluteSchema.add(Pair.of(taskId, segmentSchemas));
      announcedDeltaSchema.add(Pair.of(taskId, segmentSchemasChange));
    }

    @Override
    public void removeSegmentSchemasForTask(String taskId)
    {
      unnanouncementEvents.add(taskId);
    }

    public List<Pair<String, SegmentSchemas>> getAnnouncedAbsoluteSchema()
    {
      return announcedAbsoluteSchema;
    }

    public List<Pair<String, SegmentSchemas>> getAnnouncedDeltaSchema()
    {
      return announcedDeltaSchema;
    }

    public List<String> getUnnanouncementEvents()
    {
      return unnanouncementEvents;
    }

    public void clear()
    {
      announcedAbsoluteSchema.clear();
      announcedDeltaSchema.clear();
      unnanouncementEvents.clear();
    }
  }
}
