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

package org.apache.druid.metadata;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.metadata.segment.cache.IndexingStateRecord;
import org.apache.druid.metadata.storage.derby.DerbyConnector;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.TestDataSource;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.metadata.SqlIndexingStateStorage;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.server.http.DataSegmentPlus;
import org.apache.druid.timeline.CompactionState;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.Mockito;
import org.skife.jdbi.v2.Handle;
import org.skife.jdbi.v2.Query;
import org.skife.jdbi.v2.ResultIterator;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

public class SqlSegmentsMetadataQueryTest
{
  @RegisterExtension
  public final TestDerbyConnector.DerbyConnectorRule derbyConnectorRule
      = new TestDerbyConnector.DerbyConnectorRule();

  private static final DateTime JAN_1 = DateTimes.of("2025-01-01");
  private static final String V1 = JAN_1.toString();
  private static final String V2 = JAN_1.plusDays(1).toString();

  private static final List<DataSegment> WIKI_SEGMENTS_2X5D
      = CreateDataSegments.ofDatasource(TestDataSource.WIKI)
                          .forIntervals(5, Granularities.DAY)
                          .withNumPartitions(2)
                          .startingAt(JAN_1)
                          .withVersion(V1)
                          .eachOfSizeInMb(500);

  @BeforeEach
  public void setUp()
  {
    derbyConnectorRule.getConnector().createSegmentTable();
    insertSegments(WIKI_SEGMENTS_2X5D.toArray(new DataSegment[0]));
  }

  @Test
  public void test_markSegmentsAsUnused()
  {
    // Check segments currently present in the metadata store
    Assertions.assertEquals(Set.copyOf(WIKI_SEGMENTS_2X5D), retrieveAllUsedSegments());
    Assertions.assertTrue(retrieveAllUnusedSegments().isEmpty());

    // Mark segments as unused and verify the results
    final Set<DataSegment> segmentsToUpdate = Set.of(WIKI_SEGMENTS_2X5D.get(0), WIKI_SEGMENTS_2X5D.get(1));
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsAsUnused(getIds(segmentsToUpdate), DateTimes.nowUtc())
    );
    Assertions.assertEquals(2, numUpdatedSegments);
    Assertions.assertEquals(segmentsToUpdate, retrieveAllUnusedSegments());

    // Verify that these segments are not present in used segments set
    Set<DataSegment> usedSegments = retrieveAllUsedSegments();
    Assertions.assertEquals(8, usedSegments.size());

    segmentsToUpdate.forEach(
        updatedSegment -> Assertions.assertFalse(usedSegments.contains(updatedSegment))
    );
  }

  @Test
  public void test_markSegmentsAsUsed()
  {
    // Mark segments as unused and verify the results
    final Set<DataSegment> segmentsToUpdate = Set.of(WIKI_SEGMENTS_2X5D.get(0), WIKI_SEGMENTS_2X5D.get(1));
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsAsUnused(getIds(segmentsToUpdate), DateTimes.nowUtc())
    );
    Assertions.assertEquals(2, numUpdatedSegments);
    Assertions.assertEquals(segmentsToUpdate, retrieveAllUnusedSegments());

    // Mark segments as used again and verify the results
    numUpdatedSegments = update(
        sql -> sql.markSegmentsAsUsed(getIds(segmentsToUpdate), DateTimes.nowUtc())
    );
    Assertions.assertEquals(2, numUpdatedSegments);
    Assertions.assertEquals(Set.copyOf(WIKI_SEGMENTS_2X5D), retrieveAllUsedSegments());
    Assertions.assertTrue(retrieveAllUnusedSegments().isEmpty());
  }

  @Test
  public void test_markSegmentsAsUnused_forEmptySegmentIds_isNoop()
  {
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsAsUnused(Set.of(), DateTimes.nowUtc())
    );
    Assertions.assertEquals(0, numUpdatedSegments);
    Assertions.assertEquals(Set.copyOf(WIKI_SEGMENTS_2X5D), retrieveAllUsedSegments());
  }

  @Test
  public void test_markSegmentsUnused_forEternityInterval()
  {
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsUnused(TestDataSource.WIKI, Intervals.ETERNITY, null, DateTimes.nowUtc())
    );
    Assertions.assertEquals(WIKI_SEGMENTS_2X5D.size(), numUpdatedSegments);
    Assertions.assertEquals(Set.copyOf(WIKI_SEGMENTS_2X5D), retrieveAllUnusedSegments());
    Assertions.assertTrue(retrieveAllUsedSegments().isEmpty());
  }

  @Test
  public void test_markSegmentsUnused_forSingleVersion()
  {
    // Insert v2 segments
    insertSegments(
        WIKI_SEGMENTS_2X5D.stream().map(
            segment -> DataSegment.builder(segment).version(V2).build()
        ).toArray(DataSegment[]::new)
    );

    // Update segments for 2 days
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsUnused(
            TestDataSource.WIKI,
            new Interval(JAN_1, Period.days(2)),
            List.of(V1),
            DateTimes.nowUtc()
        )
    );
    Assertions.assertEquals(4, numUpdatedSegments);
    Assertions.assertEquals(4, retrieveAllUnusedSegments().size());
    Assertions.assertEquals(16, retrieveAllUsedSegments().size());
  }

  @Test
  public void test_markSegmentsUnused_forMultipleVersions()
  {
    // Insert v2 segments
    insertSegments(
        WIKI_SEGMENTS_2X5D.stream().map(
            segment -> DataSegment.builder(segment).version(V2).build()
        ).toArray(DataSegment[]::new)
    );

    // Update segments for 2 days
    final List<String> versionsToUpdate = List.of(V1, V2);
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsUnused(
            TestDataSource.WIKI,
            new Interval(JAN_1, Period.days(2)),
            versionsToUpdate,
            DateTimes.nowUtc()
        )
    );
    Assertions.assertEquals(8, numUpdatedSegments);
    Assertions.assertEquals(8, retrieveAllUnusedSegments().size());
    Assertions.assertEquals(12, retrieveAllUsedSegments().size());
  }

  @Test
  public void test_markSegmentsUnused_forAllVersions()
  {
    // Insert v2 segments
    insertSegments(
        WIKI_SEGMENTS_2X5D.stream().map(
            segment -> DataSegment.builder(segment).version(V2).build()
        ).toArray(DataSegment[]::new)
    );

    // Update segments for 2 days
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsUnused(
            TestDataSource.WIKI,
            new Interval(JAN_1, Period.days(2)),
            null,
            DateTimes.nowUtc()
        )
    );
    Assertions.assertEquals(8, numUpdatedSegments);
    Assertions.assertEquals(8, retrieveAllUnusedSegments().size());
    Assertions.assertEquals(12, retrieveAllUsedSegments().size());
  }

  @Test
  public void test_markSegmentsUnused_forEmptyVersions_isNoop()
  {
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsUnused(TestDataSource.WIKI, Intervals.ETERNITY, List.of(), DateTimes.nowUtc())
    );
    Assertions.assertEquals(0, numUpdatedSegments);
    Assertions.assertEquals(Set.copyOf(WIKI_SEGMENTS_2X5D), retrieveAllUsedSegments());
    Assertions.assertTrue(retrieveAllUnusedSegments().isEmpty());
  }

  @Test
  public void test_retrieveSegmentForId()
  {
    final DataSegment segmentJan1 = WIKI_SEGMENTS_2X5D.get(0);
    Assertions.assertEquals(
        segmentJan1,
        read(sql -> sql.retrieveSegmentForId(segmentJan1.getId()))
    );
  }

  @Test
  public void test_retrieveSegmentForId_returnsNull_forUnknownId()
  {
    Assertions.assertNull(
        read(
            sql -> sql.retrieveSegmentForId(SegmentId.dummy(TestDataSource.WIKI))
        )
    );
  }

  @Test
  public void test_retrieveUsedSegments_withOverlapsCondition()
  {
    Interval queryInterval = new Interval(JAN_1.plusDays(2), JAN_1.plusDays(4));

    Set<DataSegment> result = readAsSet(q -> q.retrieveUsedSegments(TestDataSource.WIKI, List.of(queryInterval)));

    Assertions.assertEquals(4, result.size());
    assertSegmentsOverlapInterval(result, queryInterval);
  }

  @Test
  public void test_retrieveUsedSegments_withOverlapsCondition_andUnusedSegments()
  {
    final Set<DataSegment> segmentsToUpdate = Set.of(WIKI_SEGMENTS_2X5D.get(2));
    int numUpdatedSegments = update(
        sql -> sql.markSegmentsAsUnused(getIds(segmentsToUpdate), DateTimes.nowUtc())
    );
    Assertions.assertEquals(1, numUpdatedSegments);

    final Interval queryInterval = new Interval(JAN_1, JAN_1.plusDays(2));

    Set<DataSegment> result = readAsSet(q -> q.retrieveUsedSegments(TestDataSource.WIKI, List.of(queryInterval)));

    Assertions.assertEquals(3, result.size());
    assertSegmentsOverlapInterval(result, queryInterval);
  }

  @Test
  public void test_retrieveUsedSegments_withOverlapsCondition_nearEndDate()
  {
    Interval queryInterval = new Interval(JAN_1.plusDays(4), JAN_1.plusDays(5));

    Set<DataSegment> result = readAsSet(q -> q.retrieveUsedSegments(TestDataSource.WIKI, List.of(queryInterval)));
    Assertions.assertEquals(2, result.size());
    assertSegmentsOverlapInterval(result, queryInterval);
  }

  private void assertSegmentsOverlapInterval(
      Set<DataSegment> segments,
      Interval interval
  )
  {
    for (DataSegment segment : segments) {
      Assertions.assertTrue(
          segment.getInterval().overlaps(interval),
          "Segment " + segment.getId() + " should be in interval " + interval
      );
    }
  }

  /**
   * Reads segments from the metadata store using a
   * {@link SqlSegmentsMetadataQuery} object.
   */
  private <T> T read(Function<SqlSegmentsMetadataQuery, T> function)
  {
    final DerbyConnector connector = derbyConnectorRule.getConnector();
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    return connector.inReadOnlyTransaction(
        (handle, status) -> function.apply(
            SqlSegmentsMetadataQuery.forHandle(
                handle,
                connector,
                tablesConfig,
                new SegmentsMetadataManagerConfig(null, null, null),
                TestHelper.JSON_MAPPER
            )
        )
    );
  }

  /**
   * Reads a set of segments from the metadata store using a
   * {@link SqlSegmentsMetadataQuery} object.
   */
  private <T> Set<T> readAsSet(Function<SqlSegmentsMetadataQuery, CloseableIterator<T>> iterableReader)
  {
    final DerbyConnector connector = derbyConnectorRule.getConnector();
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();

    return connector.inReadOnlyTransaction((handle, status) -> {
      final SqlSegmentsMetadataQuery query =
          SqlSegmentsMetadataQuery.forHandle(
              handle,
              connector,
              tablesConfig,
              new SegmentsMetadataManagerConfig(null, null, null),
              TestHelper.JSON_MAPPER
          );

      try (CloseableIterator<T> iterator = iterableReader.apply(query)) {
        return ImmutableSet.copyOf(iterator);
      }
    });
  }

  /**
   * Executes an update using a {@link SqlSegmentsMetadataQuery} object.
   */
  private <T> T update(Function<SqlSegmentsMetadataQuery, T> function)
  {
    return updateWithConfig(
        function,
        new SegmentsMetadataManagerConfig(null, null, null)
    );
  }

  /**
   * Executes an update using a {@link SqlSegmentsMetadataQuery} object initialized
   * with the given {@link SegmentsMetadataManagerConfig}.
   */
  private <T> T updateWithConfig(
      Function<SqlSegmentsMetadataQuery, T> function,
      SegmentsMetadataManagerConfig managerConfig
  )
  {
    final DerbyConnector connector = derbyConnectorRule.getConnector();
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    return connector.retryWithHandle(
        handle -> function.apply(
            SqlSegmentsMetadataQuery.forHandle(
                handle,
                connector,
                tablesConfig,
                managerConfig,
                TestHelper.JSON_MAPPER
            )
        )
    );
  }

  private Set<DataSegment> retrieveAllUsedSegments()
  {
    return readAsSet(
        sql -> sql.retrieveUsedSegments(TestDataSource.WIKI, List.of())
    );
  }

  private Set<DataSegment> retrieveAllUnusedSegments()
  {
    return readAsSet(
        sql -> sql.retrieveUnusedSegments(TestDataSource.WIKI, List.of(), null, null, null, null, null)
    );
  }

  private void insertSegments(DataSegment... segments)
  {
    IndexerSqlMetadataStorageCoordinatorTestBase.insertUsedSegments(
        Set.of(segments),
        Map.of(),
        derbyConnectorRule,
        TestHelper.JSON_MAPPER
    );
  }

  private static Set<SegmentId> getIds(Set<DataSegment> segments)
  {
    return segments.stream().map(DataSegment::getId).collect(Collectors.toSet());
  }

  // ==================== Kill Buffer Period Tests ====================

  @Test
  public void test_markSegmentAsUsed_throwsIfExpiredAndKillEnabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).minusMinutes(1);
    verifyMarkAsUsedThrowsConflictException(
        (sql, segment) -> sql.markSegmentAsUsed(segment.getId(), DateTimes.nowUtc()),
        markedUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(true, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_throwsIfExpiredAndKillEnabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).minusMinutes(1);
    verifyMarkAsUsedThrowsConflictException(
        (sql, segment) -> sql.markNonOvershadowedSegmentsAsUsed(
            TestDataSource.WIKI,
            Set.of(segment.getId()),
            DateTimes.nowUtc()
        ),
        markedUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(true, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markAllNonOvershadowedSegmentsAsUsed_throwsIfExpiredAndKillEnabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).minusMinutes(1);
    verifyMarkAsUsedThrowsConflictException(
        (sql, segment) -> sql.markAllNonOvershadowedSegmentsAsUsed(
            segment.getDataSource(),
            DateTimes.nowUtc()
        ),
        markedUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(true, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markSegmentAsUsed_succeedsIfRecentlyUpdatedAndKillEnabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedAsUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).plusMinutes(1);
    verifyMarkAsUsedSucceeds(
        (sql, segment) -> sql.markSegmentAsUsed(segment.getId(), DateTimes.nowUtc()) ? 1 : 0,
        markedAsUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(true, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markSegmentsAsUsed_succeedsIfRecentlyUpdatedAndKillEnabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedAsUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).plusMinutes(1);
    verifyMarkAsUsedSucceeds(
        (sql, segment) -> sql.markSegmentsAsUsed(Set.of(segment.getId()), DateTimes.nowUtc()),
        markedAsUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(true, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markAllNonOvershadowedSegmentsAsUsed_succeedsIfRecentlyUpdatedAndKillEnabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedAsUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).plusMinutes(1);
    verifyMarkAsUsedSucceeds(
        (sql, segment) -> sql.markAllNonOvershadowedSegmentsAsUsed(
            segment.getDataSource(),
            DateTimes.nowUtc()
        ),
        markedAsUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(true, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_succeedsIfExpiredButKillDisabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedAsUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).minusDays(1);
    verifyMarkAsUsedSucceeds(
        (sql, segment) -> sql.markSegmentsAsUsed(Set.of(segment.getId()), DateTimes.nowUtc()),
        markedAsUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(false, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markSegmentsAsUsed_succeedsIfExpiredButKillDisabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedAsUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).minusDays(1);
    verifyMarkAsUsedSucceeds(
        (sql, segment) -> sql.markNonOvershadowedSegmentsAsUsed(
            segment.getDataSource(),
            Set.of(segment.getId()),
            DateTimes.nowUtc()
        ),
        markedAsUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(false, bufferPeriod, null, null))
    );
  }

  @Test
  public void test_markAllNonOvershadowedSegmentsAsUsed_succeedsIfExpiredButKillDisabled()
  {
    final Period bufferPeriod = Period.days(60);
    final DateTime markedAsUnusedAtTime = DateTimes.nowUtc().minus(bufferPeriod).minusDays(1);
    verifyMarkAsUsedSucceeds(
        (sql, segment) -> sql.markAllNonOvershadowedSegmentsAsUsed(
            segment.getDataSource(),
            DateTimes.nowUtc()
        ),
        markedAsUnusedAtTime,
        createManagerConfig(new UnusedSegmentKillerConfig(false, bufferPeriod, null, null))
    );
  }

  // ==================== Indexing State Tests ====================

  @Test
  public void test_retrieveAllUsedIndexingStateFingerprints_emptyDatabase()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Set<String> fingerprints = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStateFingerprints);

    Assertions.assertTrue(fingerprints.isEmpty(), "Should return empty set when no segments have indexing states");
  }

  @Test
  public void test_retrieveAllUsedIndexingStateFingerprints()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    indexingStates.put("fp2", createTestIndexingState());
    indexingStates.put("fp3", createTestIndexingState());
    insertIndexingStates(indexingStates);

    insertSegmentWithIndexingState("seg1", "fp1", true);
    insertSegmentWithIndexingState("seg2", "fp2", true);
    insertSegmentWithIndexingState("seg3", "fp1", true);  // Duplicate fingerprint
    insertSegmentWithIndexingState("seg4", "fp3", false); // Unused segment

    Set<String> fingerprints = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStateFingerprints);

    Assertions.assertEquals(Set.of("fp1", "fp2", "fp3"), fingerprints, "Should return all fingerprints in the cache");
  }

  @Test
  public void test_retrieveAllUsedIndexingStateFingerprints_ignoresNullFingerprints()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    insertIndexingStates(indexingStates);

    insertSegmentWithIndexingState("seg1", "fp1", true);
    insertSegmentWithIndexingState("seg2", null, true); // No indexing state

    Set<String> fingerprints = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStateFingerprints);

    Assertions.assertEquals(Set.of("fp1"), fingerprints, "Should ignore segments without indexing states");
  }

  @Test
  public void test_retrieveAllUsedIndexingStates_emptyDatabase()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    List<IndexingStateRecord> records = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStates);

    Assertions.assertTrue(records.isEmpty(), "Should return empty list when no indexing states exist");
  }

  @Test
  public void test_retrieveAllUsedIndexingStates_fullSync()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    CompactionState state1 = createTestIndexingState();
    CompactionState state2 = CompactionState.builder()
                                            .partitionsSpec(new DynamicPartitionsSpec(200, null))
                                            .dimensionsSpec(DimensionsSpec.EMPTY)
                                            .indexSpec(IndexSpec.getDefault())
                                            .build();
    CompactionState state3 = createTestIndexingState();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", state1);
    indexingStates.put("fp2", state2);
    indexingStates.put("fp3", state3); // Unreferenced state
    insertIndexingStates(indexingStates);

    // Only reference fp1 and fp2
    insertSegmentWithIndexingState("seg1", "fp1", true);
    insertSegmentWithIndexingState("seg2", "fp2", true);

    List<IndexingStateRecord> records = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStates);

    Assertions.assertEquals(3, records.size(), "Should return all indexing states");

    Set<String> retrievedFingerprints = records.stream()
                                                .map(IndexingStateRecord::getFingerprint)
                                                .collect(Collectors.toSet());
    Assertions.assertEquals(Set.of("fp1", "fp2", "fp3"), retrievedFingerprints, "Should contain all fps");

    // Verify payloads
    Map<String, CompactionState> retrievedStates = records.stream()
        .collect(Collectors.toMap(
            IndexingStateRecord::getFingerprint,
            IndexingStateRecord::getState
        ));
    Assertions.assertEquals(state1, retrievedStates.get("fp1"), "fp1 state should match");
    Assertions.assertEquals(state2, retrievedStates.get("fp2"), "fp2 state should match");
    Assertions.assertEquals(state3, retrievedStates.get("fp3"), "fp3 state should match");
  }

  @Test
  public void test_retrieveAllUsedIndexingStates_onlyFromUsedSegments()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    indexingStates.put("fp2", createTestIndexingState());
    insertIndexingStates(indexingStates);

    insertSegmentWithIndexingState("seg1", "fp1", true);  // Used
    insertSegmentWithIndexingState("seg2", "fp2", false); // Unused

    List<IndexingStateRecord> records = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStates);

    Assertions.assertEquals(2, records.size(), "Should only return all indexing states");
  }

  @Test
  public void test_retrieveAllUsedIndexingStates_ignoresUnusedIndexingStates()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    insertIndexingStates(indexingStates);

    insertSegmentWithIndexingState("seg1", "fp1", true);

    markIndexingStateAsUnused("fp1");

    List<IndexingStateRecord> records = read(SqlSegmentsMetadataQuery::retrieveAllUsedIndexingStates);

    Assertions.assertTrue(records.isEmpty(), "Should not return unused indexing states");
  }

  @Test
  public void test_retrieveIndexingStatesForFingerprints_emptyInput()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    List<IndexingStateRecord> records = read(
        sql -> sql.retrieveIndexingStatesForFingerprints(Set.of())
    );

    Assertions.assertTrue(records.isEmpty(), "Should return empty list for empty input");
  }

  @Test
  public void test_retrieveIndexingStatesForFingerprints_deltaSync()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    indexingStates.put("fp2", createTestIndexingState());
    indexingStates.put("fp3", createTestIndexingState());
    insertIndexingStates(indexingStates);

    // Request specific fingerprints (delta sync scenario)
    List<IndexingStateRecord> records = read(
        sql -> sql.retrieveIndexingStatesForFingerprints(Set.of("fp1", "fp3"))
    );

    Assertions.assertEquals(2, records.size(), "Should return requested fingerprints");

    Set<String> retrievedFingerprints = records.stream()
                                                .map(IndexingStateRecord::getFingerprint)
                                                .collect(Collectors.toSet());
    Assertions.assertEquals(Set.of("fp1", "fp3"), retrievedFingerprints, "Should contain only requested fingerprints");
  }

  @Test
  public void test_retrieveIndexingStatesForFingerprints_largeBatch()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    // Insert 150 indexing states (exceeds batching threshold of 100)
    Map<String, CompactionState> indexingStates = new HashMap<>();
    Set<String> expectedFingerprints = new HashSet<>();
    for (int i = 0; i < 150; i++) {
      String fingerprint = "fp" + i;
      indexingStates.put(fingerprint, createTestIndexingState());
      expectedFingerprints.add(fingerprint);
    }
    insertIndexingStates(indexingStates);

    // Request all fingerprints
    List<IndexingStateRecord> records = read(
        sql -> sql.retrieveIndexingStatesForFingerprints(expectedFingerprints)
    );

    Assertions.assertEquals(150, records.size(), "Should return all fingerprints across multiple batches");

    Set<String> retrievedFingerprints = records.stream()
                                                .map(IndexingStateRecord::getFingerprint)
                                                .collect(Collectors.toSet());
    Assertions.assertEquals(expectedFingerprints, retrievedFingerprints, "Should contain all requested fingerprints");
  }

  @Test
  public void test_retrieveIndexingStatesForFingerprints_nonexistentFingerprints()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    insertIndexingStates(indexingStates);

    // Request fingerprints that don't exist
    List<IndexingStateRecord> records = read(
        sql -> sql.retrieveIndexingStatesForFingerprints(Set.of("fp999", "fp888"))
    );

    Assertions.assertTrue(records.isEmpty(), "Should return empty list when fingerprints don't exist");
  }

  @Test
  public void test_retrieveIndexingStatesForFingerprints_mixedExistingAndNonexistent()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    indexingStates.put("fp2", createTestIndexingState());
    insertIndexingStates(indexingStates);

    // Mix existing and non-existing fingerprints
    List<IndexingStateRecord> records = read(
        sql -> sql.retrieveIndexingStatesForFingerprints(Set.of("fp1", "fp999", "fp2", "fp888"))
    );

    Assertions.assertEquals(2, records.size(), "Should return only existing fingerprints");

    Set<String> retrievedFingerprints = records.stream()
                                                .map(IndexingStateRecord::getFingerprint)
                                                .collect(Collectors.toSet());
    Assertions.assertEquals(Set.of("fp1", "fp2"), retrievedFingerprints, "Should contain only existing fingerprints");
  }

  @Test
  public void test_retrieveIndexingStatesForFingerprints_onlyReturnsUsedStates()
  {
    derbyConnectorRule.getConnector().createIndexingStatesTable();

    Map<String, CompactionState> indexingStates = new HashMap<>();
    indexingStates.put("fp1", createTestIndexingState());
    indexingStates.put("fp2", createTestIndexingState());
    insertIndexingStates(indexingStates);

    // Mark fp2 as unused
    markIndexingStateAsUnused("fp2");

    List<IndexingStateRecord> records = read(
        sql -> sql.retrieveIndexingStatesForFingerprints(Set.of("fp1", "fp2"))
    );

    Assertions.assertEquals(1, records.size(), "Should only return used indexing states");
    Assertions.assertEquals("fp1", records.get(0).getFingerprint(), "Should return fp1");
  }

  // ==================== Helper Methods for Indexing State Tests ====================

  private CompactionState createTestIndexingState()
  {
    return CompactionState.builder()
                          .partitionsSpec(new DynamicPartitionsSpec(100, null))
                          .dimensionsSpec(DimensionsSpec.EMPTY)
                          .indexSpec(IndexSpec.getDefault())
                          .build();
  }

  private void insertIndexingStates(Map<String, CompactionState> indexingStates)
  {
    ObjectMapper mapper = TestHelper.JSON_MAPPER;
    MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    SqlIndexingStateStorage manager = new SqlIndexingStateStorage(
        tablesConfig,
        mapper,
        derbyConnectorRule.getConnector()
    );

    derbyConnectorRule.getConnector().retryWithHandle(handle -> {
      for (Map.Entry<String, CompactionState> entry : indexingStates.entrySet()) {
        manager.upsertIndexingState(TestDataSource.WIKI, entry.getKey(), entry.getValue(), DateTimes.nowUtc());
      }
      return null;
    });
  }

  private void insertSegmentWithIndexingState(
      String segmentId,
      String indexingStateFingerprint,
      boolean used
  )
  {
    MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    DerbyConnector connector = derbyConnectorRule.getConnector();

    connector.retryWithHandle(handle -> {
      handle.createStatement(
                "INSERT INTO " + tablesConfig.getSegmentsTable() + " "
                + "(id, dataSource, created_date, start, \"end\", partitioned, version, used, payload, "
                + "used_status_last_updated, indexing_state_fingerprint) "
                + "VALUES (:id, :dataSource, :created_date, :start, :end, :partitioned, :version, :used, :payload, "
                + ":used_status_last_updated, :indexing_state_fingerprint)"
            )
            .bind("id", segmentId)
            .bind("dataSource", TestDataSource.WIKI)
            .bind("created_date", DateTimes.nowUtc().toString())
            .bind("start", JAN_1.toString())
            .bind("end", JAN_1.plusDays(1).toString())
            .bind("partitioned", false)
            .bind("version", V1)
            .bind("used", used)
            .bind("payload", TestHelper.JSON_MAPPER.writeValueAsBytes(WIKI_SEGMENTS_2X5D.get(0)))
            .bind("used_status_last_updated", DateTimes.nowUtc().toString())
            .bind("indexing_state_fingerprint", indexingStateFingerprint)
            .execute();
      return null;
    });
  }

  private void markIndexingStateAsUnused(String fingerprint)
  {
    MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    DerbyConnector connector = derbyConnectorRule.getConnector();

    connector.retryWithHandle(handle -> {
      handle.createStatement(
                "UPDATE " + tablesConfig.getIndexingStatesTable() + " "
                + "SET used = false "
                + "WHERE fingerprint = :fingerprint"
            )
            .bind("fingerprint", fingerprint)
            .execute();
      return null;
    });
  }

  /**
   * Marks a single segment as unused, sets the used_status_last_updated equal
   * to the {@param markedAsUnusedAtTime} and then tries to mark it as used with
   * the given function.
   */
  private void verifyMarkAsUsedSucceeds(
      BiFunction<SqlSegmentsMetadataQuery, DataSegment, Integer> markAsUsedFunction,
      DateTime markedAsUnusedAtTime,
      SegmentsMetadataManagerConfig managerConfig
  )
  {
    final DataSegment segment = WIKI_SEGMENTS_2X5D.getFirst();

    // Mark segments as unused with the given used_status_last_updated time
    update(sql -> sql.markSegmentsAsUnused(Set.of(segment.getId()), markedAsUnusedAtTime));
    updateUsedStatusLastUpdated(segment.getId(), markedAsUnusedAtTime);

    final int numUpdatedRows = updateWithConfig(sql -> markAsUsedFunction.apply(sql, segment), managerConfig);
    Assertions.assertEquals(1, numUpdatedRows);
    Assertions.assertTrue(retrieveAllUsedSegments().contains(segment));
  }

  /**
   * Marks a single segment as unused, sets the used_status_last_updated equal
   * to the {@param markedAsUnusedAtTime}, and then tries to mark it as used
   * with the given function.
   */
  private <T> void verifyMarkAsUsedThrowsConflictException(
      BiFunction<SqlSegmentsMetadataQuery, DataSegment, T> markAsUsedFunction,
      DateTime markedAsUnusedAtTime,
      SegmentsMetadataManagerConfig managerConfig
  )
  {
    final DataSegment segment = WIKI_SEGMENTS_2X5D.getFirst();

    // Mark segment as unused with an old update time (outside buffer period)
    updateUsedStatusLastUpdated(segment.getId(), markedAsUnusedAtTime);
    update(sql -> sql.markSegmentsAsUnused(Set.of(segment.getId()), markedAsUnusedAtTime));

    // Verify that the mark as used operation fails with a CONFLICT DruidException
    DruidExceptionMatcher.assertThat(
        Assertions.assertThrows(
            DruidException.class,
            () -> updateWithConfig(sql -> markAsUsedFunction.apply(sql, segment), managerConfig)
        ),
        DruidExceptionMatcher.conflict().expectMessageIs(
            StringUtils.format(
                "Segment IDs[[%s]]"
                + " cannot be marked as used since they were last updated more than [%s]"
                + " ago and are now eligible for permanent deletion. Increase the value"
                + " of runtime property ['druid.manager.segments.killUnused.bufferPeriod']"
                + " to allow updating these segment IDs.",
                segment.getId(),
                managerConfig.getKillUnused().getBufferPeriod()
            )
        )
    );
  }

  /**
   * Updates the used_status_last_updated column for the given segment.
   */
  private void updateUsedStatusLastUpdated(SegmentId segmentId, DateTime updateTime)
  {
    derbyConnectorRule.segments().updateUsedStatusLastUpdated(segmentId.toString(), updateTime);
  }

  private static SegmentsMetadataManagerConfig createManagerConfig(UnusedSegmentKillerConfig killerConfig)
  {
    return new SegmentsMetadataManagerConfig(null, null, killerConfig);
  }

  // ==================== retrieveAllUnusedSegmentsPlus Tests ====================

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_emptyTable()
  {
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    derbyConnectorRule.getConnector().retryWithHandle(
        handle -> handle.createStatement("DELETE FROM " + tablesConfig.getSegmentsTable()).execute()
    );

    final Set<DataSegmentPlus> result = readAsSet(sql -> sql.retrieveAllUnusedSegmentsPlus(null, null));
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_noUnusedSegments()
  {
    // setUp() inserts only used segments
    final Set<DataSegmentPlus> result = readAsSet(sql -> sql.retrieveAllUnusedSegmentsPlus(null, null));
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_multipleDatasourcesAndOnlyUnused()
  {
    final List<DataSegment> koalaSegments = CreateDataSegments
        .ofDatasource(TestDataSource.KOALA)
        .forIntervals(2, Granularities.DAY)
        .withNumPartitions(2)
        .startingAt(JAN_1)
        .withVersion(V1)
        .eachOfSizeInMb(100);
    insertSegments(koalaSegments.toArray(new DataSegment[0]));

    // Mark multiple unused segments across WIKI and KOALA, leaving remaining segments used
    final Set<DataSegment> wikiUnused = Set.of(
        WIKI_SEGMENTS_2X5D.get(0),
        WIKI_SEGMENTS_2X5D.get(1),
        WIKI_SEGMENTS_2X5D.get(4)
    );
    final Set<DataSegment> koalaUnused = Set.of(
        koalaSegments.get(0),
        koalaSegments.get(2)
    );
    final DateTime unusedTime = DateTimes.of("2025-02-01T00:00:00.000Z");
    update(sql -> sql.markSegmentsAsUnused(getIds(wikiUnused), unusedTime));
    update(sql -> sql.markSegmentsAsUnused(getIds(koalaUnused), unusedTime));

    final Set<DataSegment> expectedAllUnused = new HashSet<>();
    expectedAllUnused.addAll(wikiUnused);
    expectedAllUnused.addAll(koalaUnused);

    // Null dataSources retrieves unused segments across all datasources and excludes used segments
    final Set<DataSegmentPlus> allUnused = readAsSet(sql -> sql.retrieveAllUnusedSegmentsPlus(null, null));
    Assertions.assertEquals(
        expectedAllUnused,
        allUnused.stream().map(DataSegmentPlus::getDataSegment).collect(Collectors.toSet())
    );
    for (final DataSegmentPlus segmentPlus : allUnused) {
      Assertions.assertEquals(Boolean.FALSE, segmentPlus.getUsed());
      Assertions.assertEquals(unusedTime, segmentPlus.getUsedStatusLastUpdatedDate());
      Assertions.assertNotNull(segmentPlus.getCreatedDate());
    }

    // Single datasource filter
    final Set<DataSegmentPlus> koalaOnly = readAsSet(
        sql -> sql.retrieveAllUnusedSegmentsPlus(List.of(TestDataSource.KOALA), null)
    );
    Assertions.assertEquals(
        koalaUnused,
        koalaOnly.stream().map(DataSegmentPlus::getDataSegment).collect(Collectors.toSet())
    );

    // Multi-datasource filter (including duplicates in input collection)
    final Set<DataSegmentPlus> bothDatasources = readAsSet(
        sql -> sql.retrieveAllUnusedSegmentsPlus(
            List.of(TestDataSource.WIKI, TestDataSource.KOALA, TestDataSource.WIKI),
            null
        )
    );
    Assertions.assertEquals(
        expectedAllUnused,
        bothDatasources.stream().map(DataSegmentPlus::getDataSegment).collect(Collectors.toSet())
    );

    // Empty datasource collection returns empty iterator
    final Set<DataSegmentPlus> emptyDatasources = readAsSet(
        sql -> sql.retrieveAllUnusedSegmentsPlus(Collections.emptyList(), null)
    );
    Assertions.assertTrue(emptyDatasources.isEmpty());
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_nullableColumnsAndPayloadMetadata() throws Exception
  {
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    final DerbyConnector connector = derbyConnectorRule.getConnector();
    connector.retryWithHandle(
        handle -> handle.createStatement("DELETE FROM " + tablesConfig.getSegmentsTable()).execute()
    );

    final CompactionState compactionState = createTestIndexingState();
    final DataSegment richSegment = DataSegment
        .builder(SegmentId.of(TestDataSource.WIKI, Intervals.of("2025-01-01T00Z/2025-01-02T00Z"), V2, 3))
        .loadSpec(ImmutableMap.of("type", "local", "path", "/tmp/seg"))
        .dimensions(List.of("dim1", "dim2"))
        .metrics(List.of("cnt", "m1"))
        .projections(List.of("proj1"))
        .shardSpec(new NumberedShardSpec(3, 4))
        .lastCompactionState(compactionState)
        .binaryVersion(9)
        .size(12345L)
        .totalRows(987)
        .indexingStateFingerprint("fp-abc")
        .build();

    final DataSegment minimalSegment = DataSegment
        .builder(SegmentId.of(TestDataSource.KOALA, Intervals.of("2025-01-03T00Z/2025-01-04T00Z"), V1, 0))
        .size(0L)
        .build();

    final DateTime createdDate1 = DateTimes.of("2025-01-02T01:02:03.456Z");
    final DateTime createdDate2 = DateTimes.of("2025-01-04T00:00:00.000Z");

    // Insert one segment with null used_status_last_updated & null upgraded_from_segment_id,
    // and one with empty used_status_last_updated & non-null upgraded_from_segment_id.
    // Derby DDL creates used_status_last_updated NOT NULL on new tables, so drop NOT NULL for legacy null test.
    connector.retryWithHandle(handle -> {
      handle.createStatement(
          "ALTER TABLE " + tablesConfig.getSegmentsTable() + " ALTER COLUMN used_status_last_updated NULL"
      ).execute();
      final String insertSql = StringUtils.format(
          "INSERT INTO %1$s "
          + "(id, dataSource, created_date, start, %2$send%2$s, partitioned, version, used, payload,"
          + " used_status_last_updated, upgraded_from_segment_id, indexing_state_fingerprint) "
          + "VALUES (:id, :dataSource, :created_date, :start, :end, :partitioned, :version, :used, :payload,"
          + " :used_status_last_updated, :upgraded_from_segment_id, :indexing_state_fingerprint)",
          tablesConfig.getSegmentsTable(),
          connector.getQuoteString()
      );
      handle.createStatement(insertSql)
            .bind("id", richSegment.getId().toString())
            .bind("dataSource", richSegment.getDataSource())
            .bind("created_date", createdDate1.toString())
            .bind("start", richSegment.getInterval().getStart().toString())
            .bind("end", richSegment.getInterval().getEnd().toString())
            .bind("partitioned", true)
            .bind("version", richSegment.getVersion())
            .bind("used", false)
            .bind("payload", TestHelper.JSON_MAPPER.writeValueAsBytes(richSegment))
            .bind("used_status_last_updated", (String) null)
            .bind("upgraded_from_segment_id", (String) null)
            .bind("indexing_state_fingerprint", "fp-abc")
            .execute();

      handle.createStatement(insertSql)
            .bind("id", minimalSegment.getId().toString())
            .bind("dataSource", minimalSegment.getDataSource())
            .bind("created_date", createdDate2.toString())
            .bind("start", minimalSegment.getInterval().getStart().toString())
            .bind("end", minimalSegment.getInterval().getEnd().toString())
            .bind("partitioned", false)
            .bind("version", minimalSegment.getVersion())
            .bind("used", false)
            .bind("payload", TestHelper.JSON_MAPPER.writeValueAsBytes(minimalSegment))
            .bind("used_status_last_updated", "")
            .bind("upgraded_from_segment_id", "orig_segment_id_1")
            .bind("indexing_state_fingerprint", (String) null)
            .execute();
      return null;
    });

    final Map<SegmentId, DataSegmentPlus> byId = readAsSet(
        sql -> sql.retrieveAllUnusedSegmentsPlus(null, null)
    ).stream().collect(Collectors.toMap(s -> s.getDataSegment().getId(), Function.identity()));

    Assertions.assertEquals(2, byId.size());

    final DataSegmentPlus richResult = byId.get(richSegment.getId());
    Assertions.assertNotNull(richResult);
    Assertions.assertEquals(createdDate1, richResult.getCreatedDate());
    Assertions.assertNull(richResult.getUsedStatusLastUpdatedDate());
    Assertions.assertEquals(Boolean.FALSE, richResult.getUsed());
    Assertions.assertNull(richResult.getUpgradedFromSegmentId());
    Assertions.assertEquals("fp-abc", richResult.getIndexingStateFingerprint());
    final DataSegment richDeserialized = richResult.getDataSegment();
    Assertions.assertEquals(richSegment, richDeserialized);
    Assertions.assertEquals(12345L, richDeserialized.getSize());
    Assertions.assertEquals(Integer.valueOf(987), richDeserialized.getTotalRows());
    Assertions.assertEquals(Integer.valueOf(9), richDeserialized.getBinaryVersion());
    Assertions.assertEquals(List.of("dim1", "dim2"), richDeserialized.getDimensions());
    Assertions.assertEquals(List.of("cnt", "m1"), richDeserialized.getMetrics());
    Assertions.assertEquals(List.of("proj1"), richDeserialized.getProjections());
    Assertions.assertEquals(new NumberedShardSpec(3, 4), richDeserialized.getShardSpec());
    Assertions.assertEquals(compactionState, richDeserialized.getLastCompactionState());

    final DataSegmentPlus minimalResult = byId.get(minimalSegment.getId());
    Assertions.assertNotNull(minimalResult);
    Assertions.assertEquals(createdDate2, minimalResult.getCreatedDate());
    Assertions.assertNull(minimalResult.getUsedStatusLastUpdatedDate());
    Assertions.assertEquals("orig_segment_id_1", minimalResult.getUpgradedFromSegmentId());
    Assertions.assertNull(minimalResult.getIndexingStateFingerprint());
    Assertions.assertNull(minimalResult.getDataSegment().getTotalRows());
    Assertions.assertNull(minimalResult.getDataSegment().getProjections());
    Assertions.assertNull(minimalResult.getDataSegment().getLastCompactionState());
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_limit()
  {
    final Set<DataSegment> unused = Set.of(
        WIKI_SEGMENTS_2X5D.get(0),
        WIKI_SEGMENTS_2X5D.get(1),
        WIKI_SEGMENTS_2X5D.get(2),
        WIKI_SEGMENTS_2X5D.get(3)
    );
    update(sql -> sql.markSegmentsAsUnused(getIds(unused), DateTimes.nowUtc()));

    final Set<DataSegmentPlus> limited = readAsSet(sql -> sql.retrieveAllUnusedSegmentsPlus(null, 2));
    Assertions.assertEquals(2, limited.size());

    final Set<DataSegmentPlus> zeroLimit = readAsSet(sql -> sql.retrieveAllUnusedSegmentsPlus(null, 0));
    Assertions.assertTrue(zeroLimit.isEmpty());

    read(sql -> {
      Assertions.assertThrows(
          DruidException.class,
          () -> sql.retrieveAllUnusedSegmentsPlus(null, -1)
      );
      return null;
    });
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_earlyClosureAndExhaustion() throws Exception
  {
    final Set<DataSegment> unused = Set.of(
        WIKI_SEGMENTS_2X5D.get(0),
        WIKI_SEGMENTS_2X5D.get(1),
        WIKI_SEGMENTS_2X5D.get(2)
    );
    update(sql -> sql.markSegmentsAsUnused(getIds(unused), DateTimes.nowUtc()));

    final DerbyConnector connector = derbyConnectorRule.getConnector();
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    connector.inReadOnlyTransaction((handle, status) -> {
      final SqlSegmentsMetadataQuery query = SqlSegmentsMetadataQuery.forHandle(
          handle,
          connector,
          tablesConfig,
          new SegmentsMetadataManagerConfig(null, null, null),
          TestHelper.JSON_MAPPER
      );

      // Early closure after reading 1 row
      try (CloseableIterator<DataSegmentPlus> it = query.retrieveAllUnusedSegmentsPlus(null, null)) {
        Assertions.assertTrue(it.hasNext());
        Assertions.assertNotNull(it.next());
        it.close();
        Assertions.assertFalse(it.hasNext());
        Assertions.assertThrows(NoSuchElementException.class, it::next);
      }

      // Full iteration exhaustion on the same handle
      final List<DataSegmentPlus> all = new ArrayList<>();
      try (CloseableIterator<DataSegmentPlus> it = query.retrieveAllUnusedSegmentsPlus(null, null)) {
        while (it.hasNext()) {
          all.add(it.next());
        }
        Assertions.assertFalse(it.hasNext());
        Assertions.assertThrows(NoSuchElementException.class, it::next);
      }
      Assertions.assertEquals(3, all.size());
      return null;
    });
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_mappingExceptionClosesResources()
  {
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    final DerbyConnector connector = derbyConnectorRule.getConnector();
    connector.retryWithHandle(handle -> {
      handle.createStatement(
          StringUtils.format(
              "INSERT INTO %1$s "
              + "(id, dataSource, created_date, start, %2$send%2$s, partitioned, version, used, payload,"
              + " used_status_last_updated) "
              + "VALUES (:id, :dataSource, :created_date, :start, :end, :partitioned, :version, :used, :payload,"
              + " :used_status_last_updated)",
              tablesConfig.getSegmentsTable(),
              connector.getQuoteString()
          )
      )
            .bind("id", "corrupt_segment_id")
            .bind("dataSource", TestDataSource.WIKI)
            .bind("created_date", DateTimes.nowUtc().toString())
            .bind("start", JAN_1.toString())
            .bind("end", JAN_1.plusDays(1).toString())
            .bind("partitioned", false)
            .bind("version", V1)
            .bind("used", false)
            .bind("payload", "not-valid-json".getBytes(StandardCharsets.UTF_8))
            .bind("used_status_last_updated", DateTimes.nowUtc().toString())
            .execute();
      return null;
    });

    connector.inReadOnlyTransaction((handle, status) -> {
      final SqlSegmentsMetadataQuery query = SqlSegmentsMetadataQuery.forHandle(
          handle,
          connector,
          tablesConfig,
          new SegmentsMetadataManagerConfig(null, null, null),
          TestHelper.JSON_MAPPER
      );
      final CloseableIterator<DataSegmentPlus> it = query.retrieveAllUnusedSegmentsPlus(null, null);
      Assertions.assertTrue(it.hasNext());
      final RuntimeException thrown = Assertions.assertThrows(RuntimeException.class, it::next);
      Assertions.assertInstanceOf(JsonParseException.class, Throwables.getRootCause(thrown));
      Assertions.assertFalse(it.hasNext());

      // Handle remains usable after iterator closed on mapping failure
      Assertions.assertEquals(1L, query.retrieveUnusedSegmentCount(TestDataSource.WIKI));
      return null;
    });
  }

  @Test
  @SuppressWarnings("unchecked")
  public void test_wrapUnusedSegmentsResultIterator_closesExactlyOnce() throws Exception
  {
    final DataSegmentPlus sample = new DataSegmentPlus(
        WIKI_SEGMENTS_2X5D.get(0),
        DateTimes.nowUtc(),
        DateTimes.nowUtc(),
        false,
        null,
        null,
        null,
        null
    );

    // 1. Exhaustion closes once, subsequent close() is idempotent
    final AtomicInteger exhaustedCloseCount = new AtomicInteger();
    final ResultIterator<DataSegmentPlus> exhaustedMock = Mockito.mock(ResultIterator.class);
    Mockito.when(exhaustedMock.hasNext()).thenReturn(true, true, false);
    Mockito.when(exhaustedMock.next()).thenReturn(sample);
    Mockito.doAnswer(inv -> {
      exhaustedCloseCount.incrementAndGet();
      return null;
    }).when(exhaustedMock).close();

    final CloseableIterator<DataSegmentPlus> exhaustedIt =
        SqlSegmentsMetadataQuery.wrapUnusedSegmentsResultIterator(exhaustedMock);
    Assertions.assertTrue(exhaustedIt.hasNext());
    Assertions.assertSame(sample, exhaustedIt.next());
    Assertions.assertFalse(exhaustedIt.hasNext());
    Assertions.assertEquals(1, exhaustedCloseCount.get());
    exhaustedIt.close();
    Assertions.assertEquals(1, exhaustedCloseCount.get());

    // 2. Early closure closes once
    final AtomicInteger earlyCloseCount = new AtomicInteger();
    final ResultIterator<DataSegmentPlus> earlyMock = Mockito.mock(ResultIterator.class);
    Mockito.when(earlyMock.hasNext()).thenReturn(true);
    Mockito.when(earlyMock.next()).thenReturn(sample);
    Mockito.doAnswer(inv -> {
      earlyCloseCount.incrementAndGet();
      return null;
    }).when(earlyMock).close();

    final CloseableIterator<DataSegmentPlus> earlyIt =
        SqlSegmentsMetadataQuery.wrapUnusedSegmentsResultIterator(earlyMock);
    Assertions.assertTrue(earlyIt.hasNext());
    Assertions.assertSame(sample, earlyIt.next());
    earlyIt.close();
    earlyIt.close();
    Assertions.assertEquals(1, earlyCloseCount.get());

    // 3. Exception during next() closes once and rethrows
    final AtomicInteger errorNextCloseCount = new AtomicInteger();
    final ResultIterator<DataSegmentPlus> errorNextMock = Mockito.mock(ResultIterator.class);
    Mockito.when(errorNextMock.hasNext()).thenReturn(true);
    Mockito.when(errorNextMock.next()).thenThrow(new IllegalStateException("mapping error"));
    Mockito.doAnswer(inv -> {
      errorNextCloseCount.incrementAndGet();
      return null;
    }).when(errorNextMock).close();

    final CloseableIterator<DataSegmentPlus> errorNextIt =
        SqlSegmentsMetadataQuery.wrapUnusedSegmentsResultIterator(errorNextMock);
    Assertions.assertThrows(IllegalStateException.class, errorNextIt::next);
    Assertions.assertEquals(1, errorNextCloseCount.get());
    errorNextIt.close();
    Assertions.assertEquals(1, errorNextCloseCount.get());

    // 4. Exception during hasNext() closes once and rethrows
    final AtomicInteger errorHasNextCloseCount = new AtomicInteger();
    final ResultIterator<DataSegmentPlus> errorHasNextMock = Mockito.mock(ResultIterator.class);
    Mockito.when(errorHasNextMock.hasNext()).thenThrow(new IllegalStateException("cursor error"));
    Mockito.doAnswer(inv -> {
      errorHasNextCloseCount.incrementAndGet();
      return null;
    }).when(errorHasNextMock).close();

    final CloseableIterator<DataSegmentPlus> errorHasNextIt =
        SqlSegmentsMetadataQuery.wrapUnusedSegmentsResultIterator(errorHasNextMock);
    Assertions.assertThrows(IllegalStateException.class, errorHasNextIt::hasNext);
    Assertions.assertEquals(1, errorHasNextCloseCount.get());

    // 5. Calling next() directly after exhaustion closes once and throws NoSuchElementException
    final AtomicInteger directNextCloseCount = new AtomicInteger();
    final ResultIterator<DataSegmentPlus> directNextMock = Mockito.mock(ResultIterator.class);
    Mockito.when(directNextMock.hasNext()).thenReturn(true, false);
    Mockito.when(directNextMock.next()).thenReturn(sample);
    Mockito.doAnswer(inv -> {
      directNextCloseCount.incrementAndGet();
      return null;
    }).when(directNextMock).close();

    final CloseableIterator<DataSegmentPlus> directNextIt =
        SqlSegmentsMetadataQuery.wrapUnusedSegmentsResultIterator(directNextMock);
    Assertions.assertSame(sample, directNextIt.next());
    Assertions.assertThrows(NoSuchElementException.class, directNextIt::next);
    Assertions.assertEquals(1, directNextCloseCount.get());
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_nullDataSourceElementThrowsInvalidInput()
  {
    read(sql -> {
      DruidExceptionMatcher.assertThat(
          Assertions.assertThrows(
              DruidException.class,
              () -> sql.retrieveAllUnusedSegmentsPlus(Arrays.asList(TestDataSource.WIKI, null), null)
          ),
          DruidExceptionMatcher.invalidInput().expectMessageIs("dataSources must not contain null elements.")
      );
      DruidExceptionMatcher.assertThat(
          Assertions.assertThrows(
              DruidException.class,
              () -> sql.retrieveAllUnusedSegmentsPlus(Collections.singletonList(null), 0)
          ),
          DruidExceptionMatcher.invalidInput().expectMessageIs("dataSources must not contain null elements.")
      );
      return null;
    });
  }

  @Test
  public void test_retrieveAllUnusedSegmentsPlus_nextAfterExhaustionThrowsNoSuchElement()
  {
    final DataSegment unusedSegment = WIKI_SEGMENTS_2X5D.get(0);
    update(sql -> sql.markSegmentsAsUnused(Set.of(unusedSegment.getId()), DateTimes.nowUtc()));

    final DerbyConnector connector = derbyConnectorRule.getConnector();
    final MetadataStorageTablesConfig tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
    connector.inReadOnlyTransaction((handle, status) -> {
      final SqlSegmentsMetadataQuery query = SqlSegmentsMetadataQuery.forHandle(
          handle,
          connector,
          tablesConfig,
          new SegmentsMetadataManagerConfig(null, null, null),
          TestHelper.JSON_MAPPER
      );

      // Consume the single row and call next() directly without calling hasNext() first
      try (CloseableIterator<DataSegmentPlus> it = query.retrieveAllUnusedSegmentsPlus(
          List.of(TestDataSource.WIKI),
          null
      )) {
        Assertions.assertEquals(unusedSegment, it.next().getDataSegment());
        Assertions.assertThrows(NoSuchElementException.class, it::next);
      }

      // Calling next() directly on an empty result set also throws NoSuchElementException
      try (CloseableIterator<DataSegmentPlus> emptyIt = query.retrieveAllUnusedSegmentsPlus(
          List.of("nonexistent_ds"),
          null
      )) {
        Assertions.assertThrows(NoSuchElementException.class, emptyIt::next);
      }
      return null;
    });
  }

  @Test
  public void test_buildAllUnusedSegmentsQuery_respectsConnectorDialect()
  {
    final MockedQueryContext ctx = buildMockedUnusedSegmentsQuery(
        Integer.MIN_VALUE,
        25,
        "LIMIT 25",
        List.of("ds1", "ds2")
    );

    Mockito.verify(ctx.handle).createQuery(
        Mockito.argThat(sql ->
            sql.contains("WHERE used = :used")
            && sql.contains("AND dataSource IN (:dataSource0,:dataSource1)")
            && sql.endsWith("LIMIT 25")
        )
    );
    Mockito.verify(ctx.jdbiQuery).setFetchSize(Integer.MIN_VALUE);
    Mockito.verify(ctx.jdbiQuery).setMaxRows(25);
    Mockito.verify(ctx.jdbiQuery).bind("used", false);
    Mockito.verify(ctx.jdbiQuery).bind("dataSource0", "ds1");
    Mockito.verify(ctx.jdbiQuery).bind("dataSource1", "ds2");
  }

  @Test
  public void test_buildAllUnusedSegmentsQuery_nullDataSourcesAndNullLimit()
  {
    final MockedQueryContext ctx = buildMockedUnusedSegmentsQuery(100, null, null, null);
    final String expectedSuffix = StringUtils.format(
        "FROM %s WHERE used = :used",
        derbyConnectorRule.metadataTablesConfigSupplier().get().getSegmentsTable()
    );

    Mockito.verify(ctx.handle).createQuery(
        Mockito.argThat(sql -> sql.endsWith(expectedSuffix) && !sql.contains("dataSource"))
    );
    Mockito.verify(ctx.jdbiQuery).setFetchSize(100);
    Mockito.verify(ctx.jdbiQuery).bind("used", false);
    Mockito.verify(ctx.jdbiQuery, Mockito.never()).bind(Mockito.anyString(), Mockito.nullable(String.class));
    Mockito.verify(ctx.connector, Mockito.never()).limitClause(Mockito.anyInt());
    Mockito.verify(ctx.jdbiQuery, Mockito.never()).setMaxRows(Mockito.anyInt());
  }

  @Test
  public void test_buildAllUnusedSegmentsQuery_singleDataSourceUsesEqualityAndNullLimit()
  {
    final MockedQueryContext ctx = buildMockedUnusedSegmentsQuery(
        1,
        null,
        null,
        List.of("ds1", "ds1")
    );
    final String expectedSuffix = StringUtils.format(
        "FROM %s WHERE used = :used AND dataSource = :dataSource",
        derbyConnectorRule.metadataTablesConfigSupplier().get().getSegmentsTable()
    );

    Mockito.verify(ctx.handle).createQuery(
        Mockito.argThat(sql -> sql.endsWith(expectedSuffix) && !sql.contains("IN ("))
    );
    Mockito.verify(ctx.jdbiQuery).setFetchSize(1);
    Mockito.verify(ctx.jdbiQuery).bind("used", false);
    Mockito.verify(ctx.jdbiQuery).bind("dataSource", "ds1");
    Mockito.verify(ctx.connector, Mockito.never()).limitClause(Mockito.anyInt());
    Mockito.verify(ctx.jdbiQuery, Mockito.never()).setMaxRows(Mockito.anyInt());
  }

  @SuppressWarnings("unchecked")
  private MockedQueryContext buildMockedUnusedSegmentsQuery(
      final int fetchSize,
      @Nullable final Integer limit,
      @Nullable final String limitClause,
      @Nullable final List<String> dataSources
  )
  {
    final Handle handle = Mockito.mock(Handle.class);
    final Query<Map<String, Object>> jdbiQuery = Mockito.mock(Query.class);
    Mockito.when(handle.createQuery(Mockito.anyString())).thenReturn(jdbiQuery);
    Mockito.when(jdbiQuery.setFetchSize(Mockito.anyInt())).thenReturn(jdbiQuery);
    Mockito.when(jdbiQuery.bind(Mockito.anyString(), Mockito.anyBoolean())).thenReturn(jdbiQuery);
    Mockito.when(jdbiQuery.bind(Mockito.anyString(), Mockito.nullable(String.class))).thenReturn(jdbiQuery);
    Mockito.when(jdbiQuery.setMaxRows(Mockito.anyInt())).thenReturn(jdbiQuery);

    final SQLMetadataConnector connector = Mockito.mock(SQLMetadataConnector.class);
    Mockito.when(connector.getStreamingFetchSize()).thenReturn(fetchSize);
    if (limit != null && limitClause != null) {
      Mockito.when(connector.limitClause(limit)).thenReturn(limitClause);
    }

    final SqlSegmentsMetadataQuery query = SqlSegmentsMetadataQuery.forHandle(
        handle,
        connector,
        derbyConnectorRule.metadataTablesConfigSupplier().get(),
        new SegmentsMetadataManagerConfig(null, null, null),
        TestHelper.JSON_MAPPER
    );

    query.buildAllUnusedSegmentsQuery(dataSources, limit);
    return new MockedQueryContext(handle, jdbiQuery, connector);
  }

  private static final class MockedQueryContext
  {
    private final Handle handle;
    private final Query<Map<String, Object>> jdbiQuery;
    private final SQLMetadataConnector connector;

    private MockedQueryContext(
        final Handle handle,
        final Query<Map<String, Object>> jdbiQuery,
        final SQLMetadataConnector connector
    )
    {
      this.handle = handle;
      this.jdbiQuery = jdbiQuery;
      this.connector = connector;
    }
  }
}
