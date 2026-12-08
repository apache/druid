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

import com.google.common.collect.ImmutableList;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.Segments;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.metadata.segment.SqlSegmentMetadataTransactionFactory;
import org.apache.druid.metadata.segment.cache.NoopSegmentMetadataCache;
import org.apache.druid.segment.TestDataSource;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.segment.metadata.HeapMemoryIndexingStateStorage;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.server.coordinator.simulate.TestDruidLeaderSelector;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.joda.time.Duration;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Unit tests for {@link IndexerSQLMetadataStorageCoordinator} methods which
 * mark segments as used.
 * <p>
 * These tests have been kept out of {@link IndexerSQLMetadataStorageCoordinatorTest}
 * as that class is already too bloated.
 */
public class IndexerSQLMetadataStorageCoordinatorMarkUsedTest extends IndexerSqlMetadataStorageCoordinatorTestBase
{
  @RegisterExtension
  public final TestDerbyConnector.DerbyConnectorRule derbyConnectorRule
      = new TestDerbyConnector.DerbyConnectorRule();
  
  private IndexerMetadataStorageCoordinator storageCoordinator;

  private final DataSegment wikiSegment1 =
      CreateDataSegments.ofDatasource(TestDataSource.WIKI).startingAt("2012-03-15").eachOfSizeInMb(500).get(0);
  private final DataSegment wikiSegment2 =
      CreateDataSegments.ofDatasource(TestDataSource.WIKI).startingAt("2012-01-05").eachOfSizeInMb(500).get(0);
  
  @BeforeEach
  public void setup()
  {
    derbyConnector = derbyConnectorRule.getConnector();

    final SqlSegmentMetadataTransactionFactory transactionFactory = new SqlSegmentMetadataTransactionFactory(
        mapper,
        derbyConnectorRule.metadataTablesConfigSupplier().get(),
        derbyConnector,
        new TestDruidLeaderSelector(),
        NoopSegmentMetadataCache.instance(),
        new SegmentsMetadataManagerConfig(null, null, null),
        NoopServiceEmitter.instance()
    )
    {
      @Override
      public int getMaxRetries()
      {
        return MAX_SQL_MEATADATA_RETRY_FOR_TEST;
      }
    };

    storageCoordinator = new IndexerSQLMetadataStorageCoordinator(
        transactionFactory,
        mapper,
        derbyConnectorRule.metadataTablesConfigSupplier().get(),
        derbyConnector,
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new HeapMemoryIndexingStateStorage()
    );

    derbyConnector.createSegmentTable();
  }
  
  @Test
  public void test_markNonOvershadowedSegmentsAsUsed1()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3);
    final Set<SegmentId> segmentIds = Set.of(
        koalaSegment1.getId(),
        koalaSegment2.getId(),
        koalaSegment3.getId()
    );

    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(2, storageCoordinator.markNonOvershadowedSegmentsAsUsed(TestDataSource.KOALA, segmentIds));
    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        Set.of(koalaSegment1, koalaSegment2),
        retrieveAllUsedSegments(TestDataSource.KOALA)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_inEternityIntervalWithVersions()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3);

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        2,
        storageCoordinator.markNonOvershadowedSegmentsAsUsed(
            TestDataSource.KOALA,
            Intervals.ETERNITY,
            ImmutableList.of("2017-10-15T20:19:12.565Z", "2017-10-16T20:19:12.565Z")
        )
    );

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        Set.of(koalaSegment1, koalaSegment2),
        retrieveAllUsedSegments(TestDataSource.KOALA)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_withEmptyVersions()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3);

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        0,
        storageCoordinator.markNonOvershadowedSegmentsAsUsed(
            TestDataSource.KOALA,
            Intervals.of("2017/2018"),
            ImmutableList.of()
        )
    );

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_inEternityIntervalWithEmptyVersions()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3);

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        0,
        storageCoordinator.markNonOvershadowedSegmentsAsUsed(
            TestDataSource.KOALA,
            Intervals.ETERNITY,
            ImmutableList.of()
        )
    );

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_inFiniteIntervalWithVersions()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3);

    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        2,
        storageCoordinator.markNonOvershadowedSegmentsAsUsed(
            TestDataSource.KOALA,
            Intervals.of("2017-10-15/2017-10-18"),
            ImmutableList.of("2017-10-15T20:19:12.565Z", "2017-10-16T20:19:12.565Z")
        )
    );
    

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        Set.of(koalaSegment1, koalaSegment2),
        retrieveAllUsedSegments(TestDataSource.KOALA)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_withNonExistentVersions()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3);

    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        0,
        storageCoordinator.markNonOvershadowedSegmentsAsUsed(
            TestDataSource.KOALA,
            Intervals.ETERNITY,
            ImmutableList.of("foo", "bar")
        )
    );
    

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_invalidDataSource()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createNewSegment1(TestDataSource.KOALA);
    final DataSegment koalaSegment2 = createNewSegment2(TestDataSource.KOALA);

    publishUnusedSegments(koalaSegment1, koalaSegment2);
    final Set<SegmentId> segmentIds = Set.of(koalaSegment1.getId(), koalaSegment2.getId());
    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );

    DruidExceptionMatcher.assertThat(
        Assertions.assertThrows(
            DruidException.class,
            () -> storageCoordinator.markNonOvershadowedSegmentsAsUsed("wrongDataSource", segmentIds)
        ),
        DruidExceptionMatcher
            .invalidInput()
            .expectMessageContains("Could not find segment IDs")
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_withInvalidSegmentIds()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createNewSegment1(TestDataSource.KOALA);
    final DataSegment koalaSegment2 = createNewSegment2(TestDataSource.KOALA);

    final Set<SegmentId> segmentIds = Set.of(koalaSegment1.getId(), koalaSegment2.getId());
    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );

    DruidExceptionMatcher.assertThat(
        Assertions.assertThrows(
            DruidException.class,
            () -> storageCoordinator.markNonOvershadowedSegmentsAsUsed(TestDataSource.KOALA, segmentIds)
        ),
        DruidExceptionMatcher
            .invalidInput()
            .expectMessageContains("Could not find segment IDs")
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createNewSegment1(TestDataSource.KOALA);
    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-19T00:00:00.000/2017-10-20T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment4 = createNewSegment2(TestDataSource.KOALA);

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3, koalaSegment4);
    final Interval theInterval = Intervals.of("2017-10-15T00:00:00.000/2017-10-18T00:00:00.000");

    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );

    // 2 out of 3 segments match the interval
    Assertions.assertEquals(2, storageCoordinator.markNonOvershadowedSegmentsAsUsed(TestDataSource.KOALA, theInterval, null));

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(
        Set.of(koalaSegment1, koalaSegment2),
        retrieveAllUsedSegments(TestDataSource.KOALA)
    );
  }

  @Test
  public void test_markNonOvershadowedSegmentsAsUsed_withOverlappingInterval()
  {
    publishSegments(wikiSegment1, wikiSegment2);
    
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-16T20:19:12.565Z"
    );

    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-19T00:00:00.000/2017-10-22T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );

    // Overshadowed by koalaSegment2
    final DataSegment koalaSegment4 = createNewSegment2(TestDataSource.KOALA);

    publishUnusedSegments(koalaSegment1, koalaSegment2, koalaSegment3, koalaSegment4);
    final Interval theInterval = Intervals.of("2017-10-16T00:00:00.000/2017-10-20T00:00:00.000");

    
    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );

    // 1 out of 3 segments match the interval, other 2 overlap, only the segment fully contained will be marked unused
    Assertions.assertEquals(1, storageCoordinator.markNonOvershadowedSegmentsAsUsed(TestDataSource.KOALA, theInterval, null));

    Assertions.assertEquals(
        Set.of(wikiSegment1, wikiSegment2),
        retrieveAllUsedSegments(TestDataSource.WIKI)
    );
    Assertions.assertEquals(Set.of(koalaSegment2), retrieveAllUsedSegments(TestDataSource.KOALA));
  }

  @Test
  public void test_getUnusedSegmentIntervals()
  {
    publishSegments(wikiSegment1, wikiSegment2);

    int numChangedSegments = storageCoordinator.markSegmentsAsUnused(
        TestDataSource.WIKI,
        Set.of(wikiSegment1.getId(), wikiSegment2.getId())
    );
    Assertions.assertEquals(2, numChangedSegments);

    // Publish an unused segment with used_status_last_updated 2 hours ago
    final DataSegment koalaSegment1 = createSegment(
        TestDataSource.KOALA,
        "2017-10-15T00:00:00.000/2017-10-16T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );
    publishUnusedSegments(koalaSegment1);
    derbyConnectorRule.segments().updateUsedStatusLastUpdated(
        koalaSegment1.getId().toString(),
        DateTimes.nowUtc().minus(Duration.standardHours(2))
    );

    // Publish an unused segment with used_status_last_updated 2 days ago
    final DataSegment koalaSegment2 = createSegment(
        TestDataSource.KOALA,
        "2017-10-16T00:00:00.000/2017-10-17T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );
    publishUnusedSegments(koalaSegment2);
    derbyConnectorRule.segments().updateUsedStatusLastUpdated(
        koalaSegment2.getId().toString(),
        DateTimes.nowUtc().minus(Duration.standardDays(2))
    );

    // Publish an unused segment and set used_status_last_updated to null
    final DataSegment koalaSegment3 = createSegment(
        TestDataSource.KOALA,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );
    publishUnusedSegments(koalaSegment3);

    Assertions.assertEquals(
        ImmutableList.of(wikiSegment2.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of("2000"),
            DateTimes.of("3000"),
            1,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );

    // Test the DateTime maxEndTime argument of getUnusedSegmentIntervals
    Assertions.assertEquals(
        ImmutableList.of(wikiSegment2.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of("2000"),
            DateTimes.of(2012, 1, 7, 0, 0),
            1,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );
    Assertions.assertEquals(
        ImmutableList.of(wikiSegment1.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of(2012, 1, 7, 0, 0),
            DateTimes.of(2012, 4, 7, 0, 0),
            1,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );
    Assertions.assertEquals(
        ImmutableList.of(),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of(2012, 1, 7, 0, 0),
            DateTimes.of(2012, 1, 7, 0, 0),
            1,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );

    Assertions.assertEquals(
        ImmutableList.of(wikiSegment2.getInterval(), wikiSegment1.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of("2000"),
            DateTimes.of("3000"),
            5,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );

    // Test a buffer period that should exclude some segments

    // The wikipedia datasource has segments generated with last used time equal to roughly the time of test run. None of these segments should be selected with a bufer period of 1 day
    Assertions.assertEquals(
        ImmutableList.of(),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.COMPARE_DATE_AS_STRING_MIN,
            DateTimes.of("3000"),
            5,
            DateTimes.nowUtc().minus(Duration.parse("PT86400S"))
        )
    );

    // koalaSegment3 has a null used_status_last_updated which should mean getUnusedSegmentIntervals never returns it
    // koalaSegment2 has a used_status_last_updated older than 1 day which means it should be returned
    // The last of the 3 segments in koala has a used_status_last_updated date less than one day and should not be returned
    Assertions.assertEquals(
        ImmutableList.of(koalaSegment2.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.KOALA,
            DateTimes.COMPARE_DATE_AS_STRING_MIN,
            DateTimes.of("3000"),
            5,
            DateTimes.nowUtc().minus(Duration.parse("PT86400S"))
        )
    );
  }

  /**
   * Verifies that intervals are ordered by end time and then by start time, that the limit applies to that order,
   * and that minEndTime filters on end time.
   * The query is written this way so that the database can read the (dataSource, used, end, start) index in order and
   * stop after the limit, instead of sorting every unused segment of the datasource.
   */
  @Test
  public void test_getUnusedSegmentIntervals_orderedByEndThenStart()
  {
    // Starts first but ends last.
    final DataSegment monthSegment = createSegment(
        TestDataSource.WIKI,
        "2020-01-01/2020-02-01",
        "2020-01-01T00:00:00.000Z"
    );
    // Starts after monthSegment but ends first.
    final DataSegment daySegment1 = createSegment(
        TestDataSource.WIKI,
        "2020-01-10/2020-01-11",
        "2020-01-02T00:00:00.000Z"
    );
    // Ends at the same time as daySegment2, but starts earlier.
    final DataSegment weekSegment = createSegment(
        TestDataSource.WIKI,
        "2020-01-13/2020-01-20",
        "2020-01-03T00:00:00.000Z"
    );
    final DataSegment daySegment2 = createSegment(
        TestDataSource.WIKI,
        "2020-01-19/2020-01-20",
        "2020-01-04T00:00:00.000Z"
    );
    publishUnusedSegments(monthSegment, daySegment1, weekSegment, daySegment2);

    Assertions.assertEquals(
        List.of(
            daySegment1.getInterval(),
            weekSegment.getInterval(),
            daySegment2.getInterval(),
            monthSegment.getInterval()
        ),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            null,
            DateTimes.of("3000"),
            10,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );

    // The limit keeps the segments that end earliest, even though monthSegment starts earliest.
    Assertions.assertEquals(
        List.of(daySegment1.getInterval(), weekSegment.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            null,
            DateTimes.of("3000"),
            2,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );

    // Combined with minEndTime, as used by the next kill run after an interval has been killed.
    // daySegment1 ends exactly at minEndTime and is excluded.
    Assertions.assertEquals(
        List.of(weekSegment.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of("2020-01-11"),
            DateTimes.of("3000"),
            1,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );

    // monthSegment starts before minEndTime but ends after it, so it is still returned.
    Assertions.assertEquals(
        List.of(monthSegment.getInterval()),
        storageCoordinator.getUnusedSegmentIntervals(
            TestDataSource.WIKI,
            DateTimes.of("2020-01-20"),
            DateTimes.of("3000"),
            10,
            DateTimes.COMPARE_DATE_AS_STRING_MAX
        )
    );
  }

  private Set<DataSegment> retrieveAllUsedSegments(String dataSource)
  {
    return storageCoordinator.retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED);
  }

  private void publishUnusedSegments(DataSegment... segments)
  {
    publishSegments(segments);
    for (DataSegment segment : segments) {
      storageCoordinator.markSegmentAsUnused(segment.getId());
    }
  }

  private void publishSegments(DataSegment... segments)
  {
    storageCoordinator.commitSegments(Set.of(segments), null);
  }

  private static DataSegment createSegment(
      String dataSource,
      String interval,
      String version
  )
  {
    return DataSegment.builder(SegmentId.of(dataSource, Intervals.of(interval), version, 1))
                      .loadSpec(Map.of())
                      .dimensions(List.of())
                      .metrics(List.of())
                      .shardSpec(new LinearShardSpec(1))
                      .binaryVersion(9)
                      .size(1234L)
                      .build();
  }

  private static DataSegment createNewSegment1(String datasource)
  {
    return createSegment(
        datasource,
        "2017-10-15T00:00:00.000/2017-10-16T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );
  }

  private static DataSegment createNewSegment2(String datasource)
  {
    return createSegment(
        datasource,
        "2017-10-17T00:00:00.000/2017-10-18T00:00:00.000",
        "2017-10-15T20:19:12.565Z"
    );
  }
}
