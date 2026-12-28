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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;

public class SqlUnusedSegmentsReaderTest
{
  @RegisterExtension
  public static final TestDerbyConnector.DerbyConnectorRule5 DERBY_CONNECTOR_RULE =
      new TestDerbyConnector.DerbyConnectorRule5();

  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();

  private static final DataSegment WIKI_1 = segment("wiki", "2026-01-01/2026-01-02");
  private static final DataSegment WIKI_2 = segment("wiki", "2026-01-02/2026-01-03");
  private static final DataSegment WIKI_3 = segment("wiki", "2026-01-03/2026-01-04");
  /**
   * Starts at the beginning of time, which isn't written as a canonical timestamp.
   */
  private static final DataSegment WIKI_ETERNITY = segment("wiki", Intervals.ETERNITY.toString());
  private static final DataSegment KOALA = segment("koala", "2026-01-01/2026-01-02");
  private static final DataSegment WIKI_USED = segment("wiki", "2026-01-04/2026-01-05");

  private static final Set<UnusedSegmentsFilter.Column> ALL_COLUMNS = EnumSet.allOf(UnusedSegmentsFilter.Column.class);
  private static final Set<UnusedSegmentsFilter.Column> ID_ONLY = Set.of(UnusedSegmentsFilter.Column.ID);

  private static ScheduledExecutorService watchdog;
  private static SqlUnusedSegmentsReader reader;

  @BeforeAll
  public static void setUpClass()
  {
    final TestDerbyConnector connector = DERBY_CONNECTOR_RULE.getConnector();
    final MetadataStorageTablesConfig tablesConfig = DERBY_CONNECTOR_RULE.metadataTablesConfigSupplier().get();
    connector.createSegmentTable();
    for (final DataSegment segment : List.of(WIKI_1, WIKI_2, WIKI_3, WIKI_ETERNITY, KOALA)) {
      insert(segment, false);
    }
    insert(WIKI_USED, true);
    watchdog = Execs.scheduledSingleThreaded("SqlUnusedSegmentsReaderTest-%d");
    reader = new SqlUnusedSegmentsReader(connector, tablesConfig, watchdog);
  }

  @AfterAll
  public static void tearDownClass()
  {
    watchdog.shutdownNow();
  }

  @Test
  public void testReadsOnlyUnusedSegments()
  {
    Assertions.assertEquals(
        Set.of(ids(WIKI_1, WIKI_2, WIKI_3, WIKI_ETERNITY, KOALA).toArray()),
        Set.copyOf(readIds(UnusedSegmentsFilter.ALL))
    );
  }

  @Test
  public void testReadsColumnsAndPayload() throws IOException
  {
    final UnusedSegmentsFilter filter = new UnusedSegmentsFilter(
        Map.of(UnusedSegmentsFilter.Column.ID, Set.of(KOALA.getId().toString())),
        Map.of(),
        null
    );
    try (CloseableIterator<UnusedSegmentRecord> records = reader.read(filter, ALL_COLUMNS, Long.MAX_VALUE)) {
      final UnusedSegmentRecord record = records.next();
      Assertions.assertFalse(records.hasNext());
      Assertions.assertEquals(KOALA.getId().toString(), record.id());
      Assertions.assertEquals("koala", record.dataSource());
      Assertions.assertEquals("2026-01-01T00:00:00.000Z", record.start());
      Assertions.assertEquals("2026-01-02T00:00:00.000Z", record.end());
      Assertions.assertEquals(KOALA.getVersion(), record.version());
      Assertions.assertEquals("2026-02-01T00:00:00.000Z", record.usedStatusLastUpdated());
      Assertions.assertEquals(KOALA, JSON_MAPPER.readValue(record.payload(), DataSegment.class));
    }
  }

  @Test
  public void testEqualityFilter()
  {
    final UnusedSegmentsFilter filter = new UnusedSegmentsFilter(
        Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("koala", "other")),
        Map.of(),
        null
    );
    Assertions.assertEquals(ids(KOALA), readIds(filter));
  }

  /**
   * A range selects the canonical timestamps within its bounds, and every value that isn't a canonical timestamp.
   */
  @Test
  public void testRangeFilterSelectsNonCanonicalValues()
  {
    final UnusedSegmentsFilter filter = new UnusedSegmentsFilter(
        Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("wiki")),
        Map.of(
            UnusedSegmentsFilter.Column.START,
            new UnusedSegmentsFilter.Range("2026-01-02T00:00:00.000Z", false, "2026-01-03T00:00:00.000Z", false, true)
        ),
        null
    );
    Assertions.assertEquals(Set.of(ids(WIKI_2, WIKI_3, WIKI_ETERNITY).toArray()), Set.copyOf(readIds(filter)));
  }

  @Test
  public void testStrictRange()
  {
    final UnusedSegmentsFilter filter = new UnusedSegmentsFilter(
        Map.of(),
        Map.of(
            UnusedSegmentsFilter.Column.END,
            new UnusedSegmentsFilter.Range("2026-01-02T00:00:00.000Z", true, "2026-01-04T00:00:00.000Z", true, false)
        ),
        null
    );
    Assertions.assertEquals(ids(WIKI_2), readIds(filter));
  }

  /**
   * An exact filter reads only as many rows as its limit, and compares values with their length too,
   * so a value with a trailing space doesn't match even where the store ignores trailing spaces.
   */
  @Test
  public void testLimit()
  {
    final UnusedSegmentsFilter filter = new UnusedSegmentsFilter(
        Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("wiki", "koala ")),
        Map.of(),
        2
    );
    final List<String> ids = readIds(filter);
    Assertions.assertEquals(2, ids.size());
    Assertions.assertTrue(ids(WIKI_1, WIKI_2, WIKI_3, WIKI_ETERNITY).containsAll(ids));
    Assertions.assertEquals(
        List.of(),
        readIds(new UnusedSegmentsFilter(Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("koala ")), Map.of(), 5))
    );
  }

  /**
   * Closing the records before reading them all releases the connection, so later reads still work.
   */
  @Test
  public void testCloseEarly() throws IOException
  {
    for (int i = 0; i < 20; i++) {
      final CloseableIterator<UnusedSegmentRecord> records = reader.read(UnusedSegmentsFilter.ALL, ALL_COLUMNS, Long.MAX_VALUE);
      Assertions.assertTrue(records.hasNext());
      records.next();
      records.close();
      records.close();
      Assertions.assertFalse(records.hasNext());
    }
    Assertions.assertEquals(5, readIds(UnusedSegmentsFilter.ALL).size());
  }

  @Test
  public void testDeadlineAlreadyPassed()
  {
    Assertions.assertThrows(
        QueryTimeoutException.class,
        () -> reader.read(UnusedSegmentsFilter.ALL, ID_ONLY, System.currentTimeMillis() - 1)
    );
  }

  /**
   * Only the needed columns are selected, so that the metadata store can answer from an index alone.
   */
  @Test
  public void testSelectsOnlyNeededColumns() throws IOException
  {
    final String sql = reader.buildSql(UnusedSegmentsFilter.ALL, List.of(UnusedSegmentsFilter.Column.DATASOURCE), "");
    Assertions.assertTrue(sql.startsWith("SELECT dataSource FROM "), sql);

    final UnusedSegmentsFilter filter =
        new UnusedSegmentsFilter(Map.of(UnusedSegmentsFilter.Column.DATASOURCE, Set.of("koala")), Map.of(), null);
    final Set<UnusedSegmentsFilter.Column> columns =
        Set.of(UnusedSegmentsFilter.Column.END, UnusedSegmentsFilter.Column.DATASOURCE);
    try (CloseableIterator<UnusedSegmentRecord> records = reader.read(filter, columns, Long.MAX_VALUE)) {
      Assertions.assertEquals(
          new UnusedSegmentRecord(
              null,
              "koala",
              null,
              KOALA.getInterval().getEnd().toString(),
              null,
              null,
              null,
              null,
              null
          ),
          records.next()
      );
    }
  }

  /**
   * A read that needs no column still returns one record per segment.
   */
  @Test
  public void testNoColumns() throws IOException
  {
    try (CloseableIterator<UnusedSegmentRecord> records =
             reader.read(UnusedSegmentsFilter.ALL, Set.of(), Long.MAX_VALUE)) {
      int count = 0;
      while (records.hasNext()) {
        records.next();
        count++;
      }
      Assertions.assertEquals(5, count);
    }
  }

  private static List<String> readIds(final UnusedSegmentsFilter filter)
  {
    final List<String> ids = new ArrayList<>();
    try (CloseableIterator<UnusedSegmentRecord> records = reader.read(filter, ID_ONLY, Long.MAX_VALUE)) {
      records.forEachRemaining(record -> ids.add(record.id()));
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
    return ids;
  }

  private static List<String> ids(final DataSegment... segments)
  {
    final List<String> ids = new ArrayList<>();
    for (final DataSegment segment : segments) {
      ids.add(segment.getId().toString());
    }
    return ids;
  }

  private static DataSegment segment(final String dataSource, final String interval)
  {
    return DataSegment.builder(SegmentId.of(dataSource, Intervals.of(interval), "2026-01-10T00:00:00.000Z", 0))
                      .shardSpec(new NumberedShardSpec(0, 1))
                      .size(100)
                      .totalRows(10)
                      .build();
  }

  private static void insert(final DataSegment segment, final boolean used)
  {
    DERBY_CONNECTOR_RULE.segments().update(
        """
        INSERT INTO %1$s
          (id, dataSource, created_date, start, "end", partitioned, version, used, payload, used_status_last_updated)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        segment.getId().toString(),
        segment.getDataSource(),
        "2026-01-10T00:00:00.000Z",
        segment.getInterval().getStart().toString(),
        segment.getInterval().getEnd().toString(),
        true,
        segment.getVersion(),
        used,
        toBytes(segment),
        "2026-02-01T00:00:00.000Z"
    );
  }

  private static byte[] toBytes(final DataSegment segment)
  {
    try {
      return JSON_MAPPER.writeValueAsBytes(segment);
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
  }
}
