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

import com.google.common.base.Suppliers;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.metadata.storage.sqlserver.SQLServerConnector;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Tests the SQL that {@link SqlUnusedSegmentsReader} builds for SQL Server.
 * It's in this package to reach {@link SqlUnusedSegmentsReader#buildSql}.
 */
public class SQLServerUnusedSegmentsSqlTest
{
  private static final List<UnusedSegmentsFilter.Column> ID_ONLY = List.of(UnusedSegmentsFilter.Column.ID);

  private ScheduledExecutorService watchdog;
  private SqlUnusedSegmentsReader reader;

  @BeforeEach
  public void setUp()
  {
    watchdog = Execs.scheduledSingleThreaded("SQLServerUnusedSegmentsSqlTest-%d");
    final SQLServerConnector connector = new SQLServerConnector(
        Suppliers.ofInstance(new MetadataStorageConnectorConfig()),
        Suppliers.ofInstance(MetadataStorageTablesConfig.fromBase("druid")),
        CentralizedDatasourceSchemaConfig.create()
    );
    reader = new SqlUnusedSegmentsReader(connector, MetadataStorageTablesConfig.fromBase("druid"), watchdog);
  }

  @AfterEach
  public void tearDown()
  {
    watchdog.shutdownNow();
  }

  /**
   * SQL Server accepts {@code OFFSET ... FETCH} only after {@code ORDER BY}, so a limited read orders by a constant.
   */
  @Test
  public void testLimitHasOrderBy()
  {
    final String sql = reader.buildSql(new UnusedSegmentsFilter(Map.of(), Map.of(), 10), ID_ONLY, "");
    Assertions.assertTrue(sql.endsWith(" WHERE used = ? ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY"), sql);
  }

  /**
   * SQL Server has no {@code CHAR_LENGTH}, so exact equalities, and ranges that select non-canonical timestamps,
   * compare lengths by {@code LEN}.
   */
  @Test
  public void testComparesLengthsByLen()
  {
    final String sql = reader.buildSql(
        new UnusedSegmentsFilter(
            Map.of(UnusedSegmentsFilter.Column.VERSION, Set.of("v1")),
            Map.of(
                UnusedSegmentsFilter.Column.START,
                new UnusedSegmentsFilter.Range("2026-01-01T00:00:00.000Z", false, null, false, true)
            ),
            3
        ),
        ID_ONLY,
        ""
    );
    Assertions.assertTrue(sql.contains("AND ((version = ? AND LEN(version) = ?))"), sql);
    Assertions.assertTrue(sql.contains("AND ((start >= ?) OR LEN(start) <> 24)"), sql);
  }
}
