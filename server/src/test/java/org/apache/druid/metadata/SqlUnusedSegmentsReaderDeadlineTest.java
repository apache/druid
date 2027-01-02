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

import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.query.QueryTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.skife.jdbi.v2.DBI;
import org.skife.jdbi.v2.Handle;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Tests that the deadline of a read of unused segments covers setting the read up, not only running its query.
 * The metadata store is mocked so that a setup step blocks until the connection is aborted.
 */
public class SqlUnusedSegmentsReaderDeadlineTest
{
  private static final long DEADLINE_MILLIS = 200;

  private ScheduledExecutorService watchdog;
  private Connection connection;
  private Handle handle;
  private SqlUnusedSegmentsReader reader;

  /**
   * Counted down when the connection is aborted, which unblocks the blocked setup step.
   */
  private CountDownLatch aborted;

  @BeforeEach
  public void setUp() throws SQLException
  {
    watchdog = Execs.scheduledSingleThreaded("SqlUnusedSegmentsReaderDeadlineTest-%d");
    aborted = new CountDownLatch(1);
    connection = Mockito.mock(Connection.class);
    Mockito.doAnswer(invocation -> {
      aborted.countDown();
      return null;
    }).when(connection).abort(ArgumentMatchers.any(Executor.class));
    Mockito.when(connection.getAutoCommit()).thenReturn(true);
    handle = Mockito.mock(Handle.class);
    Mockito.when(handle.getConnection()).thenReturn(connection);
    final DBI dbi = Mockito.mock(DBI.class);
    Mockito.when(dbi.open()).thenReturn(handle);
    final SQLMetadataConnector connector = Mockito.mock(SQLMetadataConnector.class);
    Mockito.when(connector.getDBI()).thenReturn(dbi);
    Mockito.when(connector.getQuoteString()).thenReturn("\"");
    reader = new SqlUnusedSegmentsReader(connector, MetadataStorageTablesConfig.fromBase("druid"), watchdog);
  }

  @AfterEach
  public void tearDown()
  {
    watchdog.shutdownNow();
  }

  /**
   * Reading the metadata store's details happens before the query exists, and is still stopped at the deadline.
   */
  @Test
  public void testDeadlineStopsBlockedMetadataLookup() throws SQLException
  {
    Mockito.when(connection.getMetaData()).thenAnswer(blockUntilAborted());

    assertTimesOutAtDeadline();
    // The connection was never changed, so it was only aborted, not restored.
    Mockito.verify(connection, Mockito.never()).setReadOnly(ArgumentMatchers.anyBoolean());
  }

  /**
   * Preparing the statement is stopped at the deadline too.
   */
  @Test
  public void testDeadlineStopsBlockedStatementPreparation() throws SQLException
  {
    final DatabaseMetaData metaData = Mockito.mock(DatabaseMetaData.class);
    Mockito.when(metaData.getDatabaseProductName()).thenReturn("Apache Derby");
    Mockito.when(connection.getMetaData()).thenReturn(metaData);
    Mockito.when(connection.prepareStatement(ArgumentMatchers.anyString(), ArgumentMatchers.anyInt(), ArgumentMatchers.anyInt()))
           .thenAnswer(blockUntilAborted());

    assertTimesOutAtDeadline();
    // The connection was aborted, so the pool discards it, and it isn't restored.
    Mockito.verify(connection, Mockito.never()).setReadOnly(false);
  }

  private void assertTimesOutAtDeadline() throws SQLException
  {
    final long start = System.currentTimeMillis();
    Assertions.assertThrows(
        QueryTimeoutException.class,
        () -> reader.read(UnusedSegmentsFilter.ALL, Set.of(UnusedSegmentsFilter.Column.ID), start + DEADLINE_MILLIS)
    );
    Assertions.assertTrue(System.currentTimeMillis() - start < 10_000, "The read wasn't stopped at its deadline");
    Mockito.verify(connection).abort(ArgumentMatchers.any(Executor.class));
    Mockito.verify(handle).close();
  }

  /**
   * Returns an answer that blocks until the connection is aborted,
   * then fails as a driver does when its connection is aborted.
   */
  private Answer<Object> blockUntilAborted()
  {
    return invocation -> {
      if (!aborted.await(30, TimeUnit.SECONDS)) {
        throw new AssertionError("The connection wasn't aborted");
      }
      throw new SQLException("Connection aborted");
    };
  }
}
