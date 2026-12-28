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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.JodaUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryTimeoutException;
import org.skife.jdbi.v2.Handle;

import javax.annotation.Nullable;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Streams the unused segments of the segments table that match an {@link UnusedSegmentsFilter},
 * straight from the metadata store, without going through any cache.
 *
 * <p>Each read opens its own pooled connection, in a read-only transaction so that every database streams its rows,
 * and holds it until the returned iterator is closed.
 * A read that hasn't finished by its deadline is stopped by a watchdog, even while it waits for the metadata store.
 * On MySQL and MariaDB, a read that stops before its last row aborts its connection,
 * since closing a streaming result set there would read every remaining row.
 * A connection that can't be returned to the pool as it was borrowed is aborted, so that the pool discards it.</p>
 */
public class SqlUnusedSegmentsReader
{
  /**
   * Length of a canonical UTC timestamp, such as {@code 2026-01-01T00:00:00.000Z}.
   */
  public static final int CANONICAL_TIMESTAMP_LENGTH = 24;

  private static final Logger log = new Logger(SqlUnusedSegmentsReader.class);

  private final SQLMetadataConnector connector;
  private final MetadataStorageTablesConfig tablesConfig;
  private final ScheduledExecutorService watchdog;

  public SqlUnusedSegmentsReader(
      final SQLMetadataConnector connector,
      final MetadataStorageTablesConfig tablesConfig,
      final ScheduledExecutorService watchdog
  )
  {
    this.connector = connector;
    this.tablesConfig = tablesConfig;
    this.watchdog = watchdog;
  }

  /**
   * Returns the unused segments that match the filter.
   * The returned iterator holds a metadata-store connection until it is closed,
   * which the caller must do, even if it stops reading early.
   *
   * @param filter        conditions on the segments to read
   * @param columns       columns to select; the others are null in the returned records.
   *                      Selecting few columns lets the metadata store answer from an index alone.
   * @param failTimeMillis time at which the read fails with a timeout, or {@link Long#MAX_VALUE} for none
   */
  public CloseableIterator<UnusedSegmentRecord> read(
      final UnusedSegmentsFilter filter,
      final Set<UnusedSegmentsFilter.Column> columns,
      final long failTimeMillis
  )
  {
    final Handle handle = connector.getDBI().open();
    try {
      return new RecordIterator(this, handle, filter, columns, failTimeMillis);
    }
    catch (Throwable t) {
      try {
        handle.close();
      }
      catch (Throwable closeFailure) {
        t.addSuppressed(closeFailure);
      }
      throw t;
    }
  }

  /**
   * Returns the SQL that reads the rows the filter selects,
   * with {@code ?} placeholders for the values that {@link #bindValues} binds, in the same order.
   */
  @VisibleForTesting
  String buildSql(
      final UnusedSegmentsFilter filter,
      final List<UnusedSegmentsFilter.Column> columns,
      final String selectHint
  )
  {
    // Quote strings are escaped for JDBI's statement rewriter, which this plain JDBC statement doesn't go through.
    final String quote = StringUtils.replace(connector.getQuoteString(), "\\", "");
    final StringBuilder sql = new StringBuilder("SELECT ").append(selectHint);
    sql.append(columns.stream().map(column -> column.toSql(quote)).collect(Collectors.joining(", ")));
    sql.append(" FROM ").append(tablesConfig.getSegmentsTable()).append(" WHERE used = ?");

    final boolean exact = filter.limit() != null;
    final String length = connector.getCharLengthFunction();
    for (final Map.Entry<UnusedSegmentsFilter.Column, Set<String>> equality : filter.equalities().entrySet()) {
      final String column = equality.getKey().toSql(quote);
      final List<String> terms = new ArrayList<>();
      for (int i = 0; i < equality.getValue().size(); i++) {
        // An exact read must not select values that differ only in trailing spaces, which some collations ignore.
        terms.add(exact ? StringUtils.format("(%s = ? AND %s(%s) = ?)", column, length, column) : "?");
      }
      if (exact) {
        sql.append(" AND (").append(String.join(" OR ", terms)).append(')');
      } else {
        sql.append(" AND ").append(column).append(" IN (").append(String.join(", ", terms)).append(')');
      }
    }
    for (final Map.Entry<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> range : filter.ranges().entrySet()) {
      final String column = range.getKey().toSql(quote);
      final UnusedSegmentsFilter.Range bounds = range.getValue();
      final List<String> terms = new ArrayList<>();
      if (bounds.lower() != null) {
        terms.add(StringUtils.format("%s %s ?", column, bounds.lowerStrict() ? ">" : ">="));
      }
      if (bounds.upper() != null) {
        terms.add(StringUtils.format("%s %s ?", column, bounds.upperStrict() ? "<" : "<="));
      }
      if (terms.isEmpty()) {
        continue;
      }
      final String condition = String.join(" AND ", terms);
      if (bounds.selectNonCanonical()) {
        sql.append(StringUtils.format(
            " AND ((%s) OR %s(%s) <> %d)",
            condition,
            length,
            column,
            CANONICAL_TIMESTAMP_LENGTH
        ));
      } else {
        sql.append(" AND (").append(condition).append(')');
      }
    }
    if (filter.limit() != null) {
      sql.append(' ').append(connector.unorderedLimitClause(filter.limit()));
    }
    return sql.toString();
  }

  /**
   * Returns the columns in the order they are selected.
   * A query has to select something, so select the ID if no column is needed.
   */
  private static List<UnusedSegmentsFilter.Column> getSelectedColumns(final Set<UnusedSegmentsFilter.Column> columns)
  {
    return columns.isEmpty() ? List.of(UnusedSegmentsFilter.Column.ID) : List.copyOf(EnumSet.copyOf(columns));
  }

  /**
   * Binds the values of the SQL from {@link #buildSql}.
   */
  private void bindValues(final PreparedStatement statement, final UnusedSegmentsFilter filter) throws SQLException
  {
    int parameter = 1;
    statement.setBoolean(parameter++, false);
    final boolean exact = filter.limit() != null;
    for (final Set<String> values : filter.equalities().values()) {
      for (final String value : values) {
        statement.setString(parameter++, value);
        if (exact) {
          statement.setInt(parameter++, connector.getCharLength(value));
        }
      }
    }
    for (final UnusedSegmentsFilter.Range bounds : filter.ranges().values()) {
      if (bounds.lower() != null) {
        statement.setString(parameter++, bounds.lower());
      }
      if (bounds.upper() != null) {
        statement.setString(parameter++, bounds.upper());
      }
    }
  }

  /**
   * Returns the time left before the deadline.
   *
   * @throws QueryTimeoutException if the deadline has passed
   */
  private static long getRemainingMillis(final long failTimeMillis)
  {
    final long remainingMillis = failTimeMillis - System.currentTimeMillis();
    if (remainingMillis <= 0) {
      throw new QueryTimeoutException("Query timed out while reading unused segments from the metadata store");
    }
    return remainingMillis;
  }

  /**
   * Whether a fail time is a deadline, rather than the absence of one.
   */
  private static boolean hasDeadline(final long failTimeMillis)
  {
    return failTimeMillis > 0 && failTimeMillis < JodaUtils.MAX_INSTANT;
  }

  /**
   * A step of releasing a connection.
   */
  @FunctionalInterface
  private interface SqlAction
  {
    void run() throws SQLException;
  }

  private static class RecordIterator implements CloseableIterator<UnusedSegmentRecord>
  {
    private final Handle handle;
    private final Connection connection;
    private final boolean wasReadOnly;
    private final boolean wasAutoCommit;
    private final boolean mySqlFamily;
    private final List<UnusedSegmentsFilter.Column> selectedColumns;
    /**
     * Whether the connection was aborted, or is being aborted.
     */
    private final AtomicBoolean aborted = new AtomicBoolean();

    /**
     * Whether the connection was aborted, so that the pool discards it rather than reusing it.
     */
    private volatile boolean abortSucceeded;

    /**
     * Makes releasing the connection and the watchdog's timeout exclusive,
     * so that neither acts on the connection while the other is aborting or restoring it.
     * Reads don't take it, so that the watchdog can stop a read that waits for the metadata store.
     */
    private final Object releaseLock = new Object();
    private final AtomicBoolean timedOut = new AtomicBoolean();
    /**
     * The statement that reads the rows, once it is prepared.
     * Volatile since the watchdog may cancel it while the read is still being set up.
     */
    @Nullable
    private volatile PreparedStatement statement;
    private final ResultSet resultSet;
    @Nullable
    private final ScheduledFuture<?> watchdogTask;

    @Nullable
    private UnusedSegmentRecord next;
    private boolean exhausted;
    private volatile boolean closed;

    private RecordIterator(
        final SqlUnusedSegmentsReader reader,
        final Handle handle,
        final UnusedSegmentsFilter filter,
        final Set<UnusedSegmentsFilter.Column> columns,
        final long failTimeMillis
    )
    {
      this.handle = handle;
      this.connection = handle.getConnection();
      this.selectedColumns = getSelectedColumns(columns);
      final boolean hasDeadline = hasDeadline(failTimeMillis);
      // Enforce the deadline from here on, so that the watchdog can stop the read while it is still being set up.
      this.watchdogTask = hasDeadline
                          ? reader.watchdog.schedule(this::timeOut, getRemainingMillis(failTimeMillis), TimeUnit.MILLISECONDS)
                          : null;

      final boolean mariaDb;
      try {
        final DatabaseMetaData metaData = connection.getMetaData();
        final String product = StringUtils.toLowerCase(String.valueOf(metaData.getDatabaseProductName()));
        mariaDb = product.contains("mariadb")
                  || StringUtils.toLowerCase(String.valueOf(metaData.getDatabaseProductVersion())).contains("mariadb");
        this.mySqlFamily = mariaDb || product.contains("mysql");
        this.wasReadOnly = connection.isReadOnly();
        this.wasAutoCommit = connection.getAutoCommit();
      }
      catch (Throwable e) {
        // The connection is still as it was borrowed, so there is nothing to restore.
        final Throwable failure = e instanceof SQLException ? translate((SQLException) e) : e;
        synchronized (releaseLock) {
          closed = true;
        }
        if (watchdogTask != null) {
          watchdogTask.cancel(false);
        }
        Throwables.throwIfUnchecked(failure);
        throw new RuntimeException(failure);
      }

      PreparedStatement preparedStatement = null;
      try {
        connection.setReadOnly(true);
        // PostgreSQL streams rows with the fetch size only within a transaction.
        connection.setAutoCommit(false);

        // Setting up the read may have taken part of the deadline, so time the query by what is left of it.
        final long remainingMillis = hasDeadline ? getRemainingMillis(failTimeMillis) : 0;
        String selectHint = "";
        String statementPrefix = "";
        if (hasDeadline) {
          // Let the server stop the query at the deadline too, since a JDBC timeout covers only its execution.
          if (mariaDb) {
            statementPrefix = StringUtils.format("SET STATEMENT max_statement_time=%.3f FOR ", remainingMillis / 1000.0);
          } else if (mySqlFamily) {
            selectHint = StringUtils.format("/*+ MAX_EXECUTION_TIME(%d) */ ", Math.min(remainingMillis, Integer.MAX_VALUE));
          }
        }
        final String sql = statementPrefix + reader.buildSql(filter, selectedColumns, selectHint);
        preparedStatement = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        this.statement = preparedStatement;
        preparedStatement.setFetchSize(reader.connector.getStreamingFetchSize());
        if (hasDeadline) {
          // A timeout of 0 means none, so round up to at least a second.
          preparedStatement.setQueryTimeout(
              (int) Math.min(Integer.MAX_VALUE, Math.max(1, (getRemainingMillis(failTimeMillis) + 999) / 1000))
          );
        }
        reader.bindValues(preparedStatement, filter);
        this.resultSet = preparedStatement.executeQuery();
      }
      catch (Throwable e) {
        final Throwable failure = e instanceof SQLException ? translate((SQLException) e) : e;
        if (watchdogTask != null) {
          watchdogTask.cancel(false);
        }
        // Return the connection to the pool as it was.
        // The caller closes the handle.
        synchronized (releaseLock) {
          closed = true;
          release(preparedStatement, null, failure);
        }
        Throwables.throwIfUnchecked(failure);
        throw new RuntimeException(failure);
      }
    }

    @Override
    public boolean hasNext()
    {
      if (next != null) {
        return true;
      }
      if (exhausted || closed) {
        return false;
      }
      try {
        if (!resultSet.next()) {
          exhausted = true;
          return false;
        }
        next = new UnusedSegmentRecord(
            getString(UnusedSegmentsFilter.Column.ID),
            getString(UnusedSegmentsFilter.Column.DATASOURCE),
            getString(UnusedSegmentsFilter.Column.START),
            getString(UnusedSegmentsFilter.Column.END),
            getString(UnusedSegmentsFilter.Column.VERSION),
            getString(UnusedSegmentsFilter.Column.CREATED_DATE),
            getString(UnusedSegmentsFilter.Column.USED_STATUS_LAST_UPDATED),
            getString(UnusedSegmentsFilter.Column.UPGRADED_FROM_SEGMENT_ID),
            selectedColumns.contains(UnusedSegmentsFilter.Column.PAYLOAD)
            ? resultSet.getBytes(selectedColumns.indexOf(UnusedSegmentsFilter.Column.PAYLOAD) + 1)
            : null
        );
        return true;
      }
      catch (SQLException e) {
        throw translate(e);
      }
    }

    /**
     * Returns the value of a column in the current row, or null if the read didn't select the column.
     */
    @Nullable
    private String getString(final UnusedSegmentsFilter.Column column) throws SQLException
    {
      final int index = selectedColumns.indexOf(column);
      return index < 0 ? null : resultSet.getString(index + 1);
    }

    @Override
    public UnusedSegmentRecord next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      final UnusedSegmentRecord record = next;
      next = null;
      return record;
    }

    @Override
    public void close()
    {
      synchronized (releaseLock) {
        if (closed) {
          return;
        }
        closed = true;
      }
      if (watchdogTask != null) {
        watchdogTask.cancel(false);
      }
      try {
        synchronized (releaseLock) {
          if (!aborted.get() && !exhausted && mySqlFamily) {
            // Closing a streaming MySQL result set reads every remaining row; drop the connection instead.
            abort();
          }
          final RuntimeException failure = new RuntimeException("Failed to release the connection");
          release(statement, resultSet, failure);
          if (failure.getSuppressed().length > 0) {
            log.warn(failure, "Failed to release the metadata-store connection that read unused segments");
          }
        }
      }
      finally {
        try {
          // Closing an aborted connection removes it from the pool.
          handle.close();
        }
        catch (RuntimeException e) {
          log.debug(e, "Failed to close the metadata-store handle that read unused segments");
        }
      }
    }

    /**
     * Closes the statement and its result set, and returns the connection to the state it was borrowed in.
     * Each step runs even if an earlier one fails.
     * Does nothing if the connection was aborted, since the pool discards it.
     * If any step fails, the connection is aborted, so that the pool doesn't hand it out read-only or mid-transaction.
     * Adds each failure to {@code failures}.
     */
    private void release(
        @Nullable final Statement statementToClose,
        @Nullable final ResultSet resultSetToClose,
        final Throwable failures
    )
    {
      if (abortSucceeded) {
        return;
      }
      final int failuresBefore = failures.getSuppressed().length;
      final List<SqlAction> steps = List.of(
          () -> {
            if (resultSetToClose != null) {
              resultSetToClose.close();
            }
          },
          () -> {
            if (statementToClose != null) {
              statementToClose.close();
            }
          },
          () -> {
            // PostgreSQL fails a rollback outside a transaction, such as when autocommit couldn't be turned off.
            if (!connection.getAutoCommit()) {
              connection.rollback();
            }
          },
          () -> connection.setAutoCommit(wasAutoCommit),
          () -> connection.setReadOnly(wasReadOnly)
      );
      for (final SqlAction step : steps) {
        try {
          step.run();
        }
        catch (SQLException | RuntimeException e) {
          failures.addSuppressed(e);
        }
      }
      if (failures.getSuppressed().length > failuresBefore) {
        if (aborted.get()) {
          // An earlier abort failed, so the pool may reuse this connection as it is.
          log.error("Could not restore or abort the metadata-store connection that read unused segments");
        } else {
          abort();
        }
      }
    }

    private void timeOut()
    {
      synchronized (releaseLock) {
        if (closed) {
          // The read ended as this task started, and its connection may be back in the pool.
          return;
        }
        timedOut.set(true);
        final PreparedStatement statementToCancel = statement;
        try {
          if (statementToCancel != null) {
            statementToCancel.cancel();
          }
        }
        catch (SQLException | RuntimeException e) {
          // Some drivers, such as Derby's, can't cancel a statement; aborting the connection stops it.
          log.debug(e, "Could not cancel the statement reading unused segments");
        }
        abort();
      }
    }

    /**
     * Closes the connection without reading the rest of its result, so that the pool discards it.
     */
    private void abort()
    {
      if (aborted.compareAndSet(false, true)) {
        try {
          connection.abort(Runnable::run);
          abortSucceeded = true;
        }
        catch (SQLException | RuntimeException e) {
          // Don't close the connection instead: the pool would hand it out while this read may still be using it.
          // Releasing the read restores the connection instead, so that the pool can reuse it.
          log.warn(e, "Failed to abort the metadata-store connection that read unused segments");
        }
      }
    }

    private RuntimeException translate(final SQLException e)
    {
      if (timedOut.get()) {
        return new QueryTimeoutException("Query timed out while reading unused segments from the metadata store");
      } else if (aborted.get()) {
        return new QueryInterruptedException(e);
      } else {
        return DruidException.forPersona(DruidException.Persona.OPERATOR)
                             .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                             .build(e, "Failed to read unused segments from the metadata store");
      }
    }
  }
}
