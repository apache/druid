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

package org.apache.druid.server.system.table.segment;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.Sets;
import com.google.inject.Inject;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.metadata.MetadataStorageTablesConfig;
import org.apache.druid.metadata.SQLMetadataConnector;
import org.apache.druid.metadata.SqlUnusedSegmentsReader;
import org.apache.druid.metadata.UnusedSegmentRecord;
import org.apache.druid.metadata.UnusedSegmentsFilter;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Native row supplier for {@code sys.unused_segments}, served by any Coordinator.
 * It streams the unused segments of the metadata store that match the pushdown filters,
 * reading the store directly on each query.
 *
 * <p>Filters on {@code segment_id}, {@code datasource}, {@code version}, {@code start}, {@code end},
 * {@code created_date} and {@code used_status_last_updated} narrow the rows the metadata store returns.
 * The query applies its whole filter to the returned rows,
 * so the metadata store may return more rows than the filters match, never fewer.
 * When this provider gets a row limit, the metadata store stops after that many rows,
 * but only when it returns exactly the rows the filters match.</p>
 */
public class UnusedSegmentsTableDataProvider implements SystemTableDataProvider
{
  /**
   * Most values of an {@code IN} filter that are sent to the metadata store.
   * Larger lists are left to the query.
   */
  static final int MAX_PUSHED_VALUES = 1000;

  /**
   * Template of a canonical UTC timestamp.
   * Digits are written as {@code 0}.
   */
  private static final String CANONICAL_TIMESTAMP_TEMPLATE = "0000-00-00T00:00:00.000Z";

  private static final Map<String, UnusedSegmentsFilter.Column> PUSHDOWN_COLUMNS = Map.of(
      UnusedSegmentsTableDescriptor.COL_SEGMENT_ID.name, UnusedSegmentsFilter.Column.ID,
      UnusedSegmentsTableDescriptor.COL_DATASOURCE.name, UnusedSegmentsFilter.Column.DATASOURCE,
      UnusedSegmentsTableDescriptor.COL_VERSION.name, UnusedSegmentsFilter.Column.VERSION,
      UnusedSegmentsTableDescriptor.COL_START.name, UnusedSegmentsFilter.Column.START,
      UnusedSegmentsTableDescriptor.COL_END.name, UnusedSegmentsFilter.Column.END,
      UnusedSegmentsTableDescriptor.COL_CREATED_DATE.name, UnusedSegmentsFilter.Column.CREATED_DATE,
      UnusedSegmentsTableDescriptor.COL_USED_STATUS_LAST_UPDATED.name, UnusedSegmentsFilter.Column.USED_STATUS_LAST_UPDATED
  );

  /**
   * Columns of type {@code STRING} whose values are timestamps,
   * so that range filters on them are sent to the metadata store.
   */
  private static final Set<UnusedSegmentsFilter.Column> STRING_TIMESTAMP_COLUMNS = Set.of(
      UnusedSegmentsFilter.Column.START,
      UnusedSegmentsFilter.Column.END
  );

  private final SqlUnusedSegmentsReader reader;
  private final ObjectMapper jsonMapper;
  private final Map<UnusedSegmentsFilter.Column, Supplier<Boolean>> exactColumns;

  @Inject
  public UnusedSegmentsTableDataProvider(
      final SQLMetadataConnector connector,
      final MetadataStorageTablesConfig tablesConfig,
      @Json final ObjectMapper jsonMapper
  )
  {
    this(
        new SqlUnusedSegmentsReader(
            connector,
            tablesConfig,
            makeWatchdog()
        ),
        column -> connector.comparesColumnExactly(tablesConfig.getSegmentsTable(), column.getColumnName()),
        jsonMapper
    );
  }

  @VisibleForTesting
  UnusedSegmentsTableDataProvider(
      final SqlUnusedSegmentsReader reader,
      final Function<UnusedSegmentsFilter.Column, Boolean> comparesColumnExactly,
      final ObjectMapper jsonMapper
  )
  {
    this.reader = reader;
    this.jsonMapper = jsonMapper;
    this.exactColumns = new EnumMap<>(UnusedSegmentsFilter.Column.class);
    for (final UnusedSegmentsFilter.Column column : UnusedSegmentsFilter.Column.values()) {
      // A column's collation rarely changes, so ask the metadata store again only now and then.
      exactColumns.put(
          column,
          Suppliers.memoizeWithExpiration(() -> comparesColumnExactly.apply(column), 10, TimeUnit.MINUTES)
      );
    }
  }

  /**
   * Makes the executor that stops reads at their deadlines.
   * Each read cancels its task when it ends, so cancelled tasks are removed rather than kept until their deadlines.
   */
  private static ScheduledExecutorService makeWatchdog()
  {
    final ScheduledThreadPoolExecutor watchdog =
        new ScheduledThreadPoolExecutor(1, Execs.makeThreadFactory("UnusedSegmentsTable-watchdog-%d"));
    watchdog.setRemoveOnCancelPolicy(true);
    return watchdog;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS.keySet();
  }

  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return getRowGroups(filters, columns, maxRows, null, QueryContext.empty());
  }

  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows,
      @Nullable final Integer rowLimit,
      final QueryContext queryContext
  )
  {
    final UnusedSegmentsFilter filter = toUnusedSegmentsFilter(
        filters,
        rowLimit,
        column -> exactColumns.get(column).get()
    );
    final Set<UnusedSegmentsFilter.Column> storeColumns = getStoreColumns(columns);
    final long failTime = queryContext.getOrDefault(QueryContextParameters.QUERY_FAIL_TIME, Long.MAX_VALUE);
    if (filter.matchesNothing()) {
      return List.of();
    }
    return () -> new RowGroupIterator(
        reader.read(filter, storeColumns, failTime),
        new SystemTableRowGroup(columns.getRowSignature(), maxRows),
        columns,
        jsonMapper
    );
  }

  /**
   * Returns the columns of the segments table that hold the values of the columns the query reads.
   */
  @VisibleForTesting
  static Set<UnusedSegmentsFilter.Column> getStoreColumns(final SystemTableColumnSelection columns)
  {
    final Set<UnusedSegmentsFilter.Column> storeColumns = EnumSet.noneOf(UnusedSegmentsFilter.Column.class);
    for (int i = 0; i < UnusedSegmentsTableDescriptor.ROW_SIGNATURE.size(); i++) {
      if (!columns.isRead(i)) {
        continue;
      }
      final String column = UnusedSegmentsTableDescriptor.ROW_SIGNATURE.getColumnName(i);
      if (UnusedSegmentRowWriter.isPayloadColumn(column)) {
        storeColumns.add(UnusedSegmentsFilter.Column.PAYLOAD);
        // Errors about an unreadable payload name the segment.
        storeColumns.add(UnusedSegmentsFilter.Column.ID);
      } else if (UnusedSegmentsTableDescriptor.COL_UPGRADED_FROM_SEGMENT_ID.name.equals(column)) {
        storeColumns.add(UnusedSegmentsFilter.Column.UPGRADED_FROM_SEGMENT_ID);
      } else {
        storeColumns.add(PUSHDOWN_COLUMNS.get(column));
      }
    }
    return storeColumns;
  }

  /**
   * Converts the pushdown filters into conditions of the metadata-store query.
   * Filters that can't be converted are left to the query, which applies its whole filter to the returned rows.
   *
   * @param rowLimit              the most rows the caller needs, if every row that matches the filters reaches it
   * @param comparesColumnExactly whether the metadata store compares the values of a column exactly, as Druid does
   * @return the conditions, with the row limit only if they select exactly the rows the filters match
   */
  @VisibleForTesting
  static UnusedSegmentsFilter toUnusedSegmentsFilter(
      final List<Filter> filters,
      @Nullable final Integer rowLimit,
      final Function<UnusedSegmentsFilter.Column, Boolean> comparesColumnExactly
  )
  {
    final Map<UnusedSegmentsFilter.Column, Set<String>> equalities = new EnumMap<>(UnusedSegmentsFilter.Column.class);
    final Map<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> ranges =
        new EnumMap<>(UnusedSegmentsFilter.Column.class);
    boolean exact = true;
    for (final Filter filter : filters) {
      final Map.Entry<String, Set<String>> values = SystemTableStringFilters.getStringValues(filter);
      // The metadata store holds the times of the timestamp columns in another form than the query's values.
      if (values != null
          && PUSHDOWN_COLUMNS.containsKey(values.getKey())
          && !UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS.contains(values.getKey())) {
        final UnusedSegmentsFilter.Column column = PUSHDOWN_COLUMNS.get(values.getKey());
        final Set<String> merged = equalities.containsKey(column)
                                   ? Sets.intersection(equalities.get(column), values.getValue()).immutableCopy()
                                   : values.getValue();
        if (merged.size() <= MAX_PUSHED_VALUES) {
          equalities.put(column, merged);
          // The values match exactly only where the store compares the column exactly.
          exact &= comparesColumnExactly.apply(column);
        } else {
          exact = false;
        }
        continue;
      }
      final Map.Entry<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> range = getRange(filter);
      if (range != null) {
        ranges.merge(range.getKey(), range.getValue(), UnusedSegmentsTableDataProvider::intersect);
      }
      // Ranges can select timestamps that aren't canonical whatever their bounds, so treat none of them as exact.
      exact = false;
    }
    return new UnusedSegmentsFilter(equalities, ranges, exact ? rowLimit : null);
  }

  /**
   * Returns the column that a filter restricts to a range of times, and that range,
   * or null if the filter isn't one that the metadata store can apply.
   */
  @Nullable
  private static Map.Entry<UnusedSegmentsFilter.Column, UnusedSegmentsFilter.Range> getRange(final Filter filter)
  {
    final String columnName;
    final UnusedSegmentsFilter.Range range;
    if (filter instanceof RangeFilter rangeFilter) {
      columnName = rangeFilter.getColumn();
      final UnusedSegmentsFilter.Column column = PUSHDOWN_COLUMNS.get(columnName);
      if (UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS.contains(columnName)
          && ColumnType.LONG.equals(rangeFilter.getMatchValueType())) {
        range = toTimestampRange(
            column,
            rangeFilter.getLower(),
            rangeFilter.isLowerOpen(),
            rangeFilter.getUpper(),
            rangeFilter.isUpperOpen()
        );
      } else if (column != null
                 && STRING_TIMESTAMP_COLUMNS.contains(column)
                 && ColumnType.STRING.equals(rangeFilter.getMatchValueType())) {
        range = toRange(rangeFilter);
      } else {
        range = null;
      }
    } else if (filter instanceof EqualityFilter equality
               && UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS.contains(equality.getColumn())
               && ColumnType.LONG.equals(equality.getMatchValueType())) {
      columnName = equality.getColumn();
      // A range also selects times that the metadata store holds in another form, which an equality would miss.
      final Object value = equality.getMatchValue();
      range = toTimestampRange(PUSHDOWN_COLUMNS.get(columnName), value, false, value, false);
    } else {
      return null;
    }
    return range == null ? null : Map.entry(PUSHDOWN_COLUMNS.get(columnName), range);
  }

  /**
   * Converts a range of milliseconds into bounds in the form in which the metadata store holds times,
   * or returns null if neither bound can be converted.
   * Druid always writes {@code used_status_last_updated} as a canonical timestamp,
   * so the range selects no other values of it, which lets the metadata store seek to the range in an index.
   * {@code created_date} can end in an offset in segments that old versions of Druid published.
   */
  @Nullable
  private static UnusedSegmentsFilter.Range toTimestampRange(
      final UnusedSegmentsFilter.Column column,
      @Nullable final Object lower,
      final boolean lowerStrict,
      @Nullable final Object upper,
      final boolean upperStrict
  )
  {
    final String lowerTimestamp = toCanonicalTimestamp(lower);
    final String upperTimestamp = toCanonicalTimestamp(upper);
    if (lowerTimestamp == null && upperTimestamp == null) {
      return null;
    }
    return new UnusedSegmentsFilter.Range(
        lowerTimestamp,
        lowerTimestamp != null && lowerStrict,
        upperTimestamp,
        upperTimestamp != null && upperStrict,
        column != UnusedSegmentsFilter.Column.USED_STATUS_LAST_UPDATED
    );
  }

  /**
   * Returns the canonical timestamp of a time in milliseconds, or null if it has none, as for years after 9999.
   */
  @Nullable
  private static String toCanonicalTimestamp(@Nullable final Object millis)
  {
    if (!(millis instanceof Long || millis instanceof Integer)) {
      return null;
    }
    final String timestamp = DateTimes.utc(((Number) millis).longValue()).toString();
    return timestamp.length() == CANONICAL_TIMESTAMP_TEMPLATE.length() && isCanonicalTimestampPrefix(timestamp)
           ? timestamp
           : null;
  }

  /**
   * Converts a range on a string column of timestamps into bounds the metadata store compares as Druid does,
   * or returns null if neither bound can be converted.
   * Druid compares strings by their UTF-16 code units, which collations of the metadata store may not.
   * Two canonical timestamps, though, have the same punctuation at the same places and differ first in a digit,
   * which every collation orders the same way.
   * So a bound that is a prefix of a canonical timestamp is completed to a canonical timestamp,
   * such that every canonical value at or past the prefix is at or past it.
   * Other bounds are dropped.
   * Values that aren't canonical timestamps are selected whatever the bounds.
   */
  @Nullable
  @VisibleForTesting
  static UnusedSegmentsFilter.Range toRange(final RangeFilter range)
  {
    String lower = null;
    boolean lowerStrict = false;
    if (range.getLower() instanceof String bound && isCanonicalTimestampPrefix(bound)) {
      lower = complete(bound);
      // A shorter bound sorts before every value that starts with it, so all of those are past it.
      lowerStrict = bound.length() == CANONICAL_TIMESTAMP_TEMPLATE.length() && range.isLowerOpen();
    }
    String upper = null;
    boolean upperStrict = false;
    if (range.getUpper() instanceof String bound && isCanonicalTimestampPrefix(bound)) {
      upper = complete(bound);
      // A shorter bound sorts before every value that starts with it, so none of those is below it.
      upperStrict = bound.length() < CANONICAL_TIMESTAMP_TEMPLATE.length() || range.isUpperOpen();
    }
    if (lower == null && upper == null) {
      return null;
    }
    return new UnusedSegmentsFilter.Range(lower, lowerStrict, upper, upperStrict, true);
  }

  /**
   * Whether a string is a non-empty prefix of a canonical UTC timestamp:
   * digits where the timestamp has digits, and its punctuation elsewhere.
   */
  private static boolean isCanonicalTimestampPrefix(final String value)
  {
    if (value.isEmpty() || value.length() > CANONICAL_TIMESTAMP_TEMPLATE.length()) {
      return false;
    }
    for (int i = 0; i < value.length(); i++) {
      final char expected = CANONICAL_TIMESTAMP_TEMPLATE.charAt(i);
      final char actual = value.charAt(i);
      if (expected == '0' ? actual < '0' || actual > '9' : actual != expected) {
        return false;
      }
    }
    return true;
  }

  private static String complete(final String prefix)
  {
    return prefix + CANONICAL_TIMESTAMP_TEMPLATE.substring(prefix.length());
  }

  /**
   * Returns the range of values that are in both ranges, as far as their bounds go.
   */
  private static UnusedSegmentsFilter.Range intersect(
      final UnusedSegmentsFilter.Range a,
      final UnusedSegmentsFilter.Range b
  )
  {
    String lower = a.lower();
    boolean lowerStrict = a.lowerStrict();
    if (b.lower() != null) {
      final int comparison = lower == null ? -1 : lower.compareTo(b.lower());
      if (comparison < 0) {
        lower = b.lower();
        lowerStrict = b.lowerStrict();
      } else if (comparison == 0) {
        lowerStrict |= b.lowerStrict();
      }
    }
    String upper = a.upper();
    boolean upperStrict = a.upperStrict();
    if (b.upper() != null) {
      final int comparison = upper == null ? 1 : upper.compareTo(b.upper());
      if (comparison > 0) {
        upper = b.upper();
        upperStrict = b.upperStrict();
      } else if (comparison == 0) {
        upperStrict |= b.upperStrict();
      }
    }
    return new UnusedSegmentsFilter.Range(lower, lowerStrict, upper, upperStrict, a.selectNonCanonical());
  }

  /**
   * Fills the same row group again and again with the records, and closes the records when it is closed.
   */
  private static class RowGroupIterator implements CloseableIterator<SystemTableRowGroup>
  {
    private final CloseableIterator<UnusedSegmentRecord> records;
    private final SystemTableRowGroup rowGroup;
    private final UnusedSegmentRowWriter writer;
    /**
     * Whether the row group holds rows that {@link #next()} hasn't returned.
     */
    private boolean ready;

    private RowGroupIterator(
        final CloseableIterator<UnusedSegmentRecord> records,
        final SystemTableRowGroup rowGroup,
        final SystemTableColumnSelection columns,
        final ObjectMapper jsonMapper
    )
    {
      this.records = records;
      this.rowGroup = rowGroup;
      this.writer = new UnusedSegmentRowWriter(rowGroup, columns, jsonMapper);
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        for (; row < rowGroup.capacity() && records.hasNext(); row++) {
          writer.write(row, records.next());
        }
        rowGroup.setSize(row);
        ready = row > 0;
      }
      return ready;
    }

    @Override
    public SystemTableRowGroup next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      ready = false;
      return rowGroup;
    }

    @Override
    public void close() throws IOException
    {
      records.close();
    }
  }
}
