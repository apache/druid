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

package org.apache.druid.sql.calcite.schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.FluentIterable;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.inject.Inject;
import com.google.inject.Provider;
import it.unimi.dsi.fastutil.objects.ObjectOpenHashSet;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.metadata.AvailableSegmentMetadata;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumns;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableStringFilters;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.IntStream;

/**
 * Native row supplier for {@code sys.segments}.
 */
public class SegmentsTableDataProvider implements SystemTableDataProvider
{
  private static final long REPLICATION_FACTOR_UNKNOWN = -1L;
  private static final long IS_ACTIVE_FALSE = 0L;
  private static final long IS_ACTIVE_TRUE = 1L;
  private static final long IS_PUBLISHED_FALSE = 0L;
  private static final long IS_PUBLISHED_TRUE = 1L;
  private static final long IS_AVAILABLE_TRUE = 1L;
  private static final long IS_OVERSHADOWED_FALSE = 0L;
  private static final long IS_OVERSHADOWED_TRUE = 1L;

  private static final int[] PROJECT_ALL = IntStream.range(0, SegmentsTableDescriptor.ROW_SIGNATURE.size()).toArray();
  private static final Set<String> JSON_COLUMN_NAMES =
      Set.of("shard_spec", "dimensions", "metrics", "projections", "last_compaction_state");
  /**
   * Whether each column is declared as a string, so its raw value is converted to a string when read.
   */
  private static final boolean[] STRING_COLUMNS = new boolean[SegmentsTableDescriptor.ROW_SIGNATURE.size()];
  /**
   * Whether each column holds an object that is serialized as JSON when read.
   */
  private static final boolean[] JSON_COLUMNS = new boolean[SegmentsTableDescriptor.ROW_SIGNATURE.size()];

  static {
    for (int column = 0; column < SegmentsTableDescriptor.ROW_SIGNATURE.size(); column++) {
      STRING_COLUMNS[column] =
          SegmentsTableDescriptor.ROW_SIGNATURE.getColumnType(column).orElseThrow().is(ValueType.STRING);
      JSON_COLUMNS[column] = JSON_COLUMN_NAMES.contains(SegmentsTableDescriptor.ROW_SIGNATURE.getColumnName(column));
    }
  }

  /**
   * Columns read from the Broker's segment metadata cache for published segments.
   */
  private static final Set<String> AVAILABILITY_COLUMNS =
      Set.of("num_replicas", "is_available", "num_rows", "is_realtime", "is_active");
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of("datasource", "segment_id", "start", "end", "version");

  private final Provider<BrokerSegmentMetadataCache> segmentMetadataCacheProvider;
  private final MetadataSegmentView metadataView;
  private final ObjectMapper jsonMapper;

  @Inject
  public SegmentsTableDataProvider(
      final Provider<BrokerSegmentMetadataCache> segmentMetadataCacheProvider,
      final MetadataSegmentView metadataView,
      final ObjectMapper jsonMapper
  )
  {
    this.segmentMetadataCacheProvider = segmentMetadataCacheProvider;
    this.metadataView = metadataView;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Returns rows that hold only the given columns.
   * The other columns are null, so the query doesn't pay for serializing JSON columns it doesn't read.
   * Each pass over the rows fetches the published segments again, and its iterator closes the Coordinator response
   * when closed.
   */
  @Override
  public Iterable<Object[]> getRows(final List<Filter> filters, final SystemTableColumns columns)
  {
    final Map<String, Set<String>> stringValues = SystemTableStringFilters.getStringValues(filters);
    if (stringValues.values().stream().anyMatch(Set::isEmpty)) {
      // The filters allow no value of some column, such as datasource = 'a' AND datasource = 'b'.
      return List.of();
    }
    final boolean readAvailability = AVAILABILITY_COLUMNS.stream().anyMatch(columns::isRead);
    return () -> {
      final Closer closer = Closer.create();
      final Iterator<Object[]> rawRows = Iterators.filter(
          getRawRowsIterator(
              segmentMetadataCacheProvider.get(),
              metadataView,
              stringValues.get("datasource"),
              makeSegmentFilter(stringValues),
              readAvailability,
              closer
          ),
          Objects::nonNull
      );
      return CloseableIterators.wrap(Iterators.transform(rawRows, row -> fillRow(row, columns, jsonMapper)), closer);
    };
  }

  /**
   * Returns the unprojected rows shared by the native provider and the Bindable system-table implementation.
   * Each pass fetches published segments on its first read, and registers the response with {@code closer}.
   */
  static Iterable<Object[]> getRawRows(
      final BrokerSegmentMetadataCache segmentMetadataCache,
      final MetadataSegmentView metadataView,
      @Nullable final Set<String> dataSourceFilter,
      final Closer closer
  )
  {
    return () -> getRawRowsIterator(
        segmentMetadataCache,
        metadataView,
        dataSourceFilter,
        segment -> true,
        true,
        closer
    );
  }

  /**
   * Returns the number of rows that the Broker's segment metadata query found in a segment.
   * {@link DataSegment#getTotalRows()} replaces it, but is set only when a segment is pushed.
   * Segments served by realtime tasks and segments pushed by older versions don't have it, so this is their only row
   * count.
   */
  @SuppressWarnings("deprecation")
  private static long getNumRowsFromMetadata(final AvailableSegmentMetadata metadata)
  {
    return metadata.getNumRows();
  }

  /**
   * Returns one pass over the rows. Each pass tracks the published segments it has already returned.
   */
  private static Iterator<Object[]> getRawRowsIterator(
      final BrokerSegmentMetadataCache segmentMetadataCache,
      final MetadataSegmentView metadataView,
      @Nullable final Set<String> dataSourceFilter,
      final Predicate<DataSegment> segmentFilter,
      final boolean readAvailability,
      final Closer closer
  )
  {
    // Every published segment is recorded, so that available segments returned below don't repeat them.
    final Set<SegmentId> segmentsAlreadySeen = dataSourceFilter == null
                                                ? new ObjectOpenHashSet<>(segmentMetadataCache.getTotalSegments())
                                                : new ObjectOpenHashSet<>();

    final FluentIterable<Object[]> publishedSegments = FluentIterable
        .from(() -> closer.register(new CloseWhenExhaustedIterator<>(metadataView.getSegments(dataSourceFilter))))
        .filter(val -> segmentFilter.test(val.getDataSegment()))
        .transform(val -> {
          final DataSegment segment = val.getDataSegment();
          // Without the availability columns, num_replicas, is_available, num_rows, is_realtime and is_active aren't
          // read.
          final AvailableSegmentMetadata availableSegmentMetadata = readAvailability
                                                                    ? segmentMetadataCache.getAvailableSegmentMetadata(
                                                                        segment.getDataSource(),
                                                                        segment.getId()
                                                                    )
                                                                    : null;
          segmentsAlreadySeen.add(segment.getId());

          long numReplicas = 0L;
          long isAvailable = 0L;
          if (availableSegmentMetadata != null) {
            numReplicas = availableSegmentMetadata.getNumReplicas();
            isAvailable = availableSegmentMetadata.getNumReplicas() > 0 ? IS_AVAILABLE_TRUE : IS_ACTIVE_FALSE;
          }

          final long numRows;
          if (segment.getTotalRows() != null) {
            numRows = segment.getTotalRows().longValue();
          } else if (val.getNumRows() != null) {
            numRows = val.getNumRows();
          } else if (availableSegmentMetadata != null) {
            numRows = getNumRowsFromMetadata(availableSegmentMetadata);
          } else {
            numRows = 0L;
          }

          // The Coordinator returns the published segments and, if centralized datasource schema is enabled, the
          // segments that are served but not published. Those are realtime segments, and segments that are no
          // longer used but that a Historical has not dropped yet.
          final boolean isPublished = val.isPublished();

          // The flag from the Coordinator does not say who serves a published segment: it is unset even for one
          // that has not been handed off yet and is served only by realtime tasks. The Broker knows which servers
          // serve the segment, so prefer what it knows.
          final long isRealtime;
          if (availableSegmentMetadata != null && numReplicas > 0) {
            isRealtime = availableSegmentMetadata.isRealtime();
          } else {
            isRealtime = val.isRealtime() ? 1 : 0;
          }

          // is_active is documented as (is_published = 1 AND is_overshadowed = 0) OR is_realtime = 1
          final boolean isActive = (isPublished && !val.isOvershadowed()) || isRealtime == 1;

          return new Object[]{
              segment.getId(),
              segment.getDataSource(),
              segment.getInterval().getStart(),
              segment.getInterval().getEnd(),
              segment.getSize(),
              segment.getVersion(),
              (long) segment.getShardSpec().getPartitionNum(),
              numReplicas,
              numRows,
              isActive ? IS_ACTIVE_TRUE : IS_ACTIVE_FALSE,
              isPublished ? IS_PUBLISHED_TRUE : IS_PUBLISHED_FALSE,
              isAvailable,
              isRealtime,
              val.isOvershadowed() ? IS_OVERSHADOWED_TRUE : IS_OVERSHADOWED_FALSE,
              segment.getShardSpec(),
              segment.getDimensions(),
              segment.getMetrics(),
              segment.getProjections(),
              segment.getLastCompactionState(),
              val.getReplicationFactor() == null ? REPLICATION_FACTOR_UNKNOWN : (long) val.getReplicationFactor(),
              getBinaryVersion(segment)
          };
        });

    final FluentIterable<Object[]> availableSegments = FluentIterable
        .from(() -> segmentMetadataCache.iterateSegmentMetadata(dataSourceFilter))
        .filter(val -> segmentFilter.test(val.getSegment()))
        .transform(val -> {
          final DataSegment segment = val.getSegment();
          if (segmentsAlreadySeen.contains(segment.getId())) {
            return null;
          }
          return new Object[]{
              segment.getId(),
              segment.getDataSource(),
              segment.getInterval().getStart(),
              segment.getInterval().getEnd(),
              segment.getSize(),
              segment.getVersion(),
              (long) segment.getShardSpec().getPartitionNum(),
              val.getNumReplicas(),
              segment.getTotalRows() != null ? segment.getTotalRows() : getNumRowsFromMetadata(val),
              val.isRealtime(),
              IS_PUBLISHED_FALSE,
              IS_AVAILABLE_TRUE,
              val.isRealtime(),
              IS_OVERSHADOWED_FALSE,
              segment.getShardSpec(),
              segment.getDimensions(),
              segment.getMetrics(),
              segment.getProjections(),
              null,
              REPLICATION_FACTOR_UNKNOWN,
              getBinaryVersion(segment)
          };
        });

    return Iterators.unmodifiableIterator(Iterables.concat(publishedSegments, availableSegments).iterator());
  }

  /**
   * Converts raw segment fields to the strings declared by {@link SegmentsTableDescriptor#ROW_SIGNATURE}.
   */
  static Object[] projectRow(
      final Object[] row,
      @Nullable final int[] projects,
      final ObjectMapper jsonMapper
  )
  {
    final int[] nonNullProjects = projects == null ? PROJECT_ALL : projects;
    final Object[] projectedRow = new Object[nonNullProjects.length];
    for (int i = 0; i < nonNullProjects.length; i++) {
      projectedRow[i] = convertValue(nonNullProjects[i], row[nonNullProjects[i]], jsonMapper);
    }
    return projectedRow;
  }

  /**
   * Returns the segment's binary format version, or null if it is unknown. 0 is the placeholder version of realtime
   * segments that have not been handed off yet.
   */
  @Nullable
  private static Long getBinaryVersion(final DataSegment segment)
  {
    final Integer binaryVersion = segment.getBinaryVersion();
    return binaryVersion == null || binaryVersion == 0 ? null : (long) binaryVersion;
  }

  /**
   * Converts a raw value of the given column to the type declared by {@link SegmentsTableDescriptor#ROW_SIGNATURE}.
   */
  @Nullable
  private static Object convertValue(final int column, @Nullable final Object value, final ObjectMapper jsonMapper)
  {
    if (value == null || value instanceof String || !STRING_COLUMNS[column]) {
      return value;
    } else if (!JSON_COLUMNS[column]) {
      return value.toString();
    }
    try {
      return jsonMapper.writeValueAsString(value);
    }
    catch (JsonProcessingException e) {
      throw DruidException.defensive(
          e,
          "Could not serialize column[%s] of system table[%s]",
          SegmentsTableDescriptor.ROW_SIGNATURE.getColumnName(column),
          SegmentsTableDescriptor.TABLE_NAME
      );
    }
  }

  /**
   * Converts the given columns of the raw row to their declared types, in place, and sets the other columns to null.
   */
  private static Object[] fillRow(final Object[] row, final SystemTableColumns columns, final ObjectMapper jsonMapper)
  {
    for (int column = 0; column < row.length; column++) {
      row[column] = columns.isRead(column) ? convertValue(column, row[column], jsonMapper) : null;
    }
    return row;
  }

  /**
   * Returns a filter on segments that checks only the columns the pushdown filters constrain, so a segment's id and
   * interval are formatted as strings only when a filter needs them.
   */
  private static Predicate<DataSegment> makeSegmentFilter(final Map<String, Set<String>> stringValues)
  {
    Predicate<DataSegment> filter = segment -> true;
    filter = and(filter, stringValues.get("datasource"), DataSegment::getDataSource);
    filter = and(filter, stringValues.get("segment_id"), segment -> segment.getId().toString());
    filter = and(filter, stringValues.get("start"), segment -> segment.getInterval().getStart().toString());
    filter = and(filter, stringValues.get("end"), segment -> segment.getInterval().getEnd().toString());
    return and(filter, stringValues.get("version"), DataSegment::getVersion);
  }

  private static Predicate<DataSegment> and(
      final Predicate<DataSegment> filter,
      @Nullable final Set<String> allowedValues,
      final Function<DataSegment, String> value
  )
  {
    return allowedValues == null ? filter : filter.and(segment -> allowedValues.contains(value.apply(segment)));
  }

  /**
   * Closes the wrapped iterator once it is exhausted, or when closed first. Closing more than once is a no-op.
   */
  private static class CloseWhenExhaustedIterator<T> implements CloseableIterator<T>
  {
    private final CloseableIterator<T> delegate;
    private boolean closed;

    CloseWhenExhaustedIterator(final CloseableIterator<T> delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public boolean hasNext()
    {
      if (closed) {
        return false;
      }
      if (delegate.hasNext()) {
        return true;
      }
      CloseableUtils.closeAndWrapExceptions(this);
      return false;
    }

    @Override
    public T next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      return delegate.next();
    }

    @Override
    public void close() throws IOException
    {
      if (!closed) {
        closed = true;
        delegate.close();
      }
    }
  }
}
