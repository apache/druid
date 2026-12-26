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
import com.google.inject.Inject;
import com.google.inject.Provider;
import it.unimi.dsi.fastutil.objects.ObjectOpenHashSet;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.metadata.AvailableSegmentMetadata;
import org.apache.druid.server.system.table.JsonString;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentStatusInCluster;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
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
  private static final long IS_AVAILABLE_FALSE = 0L;
  private static final long IS_AVAILABLE_TRUE = 1L;
  private static final long IS_OVERSHADOWED_FALSE = 0L;
  private static final long IS_OVERSHADOWED_TRUE = 1L;

  private static final int COLUMN_COUNT = SegmentsTableDescriptor.ROW_SIGNATURE.size();
  private static final int[] PROJECT_ALL = IntStream.range(0, COLUMN_COUNT).toArray();
  private static final Set<String> JSON_COLUMN_NAMES = Set.of(
      SegmentsTableDescriptor.COL_SHARD_SPEC.name,
      SegmentsTableDescriptor.COL_DIMENSIONS.name,
      SegmentsTableDescriptor.COL_METRICS.name,
      SegmentsTableDescriptor.COL_PROJECTIONS.name,
      SegmentsTableDescriptor.COL_LAST_COMPACTION_STATE.name
  );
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
  private static final Set<String> AVAILABILITY_COLUMNS = Set.of(
      SegmentsTableDescriptor.COL_NUM_REPLICAS.name,
      SegmentsTableDescriptor.COL_IS_AVAILABLE.name,
      SegmentsTableDescriptor.COL_NUM_ROWS.name,
      SegmentsTableDescriptor.COL_IS_REALTIME.name,
      SegmentsTableDescriptor.COL_IS_ACTIVE.name
  );

  /**
   * Columns whose filters select the segments to read.
   */
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(
      SegmentsTableDescriptor.COL_DATASOURCE.name,
      SegmentsTableDescriptor.COL_SEGMENT_ID.name,
      SegmentsTableDescriptor.COL_START.name,
      SegmentsTableDescriptor.COL_END.name,
      SegmentsTableDescriptor.COL_VERSION.name
  );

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
   * Returns row groups that hold only the given columns.
   * The other columns are null, so the query doesn't pay for building or serializing values it doesn't read.
   * Each pass over the row groups fetches the published segments again, and its iterator closes the Coordinator
   * response when closed.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    final Map<String, Set<String>> stringValues = SystemTableStringFilters.getStringValues(filters);
    if (stringValues.values().stream().anyMatch(Set::isEmpty)) {
      // The filters allow no value of some column, such as datasource = 'a' AND datasource = 'b'.
      return List.of();
    }

    return () -> new RowGroupIterator(
        new SegmentRows(
            segmentMetadataCacheProvider.get(),
            metadataView,
            stringValues.get(SegmentsTableDescriptor.COL_DATASOURCE.name),
            makeSegmentFilter(stringValues),
            AVAILABILITY_COLUMNS.stream().anyMatch(columns::isRead),
            columns
        ),
        new SystemTableRowGroup(columns.getRowSignature(), maxRows),
        jsonMapper
    );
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
    return () -> new RawRowIterator(
        closer.register(new SegmentRows(segmentMetadataCache, metadataView, dataSourceFilter, _ -> true, true, null))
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
   * Returns a filter on segments that checks only the columns the pushdown filters constrain, so a segment's id and
   * interval are formatted as strings only when a filter needs them.
   */
  private static Predicate<DataSegment> makeSegmentFilter(final Map<String, Set<String>> stringValues)
  {
    Predicate<DataSegment> filter = _ -> true;
    filter = and(
        filter,
        stringValues.get(SegmentsTableDescriptor.COL_DATASOURCE.name),
        DataSegment::getDataSource
    );

    final Set<String> segmentIds = stringValues.get(SegmentsTableDescriptor.COL_SEGMENT_ID.name);
    if (segmentIds != null) {
      final Predicate<SegmentId> segmentIdFilter = SegmentId.createInFilter(segmentIds);
      filter = filter.and(segment -> segmentIdFilter.test(segment.getId()));
    }

    filter = and(
        filter,
        stringValues.get(SegmentsTableDescriptor.COL_START.name),
        segment -> segment.getInterval().getStart().toString()
    );

    filter = and(
        filter,
        stringValues.get(SegmentsTableDescriptor.COL_END.name),
        segment -> segment.getInterval().getEnd().toString()
    );

    return and(
        filter,
        stringValues.get(SegmentsTableDescriptor.COL_VERSION.name),
        DataSegment::getVersion
    );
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
   * Writes the values of one row of the table.
   */
  private interface RowWriter
  {
    void setLong(int column, long value);

    void setNull(int column);

    /**
     * Sets a {@code STRING} column from a value whose {@link Object#toString()} is the column's value, such as a
     * {@link SegmentId}.
     */
    void setString(int column, @Nullable Object value);

    /**
     * Sets a {@code STRING} column from a value whose JSON is the column's value, such as a shard spec.
     */
    void setJsonString(int column, @Nullable Object value);
  }

  /**
   * Writes rows into arrays, keeping the values of {@code STRING} columns as the segment holds them, for the Bindable
   * implementation, which converts the columns it projects.
   */
  private static class RawRowWriter implements RowWriter
  {
    private Object[] row;

    @Override
    public void setLong(final int column, final long value)
    {
      row[column] = value;
    }

    @Override
    public void setNull(final int column)
    {
      row[column] = null;
    }

    @Override
    public void setString(final int column, @Nullable final Object value)
    {
      row[column] = value;
    }

    @Override
    public void setJsonString(final int column, @Nullable final Object value)
    {
      row[column] = value;
    }
  }

  /**
   * Writes rows into a row group, whose string columns are converted to strings only when they're read.
   */
  private static class RowGroupWriter implements RowWriter
  {
    private final SystemTableRowGroup rowGroup;
    private final ObjectMapper jsonMapper;
    private int row;

    RowGroupWriter(final SystemTableRowGroup rowGroup, final ObjectMapper jsonMapper)
    {
      this.rowGroup = rowGroup;
      this.jsonMapper = jsonMapper;
    }

    @Override
    public void setLong(final int column, final long value)
    {
      rowGroup.setLong(column, row, value);
    }

    @Override
    public void setNull(final int column)
    {
      rowGroup.setNull(column, row);
    }

    @Override
    public void setString(final int column, @Nullable final Object value)
    {
      rowGroup.setString(column, row, value);
    }

    @Override
    public void setJsonString(final int column, @Nullable final Object value)
    {
      rowGroup.setString(column, row, JsonString.of(value, jsonMapper));
    }
  }

  /**
   * Builds one raw row array per row of a pass over the segments.
   */
  private static class RawRowIterator implements CloseableIterator<Object[]>
  {
    private final SegmentRows rows;
    private final RawRowWriter writer = new RawRowWriter();
    @Nullable
    private Object[] next;
    private boolean done;

    RawRowIterator(final SegmentRows rows)
    {
      this.rows = rows;
    }

    @Override
    public boolean hasNext()
    {
      if (next == null && !done) {
        final Object[] row = new Object[COLUMN_COUNT];
        writer.row = row;
        if (rows.writeNext(writer)) {
          next = row;
        } else {
          done = true;
        }
      }
      return next != null;
    }

    @Override
    public Object[] next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      final Object[] row = next;
      next = null;
      return row;
    }

    @Override
    public void close()
    {
      rows.close();
    }
  }

  /**
   * Refills one row group with each group of rows of a pass over the segments.
   */
  private static class RowGroupIterator implements CloseableIterator<SystemTableRowGroup>
  {
    private final SegmentRows rows;
    private final SystemTableRowGroup rowGroup;
    private final RowGroupWriter writer;
    private boolean ready;

    RowGroupIterator(final SegmentRows rows, final SystemTableRowGroup rowGroup, final ObjectMapper jsonMapper)
    {
      this.rows = rows;
      this.rowGroup = rowGroup;
      this.writer = new RowGroupWriter(rowGroup, jsonMapper);
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        writer.row = row;
        while (row < rowGroup.capacity() && rows.writeNext(writer)) {
          writer.row = ++row;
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
    public void close()
    {
      rows.close();
    }
  }

  /**
   * One pass over the segments: the published segments, then the available segments that aren't published.
   * It writes each segment's row through a {@link RowWriter}, so rows can be written into arrays or into row groups.
   */
  private static class SegmentRows implements Closeable
  {
    private final BrokerSegmentMetadataCache segmentMetadataCache;
    private final MetadataSegmentView metadataView;
    @Nullable
    private final Set<String> dataSourceFilter;
    private final Predicate<DataSegment> segmentFilter;
    private final boolean readAvailability;
    /**
     * Columns to write, or null to write every column.
     * Every column to write is written for every row, since a row group is refilled for each group of rows.
     */
    @Nullable
    private final SystemTableColumnSelection columns;
    /**
     * Every published segment is recorded, so that the available segments written after them don't repeat them.
     */
    private final Set<SegmentId> segmentsAlreadySeen;

    @Nullable
    private CloseWhenExhaustedIterator<SegmentStatusInCluster> publishedSegments;
    private boolean publishedSegmentsDone;
    @Nullable
    private Iterator<AvailableSegmentMetadata> availableSegments;

    SegmentRows(
        final BrokerSegmentMetadataCache segmentMetadataCache,
        final MetadataSegmentView metadataView,
        @Nullable final Set<String> dataSourceFilter,
        final Predicate<DataSegment> segmentFilter,
        final boolean readAvailability,
        @Nullable final SystemTableColumnSelection columns
    )
    {
      this.segmentMetadataCache = segmentMetadataCache;
      this.metadataView = metadataView;
      this.dataSourceFilter = dataSourceFilter;
      this.segmentFilter = segmentFilter;
      this.readAvailability = readAvailability;
      this.columns = columns;
      this.segmentsAlreadySeen = dataSourceFilter == null
                                 ? new ObjectOpenHashSet<>(segmentMetadataCache.getTotalSegments())
                                 : new ObjectOpenHashSet<>();
    }

    /**
     * Writes the next row, and returns false if no rows are left.
     * The published segments are fetched on the first call.
     */
    boolean writeNext(final RowWriter writer)
    {
      if (!publishedSegmentsDone) {
        if (publishedSegments == null) {
          publishedSegments = new CloseWhenExhaustedIterator<>(metadataView.getSegments(dataSourceFilter));
        }
        while (publishedSegments.hasNext()) {
          final SegmentStatusInCluster segment = publishedSegments.next();
          if (segmentFilter.test(segment.getDataSegment())) {
            writePublishedSegment(segment, writer);
            return true;
          }
        }
        publishedSegmentsDone = true;
      }
      if (availableSegments == null) {
        availableSegments = segmentMetadataCache.iterateSegmentMetadata(dataSourceFilter);
      }
      while (availableSegments.hasNext()) {
        final AvailableSegmentMetadata segment = availableSegments.next();
        if (segmentFilter.test(segment.getSegment()) && !segmentsAlreadySeen.contains(segment.getSegment().getId())) {
          writeAvailableSegment(segment, writer);
          return true;
        }
      }
      return false;
    }

    @Override
    public void close()
    {
      CloseableUtils.closeAndWrapExceptions(publishedSegments);
    }

    private void writePublishedSegment(final SegmentStatusInCluster val, final RowWriter writer)
    {
      final DataSegment segment = val.getDataSegment();
      // Without the availability columns, num_replicas, is_available, num_rows, is_realtime and is_active aren't
      // read.
      final AvailableSegmentMetadata availableSegmentMetadata =
          readAvailability
          ? segmentMetadataCache.getAvailableSegmentMetadata(segment.getDataSource(), segment.getId())
          : null;
      segmentsAlreadySeen.add(segment.getId());

      long numReplicas = 0L;
      long isAvailable = 0L;
      if (availableSegmentMetadata != null) {
        numReplicas = availableSegmentMetadata.getNumReplicas();
        isAvailable = availableSegmentMetadata.getNumReplicas() > 0 ? IS_AVAILABLE_TRUE : IS_AVAILABLE_FALSE;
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

      writeSegmentColumns(segment, writer);
      setLong(writer, SegmentsTableDescriptor.COL_NUM_REPLICAS.index, numReplicas);
      setLong(writer, SegmentsTableDescriptor.COL_NUM_ROWS.index, numRows);
      setLong(writer, SegmentsTableDescriptor.COL_IS_ACTIVE.index, isActive ? IS_ACTIVE_TRUE : IS_ACTIVE_FALSE);
      setLong(
          writer,
          SegmentsTableDescriptor.COL_IS_PUBLISHED.index,
          isPublished ? IS_PUBLISHED_TRUE : IS_PUBLISHED_FALSE
      );
      setLong(writer, SegmentsTableDescriptor.COL_IS_AVAILABLE.index, isAvailable);
      setLong(writer, SegmentsTableDescriptor.COL_IS_REALTIME.index, isRealtime);
      setLong(
          writer,
          SegmentsTableDescriptor.COL_IS_OVERSHADOWED.index,
          val.isOvershadowed() ? IS_OVERSHADOWED_TRUE : IS_OVERSHADOWED_FALSE
      );
      if (isRead(SegmentsTableDescriptor.COL_LAST_COMPACTION_STATE.index)) {
        writer.setJsonString(SegmentsTableDescriptor.COL_LAST_COMPACTION_STATE.index, segment.getLastCompactionState());
      }
      setLong(
          writer,
          SegmentsTableDescriptor.COL_REPLICATION_FACTOR.index,
          val.getReplicationFactor() == null ? REPLICATION_FACTOR_UNKNOWN : (long) val.getReplicationFactor()
      );
    }

    private void writeAvailableSegment(final AvailableSegmentMetadata val, final RowWriter writer)
    {
      final DataSegment segment = val.getSegment();
      writeSegmentColumns(segment, writer);
      setLong(writer, SegmentsTableDescriptor.COL_NUM_REPLICAS.index, val.getNumReplicas());
      if (isRead(SegmentsTableDescriptor.COL_NUM_ROWS.index)) {
        writer.setLong(
            SegmentsTableDescriptor.COL_NUM_ROWS.index,
            segment.getTotalRows() != null ? segment.getTotalRows().longValue() : getNumRowsFromMetadata(val)
        );
      }
      setLong(writer, SegmentsTableDescriptor.COL_IS_ACTIVE.index, val.isRealtime());
      setLong(writer, SegmentsTableDescriptor.COL_IS_PUBLISHED.index, IS_PUBLISHED_FALSE);
      setLong(writer, SegmentsTableDescriptor.COL_IS_AVAILABLE.index, IS_AVAILABLE_TRUE);
      setLong(writer, SegmentsTableDescriptor.COL_IS_REALTIME.index, val.isRealtime());
      setLong(writer, SegmentsTableDescriptor.COL_IS_OVERSHADOWED.index, IS_OVERSHADOWED_FALSE);
      if (isRead(SegmentsTableDescriptor.COL_LAST_COMPACTION_STATE.index)) {
        writer.setNull(SegmentsTableDescriptor.COL_LAST_COMPACTION_STATE.index);
      }
      setLong(writer, SegmentsTableDescriptor.COL_REPLICATION_FACTOR.index, REPLICATION_FACTOR_UNKNOWN);
    }

    /**
     * Writes the columns that come from the segment itself.
     */
    private void writeSegmentColumns(final DataSegment segment, final RowWriter writer)
    {
      if (isRead(SegmentsTableDescriptor.COL_SEGMENT_ID.index)) {
        writer.setString(SegmentsTableDescriptor.COL_SEGMENT_ID.index, segment.getId());
      }

      if (isRead(SegmentsTableDescriptor.COL_DATASOURCE.index)) {
        writer.setString(SegmentsTableDescriptor.COL_DATASOURCE.index, segment.getDataSource());
      }

      if (isRead(SegmentsTableDescriptor.COL_START.index)) {
        writer.setString(SegmentsTableDescriptor.COL_START.index, segment.getInterval().getStart());
      }

      if (isRead(SegmentsTableDescriptor.COL_END.index)) {
        writer.setString(SegmentsTableDescriptor.COL_END.index, segment.getInterval().getEnd());
      }

      setLong(writer, SegmentsTableDescriptor.COL_SIZE.index, segment.getSize());

      if (isRead(SegmentsTableDescriptor.COL_VERSION.index)) {
        writer.setString(SegmentsTableDescriptor.COL_VERSION.index, segment.getVersion());
      }

      setLong(writer, SegmentsTableDescriptor.COL_PARTITION_NUM.index, segment.getShardSpec().getPartitionNum());

      if (isRead(SegmentsTableDescriptor.COL_SHARD_SPEC.index)) {
        writer.setJsonString(SegmentsTableDescriptor.COL_SHARD_SPEC.index, segment.getShardSpec());
      }

      if (isRead(SegmentsTableDescriptor.COL_DIMENSIONS.index)) {
        writer.setJsonString(SegmentsTableDescriptor.COL_DIMENSIONS.index, segment.getDimensions());
      }

      if (isRead(SegmentsTableDescriptor.COL_METRICS.index)) {
        writer.setJsonString(SegmentsTableDescriptor.COL_METRICS.index, segment.getMetrics());
      }

      if (isRead(SegmentsTableDescriptor.COL_PROJECTIONS.index)) {
        writer.setJsonString(SegmentsTableDescriptor.COL_PROJECTIONS.index, segment.getProjections());
      }

      if (isRead(SegmentsTableDescriptor.COL_BINARY_VERSION.index)) {
        final Long binaryVersion = getBinaryVersion(segment);
        if (binaryVersion == null) {
          writer.setNull(SegmentsTableDescriptor.COL_BINARY_VERSION.index);
        } else {
          writer.setLong(SegmentsTableDescriptor.COL_BINARY_VERSION.index, binaryVersion);
        }
      }
    }

    /**
     * Sets a {@code LONG} column if it is to be written, so unread values aren't computed into a row or batch.
     */
    private void setLong(final RowWriter writer, final int column, final long value)
    {
      if (isRead(column)) {
        writer.setLong(column, value);
      }
    }

    private boolean isRead(final int column)
    {
      return columns == null || columns.isRead(column);
    }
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
