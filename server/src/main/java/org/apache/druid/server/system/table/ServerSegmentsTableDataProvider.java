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

package org.apache.druid.server.system.table;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import com.google.inject.Inject;
import org.apache.druid.client.ImmutableDruidDataSource;
import org.apache.druid.client.ImmutableDruidServer;
import org.apache.druid.client.TimelineServerView;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.timeline.DataSegment;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

/**
 * Native row supplier for {@code sys.server_segments}.
 */
public class ServerSegmentsTableDataProvider implements SystemTableDataProvider
{
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(
      ServerSegmentsTableDescriptor.COL_SERVER.name,
      ServerSegmentsTableDescriptor.COL_SEGMENT_ID.name,
      ServerSegmentsTableDescriptor.COL_DATASOURCE.name
  );

  /**
   * How many segments are examined between checks for interruption.
   */
  @VisibleForTesting
  static final int ROWS_PER_INTERRUPT_CHECK = 1_000;

  private final TimelineServerView serverView;

  @Inject
  public ServerSegmentsTableDataProvider(final TimelineServerView serverView)
  {
    this.serverView = serverView;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Writes each segment that a server holds straight into the row group, filling only the given columns.
   * {@code segment_id} is formatted only when the query reads it or a filter on it needs it.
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
    final Set<String> serverFilter = stringValues.get(ServerSegmentsTableDescriptor.COL_SERVER.name);
    final Set<String> segmentFilter = stringValues.get(ServerSegmentsTableDescriptor.COL_SEGMENT_ID.name);
    final Set<String> dataSourceFilter = stringValues.get(ServerSegmentsTableDescriptor.COL_DATASOURCE.name);
    return () -> new RowGroupIterator(
        serverFilter == null
        ? serverView.getDruidServers()
        : serverView.getDruidServers(server -> serverFilter.contains(server.getHost())),
        segmentFilter,
        dataSourceFilter,
        columns,
        new SystemTableRowGroup(columns.getRowSignature(), maxRows)
    );
  }

  /**
   * Refills one row group with each group of rows of a pass over the servers and the segments each one holds.
   */
  private static class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final Iterator<ImmutableDruidServer> servers;
    @Nullable
    private final Set<String> segmentFilter;
    @Nullable
    private final Set<String> dataSourceFilter;
    private final SystemTableRowGroup rowGroup;
    private final boolean readServer;
    private final boolean readSegmentId;
    private final boolean readDataSource;
    /**
     * Whether each segment's id is formatted, because the query reads it or a filter on it needs it.
     */
    private final boolean formatSegmentId;

    @Nullable
    private String serverHost;
    private Iterator<DataSegment> serverSegments = Collections.emptyIterator();
    private boolean ready;
    private int segmentsSinceInterruptCheck;

    RowGroupIterator(
        final Iterable<ImmutableDruidServer> servers,
        @Nullable final Set<String> segmentFilter,
        @Nullable final Set<String> dataSourceFilter,
        final SystemTableColumnSelection columns,
        final SystemTableRowGroup rowGroup
    )
    {
      this.servers = servers.iterator();
      this.segmentFilter = segmentFilter;
      this.dataSourceFilter = dataSourceFilter;
      this.rowGroup = rowGroup;
      this.readServer = columns.isRead(ServerSegmentsTableDescriptor.COL_SERVER.index);
      this.readSegmentId = columns.isRead(ServerSegmentsTableDescriptor.COL_SEGMENT_ID.index);
      this.readDataSource = columns.isRead(ServerSegmentsTableDescriptor.COL_DATASOURCE.index);
      this.formatSegmentId = readSegmentId || segmentFilter != null;
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        while (row < rowGroup.capacity() && nextServerSegment()) {
          final DataSegment segment = serverSegments.next();
          final String segmentId = formatSegmentId ? segment.getId().toString() : null;
          if (segmentFilter != null && !segmentFilter.contains(segmentId)) {
            continue;
          }
          // Every read column is written for every row, since the row group is refilled for each group of rows.
          if (readServer) {
            rowGroup.setString(ServerSegmentsTableDescriptor.COL_SERVER.index, row, serverHost);
          }
          if (readSegmentId) {
            rowGroup.setString(ServerSegmentsTableDescriptor.COL_SEGMENT_ID.index, row, segmentId);
          }
          if (readDataSource) {
            rowGroup.setString(ServerSegmentsTableDescriptor.COL_DATASOURCE.index, row, segment.getDataSource());
          }
          row++;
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

    /**
     * Moves to the next server that holds a segment, if the current one holds no more.
     * Checks for interruption periodically, since the cursor checks only between the rows it's given, and a filter that
     * rejects every segment gives it none.
     *
     * @return whether {@link #serverSegments} has a next segment
     */
    private boolean nextServerSegment()
    {
      if (++segmentsSinceInterruptCheck >= ROWS_PER_INTERRUPT_CHECK) {
        segmentsSinceInterruptCheck = 0;
        BaseQuery.checkInterrupted();
      }

      while (!serverSegments.hasNext()) {
        if (!servers.hasNext()) {
          return false;
        }
        final ImmutableDruidServer server = servers.next();
        serverHost = server.getHost();
        serverSegments = getSegments(server, dataSourceFilter).iterator();
      }
      return true;
    }

    private static Iterable<DataSegment> getSegments(
        final ImmutableDruidServer server,
        @Nullable final Set<String> dataSourceFilter
    )
    {
      final Iterable<ImmutableDruidDataSource> dataSources =
          dataSourceFilter == null
          ? server.getDataSources()
          : Iterables.filter(Iterables.transform(dataSourceFilter, server::getDataSource), Objects::nonNull);
      return Iterables.concat(Iterables.transform(dataSources, ImmutableDruidDataSource::getSegments));
    }
  }
}
