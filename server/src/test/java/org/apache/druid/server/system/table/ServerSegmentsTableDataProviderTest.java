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

import org.apache.druid.client.DruidServer;
import org.apache.druid.client.ImmutableDruidServer;
import org.apache.druid.client.TimelineServerView;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.IntStream;

public class ServerSegmentsTableDataProviderTest
{
  private static final SystemTableColumnSelection ALL_COLUMNS =
      SystemTableColumnSelection.all(ServerSegmentsTableDescriptor.ROW_SIGNATURE);
  private static final int MAX_ROWS = 512;

  /**
   * The {@code server} filter is passed to the server view, so that it doesn't snapshot the servers that don't match.
   */
  @Test
  public void testPushesDownServerSegmentAndDatasourceFilters()
  {
    final DataSegment selectedSegment = segment("selected", "2024-01-01/2024-01-02");
    final DataSegment otherSegment = segment("other", "2024-01-02/2024-01-03");
    final DruidServer selectedServer = server("selected:8083", selectedSegment, otherSegment);
    final DruidServer otherServer = server("other:8083", selectedSegment);
    final TimelineServerView serverView = EasyMock.mock(TimelineServerView.class);
    EasyMock.expect(serverView.getDruidServers(EasyMock.anyObject())).andAnswer(() -> {
      final Predicate<DruidServerMetadata> filter = EasyMock.getCurrentArgument(0);
      return List.of(selectedServer, otherServer)
                 .stream()
                 .filter(server -> filter.test(server.getMetadata()))
                 .map(DruidServer::toImmutableDruidServer)
                 .toList();
    }).once();
    EasyMock.replay(serverView);

    final ServerSegmentsTableDataProvider provider = new ServerSegmentsTableDataProvider(serverView);
    final List<Object[]> rows = read(
        provider,
        List.of(
            new SelectorFilter("server", "selected:8083"),
            new EqualityFilter("segment_id", ColumnType.STRING, selectedSegment.getId().toString(), null),
            new InDimFilter("datasource", Set.of("selected", "missing"))
        ),
        ALL_COLUMNS
    );

    Assertions.assertEquals(Set.of("server", "segment_id", "datasource"), provider.getPushdownColumns());
    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(
        new Object[]{"selected:8083", selectedSegment.getId().toString(), "selected"},
        rows.get(0)
    );
    EasyMock.verify(serverView);
  }

  /**
   * Only the columns a query reads, with the {@code datasource} column that rows are authorized by, are filled.
   * A filter on {@code segment_id} still selects rows when the query doesn't read the column.
   */
  @Test
  public void testFillsOnlySelectedColumns()
  {
    final DataSegment segment = segment("foo", "2024-01-01/2024-01-02");
    final DataSegment otherSegment = segment("foo", "2024-01-02/2024-01-03");
    final TimelineServerView serverView = EasyMock.mock(TimelineServerView.class);
    EasyMock.expect(serverView.getDruidServers())
            .andReturn(List.of(server("historical:8083", segment, otherSegment).toImmutableDruidServer()))
            .times(3);
    EasyMock.replay(serverView);
    final ServerSegmentsTableDataProvider provider = new ServerSegmentsTableDataProvider(serverView);

    Assertions.assertArrayEquals(
        new Object[]{null, null, "foo"},
        read(provider, List.of(), columns(Set.of("datasource"))).get(0)
    );
    Assertions.assertArrayEquals(
        new Object[]{null, segment.getId().toString(), "foo"},
        read(provider, List.of(), columns(Set.of("segment_id"))).get(0)
    );
    final List<Object[]> filteredRows = read(
        provider,
        List.of(new SelectorFilter("segment_id", otherSegment.getId().toString())),
        columns(Set.of("server"))
    );
    Assertions.assertEquals(1, filteredRows.size());
    Assertions.assertArrayEquals(new Object[]{"historical:8083", null, "foo"}, filteredRows.get(0));
    EasyMock.verify(serverView);
  }

  /**
   * Rows of several servers span row groups, and rows that a filter skips don't leave gaps in a group.
   */
  @Test
  public void testFillsRowGroupsAcrossServers()
  {
    final DataSegment first = segment("foo", "2024-01-01/2024-01-02");
    final DataSegment second = segment("foo", "2024-01-02/2024-01-03");
    final DataSegment third = segment("foo", "2024-01-03/2024-01-04");
    final TimelineServerView serverView = EasyMock.mock(TimelineServerView.class);
    EasyMock.expect(serverView.getDruidServers()).andReturn(
        List.of(
            server("a:8083", first, second, third).toImmutableDruidServer(),
            server("b:8083").toImmutableDruidServer(),
            server("c:8083", first, third).toImmutableDruidServer()
        )
    ).times(2);
    EasyMock.replay(serverView);
    final ServerSegmentsTableDataProvider provider = new ServerSegmentsTableDataProvider(serverView);

    final List<Object[]> rows = read(provider, List.of(), ALL_COLUMNS, 2);
    Assertions.assertEquals(
        List.of(
            List.of("a:8083", first.getId().toString(), "foo"),
            List.of("a:8083", second.getId().toString(), "foo"),
            List.of("a:8083", third.getId().toString(), "foo"),
            List.of("c:8083", first.getId().toString(), "foo"),
            List.of("c:8083", third.getId().toString(), "foo")
        ),
        rows.stream().map(List::of).toList()
    );

    final List<Integer> groupSizes = new ArrayList<>();
    provider.getRowGroups(
        List.of(new InDimFilter("segment_id", Set.of(first.getId().toString(), third.getId().toString()))),
        ALL_COLUMNS,
        3
    ).forEach(group -> groupSizes.add(group.size()));
    Assertions.assertEquals(List.of(3, 1), groupSizes);
    EasyMock.verify(serverView);
  }

  /**
   * A scan whose filter rejects every segment returns no row between which the cursor could notice a cancellation, so
   * the provider checks for interruption itself.
   */
  @Test
  public void testStopsWhenInterruptedAndNoSegmentMatches()
  {
    final DataSegment[] segments =
        IntStream.range(0, ServerSegmentsTableDataProvider.ROWS_PER_INTERRUPT_CHECK)
                 .mapToObj(i -> segment("foo", Intervals.utc(i, i + 1).toString()))
                 .toArray(DataSegment[]::new);
    final ImmutableDruidServer server = server("historical:8083", segments).toImmutableDruidServer();
    final TimelineServerView serverView = EasyMock.mock(TimelineServerView.class);
    EasyMock.expect(serverView.getDruidServers()).andReturn(List.of(server)).once();
    EasyMock.replay(serverView);
    final ServerSegmentsTableDataProvider provider = new ServerSegmentsTableDataProvider(serverView);

    Thread.currentThread().interrupt();
    try {
      Assertions.assertThrows(
          QueryInterruptedException.class,
          () -> read(provider, List.of(new SelectorFilter("segment_id", "missing")), ALL_COLUMNS)
      );
    }
    finally {
      // Clears the interruption if the provider didn't, so that it doesn't fail other tests.
      Thread.interrupted();
    }
    EasyMock.verify(serverView);
  }

  /**
   * Returns the columns a query reads, with the columns the table's row authorizer reads.
   */
  private static SystemTableColumnSelection columns(final Set<String> queriedColumns)
  {
    return SystemTableColumnSelection.of(
        ServerSegmentsTableDescriptor.ROW_SIGNATURE,
        queriedColumns,
        new ServerSegmentsTableDescriptor().getAuthorizationColumns()
    );
  }

  private static DruidServer server(final String host, final DataSegment... segments)
  {
    final DruidServer server = new DruidServer(
        host,
        host,
        null,
        1_000L,
        null,
        ServerType.HISTORICAL,
        "default",
        0
    );
    for (final DataSegment segment : segments) {
      server.addDataSegment(segment);
    }
    return server;
  }

  private static DataSegment segment(final String dataSource, final String interval)
  {
    return DataSegment.builder(SegmentId.of(dataSource, Intervals.of(interval), "v1", null)).size(1L).build();
  }

  private static List<Object[]> read(
      final ServerSegmentsTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns
  )
  {
    return read(provider, filters, columns, MAX_ROWS);
  }

  private static List<Object[]> read(
      final ServerSegmentsTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return toRows(SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, maxRows), columns));
  }

  /**
   * Returns the rows with their values, which are all of string columns, converted to strings, as queries read them.
   */
  private static List<Object[]> toRows(final Iterable<Object[]> rows)
  {
    final List<Object[]> result = new ArrayList<>();
    for (final Object[] row : rows) {
      result.add(Arrays.stream(row).map(value -> Objects.toString(value, null)).toArray());
    }
    return result;
  }
}
