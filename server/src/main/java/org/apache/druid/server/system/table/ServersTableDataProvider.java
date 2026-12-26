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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Strings;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import org.apache.druid.client.DruidServer;
import org.apache.druid.client.FilteredServerInventoryView;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.discovery.DataNodeService;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.DruidNode;

import javax.annotation.Nullable;
import java.net.URI;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Supplies the rows of {@code sys.servers}, for both the Druid engine and the Broker's SQL interpreter.
 * Each row is written straight into the row group's columns, without building it as an array first.
 */
public class ServersTableDataProvider implements SystemTableDataProvider
{
  // This is used for maxSize and currentSize when they are unknown.
  // The unknown size doesn't have to be 0, it's better to be null.
  // However, this table is returning 0 for them for some reason and we keep the behavior for backwards compatibility.
  // Maybe we can remove this and return nulls instead when we remove the bindable query path which is currently
  // used to query system tables.
  private static final long UNKNOWN_SIZE = 0L;

  private final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider;
  private final FilteredServerInventoryView serverInventoryView;
  private final OverlordClient overlordClient;
  private final CoordinatorClient coordinatorClient;
  private final ObjectMapper jsonMapper;

  @Inject
  public ServersTableDataProvider(
      final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider,
      final FilteredServerInventoryView serverInventoryView,
      final OverlordClient overlordClient,
      final CoordinatorClient coordinatorClient,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.druidNodeDiscoveryProvider = druidNodeDiscoveryProvider;
    this.serverInventoryView = serverInventoryView;
    this.overlordClient = overlordClient;
    this.coordinatorClient = coordinatorClient;
    this.jsonMapper = jsonMapper;
  }

  /**
   * Fills only the columns the query reads.
   * The costly ones are skipped when they aren't read: {@code is_leader} asks the Coordinator and the Overlord for
   * their leaders, and {@code start_time} is formatted.
   * {@code labels} is a {@link JsonString}, which is serialized only for the rows that the query reads it of.
   * {@code sys.servers} is authorized with STATE READ, which reads no column.
   * Each pass over the row groups discovers the servers and finds the leaders again.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return () -> new RowGroupIterator(columns, new SystemTableRowGroup(columns.getRowSignature(), maxRows));
  }

  /**
   * Returns every row with every column, for the Broker's SQL interpreter, which needs {@code STRING} columns to hold
   * strings.
   */
  public Iterable<Object[]> getAllRows()
  {
    final SystemTableColumnSelection columns = SystemTableColumnSelection.all(ServersTableDescriptor.ROW_SIGNATURE);

    // One row per group, so that rows are built on demand: the interpreter may stop early, e.g. at a LIMIT.
    return Iterables.transform(
        SystemTableRowGroup.toRows(getRowGroups(List.of(), columns, 1), columns),
        row -> {
          SystemTableCursorFactory.readString(row, ServersTableDescriptor.COL_LABELS.index);
          return row;
        }
    );
  }

  /**
   * Returns every discovered Druid service, of every node role.
   */
  public static Iterator<DiscoveryDruidNode> getDruidServers(final DruidNodeDiscoveryProvider discoveryProvider)
  {
    return Arrays.stream(NodeRole.values())
                 .flatMap(nodeRole -> discoveryProvider.getForNodeRole(nodeRole).getAllNodes().stream())
                 .collect(Collectors.toList())
                 .iterator();
  }

  /**
   * Writes the row of one discovered service into the given row of the group.
   * Every column the query reads is set, nulls included, since the group is refilled for each group of rows.
   */
  private void writeRow(
      final SystemTableRowGroup group,
      final int row,
      final SystemTableColumnSelection columns,
      final DiscoveryDruidNode discoveryDruidNode,
      final String coordinatorLeader,
      final String overlordLeader
  )
  {
    final DruidNode node = discoveryDruidNode.getDruidNode();
    final NodeRole serverRole = discoveryDruidNode.getNodeRole();
    final DataNodeService dataNodeService = discoveryDruidNode.getService(
        DataNodeService.DISCOVERY_SERVICE_KEY,
        DataNodeService.class
    );

    // A data server's row holds its tier and sizes if the server is in the server view, or it's a Historical.
    // Historicals are usually in the server view; one that's missing may have failed to announce itself, and its
    // sizes are then taken from its discovery announcement, with an unknown current size.
    @Nullable final DruidServer serverFromInventoryView = isDiscoverableDataServer(dataNodeService)
                                                          ? serverInventoryView.getInventoryValue(
                                                              node.getHostAndPortToUse()
                                                          )
                                                          : null;
    final boolean isDataServerRow = isDiscoverableDataServer(dataNodeService)
                                    && (serverFromInventoryView != null || NodeRole.HISTORICAL.equals(serverRole));

    setString(group, columns, ServersTableDescriptor.COL_SERVER, row, node.getHostAndPortToUse());
    setString(group, columns, ServersTableDescriptor.COL_HOST, row, node.getHost());
    setLong(group, columns, ServersTableDescriptor.COL_PLAINTEXT_PORT, row, (long) node.getPlaintextPort());
    setLong(group, columns, ServersTableDescriptor.COL_TLS_PORT, row, (long) node.getTlsPort());
    setString(
        group,
        columns,
        ServersTableDescriptor.COL_SERVER_TYPE,
        row,
        StringUtils.toLowerCase(serverRole.toString())
    );

    if (isDataServerRow) {
      setString(
          group,
          columns,
          ServersTableDescriptor.COL_TIER,
          row,
          serverFromInventoryView == null ? dataNodeService.getTier() : serverFromInventoryView.getTier()
      );
      setLong(
          group,
          columns,
          ServersTableDescriptor.COL_CURR_SIZE,
          row,
          serverFromInventoryView == null ? UNKNOWN_SIZE : serverFromInventoryView.getCurrSize()
      );
      setLong(
          group,
          columns,
          ServersTableDescriptor.COL_MAX_SIZE,
          row,
          serverFromInventoryView == null ? dataNodeService.getMaxSize() : serverFromInventoryView.getMaxSize()
      );
      setLong(
          group,
          columns,
          ServersTableDescriptor.COL_STORAGE_SIZE,
          row,
          serverFromInventoryView == null
          ? dataNodeService.getStorageSize()
          : serverFromInventoryView.getStorageSize()
      );
    } else {
      setString(group, columns, ServersTableDescriptor.COL_TIER, row, null);
      setLong(group, columns, ServersTableDescriptor.COL_CURR_SIZE, row, UNKNOWN_SIZE);
      setLong(group, columns, ServersTableDescriptor.COL_MAX_SIZE, row, UNKNOWN_SIZE);
      setLong(group, columns, ServersTableDescriptor.COL_STORAGE_SIZE, row, UNKNOWN_SIZE);
    }

    if (columns.isRead(ServersTableDescriptor.COL_IS_LEADER.index)) {
      final String leader;
      if (isDataServerRow) {
        leader = null;
      } else if (NodeRole.COORDINATOR.equals(serverRole)) {
        leader = coordinatorLeader;
      } else if (NodeRole.OVERLORD.equals(serverRole)) {
        leader = overlordLeader;
      } else {
        leader = null;
      }
      setLong(
          group,
          columns,
          ServersTableDescriptor.COL_IS_LEADER,
          row,
          leader == null ? null : (leader.equals(node.getHostAndPortToUse()) ? 1L : 0L)
      );
    }

    if (columns.isRead(ServersTableDescriptor.COL_START_TIME.index)) {
      group.setString(
          ServersTableDescriptor.COL_START_TIME.index,
          row,
          discoveryDruidNode.getStartTime() == null ? null : discoveryDruidNode.getStartTime().toString()
      );
    }
    setString(group, columns, ServersTableDescriptor.COL_VERSION, row, node.getVersion());
    setString(group, columns, ServersTableDescriptor.COL_BUILD_REVISION, row, node.getBuildRevision());
    setString(group, columns, ServersTableDescriptor.COL_LABELS, row, JsonString.of(node.getLabels(), jsonMapper));
    setLong(
        group,
        columns,
        ServersTableDescriptor.COL_AVAILABLE_PROCESSORS,
        row,
        discoveryDruidNode.getAvailableProcessors() == null
        ? null
        : discoveryDruidNode.getAvailableProcessors().longValue()
    );
    setLong(group, columns, ServersTableDescriptor.COL_TOTAL_MEMORY, row, discoveryDruidNode.getTotalMemory());
  }

  private static void setString(
      final SystemTableRowGroup group,
      final SystemTableColumnSelection columns,
      final SystemTableColumn column,
      final int row,
      @Nullable final Object value
  )
  {
    if (columns.isRead(column.index)) {
      group.setString(column.index, row, value);
    }
  }

  private static void setLong(
      final SystemTableRowGroup group,
      final SystemTableColumnSelection columns,
      final SystemTableColumn column,
      final int row,
      @Nullable final Long value
  )
  {
    if (!columns.isRead(column.index)) {
      return;
    }
    if (value == null) {
      group.setNull(column.index, row);
    } else {
      group.setLong(column.index, row, value);
    }
  }

  private static boolean isDiscoverableDataServer(@Nullable final DataNodeService dataNodeService)
  {
    return dataNodeService != null && dataNodeService.isDiscoverable();
  }

  /**
   * Returns the leader's host and port, or an empty string if there's no leader or it can't be found, so that the
   * table can still be read.
   * A leader's URI is its scheme followed by its {@link DruidNode#getHostAndPortToUse()}, so the result equals that
   * value of the leader's node only.
   * The client is called inside the try, so that a client that throws instead of returning a failed future doesn't
   * fail the query either.
   */
  private static String findLeader(final Supplier<ListenableFuture<URI>> findCurrentLeader)
  {
    try {
      return Strings.nullToEmpty(FutureUtils.getUnchecked(findCurrentLeader.get(), true).getAuthority());
    }
    catch (Exception ignored) {
      return "";
    }
  }

  /**
   * Refills one row group with each group of rows of a pass over the discovered services.
   * The services are discovered, and the leaders found, when the pass starts.
   */
  private class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final SystemTableColumnSelection columns;
    private final SystemTableRowGroup group;
    @Nullable
    private Iterator<DiscoveryDruidNode> servers;
    private String coordinatorLeader = "";
    private String overlordLeader = "";
    private boolean ready;

    RowGroupIterator(final SystemTableColumnSelection columns, final SystemTableRowGroup group)
    {
      this.columns = columns;
      this.group = group;
    }

    @Override
    public boolean hasNext()
    {
      if (servers == null) {
        if (columns.isRead(ServersTableDescriptor.COL_IS_LEADER.index)) {
          coordinatorLeader = findLeader(coordinatorClient::findCurrentLeader);
          overlordLeader = findLeader(overlordClient::findCurrentLeader);
        }
        servers = getDruidServers(druidNodeDiscoveryProvider);
      }
      if (!ready) {
        int row = 0;
        for (; row < group.capacity() && servers.hasNext(); row++) {
          writeRow(group, row, columns, servers.next(), coordinatorLeader, overlordLeader);
        }
        group.setSize(row);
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
      return group;
    }
  }
}
