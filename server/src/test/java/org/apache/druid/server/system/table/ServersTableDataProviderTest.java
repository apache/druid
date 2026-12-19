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

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.Futures;
import org.apache.druid.client.FilteredServerInventoryView;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.DruidNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ServersTableDataProviderTest
{
  private static final int SERVER = ServersTableDescriptor.COL_SERVER.index;
  private static final int IS_LEADER = ServersTableDescriptor.COL_IS_LEADER.index;
  private static final int START_TIME = ServersTableDescriptor.COL_START_TIME.index;
  private static final int LABELS = ServersTableDescriptor.COL_LABELS.index;

  private final DiscoveryDruidNode coordinator = new DiscoveryDruidNode(
      new DruidNode("coordinator", "localhost", false, 8081, null, null, true, false, Map.of("environment", "test")),
      NodeRole.COORDINATOR,
      Map.of(),
      DateTimes.of("2026-01-01")
  );
  private final DiscoveryDruidNode overlord = new DiscoveryDruidNode(
      new DruidNode("overlord", "localhost", false, 8090, null, true, false),
      NodeRole.OVERLORD,
      Map.of(),
      DateTimes.of("2026-01-01")
  );

  private CoordinatorClient coordinatorClient;
  private OverlordClient overlordClient;
  private ServersTableDataProvider provider;

  @BeforeEach
  public void setUp()
  {
    // The discoveries are mocked before the provider is stubbed, since Mockito can't stub one mock while stubbing
    // another.
    final DruidNodeDiscovery emptyDiscovery = discovery(List.of());
    final DruidNodeDiscovery coordinatorDiscovery = discovery(List.of(coordinator));
    final DruidNodeDiscovery overlordDiscovery = discovery(List.of(overlord));
    final DruidNodeDiscoveryProvider discoveryProvider = Mockito.mock(DruidNodeDiscoveryProvider.class);
    Mockito.when(discoveryProvider.getForNodeRole(ArgumentMatchers.any())).thenReturn(emptyDiscovery);
    Mockito.when(discoveryProvider.getForNodeRole(NodeRole.COORDINATOR)).thenReturn(coordinatorDiscovery);
    Mockito.when(discoveryProvider.getForNodeRole(NodeRole.OVERLORD)).thenReturn(overlordDiscovery);

    coordinatorClient = Mockito.mock(CoordinatorClient.class);
    Mockito.when(coordinatorClient.findCurrentLeader())
           .thenReturn(Futures.immediateFuture(URI.create("http://localhost:8081")));
    overlordClient = Mockito.mock(OverlordClient.class);
    // Another Overlord leads, so this one isn't flagged as the leader.
    Mockito.when(overlordClient.findCurrentLeader())
           .thenReturn(Futures.immediateFuture(URI.create("http://otherhost:8090")));

    provider = new ServersTableDataProvider(
        discoveryProvider,
        Mockito.mock(FilteredServerInventoryView.class),
        overlordClient,
        coordinatorClient,
        new DefaultObjectMapper()
    );
  }

  /**
   * A query that reads {@code is_leader} gets it, from the leaders the Coordinator and the Overlord report, while the
   * other costly columns it doesn't read stay null.
   */
  @Test
  public void testOnlyColumnsReadAreComputed()
  {
    final List<Object[]> rows = rows(columns(Set.of("server", "is_leader")), 512);

    Assertions.assertEquals(2, rows.size());
    Assertions.assertEquals("localhost:8081", rows.get(0)[SERVER]);
    Assertions.assertEquals(1L, rows.get(0)[IS_LEADER]);
    Assertions.assertEquals("localhost:8090", rows.get(1)[SERVER]);
    Assertions.assertEquals(0L, rows.get(1)[IS_LEADER]);
    for (final Object[] row : rows) {
      Assertions.assertNull(row[START_TIME]);
      Assertions.assertNull(row[LABELS]);
    }
    Mockito.verify(coordinatorClient).findCurrentLeader();
    Mockito.verify(overlordClient).findCurrentLeader();
  }

  /**
   * A query that doesn't read the leadership, start time or labels doesn't compute them, and doesn't ask the
   * Coordinator or the Overlord for their leaders.
   */
  @Test
  public void testColumnsNotReadAreNotComputed()
  {
    final List<Object[]> rows = rows(columns(Set.of("server")), 512);

    Assertions.assertEquals(2, rows.size());
    for (final Object[] row : rows) {
      Assertions.assertNotNull(row[SERVER]);
      Assertions.assertNull(row[IS_LEADER]);
      Assertions.assertNull(row[START_TIME]);
      Assertions.assertNull(row[LABELS]);
    }
    Mockito.verifyNoInteractions(coordinatorClient, overlordClient);
  }

  /**
   * A failed leader lookup doesn't fail the query, whether the client throws or returns a failed future.
   * The Coordinator and the Overlord are then reported as not leading, as the SQL interpreter has always done.
   */
  @Test
  public void testLeaderLookupFailuresDontFailTheQuery()
  {
    Mockito.when(coordinatorClient.findCurrentLeader()).thenThrow(new RuntimeException("client failed"));
    Mockito.when(overlordClient.findCurrentLeader())
           .thenReturn(Futures.immediateFailedFuture(new RuntimeException("no leader")));

    final List<Object[]> rows = rows(columns(Set.of("server", "is_leader")), 512);

    Assertions.assertEquals(2, rows.size());
    for (final Object[] row : rows) {
      Assertions.assertEquals(0L, row[IS_LEADER]);
    }
  }

  /**
   * The provider refills one row group for each group of rows.
   * The Coordinator's row has labels and the Overlord's doesn't, so groups of one row would show the Coordinator's
   * labels again on the Overlord's row if a refill left a column it reads unset.
   */
  @Test
  public void testRefilledRowGroupsHoldTheSameRows()
  {
    final SystemTableColumnSelection all = SystemTableColumnSelection.all(ServersTableDescriptor.ROW_SIGNATURE);
    final List<Object[]> rows = rows(all, 512);

    Assertions.assertEquals(2, rows.size());
    Assertions.assertEquals("{\"environment\":\"test\"}", rows.get(0)[LABELS]);
    Assertions.assertNull(rows.get(1)[LABELS]);
    final List<Object[]> rowsOfOneRowGroups = rows(all, 1);
    Assertions.assertEquals(rows.size(), rowsOfOneRowGroups.size());
    for (int i = 0; i < rows.size(); i++) {
      Assertions.assertArrayEquals(rows.get(i), rowsOfOneRowGroups.get(i));
    }
  }

  private List<Object[]> rows(final SystemTableColumnSelection columns, final int maxRows)
  {
    return Lists.newArrayList(SystemTableRowGroup.toRows(provider.getRowGroups(List.of(), columns, maxRows), columns));
  }

  private static DruidNodeDiscovery discovery(final List<DiscoveryDruidNode> nodes)
  {
    final DruidNodeDiscovery discovery = Mockito.mock(DruidNodeDiscovery.class);
    Mockito.when(discovery.getAllNodes()).thenReturn(nodes);
    return discovery;
  }

  private static SystemTableColumnSelection columns(final Set<String> queriedColumns)
  {
    return SystemTableColumnSelection.of(
        ServersTableDescriptor.ROW_SIGNATURE,
        queriedColumns,
        new ServersTableDescriptor().getAuthorizationColumns()
    );
  }
}
