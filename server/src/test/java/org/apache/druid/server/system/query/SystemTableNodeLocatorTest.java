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

package org.apache.druid.server.system.query;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableTargetNodes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.URI;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

public class SystemTableNodeLocatorTest
{
  /**
   * Every discovered node with one of the table's node roles serves the table, and each server is listed once.
   * A Coordinator that is also the Overlord is discovered under both roles with the same host and port, so it's one
   * node with both roles.
   * The node roles are iterated in the table's order, so the nodes are listed in the order they are first discovered.
   */
  @Test
  public void testMergesRolesOfNodesWithTheSameHostAndPort()
  {
    final DiscoveryDruidNode coordinator = node(NodeRole.COORDINATOR, 8081);
    final DiscoveryDruidNode coordinatorAsOverlord = node(NodeRole.OVERLORD, 8081);
    final DiscoveryDruidNode overlord = node(NodeRole.OVERLORD, 8090);
    final DruidNodeDiscoveryProvider provider = Mockito.mock(DruidNodeDiscoveryProvider.class);
    final DruidNodeDiscovery coordinatorDiscovery = discovery(List.of(coordinator));
    final DruidNodeDiscovery overlordDiscovery = discovery(List.of(coordinatorAsOverlord, overlord));
    Mockito.when(provider.getForNodeRole(NodeRole.COORDINATOR)).thenReturn(coordinatorDiscovery);
    Mockito.when(provider.getForNodeRole(NodeRole.OVERLORD)).thenReturn(overlordDiscovery);
    final SystemTableNodeLocator locator = new SystemTableNodeLocator(provider, Mockito.mock(OverlordClient.class));
    final SystemTableDescriptor descriptor = descriptor(SystemTableTargetNodes.ALL_NODES);
    final Set<NodeRole> tableRoles = new LinkedHashSet<>(List.of(NodeRole.COORDINATOR, NodeRole.OVERLORD));
    Mockito.when(descriptor.getNodeRoles()).thenReturn(tableRoles);

    final List<SystemTableNode> nodes = locator.locate(descriptor, query());

    Assertions.assertEquals(
        List.of(coordinator, overlord),
        nodes.stream().map(SystemTableNode::getDiscoveryNode).toList()
    );
    Assertions.assertEquals(List.of(NodeRole.COORDINATOR, NodeRole.OVERLORD), List.copyOf(nodes.get(0).getNodeRoles()));
    Assertions.assertEquals(List.of(NodeRole.OVERLORD), List.copyOf(nodes.get(1).getNodeRoles()));
  }

  /**
   * A leader-only table is read from the current leader alone, not from standby services.
   */
  @Test
  public void testLocatesOnlyTheLeaderForLeaderOnlyTable()
  {
    final DiscoveryDruidNode standby = node(8081);
    final DiscoveryDruidNode leader = node(8082);
    final SystemTableNodeLocator locator = locator(List.of(standby, leader), URI.create("http://localhost:8082"));

    final List<SystemTableNode> nodes = locator.locate(descriptor(SystemTableTargetNodes.LEADER_ONLY), query());

    Assertions.assertEquals(List.of(leader), nodes.stream().map(SystemTableNode::getDiscoveryNode).toList());
  }

  /**
   * A leader that service discovery doesn't know yet makes the table unavailable rather than read from a standby.
   */
  @Test
  public void testRejectsLeaderMissingFromDiscovery()
  {
    final SystemTableNodeLocator locator = locator(List.of(node(8081)), URI.create("http://localhost:8082"));

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> locator.locate(descriptor(SystemTableTargetNodes.LEADER_ONLY), query())
    );
    Assertions.assertEquals(DruidException.Category.SERVICE_UNAVAILABLE, e.getCategory());
  }

  /**
   * Locating the leader respects the query's deadline.
   */
  @Test
  public void testLeaderLookupTimesOutAtQueryDeadline()
  {
    final SystemTableNodeLocator locator = locator(List.of(node(8081)), URI.create("http://localhost:8081"));
    final ScanQuery expiredQuery = query().withOverriddenContext(
        QueryContext.ofMap(QueryContextParameters.QUERY_FAIL_TIME, System.currentTimeMillis() - 1)
    );

    Assertions.assertThrows(
        QueryTimeoutException.class,
        () -> locator.locate(descriptor(SystemTableTargetNodes.LEADER_ONLY), expiredQuery)
    );
  }

  /**
   * Without a known leader, the table is unavailable rather than read from a standby.
   * The leader lookup either fails, or completes with no leader, which the Overlord reports as null or as an empty URI
   * while no leader is elected.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("unknownLeaders")
  public void testUnknownLeaderIsServiceUnavailable(final String name, final ListenableFuture<URI> leaderLookup)
  {
    final OverlordClient overlordClient = Mockito.mock(OverlordClient.class);
    Mockito.when(overlordClient.findCurrentLeader()).thenReturn(leaderLookup);
    final SystemTableNodeLocator locator = new SystemTableNodeLocator(discoveryProvider(List.of(node(8081))), overlordClient);

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> locator.locate(descriptor(SystemTableTargetNodes.LEADER_ONLY), query())
    );
    Assertions.assertEquals(DruidException.Category.SERVICE_UNAVAILABLE, e.getCategory());
  }

  private static Stream<Arguments> unknownLeaders()
  {
    return Stream.of(
        Arguments.of("lookup fails", Futures.immediateFailedFuture(new IOException("no leader"))),
        Arguments.of("null leader", Futures.immediateFuture(null)),
        Arguments.of("empty leader", Futures.immediateFuture(URI.create("")))
    );
  }

  private static SystemTableNodeLocator locator(
      final List<DiscoveryDruidNode> nodes,
      @Nullable final URI overlordLeader
  )
  {
    final OverlordClient overlordClient = Mockito.mock(OverlordClient.class);
    Mockito.when(overlordClient.findCurrentLeader()).thenReturn(Futures.immediateFuture(overlordLeader));
    return new SystemTableNodeLocator(discoveryProvider(nodes), overlordClient);
  }

  private static SystemTableDescriptor descriptor(final SystemTableTargetNodes targetNodes)
  {
    final SystemTableDescriptor descriptor = Mockito.mock(SystemTableDescriptor.class);
    Mockito.when(descriptor.getNodeRoles()).thenReturn(Set.of(NodeRole.OVERLORD));
    Mockito.when(descriptor.getTargetNodes()).thenReturn(targetNodes);
    return descriptor;
  }

  private static ScanQuery query()
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource("tasks"))
                 .eternityInterval()
                 .context(QueryContext.ofMap(QueryContextParameters.QUERY_FAIL_TIME, Long.MAX_VALUE))
                 .build();
  }

  private static DruidNodeDiscoveryProvider discoveryProvider(final List<DiscoveryDruidNode> nodes)
  {
    return discoveryProvider(NodeRole.OVERLORD, nodes);
  }

  private static DruidNodeDiscoveryProvider discoveryProvider(
      final NodeRole nodeRole,
      final List<DiscoveryDruidNode> nodes
  )
  {
    final DruidNodeDiscovery discovery = discovery(nodes);
    final DruidNodeDiscoveryProvider provider = Mockito.mock(DruidNodeDiscoveryProvider.class);
    Mockito.when(provider.getForNodeRole(nodeRole)).thenReturn(discovery);
    return provider;
  }

  private static DruidNodeDiscovery discovery(final List<DiscoveryDruidNode> nodes)
  {
    final DruidNodeDiscovery discovery = Mockito.mock(DruidNodeDiscovery.class);
    Mockito.when(discovery.getAllNodes()).thenReturn(nodes);
    return discovery;
  }

  private static DiscoveryDruidNode node(final int port)
  {
    return node(NodeRole.OVERLORD, port);
  }

  private static DiscoveryDruidNode node(final NodeRole nodeRole, final int port)
  {
    return new DiscoveryDruidNode(
        new DruidNode(nodeRole.getJsonName(), "localhost", false, port, null, true, false),
        nodeRole,
        Collections.emptyMap()
    );
  }
}
