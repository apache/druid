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

import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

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
    final SystemTableNodeLocator locator = new SystemTableNodeLocator(provider);
    final SystemTableDescriptor descriptor = Mockito.mock(SystemTableDescriptor.class);
    final Set<NodeRole> tableRoles = new LinkedHashSet<>(List.of(NodeRole.COORDINATOR, NodeRole.OVERLORD));
    Mockito.when(descriptor.getNodeRoles()).thenReturn(tableRoles);

    final List<SystemTableNode> nodes = locator.locate(descriptor);

    Assertions.assertEquals(
        List.of(coordinator, overlord),
        nodes.stream().map(SystemTableNode::getDiscoveryNode).toList()
    );
    Assertions.assertEquals(List.of(NodeRole.COORDINATOR, NodeRole.OVERLORD), List.copyOf(nodes.get(0).getNodeRoles()));
    Assertions.assertEquals(List.of(NodeRole.OVERLORD), List.copyOf(nodes.get(1).getNodeRoles()));
  }

  private static DruidNodeDiscovery discovery(final List<DiscoveryDruidNode> nodes)
  {
    final DruidNodeDiscovery discovery = Mockito.mock(DruidNodeDiscovery.class);
    Mockito.when(discovery.getAllNodes()).thenReturn(nodes);
    return discovery;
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
