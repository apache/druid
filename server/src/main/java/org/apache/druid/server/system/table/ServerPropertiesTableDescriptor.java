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

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.DruidNode;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Descriptor for the native {@code sys.server_properties} table.
 */
public class ServerPropertiesTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "server_properties";
  public static final RowSignature ROW_SIGNATURE = RowSignature
      .builder()
      .add("server", ColumnType.STRING)
      .add("service_name", ColumnType.STRING)
      .add("node_roles", ColumnType.STRING)
      .add("property", ColumnType.STRING)
      .add("value", ColumnType.STRING)
      .add("error_message", ColumnType.STRING)
      .build();

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.values());
  private static final Map<String, Function<DruidNode, String>> NODE_COLUMNS = Map.of(
      "server", DruidNode::getHostAndPortToUse,
      "service_name", DruidNode::getServiceName
  );

  @Override
  public String getTableName()
  {
    return TABLE_NAME;
  }

  @Override
  public Set<NodeRole> getNodeRoles()
  {
    return NODE_ROLES;
  }

  @Override
  public RowSignature getRowSignature()
  {
    return ROW_SIGNATURE;
  }

  @Override
  public SystemTableRowAuthorizer getRowAuthorizer()
  {
    return SystemTableAuthorization.STATE_READ_ROW_AUTHORIZER;
  }

  @Override
  public Map<String, Function<DruidNode, String>> getNodeColumns()
  {
    return NODE_COLUMNS;
  }

  @Override
  public boolean isEmptyDiscoveryAllowed()
  {
    return true;
  }

  @Override
  public Optional<Object[]> getNodeFailureRow(
      final DruidNode node,
      final Set<NodeRole> nodeRoles,
      final Exception failure
  )
  {
    final String errorMessage = failure.getMessage() == null
                                ? failure.getClass().getSimpleName()
                                : failure.getMessage();
    return Optional.of(
        new Object[]{
            node.getHostAndPortToUse(),
            node.getServiceName(),
            nodeRoles.stream().map(NodeRole::getJsonName).sorted().toList().toString(),
            null,
            null,
            errorMessage
        }
    );
  }
}
