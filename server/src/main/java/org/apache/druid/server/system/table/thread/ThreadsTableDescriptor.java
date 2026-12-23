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

package org.apache.druid.server.system.table.thread;

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.query.Query;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.filter.Filters;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.table.SystemTableAuthorization;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Descriptor for the native {@code sys.threads} table.
 */
public class ThreadsTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "threads";

  public static final SystemTableColumn COL_SERVER = new SystemTableColumn("server", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_SERVICE_NAME = new SystemTableColumn("service_name", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_NODE_ROLES = new SystemTableColumn("node_roles", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_COLLECTED_AT = new SystemTableColumn("collected_at", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_THREAD_ID = new SystemTableColumn("thread_id", ColumnType.LONG, 4);
  public static final SystemTableColumn COL_THREAD_NAME = new SystemTableColumn("thread_name", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_THREAD_STATE = new SystemTableColumn("thread_state", ColumnType.STRING, 6);
  public static final SystemTableColumn COL_DAEMON = new SystemTableColumn("daemon", ColumnType.LONG, 7);
  public static final SystemTableColumn COL_PRIORITY = new SystemTableColumn("priority", ColumnType.LONG, 8);
  public static final SystemTableColumn COL_CPU_TIME_NS = new SystemTableColumn("cpu_time_ns", ColumnType.LONG, 9);
  public static final SystemTableColumn COL_USER_CPU_TIME_NS = new SystemTableColumn("user_cpu_time_ns", ColumnType.LONG, 10);
  public static final SystemTableColumn COL_LOCK_NAME = new SystemTableColumn("lock_name", ColumnType.STRING, 11);
  public static final SystemTableColumn COL_LOCK_OWNER_ID = new SystemTableColumn("lock_owner_id", ColumnType.LONG, 12);
  public static final SystemTableColumn COL_LOCK_OWNER_NAME = new SystemTableColumn("lock_owner_name", ColumnType.STRING, 13);
  public static final SystemTableColumn COL_IS_DEADLOCKED = new SystemTableColumn("is_deadlocked", ColumnType.LONG, 14);
  public static final SystemTableColumn COL_STACK = new SystemTableColumn("stack", ColumnType.STRING, 15);
  public static final SystemTableColumn COL_ERROR_MESSAGE = new SystemTableColumn("error_message", ColumnType.STRING, 16);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_SERVER,
      COL_SERVICE_NAME,
      COL_NODE_ROLES,
      COL_COLLECTED_AT,
      COL_THREAD_ID,
      COL_THREAD_NAME,
      COL_THREAD_STATE,
      COL_DAEMON,
      COL_PRIORITY,
      COL_CPU_TIME_NS,
      COL_USER_CPU_TIME_NS,
      COL_LOCK_NAME,
      COL_LOCK_OWNER_ID,
      COL_LOCK_OWNER_NAME,
      COL_IS_DEADLOCKED,
      COL_STACK,
      COL_ERROR_MESSAGE
  );

  private static final String SERVER_FILTER_REQUIRED_MESSAGE =
      "sys.threads requires a filter on the server column using '=' or 'IN' that applies directly to its scan. "
      + "In joins and subqueries, filter sys.threads in its own subquery";

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.values());
  private static final Map<String, Function<DruidNode, String>> NODE_COLUMNS = Map.of(
      COL_SERVER.name, DruidNode::getHostAndPortToUse,
      COL_SERVICE_NAME.name, DruidNode::getServiceName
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

  /**
   * Rejects a SQL query that would take a thread dump on every service:
   * the Scan sent to the services must filter on {@code server} with {@code =}, {@code IN}, or an {@code OR} of them.
   * This is checked before any service is queried.
   * A native query reaches only the contacted service, so it doesn't go through this check.
   */
  @Override
  public void validateNodeQuery(final Query<?> nodeQuery)
  {
    InvalidInput.conditionalException(
        SystemTableStringFilters.getStringValues(Filters.toFilter(nodeQuery.getFilter())).containsKey(COL_SERVER.name),
        SERVER_FILTER_REQUIRED_MESSAGE
    );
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
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            errorMessage
        }
    );
  }
}
