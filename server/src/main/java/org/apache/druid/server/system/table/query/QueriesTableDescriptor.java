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

package org.apache.druid.server.system.table.query;

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.system.table.SystemTableAuthorization;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;

import java.util.Set;

/**
 * Descriptor for the native {@code sys.queries} table.
 */
public class QueriesTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "queries";

  public static final SystemTableColumn COL_SERVER = new SystemTableColumn("server", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_SERVER_TYPE = new SystemTableColumn("server_type", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_ID = new SystemTableColumn("id", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_ENGINE = new SystemTableColumn("engine", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_STATE = new SystemTableColumn("state", ColumnType.STRING, 4);
  public static final SystemTableColumn COL_INITIAL_QUERY_ID = new SystemTableColumn("initial_query_id", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_IS_INITIAL_QUERY = new SystemTableColumn("is_initial_query", ColumnType.LONG, 6);
  public static final SystemTableColumn COL_INFO = new SystemTableColumn("info", ColumnType.STRING, 7);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_SERVER,
      COL_SERVER_TYPE,
      COL_ID,
      COL_ENGINE,
      COL_STATE,
      COL_INITIAL_QUERY_ID,
      COL_IS_INITIAL_QUERY,
      COL_INFO
  );

  /**
   * A distributed execution records the Broker's internal identity instead of the user who ran the query, so every row
   * needs {@code STATE READ}. This is stricter than the SQL {@code sys.queries} table, which also shows users without
   * it their own queries.
   */
  private static final SystemTableRowAuthorizer ROW_AUTHORIZER =
      SystemTableAuthorization.stateReadRowAuthorizer("Insufficient permission to view queries");

  private static final Set<NodeRole> NODE_ROLES = Set.of(
      // native, msq-dart
      NodeRole.BROKER,
      // native
      NodeRole.HISTORICAL,
      // native, msq-task
      NodeRole.OVERLORD,
      // native
      NodeRole.PEON,
      // native
      NodeRole.INDEXER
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
    return ROW_AUTHORIZER;
  }

  @Override
  public boolean isEmptyDiscoveryAllowed()
  {
    return true;
  }
}
