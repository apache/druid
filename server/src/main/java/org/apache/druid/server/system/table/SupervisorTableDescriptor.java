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

import java.util.Set;

/**
 * Descriptor for the native {@code sys.supervisors} table, served by the leader Overlord.
 */
public class SupervisorTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "supervisors";
  public static final SystemTableColumn COL_SUPERVISOR_ID =
      new SystemTableColumn("supervisor_id", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_DATASOURCE = new SystemTableColumn("datasource", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_STATE = new SystemTableColumn("state", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_DETAILED_STATE =
      new SystemTableColumn("detailed_state", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_HEALTHY = new SystemTableColumn("healthy", ColumnType.LONG, 4);
  public static final SystemTableColumn COL_TYPE = new SystemTableColumn("type", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_SOURCE = new SystemTableColumn("source", ColumnType.STRING, 6);
  public static final SystemTableColumn COL_SUSPENDED = new SystemTableColumn("suspended", ColumnType.LONG, 7);
  public static final SystemTableColumn COL_SPEC = new SystemTableColumn("spec", ColumnType.STRING, 8);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_SUPERVISOR_ID,
      COL_DATASOURCE,
      COL_STATE,
      COL_DETAILED_STATE,
      COL_HEALTHY,
      COL_TYPE,
      COL_SOURCE,
      COL_SUSPENDED,
      COL_SPEC
  );

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.OVERLORD);
  /**
   * Rows are authorized by their datasource.
   */
  private static final Set<String> AUTHORIZATION_COLUMNS = Set.of(COL_DATASOURCE.name);
  private static final SystemTableRowAuthorizer ROW_AUTHORIZER =
      SystemTableAuthorization.dataSourceReadRowAuthorizer(COL_DATASOURCE.index);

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
  public SystemTableTargetNodes getTargetNodes()
  {
    return SystemTableTargetNodes.LEADER_ONLY;
  }

  @Override
  public RowSignature getRowSignature()
  {
    return ROW_SIGNATURE;
  }

  /**
   * Shows each supervisor only to callers with {@code DATASOURCE READ} on its {@code datasource}, as the SQL
   * interpreter does. A supervisor without a datasource is hidden from every caller.
   */
  @Override
  public SystemTableRowAuthorizer getRowAuthorizer()
  {
    return ROW_AUTHORIZER;
  }

  @Override
  public Set<String> getAuthorizationColumns()
  {
    return AUTHORIZATION_COLUMNS;
  }

  /**
   * The row authorizer shows only the supervisors of datasources the caller can read.
   */
  @Override
  public boolean hasRowLevelAuthorization()
  {
    return true;
  }
}
