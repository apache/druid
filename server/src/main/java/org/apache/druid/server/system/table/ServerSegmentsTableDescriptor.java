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
 * Descriptor for the native {@code sys.server_segments} table.
 */
public class ServerSegmentsTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "server_segments";

  public static final SystemTableColumn COL_SERVER = new SystemTableColumn("server", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_SEGMENT_ID = new SystemTableColumn("segment_id", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_DATASOURCE = new SystemTableColumn("datasource", ColumnType.STRING, 2);

  public static final RowSignature ROW_SIGNATURE =
      SystemTableColumn.toRowSignature(COL_SERVER, COL_SEGMENT_ID, COL_DATASOURCE);

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.BROKER);
  /**
   * Rows are authorized by their datasource.
   */
  private static final Set<String> AUTHORIZATION_COLUMNS = Set.of(COL_DATASOURCE.name);
  private static final SystemTableRowAuthorizer DATASOURCE_READ_ROW_AUTHORIZER =
      SystemTableAuthorization.dataSourceReadRowAuthorizer(COL_DATASOURCE.index);

  /**
   * Same as SQL {@code sys.server_segments}: the table requires {@code STATE READ}, and each row requires
   * {@code DATASOURCE READ} on the segment's datasource.
   */
  private static final SystemTableRowAuthorizer ROW_AUTHORIZER = (authenticationResult, authorizerMapper) -> {
    SystemTableAuthorization.authorizeStateRead(authenticationResult, authorizerMapper);
    return DATASOURCE_READ_ROW_AUTHORIZER.authorize(authenticationResult, authorizerMapper);
  };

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
  public boolean isLocalOnly()
  {
    return true;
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
  public Set<String> getAuthorizationColumns()
  {
    return AUTHORIZATION_COLUMNS;
  }
}
