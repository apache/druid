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
 * Descriptor for the native {@code sys.servers} table.
 */
public class ServersTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "servers";
  public static final SystemTableColumn COL_SERVER = new SystemTableColumn("server", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_HOST = new SystemTableColumn("host", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_PLAINTEXT_PORT =
      new SystemTableColumn("plaintext_port", ColumnType.LONG, 2);
  public static final SystemTableColumn COL_TLS_PORT = new SystemTableColumn("tls_port", ColumnType.LONG, 3);
  public static final SystemTableColumn COL_SERVER_TYPE = new SystemTableColumn("server_type", ColumnType.STRING, 4);
  public static final SystemTableColumn COL_TIER = new SystemTableColumn("tier", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_CURR_SIZE = new SystemTableColumn("curr_size", ColumnType.LONG, 6);
  public static final SystemTableColumn COL_MAX_SIZE = new SystemTableColumn("max_size", ColumnType.LONG, 7);
  public static final SystemTableColumn COL_STORAGE_SIZE = new SystemTableColumn("storage_size", ColumnType.LONG, 8);
  public static final SystemTableColumn COL_IS_LEADER = new SystemTableColumn("is_leader", ColumnType.LONG, 9);
  public static final SystemTableColumn COL_START_TIME = new SystemTableColumn("start_time", ColumnType.STRING, 10);
  public static final SystemTableColumn COL_VERSION = new SystemTableColumn("version", ColumnType.STRING, 11);
  public static final SystemTableColumn COL_BUILD_REVISION =
      new SystemTableColumn("build_revision", ColumnType.STRING, 12);
  public static final SystemTableColumn COL_LABELS = new SystemTableColumn("labels", ColumnType.STRING, 13);
  public static final SystemTableColumn COL_AVAILABLE_PROCESSORS =
      new SystemTableColumn("available_processors", ColumnType.LONG, 14);
  public static final SystemTableColumn COL_TOTAL_MEMORY = new SystemTableColumn("total_memory", ColumnType.LONG, 15);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_SERVER,
      COL_HOST,
      COL_PLAINTEXT_PORT,
      COL_TLS_PORT,
      COL_SERVER_TYPE,
      COL_TIER,
      COL_CURR_SIZE,
      COL_MAX_SIZE,
      COL_STORAGE_SIZE,
      COL_IS_LEADER,
      COL_START_TIME,
      COL_VERSION,
      COL_BUILD_REVISION,
      COL_LABELS,
      COL_AVAILABLE_PROCESSORS,
      COL_TOTAL_MEMORY
  );

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.BROKER);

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
    return SystemTableAuthorization.STATE_READ_ROW_AUTHORIZER;
  }
}
