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

package org.apache.druid.server.system.table.task;

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.system.table.SystemTableAuthorization;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.apache.druid.server.system.table.SystemTableTargetNodes;

import java.util.Set;

/**
 * Descriptor for the native {@code sys.tasks} table, served by the leader Overlord.
 */
public class TaskTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "tasks";

  public static final SystemTableColumn COL_TASK_ID = new SystemTableColumn("task_id", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_GROUP_ID = new SystemTableColumn("group_id", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_TYPE = new SystemTableColumn("type", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_DATASOURCE = new SystemTableColumn("datasource", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_CREATED_TIME = new SystemTableColumn("created_time", ColumnType.STRING, 4);
  public static final SystemTableColumn COL_QUEUE_INSERTION_TIME = new SystemTableColumn("queue_insertion_time", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_STATUS = new SystemTableColumn("status", ColumnType.STRING, 6);
  public static final SystemTableColumn COL_RUNNER_STATUS = new SystemTableColumn("runner_status", ColumnType.STRING, 7);
  public static final SystemTableColumn COL_DURATION = new SystemTableColumn("duration", ColumnType.LONG, 8);
  public static final SystemTableColumn COL_LOCATION = new SystemTableColumn("location", ColumnType.STRING, 9);
  public static final SystemTableColumn COL_HOST = new SystemTableColumn("host", ColumnType.STRING, 10);
  public static final SystemTableColumn COL_PLAINTEXT_PORT = new SystemTableColumn("plaintext_port", ColumnType.LONG, 11);
  public static final SystemTableColumn COL_TLS_PORT = new SystemTableColumn("tls_port", ColumnType.LONG, 12);
  public static final SystemTableColumn COL_ERROR_MSG = new SystemTableColumn("error_msg", ColumnType.STRING, 13);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_TASK_ID,
      COL_GROUP_ID,
      COL_TYPE,
      COL_DATASOURCE,
      COL_CREATED_TIME,
      COL_QUEUE_INSERTION_TIME,
      COL_STATUS,
      COL_RUNNER_STATUS,
      COL_DURATION,
      COL_LOCATION,
      COL_HOST,
      COL_PLAINTEXT_PORT,
      COL_TLS_PORT,
      COL_ERROR_MSG
  );

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.OVERLORD);
  private static final SystemTableRowAuthorizer ROW_AUTHORIZER =
      SystemTableAuthorization.dataSourceReadRowAuthorizer(COL_DATASOURCE.index);
  private static final Set<String> AUTHORIZATION_COLUMNS = Set.of(COL_DATASOURCE.name);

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

  @Override
  public SystemTableRowAuthorizer getRowAuthorizer()
  {
    return ROW_AUTHORIZER;
  }

  /**
   * The row authorizer reads each task's datasource.
   */
  @Override
  public Set<String> getAuthorizationColumns()
  {
    return AUTHORIZATION_COLUMNS;
  }

  /**
   * The row authorizer shows only the tasks of datasources the caller can read.
   */
  @Override
  public boolean hasRowLevelAuthorization()
  {
    return true;
  }
}
