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
 * Descriptor for the native {@code sys.segments} table.
 */
public class SegmentsTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "segments";

  public static final SystemTableColumn COL_SEGMENT_ID = new SystemTableColumn("segment_id", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_DATASOURCE = new SystemTableColumn("datasource", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_START = new SystemTableColumn("start", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_END = new SystemTableColumn("end", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_SIZE = new SystemTableColumn("size", ColumnType.LONG, 4);
  public static final SystemTableColumn COL_VERSION = new SystemTableColumn("version", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_PARTITION_NUM = new SystemTableColumn("partition_num", ColumnType.LONG, 6);
  public static final SystemTableColumn COL_NUM_REPLICAS = new SystemTableColumn("num_replicas", ColumnType.LONG, 7);
  public static final SystemTableColumn COL_NUM_ROWS = new SystemTableColumn("num_rows", ColumnType.LONG, 8);
  public static final SystemTableColumn COL_IS_ACTIVE = new SystemTableColumn("is_active", ColumnType.LONG, 9);
  public static final SystemTableColumn COL_IS_PUBLISHED = new SystemTableColumn("is_published", ColumnType.LONG, 10);
  public static final SystemTableColumn COL_IS_AVAILABLE = new SystemTableColumn("is_available", ColumnType.LONG, 11);
  public static final SystemTableColumn COL_IS_REALTIME = new SystemTableColumn("is_realtime", ColumnType.LONG, 12);
  public static final SystemTableColumn COL_IS_OVERSHADOWED =
      new SystemTableColumn("is_overshadowed", ColumnType.LONG, 13);
  public static final SystemTableColumn COL_SHARD_SPEC = new SystemTableColumn("shard_spec", ColumnType.STRING, 14);
  public static final SystemTableColumn COL_DIMENSIONS = new SystemTableColumn("dimensions", ColumnType.STRING, 15);
  public static final SystemTableColumn COL_METRICS = new SystemTableColumn("metrics", ColumnType.STRING, 16);
  public static final SystemTableColumn COL_PROJECTIONS = new SystemTableColumn("projections", ColumnType.STRING, 17);
  public static final SystemTableColumn COL_LAST_COMPACTION_STATE =
      new SystemTableColumn("last_compaction_state", ColumnType.STRING, 18);
  public static final SystemTableColumn COL_REPLICATION_FACTOR =
      new SystemTableColumn("replication_factor", ColumnType.LONG, 19);
  public static final SystemTableColumn COL_BINARY_VERSION =
      new SystemTableColumn("binary_version", ColumnType.LONG, 20);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_SEGMENT_ID,
      COL_DATASOURCE,
      COL_START,
      COL_END,
      COL_SIZE,
      COL_VERSION,
      COL_PARTITION_NUM,
      COL_NUM_REPLICAS,
      COL_NUM_ROWS,
      COL_IS_ACTIVE,
      COL_IS_PUBLISHED,
      COL_IS_AVAILABLE,
      COL_IS_REALTIME,
      COL_IS_OVERSHADOWED,
      COL_SHARD_SPEC,
      COL_DIMENSIONS,
      COL_METRICS,
      COL_PROJECTIONS,
      COL_LAST_COMPACTION_STATE,
      COL_REPLICATION_FACTOR,
      COL_BINARY_VERSION
  );

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.BROKER);
  /**
   * Rows are authorized by their datasource.
   */
  private static final Set<String> AUTHORIZATION_COLUMNS = Set.of(COL_DATASOURCE.name);
  /**
   * Same as SQL {@code sys.segments}: each row requires {@code DATASOURCE READ} on the segment's datasource.
   */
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
