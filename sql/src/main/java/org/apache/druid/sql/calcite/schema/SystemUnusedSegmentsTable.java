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

package org.apache.druid.sql.calcite.schema;

import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.TranslatableTable;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.segment.UnusedSegmentsTableDescriptor;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.table.RowSignatures;

import javax.annotation.Nullable;

/**
 * {@code sys.unused_segments}: the segments of the metadata store that are marked unused,
 * read from a Coordinator on each query.
 * Only the Druid engine serves it, so the native SQL engine always plans it with the Druid engine,
 * whatever {@link QueryContextParameters#USE_DRUID_ENGINE_FOR_SYSTEM_TABLES} says.
 */
public class SystemUnusedSegmentsTable extends AbstractTable
    implements SystemTableDataSourceTable, ScannableTable, TranslatableTable
{
  private final boolean enableDruidEngineForSystemTables;

  public SystemUnusedSegmentsTable(final boolean enableDruidEngineForSystemTables)
  {
    this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
  }

  @Override
  public RelDataType getRowType(final RelDataTypeFactory typeFactory)
  {
    return RowSignatures.toRelDataType(
        UnusedSegmentsTableDescriptor.ROW_SIGNATURE,
        typeFactory,
        UnusedSegmentsTableDescriptor.TIMESTAMP_COLUMNS
    );
  }

  @Override
  public Schema.TableType getJdbcTableType()
  {
    return Schema.TableType.SYSTEM_TABLE;
  }

  @Nullable
  @Override
  public UnusedSegmentsDataSourceTable asDataSourceTable()
  {
    return enableDruidEngineForSystemTables ? new UnusedSegmentsDataSourceTable() : null;
  }

  @Override
  public boolean isDruidEngineOnly()
  {
    return true;
  }

  /**
   * Fails unless the Druid engine can serve this table,
   * which {@link SystemSchema#canUseSystemTableDataSource} decides from the {@link PlannerContext} of the query.
   */
  @Override
  public RelNode toRel(final RelOptTable.ToRelContext context, final RelOptTable table)
  {
    final PlannerContext plannerContext = context.getCluster().getPlanner().getContext().unwrap(PlannerContext.class);
    if (plannerContext == null || !SystemSchema.canUseSystemTableDataSource(table, plannerContext)) {
      throw druidEngineRequiredException();
    }
    return LogicalTableScan.create(context.getCluster(), table, context.getTableHints());
  }

  /**
   * Always fails: the Broker's SQL interpreter can't serve this table.
   * A query reaches this when it also reads a system table that only the SQL interpreter serves.
   */
  @Override
  public Enumerable<Object[]> scan(final DataContext root)
  {
    throw druidEngineRequiredException();
  }

  /**
   * Returns the error for a query on this table that the Druid engine can't serve.
   */
  public static DruidException druidEngineRequiredException()
  {
    return InvalidInput.exception(
        """
        %s.%s can only be queried with the Druid engine: use the native SQL engine, and don't combine it in one query \
        with system tables that the Druid engine doesn't serve unless the query context parameter %s is true. \
        The Druid engine must also be enabled with %s on all services.""",
        NamedSystemSchema.NAME,
        UnusedSegmentsTableDescriptor.TABLE_NAME,
        QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES.getName(),
        SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY
    );
  }
}
