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

import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.schema.Schema;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SystemSchemaDataSourceTableTest
{
  /**
   * The segment, server segment and supervisor tables offer a native datasource only when the Druid engine is enabled for
   * system tables.
   */
  @Test
  public void testSystemTablesOfferDataSourceOnlyWhenEnabled()
  {
    Assertions.assertNull(new SystemSchema.SegmentsTable(null, null, null, null, null, false).asDataSourceTable());
    Assertions.assertInstanceOf(
        SegmentsDataSourceTable.class,
        new SystemSchema.SegmentsTable(null, null, null, null, null, true).asDataSourceTable()
    );
    Assertions.assertNull(new SystemSchema.ServerSegmentsTable(null, null, null, false).asDataSourceTable());
    Assertions.assertInstanceOf(
        ServerSegmentsDataSourceTable.class,
        new SystemSchema.ServerSegmentsTable(null, null, null, true).asDataSourceTable()
    );
    Assertions.assertNull(new SystemSchema.SupervisorsTable(null, null, null, false).asDataSourceTable());
    final DruidTable supervisors = new SystemSchema.SupervisorsTable(null, null, null, true).asDataSourceTable();
    Assertions.assertInstanceOf(SupervisorsDataSourceTable.class, supervisors);
    Assertions.assertEquals("supervisors", ((SystemTableDataSource) supervisors.getDataSource()).getTable());
  }

  /**
   * {@code sys.servers} offers a native datasource only when the Druid engine is enabled for system tables.
   */
  @Test
  public void testServersTableOffersDataSourceOnlyWhenEnabled()
  {
    Assertions.assertNull(serversTable(false).asDataSourceTable());
    Assertions.assertInstanceOf(ServersDataSourceTable.class, serversTable(true).asDataSourceTable());
  }

  /**
   * The query context parameters table offers a native datasource only when the Druid engine is enabled for system
   * tables.
   */
  @Test
  public void testQueryContextParametersTableOffersDataSourceOnlyWhenEnabled()
  {
    Assertions.assertNull(
        new SystemQueryContextParametersTable(null, null, null, null, null, false).asDataSourceTable()
    );
    Assertions.assertInstanceOf(
        QueryContextParametersDataSourceTable.class,
        new SystemQueryContextParametersTable(null, null, null, null, null, true).asDataSourceTable()
    );
  }

  /**
   * {@code sys.tasks} offers a native datasource only when the Druid engine is enabled for system tables.
   */
  @Test
  public void testTasksTableOffersDataSourceOnlyWhenEnabled()
  {
    Assertions.assertNull(new SystemSchema.TasksTable(null, null, null, false).asDataSourceTable());
    Assertions.assertInstanceOf(
        TasksDataSourceTable.class,
        new SystemSchema.TasksTable(null, null, null, true).asDataSourceTable()
    );
  }

  /**
   * {@code sys.threads} is read only through its native datasource,
   * which it offers only when the Druid engine is enabled for system tables.
   */
  @Test
  public void testThreadsTable()
  {
    final ThreadsDataSourceTable threads = new ThreadsDataSourceTable();
    Assertions.assertEquals(
        "threads",
        ((SystemTableDataSource) threads.getDataSource()).getTable()
    );
    Assertions.assertFalse(threads.isJoinable());
    Assertions.assertFalse(threads.isBroadcast());
    Assertions.assertEquals(Schema.TableType.SYSTEM_TABLE, threads.getJdbcTableType());

    final SystemThreadsTable systemThreads = new SystemThreadsTable(true);
    Assertions.assertInstanceOf(ThreadsDataSourceTable.class, systemThreads.asDataSourceTable());
    Assertions.assertNull(new SystemThreadsTable(false).asDataSourceTable());
  }

  /**
   * A system table is read through its native datasource only when the flag is on, the engine is the native engine,
   * and the table has a native datasource.
   * Each case turns off one of these conditions.
   * The mocks are stubs, so the test doesn't depend on the order in which the conditions are checked.
   */
  @Test
  public void testSystemSchemaSelectsNativeTablesOnlyWhenEnabledForNativeEngine()
  {
    final RelOptTable nativeTable = EasyMock.createMock(RelOptTable.class);
    final RelOptTable bindableOnlyTable = EasyMock.createMock(RelOptTable.class);
    final SqlEngine nativeEngine = EasyMock.createMock(SqlEngine.class);
    final SqlEngine bindableEngine = EasyMock.createMock(SqlEngine.class);
    final PlannerContext disabledContext = EasyMock.createMock(PlannerContext.class);
    final PlannerContext bindableContext = EasyMock.createMock(PlannerContext.class);
    final PlannerContext enabledContext = EasyMock.createMock(PlannerContext.class);
    EasyMock.expect(nativeEngine.name()).andReturn(NativeSqlEngine.NAME).anyTimes();
    EasyMock.expect(bindableEngine.name()).andReturn("bindable").anyTimes();
    EasyMock.expect(disabledContext.useDruidEngineForSystemTables()).andReturn(false).anyTimes();
    EasyMock.expect(disabledContext.getEngine()).andReturn(nativeEngine).anyTimes();
    EasyMock.expect(bindableContext.useDruidEngineForSystemTables()).andReturn(true).anyTimes();
    EasyMock.expect(bindableContext.getEngine()).andReturn(bindableEngine).anyTimes();
    EasyMock.expect(enabledContext.useDruidEngineForSystemTables()).andReturn(true).anyTimes();
    EasyMock.expect(enabledContext.getEngine()).andReturn(nativeEngine).anyTimes();
    EasyMock.expect(nativeTable.unwrap(SystemTableDataSourceTable.class))
            .andReturn(ServerPropertiesDataSourceTable::new)
            .anyTimes();
    EasyMock.expect(bindableOnlyTable.unwrap(SystemTableDataSourceTable.class)).andReturn(null).anyTimes();
    EasyMock.replay(
        nativeTable,
        bindableOnlyTable,
        nativeEngine,
        bindableEngine,
        disabledContext,
        bindableContext,
        enabledContext
    );

    Assertions.assertFalse(SystemSchema.canUseSystemTableDataSource(nativeTable, disabledContext));
    Assertions.assertFalse(SystemSchema.canUseSystemTableDataSource(nativeTable, bindableContext));
    Assertions.assertFalse(SystemSchema.canUseSystemTableDataSource(bindableOnlyTable, enabledContext));
    Assertions.assertTrue(SystemSchema.canUseSystemTableDataSource(nativeTable, enabledContext));
  }

  private static SystemSchema.ServersTable serversTable(final boolean enableDruidEngineForSystemTables)
  {
    return new SystemSchema.ServersTable(null, null, null, null, null, null, null, enableDruidEngineForSystemTables);
  }
}
