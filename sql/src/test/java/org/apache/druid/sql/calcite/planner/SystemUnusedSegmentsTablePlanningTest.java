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


package org.apache.druid.sql.calcite.planner;

import com.google.common.collect.ImmutableSet;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.sql.SqlQueryPlus;
import org.apache.druid.sql.SqlStatementFactory;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.schema.DruidSchemaCatalogProvider;
import org.apache.druid.sql.calcite.schema.DruidSchemaProvider;
import org.apache.druid.sql.calcite.schema.NoopDruidSchemaManager;
import org.apache.druid.sql.calcite.schema.SystemSchemaProvider;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.calcite.util.TestTimelineServerView;
import org.apache.druid.sql.hook.DruidHookDispatcher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Tests that {@code sys.unused_segments} is always planned on the Druid engine,
 * whatever {@code useDruidEngineForSystemTables} says,
 * and fails with an explanation where the Druid engine can't serve it.
 */
@ParameterizedClass(name = "plannerStrategy={0}")
@EnumSource(QueryContexts.PlannerStrategy.class)
public class SystemUnusedSegmentsTablePlanningTest
{
  private static final AuthenticationResult AUTH_RESULT = CalciteTests.SUPER_USER_AUTH_RESULT;
  private static final String DRUID_ENGINE_REQUIRED_MESSAGE =
      """
      sys.unused_segments can only be queried with the Druid engine: use the native SQL engine, and don't combine it \
      in one query with system tables that the Druid engine doesn't serve unless the query context parameter \
      useDruidEngineForSystemTables is true. The Druid engine must also be enabled with \
      druid.query.enableDruidEngineForSystemTables on all services.""";

  @TempDir
  static File tempDir;

  private static Closer closer;
  private static QueryRunnerFactoryConglomerate conglomerate;
  private static SpecificSegmentsQuerySegmentWalker walker;

  @Parameter
  private QueryContexts.PlannerStrategy plannerStrategy;

  @BeforeAll
  public static void setUpClass()
  {
    closer = Closer.create();
    conglomerate = QueryStackTests.createQueryRunnerFactoryConglomerate(closer);
    walker = closer.register(CalciteTests.createMockWalker(conglomerate, tempDir));
  }

  @AfterAll
  public static void tearDownClass() throws IOException
  {
    closer.close();
  }

  /**
   * The table is read from a system-table datasource even when the query doesn't ask for the Druid engine.
   */
  @Test
  public void testPlansOnDruidEngineWithoutContextParameter()
  {
    for (final Map<String, Object> context : List.of(
        Map.<String, Object>of(),
        QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, false)
    )) {
      final String plan = explain(
          """
          SELECT segment_id, used_status_last_updated
          FROM sys.unused_segments
          WHERE datasource = 'wiki'
          LIMIT 10
          """,
          context,
          true
      );
      assertReadsSystemTableDataSource(plan);
    }
  }

  /**
   * Planning a query to run it, rather than to explain it, also checks that its datasources match its resource actions.
   * The table has no resource action, since its rows are authorized instead.
   */
  @Test
  public void testPassesAuthorizationSanityCheck()
  {
    for (final String sql : List.of(
        "SELECT COUNT(*) FROM sys.unused_segments",
        "SELECT dim1 FROM foo WHERE dim1 IN (SELECT datasource FROM sys.unused_segments)",
        "SELECT datasource FROM sys.unused_segments WHERE datasource IN (SELECT datasource FROM sys.unused_segments)"
    )) {
      Assertions.assertDoesNotThrow(
          () -> statementFactory(true)
              .directStatement(SqlQueryPlus.builder(sql).queryContext(QueryContext.empty()).auth(AUTH_RESULT).build())
              .plan(),
          sql
      );
    }
  }

  /**
   * The time columns are timestamps in SQL, so queries use time functions on them without parsing them first.
   */
  @Test
  public void testTimeColumnsAreTimestamps()
  {
    final String plan = explain(
        """
        SELECT
          TIME_FLOOR(used_status_last_updated, 'PT1H'),
          MIN(created_date),
          COUNT(*) FILTER (WHERE used_status_last_updated > TIMESTAMPADD(DAY, 1, created_date))
        FROM sys.unused_segments
        GROUP BY 1
        """,
        Map.of(),
        true
    );
    assertReadsSystemTableDataSource(plan);
  }

  /**
   * Comparisons of a time column with a timestamp, or with a string that is implicitly cast to one,
   * are planned as filters on its milliseconds, which the Coordinator sends to the metadata store.
   */
  @Test
  public void testTimeFiltersAreRangesOfMillis()
  {
    for (final String condition : List.of(
        "used_status_last_updated >= TIMESTAMP '2026-12-14'",
        "used_status_last_updated >= '2026-12-14'",
        "used_status_last_updated >= TIMESTAMP '2026-12-15' - INTERVAL '1' DAY"
    )) {
      final String plan = explain("SELECT segment_id FROM sys.unused_segments WHERE " + condition, Map.of(), true);
      assertReadsSystemTableDataSource(plan);
      if (plannerStrategy == QueryContexts.PlannerStrategy.COUPLED) {
        final String filter = StringUtils.format(
            "{\"type\":\"range\",\"column\":\"used_status_last_updated\",\"matchValueType\":\"LONG\",\"lower\":%d}",
            DateTimes.of("2026-12-14").getMillis()
        );
        Assertions.assertTrue(plan.contains(filter), plan);
      }
    }
  }

  /**
   * Without the Druid engine for system tables, the table can't be served at all.
   */
  @Test
  public void testFailsWhenDruidEngineIsDisabled()
  {
    DruidExceptionMatcher.invalidInput().expectMessageIs(DRUID_ENGINE_REQUIRED_MESSAGE).assertThrowsAndMatches(
        () -> explain("SELECT segment_id FROM sys.unused_segments", Map.of(), false)
    );
  }

  /**
   * A query that also reads a table only the Broker's SQL interpreter serves runs on that interpreter,
   * which can't read this table.
   */
  @Test
  public void testFailsWithInterpreterOnlyTable()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> execute(
            """
            SELECT s.server, u.segment_id
            FROM sys.servers s
            CROSS JOIN sys.unused_segments u
            """,
            Map.of(),
            true
        )
    );
    Assertions.assertEquals(DRUID_ENGINE_REQUIRED_MESSAGE, e.getMessage());
  }

  /**
   * Asserts that the plan reads the table on the Druid engine.
   * The coupled planner explains the native query, which reads a system-table datasource.
   * The decoupled planner explains its Druid logical plan, whose scan of the table the Druid engine runs.
   */
  private void assertReadsSystemTableDataSource(final String plan)
  {
    if (plannerStrategy == QueryContexts.PlannerStrategy.COUPLED) {
      Assertions.assertTrue(plan.contains("{\"type\":\"systemTable\",\"table\":\"unused_segments\""), plan);
    } else {
      Assertions.assertTrue(plan.contains("DruidTableScan(table=[[sys, unused_segments]]"), plan);
    }
  }

  private String explain(final String sql, final Map<String, Object> context, final boolean enableDruidEngine)
  {
    final List<Object[]> rows = execute("EXPLAIN PLAN FOR " + sql, context, enableDruidEngine);
    return String.valueOf(rows.get(0)[0]);
  }

  private List<Object[]> execute(final String sql, final Map<String, Object> context, final boolean enableDruidEngine)
  {
    return statementFactory(enableDruidEngine)
        .directStatement(SqlQueryPlus.builder(sql).queryContext(QueryContext.of(context)).auth(AUTH_RESULT).build())
        .execute()
        .getResults()
        .toList();
  }

  private SqlStatementFactory statementFactory(final boolean enableDruidEngine)
  {
    final Properties properties = new Properties();
    properties.setProperty(
        SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY,
        String.valueOf(enableDruidEngine)
    );
    final PlannerConfig plannerConfig = new PlannerConfig().toBuilder()
                                                           .nativeQuerySqlPlanningMode(plannerStrategy)
                                                           .build();
    final TestTimelineServerView timelineServerView = new TestTimelineServerView(walker.getSegments());
    final DruidSchemaProvider druidSchemaProvider = QueryFrameworkUtils.createMockSchemaProvider(
        CalciteTests.INJECTOR,
        conglomerate,
        walker,
        new NoopDruidSchemaManager(),
        plannerConfig,
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        CatalogResolver.NULL_RESOLVER,
        timelineServerView
    );
    final SystemSchemaProvider systemSchemaProvider = CalciteTests.createMockSystemSchemaProvider(
        druidSchemaProvider.getSegmentMetadataCache(),
        timelineServerView,
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        plannerConfig,
        properties
    );
    final DruidOperatorTable operatorTable = CalciteTests.createOperatorTable();
    final DruidSchemaCatalogProvider rootSchemaProvider = QueryFrameworkUtils.createMockRootSchemaProvider(
        null,
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        druidSchemaProvider,
        systemSchemaProvider,
        QueryFrameworkUtils.createMockLookupSchema(CalciteTests.INJECTOR),
        operatorTable,
        plannerConfig
    );
    final PlannerFactory plannerFactory = new PlannerFactory(
        rootSchemaProvider,
        operatorTable,
        CalciteTests.createExprMacroTable(),
        plannerConfig,
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        CalciteTests.getJsonMapper(),
        CalciteTests.DRUID_SCHEMA_NAME,
        new CalciteRulesManager(ImmutableSet.of()),
        CalciteTests.createJoinableFactoryWrapper(),
        CatalogResolver.NULL_RESOLVER,
        new AuthConfig(),
        NoopPolicyEnforcer.instance(),
        new DruidHookDispatcher()
    );
    final SqlEngine engine = CalciteTests.createMockSqlEngine(walker, conglomerate);
    return QueryFrameworkUtils.createSqlStatementFactory(engine, plannerFactory);
  }
}
