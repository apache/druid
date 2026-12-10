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

package org.apache.druid.testing.embedded.query.sys.querycontextparameters;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.http.client.CredentialedHttpClient;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.auth.BasicCredentials;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.auth.EmbeddedBasicAuthResource;
import org.apache.druid.testing.embedded.auth.HttpUtil;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * {@code sys.query_context_parameters} on the Druid engine, with SQL and native queries, as users with given
 * permissions.
 * Every user may read the table, but only users with CONFIG READ see the effective defaults of the Broker.
 */
public class NativeSysQueryContextParametersTest extends EmbeddedClusterTestBase
{
  private static final String TABLE_NAME = QueryContextParametersTableDescriptor.TABLE_NAME;
  private static final String PASSWORD = "helloworld";
  private static final String PRIORITY_SQL =
      "SELECT effective_value, effective_source FROM sys.query_context_parameters WHERE name = 'priority'";
  private static final String EFFECTIVE_DEFAULTS_SQL =
      "SELECT COUNT(*), COUNT(effective_value), COUNT(*) FILTER (WHERE effective_source = 'UNAUTHORIZED') "
      + "FROM sys.query_context_parameters";

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedBroker broker = new EmbeddedBroker()
      .addProperty("druid.query.default.context.priority", "7");

  private HttpClient adminClient;
  private HttpClient configReader;
  private HttpClient noPermissionUser;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .addResource(new EmbeddedBasicAuthResource())
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .addServer(coordinator)
                               .addServer(broker);
  }

  @BeforeAll
  public void setupUsers()
  {
    adminClient = client(EmbeddedBasicAuthResource.ADMIN_USER, EmbeddedBasicAuthResource.ADMIN_PASSWORD);
    configReader = createUser(
        "configReader",
        List.of(new ResourceAction(new Resource("CONFIG", ResourceType.CONFIG), Action.READ))
    );
    noPermissionUser = createUser("noPermissionUser", List.of());
  }

  /**
   * The Druid engine returns the same rows, with every column, as the Bindable implementation, array columns
   * included.
   * The Druid engine returns arrays as JSON strings unless {@code sqlStringifyArrays} is false, as it does for every
   * table, while the Bindable implementation always returns them as arrays.
   * So the rows are compared as JSON, with arrays returned as arrays.
   */
  @Test
  public void testDruidEngineMatchesBindable()
  {
    final String sql = "SELECT * FROM sys.query_context_parameters ORDER BY name";
    final String plan = sql(adminClient, "EXPLAIN PLAN FOR " + sql, true);
    Assertions.assertTrue(plan.contains("systemTable"), plan);

    final String druidEngineRows = jsonSql(sql, true);
    final String bindableRows = jsonSql(sql, false);

    Assertions.assertTrue(druidEngineRows.contains("\"vectorize\""), druidEngineRows);
    Assertions.assertEquals(bindableRows, druidEngineRows);
  }

  /**
   * A filter on an array column, and an ORDER BY, run on the Druid engine.
   * {@code vectorize} applies to the native engine only, and the other two to every engine.
   */
  @Test
  public void testArrayFilterAndOrderBy()
  {
    final String sql = """
        SELECT name FROM sys.query_context_parameters
        WHERE ARRAY_CONTAINS(engines, 'DART')
          AND name IN ('vectorize', 'sqlFinalizeOuterSketches', 'useNativeQueryExplain')
        ORDER BY name DESC
        """;
    Assertions.assertEquals("useNativeQueryExplain\nsqlFinalizeOuterSketches", sql(adminClient, sql, true));
  }

  /**
   * A user with CONFIG READ sees the effective defaults of the Broker that runs the query.
   */
  @Test
  public void testEffectiveDefaultsShownWithConfigRead()
  {
    Assertions.assertEquals("7,DEFAULT_CONTEXT_PROPERTY", sql(configReader, PRIORITY_SQL, true));
    Assertions.assertEquals("7,DEFAULT_CONTEXT_PROPERTY", sql(configReader, PRIORITY_SQL, false));
    Assertions.assertTrue(nativeScan(configReader).contains("DEFAULT_CONTEXT_PROPERTY"));
  }

  /**
   * A user without CONFIG READ reads every parameter, but no effective default, with SQL on either engine or with a
   * native query.
   */
  @Test
  public void testEffectiveDefaultsHiddenWithoutConfigRead()
  {
    final String count = sql(adminClient, "SELECT COUNT(*) FROM sys.query_context_parameters", true);
    final String expected = count + ",0," + count;
    Assertions.assertEquals(expected, sql(noPermissionUser, EFFECTIVE_DEFAULTS_SQL, true));
    Assertions.assertEquals(expected, sql(noPermissionUser, EFFECTIVE_DEFAULTS_SQL, false));
    // Filters run on the masked values, so they can't find rows by their effective defaults.
    final String configuredSql =
        "SELECT COUNT(*) FROM sys.query_context_parameters WHERE effective_source = 'DEFAULT_CONTEXT_PROPERTY'";
    Assertions.assertEquals("1", sql(adminClient, configuredSql, true));
    Assertions.assertEquals("0", sql(noPermissionUser, configuredSql, true));

    final String rows = nativeScan(noPermissionUser);
    Assertions.assertTrue(rows.contains("UNAUTHORIZED"), rows);
    Assertions.assertFalse(rows.contains("DEFAULT_CONTEXT_PROPERTY"), rows);
  }

  /**
   * Sends SQL to the Broker, on the Druid engine or the Broker's SQL interpreter, and returns the CSV rows.
   */
  private String sql(final HttpClient client, final String sql, final boolean useDruidEngine)
  {
    return sql(
        client,
        sql,
        QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, useDruidEngine),
        "csv"
    );
  }

  /**
   * Sends SQL to the Broker as the admin, and returns the rows as JSON arrays, with array values as arrays.
   */
  private String jsonSql(final String sql, final boolean useDruidEngine)
  {
    return sql(
        adminClient,
        sql,
        QueryContext.ofMap(
            QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
            useDruidEngine,
            QueryContextParameters.SQL_STRINGIFY_ARRAYS,
            false
        ),
        "array"
    );
  }

  private String sql(
      final HttpClient client,
      final String sql,
      final Map<String, Object> context,
      final String resultFormat
  )
  {
    final Map<String, Object> request = Map.of("query", sql, "context", context, "resultFormat", resultFormat);
    return HttpUtil.makeRequest(
        client,
        HttpMethod.POST,
        getServerUrl(broker) + "/druid/v2/sql",
        request,
        HttpResponseStatus.OK
    ).getContent().trim();
  }

  /**
   * Sends a native Scan of the {@code priority} row to the Broker, and returns the response.
   */
  private String nativeScan(final HttpClient client)
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(new SystemTableDataSource(TABLE_NAME))
                                  .eternityInterval()
                                  .filters(new EqualityFilter("name", ColumnType.STRING, "priority", null))
                                  .columns("name", "effective_value", "effective_source")
                                  .build();
    return HttpUtil.makeRequest(
        client,
        HttpMethod.POST,
        getServerUrl(broker) + "/druid/v2/",
        query,
        HttpResponseStatus.OK
    ).getContent();
  }

  private HttpClient createUser(final String user, final List<ResourceAction> permissions)
  {
    EmbeddedBasicAuthResource.createUserWithPermissions(
        adminClient,
        coordinator,
        user,
        PASSWORD,
        user + "Role",
        permissions
    );
    return client(user, PASSWORD);
  }

  private HttpClient client(final String user, final String password)
  {
    return new CredentialedHttpClient(new BasicCredentials(user, password), broker.bindings().globalHttpClient());
  }
}
