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

package org.apache.druid.testing.embedded.query.sys.supervisors;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.indexing.overlord.supervisor.NoopSupervisorSpec;
import org.apache.druid.java.util.http.client.CredentialedHttpClient;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.auth.BasicCredentials;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.auth.EmbeddedBasicAuthResource;
import org.apache.druid.testing.embedded.auth.HttpUtil;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Authorization of {@code sys.supervisors} on the Druid engine, with SQL and native queries, as users with given
 * permissions.
 * The cluster has a Broker with basic authentication and the Druid engine enabled for system tables.
 * It runs with the default authorization, without {@code druid.auth.authorizeSystemTablesDirectly}, so system tables
 * have no table-level check and every caller reads the table.
 * {@code sys.supervisors} needs no STATE READ: a caller sees only the supervisors of datasources it may read, as with
 * the SQL interpreter.
 * The table-level SYSTEM_TABLE READ check is shared by all system tables and covered by the sys.segments auth tests.
 */
public class NativeSysSupervisorsAuthTest extends EmbeddedClusterTestBase
{
  private static final String READABLE_DATASOURCE = "auth_sys_supervisors_readable";
  private static final String HIDDEN_DATASOURCE = "auth_sys_supervisors_hidden";
  private static final String READABLE_SUPERVISOR = "auth_sys_supervisors_readable_supervisor";
  private static final String HIDDEN_SUPERVISOR = "auth_sys_supervisors_hidden_supervisor";
  private static final ResourceAction READ_READABLE_DATASOURCE =
      new ResourceAction(new Resource(READABLE_DATASOURCE, ResourceType.DATASOURCE), Action.READ);
  private static final String DATASOURCES_SQL = """
      SELECT DISTINCT datasource
      FROM sys.supervisors
      WHERE datasource IN ('auth_sys_supervisors_readable', 'auth_sys_supervisors_hidden')
      """;
  private static final String PASSWORD = "helloworld";

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedBroker broker = new EmbeddedBroker();

  private HttpClient adminClient;
  private HttpClient datasourceUser;
  private HttpClient noPermissionUser;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .addResource(new EmbeddedBasicAuthResource())
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .useLatchableEmitter()
                               .addServer(coordinator)
                               .addServer(overlord)
                               .addServer(broker);
  }

  @BeforeAll
  public void setupSupervisorsAndUsers()
  {
    adminClient = client(EmbeddedBasicAuthResource.ADMIN_USER, EmbeddedBasicAuthResource.ADMIN_PASSWORD);
    cluster.callApi().postSupervisor(new NoopSupervisorSpec(READABLE_SUPERVISOR, List.of(READABLE_DATASOURCE)));
    cluster.callApi().postSupervisor(new NoopSupervisorSpec(HIDDEN_SUPERVISOR, List.of(HIDDEN_DATASOURCE)));

    datasourceUser = createUser("datasourceUser", List.of(READ_READABLE_DATASOURCE));
    noPermissionUser = createUser("noPermissionUser", List.of());
  }

  /**
   * SQL on the Druid engine shows only the supervisors of datasources the caller may read.
   */
  @Test
  public void testSqlFiltersByDatasource()
  {
    assertPlannedOnDruidEngine(DATASOURCES_SQL);

    Assertions.assertEquals(Set.of(READABLE_DATASOURCE), sqlDatasources(datasourceUser));
    Assertions.assertEquals(Set.of(), sqlDatasources(noPermissionUser));
  }

  /**
   * A native query on the Overlord shows only the supervisors of datasources the caller may read.
   */
  @Test
  public void testNativeQueryFiltersByDatasource()
  {
    final String rows = nativeQuery(datasourceUser, HttpResponseStatus.OK).getContent();
    Assertions.assertTrue(rows.contains(READABLE_SUPERVISOR), rows);
    Assertions.assertFalse(rows.contains(HIDDEN_SUPERVISOR), rows);

    final String noPermissionRows = nativeQuery(noPermissionUser, HttpResponseStatus.OK).getContent();
    Assertions.assertFalse(noPermissionRows.contains(READABLE_SUPERVISOR), noPermissionRows);
    Assertions.assertFalse(noPermissionRows.contains(HIDDEN_SUPERVISOR), noPermissionRows);
  }

  /**
   * Sends SQL to the Broker with the Druid engine for system tables, and checks the response status.
   */
  private StatusResponseHolder sql(
      final HttpClient client,
      final String sql,
      final HttpResponseStatus expectedStatus
  )
  {
    final Map<String, Object> request = Map.of(
        "query", sql,
        "context", QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, true),
        "resultFormat", "csv"
    );
    return HttpUtil.makeRequest(
        client,
        HttpMethod.POST,
        getServerUrl(broker) + "/druid/v2/sql",
        request,
        expectedStatus
    );
  }

  /**
   * Returns the datasources of the supervisors in the cluster that the user sees with SQL.
   */
  private Set<String> sqlDatasources(final HttpClient client)
  {
    return Set.copyOf(sql(client, DATASOURCES_SQL, HttpResponseStatus.OK).getContent().strip().lines().toList());
  }

  /**
   * Checks, as the admin, that the Broker plans the SQL on the Druid engine, so the test can't pass on the Broker's
   * SQL interpreter, which returns the same rows and errors.
   */
  private void assertPlannedOnDruidEngine(final String sql)
  {
    final String plan = sql(adminClient, "EXPLAIN PLAN FOR " + sql, HttpResponseStatus.OK).getContent();
    Assertions.assertTrue(plan.contains("systemTable"), plan);
  }

  /**
   * Sends a native Scan on {@code sys.supervisors} to the Overlord, which serves the table, and checks the response
   * status. Only SQL gathers system tables from other services, so the Broker doesn't serve native queries on this
   * table.
   */
  private StatusResponseHolder nativeQuery(final HttpClient client, final HttpResponseStatus expectedStatus)
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(new SystemTableDataSource(SupervisorTableDescriptor.TABLE_NAME))
                                  .eternityInterval()
                                  .columns("supervisor_id", "datasource")
                                  .build();
    return HttpUtil.makeRequest(
        client,
        HttpMethod.POST,
        getServerUrl(overlord) + "/druid/v2/",
        query,
        expectedStatus
    );
  }

  /**
   * Creates a user with the given permissions, and returns a client authenticated as that user.
   */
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
