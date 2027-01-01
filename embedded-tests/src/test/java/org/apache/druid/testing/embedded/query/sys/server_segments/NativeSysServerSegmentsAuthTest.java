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


package org.apache.druid.testing.embedded.query.sys.server_segments;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.java.util.http.client.CredentialedHttpClient;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.auth.BasicCredentials;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts.Vectorize;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.system.table.ServerSegmentsTableDescriptor;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.auth.EmbeddedBasicAuthResource;
import org.apache.druid.testing.embedded.auth.HttpUtil;
import org.apache.druid.testing.embedded.indexing.MoreResources;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

/**
 * Authorization of {@code sys.server_segments}, with SQL on the Druid engine and on the Broker's SQL interpreter, and
 * with native queries, as users with given permissions.
 * A caller needs STATE READ, and sees only the segments of the datasources it has DATASOURCE READ on.
 * The cluster holds one segment in each of two datasources, and is queried on the Broker.
 * The SYSTEM_TABLE READ check of {@code druid.auth.authorizeSystemTablesDirectly} is the same for every system table,
 * so the {@code sys.segments} authorization tests cover it.
 */
public class NativeSysServerSegmentsAuthTest extends EmbeddedClusterTestBase
{
  private static final String ALLOWED_DATASOURCE = "allowed_datasource";
  private static final String OTHER_DATASOURCE = "other_datasource";

  /**
   * Doesn't read {@code datasource}, so rows are authorized by a column that only the table's row authorizer reads.
   */
  private static final String SEGMENT_COUNT_SQL = "SELECT server, COUNT(*) FROM sys.server_segments GROUP BY server";

  private static final String PASSWORD = "helloworld";

  private static final ResourceAction READ_STATE = new ResourceAction(new Resource(".*", ResourceType.STATE), Action.READ);
  private static final ResourceAction READ_ALLOWED_DATASOURCE = new ResourceAction(new Resource(ALLOWED_DATASOURCE, ResourceType.DATASOURCE), Action.READ);

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedBroker broker = new EmbeddedBroker();

  private HttpClient adminClient;
  private HttpClient stateWithDatasourceUser;
  private HttpClient stateUser;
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
                               .addServer(new EmbeddedIndexer())
                               .addServer(new EmbeddedHistorical())
                               .addServer(broker);
  }

  @BeforeAll
  public void setupUsersAndData()
  {
    adminClient = client(EmbeddedBasicAuthResource.ADMIN_USER, EmbeddedBasicAuthResource.ADMIN_PASSWORD);
    ingest(ALLOWED_DATASOURCE);
    ingest(OTHER_DATASOURCE);
    stateWithDatasourceUser = createUser("stateWithDatasourceUser", List.of(READ_STATE, READ_ALLOWED_DATASOURCE));
    stateUser = createUser("stateUser", List.of(READ_STATE));
    noPermissionUser = createUser("noPermissionUser", List.of());
  }

  /**
   * SQL needs STATE READ, and counts only the segments of datasources the caller may read, with the same results on the
   * Druid engine and on the Broker's SQL interpreter.
   * The Historical holds a segment of each datasource, so an unauthorized segment would change the count.
   * On the Druid engine, vectorized and row-by-row queries read the table through different cursors, and each
   * authorizes the rows.
   */
  @ParameterizedTest(name = "useDruidEngine = {0}")
  @ValueSource(booleans = {true, false})
  public void testSqlReturnsSegmentsOfReadableDatasources(final boolean useDruidEngine)
  {
    assertPlannedOnDruidEngine(SEGMENT_COUNT_SQL, useDruidEngine);
    for (final Vectorize vectorize : List.of(Vectorize.FORCE, Vectorize.FALSE)) {
      Assertions.assertEquals("localhost:8083,2", countSegments(adminClient, useDruidEngine, vectorize));
      Assertions.assertEquals("localhost:8083,1", countSegments(stateWithDatasourceUser, useDruidEngine, vectorize));
      Assertions.assertEquals("", countSegments(stateUser, useDruidEngine, vectorize));
    }
    final String forbidden = sql(
        noPermissionUser,
        SEGMENT_COUNT_SQL,
        useDruidEngine,
        Vectorize.TRUE,
        HttpResponseStatus.FORBIDDEN
    ).getContent();
    Assertions.assertTrue(forbidden.contains("Insufficient permission to view servers"), forbidden);
  }

  /**
   * A native query on the Broker needs STATE READ, and returns only the segments of datasources the caller may read.
   */
  @Test
  public void testNativeQueryReturnsSegmentsOfReadableDatasources()
  {
    assertOnlyAllowedDatasource(nativeQuery(stateWithDatasourceUser, HttpResponseStatus.OK).getContent());
    assertNoDatasource(nativeQuery(stateUser, HttpResponseStatus.OK).getContent());
    final String forbidden = nativeQuery(noPermissionUser, HttpResponseStatus.FORBIDDEN).getContent();
    Assertions.assertTrue(forbidden.contains("Insufficient permission to view servers"), forbidden);
  }

  /**
   * Returns the number of segments that the caller sees on each server, as CSV.
   */
  private String countSegments(final HttpClient client, final boolean useDruidEngine, final Vectorize vectorize)
  {
    return sql(client, SEGMENT_COUNT_SQL, useDruidEngine, vectorize, HttpResponseStatus.OK).getContent().trim();
  }

  /**
   * Sends SQL to the Broker, with or without the Druid engine for system tables, and checks the response status.
   */
  private StatusResponseHolder sql(
      final HttpClient client,
      final String sql,
      final boolean useDruidEngine,
      final Vectorize vectorize,
      final HttpResponseStatus expectedStatus
  )
  {
    final Map<String, Object> context = QueryContext.ofMap(
        QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
        useDruidEngine,
        QueryContextParameters.VECTORIZE,
        vectorize
    );
    final Map<String, Object> request = Map.of(
        "query", sql,
        "context", context,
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
   * Checks, as the admin, whether the Broker plans the SQL on the Druid engine, so the test can't pass on the wrong
   * path, since both return the same rows and errors.
   */
  private void assertPlannedOnDruidEngine(final String sql, final boolean useDruidEngine)
  {
    final String plan = sql(
        adminClient,
        "EXPLAIN PLAN FOR " + sql,
        useDruidEngine,
        Vectorize.TRUE,
        HttpResponseStatus.OK
    ).getContent();
    Assertions.assertEquals(useDruidEngine, plan.contains("systemTable"), plan);
  }

  /**
   * Sends a native Scan on {@code sys.server_segments} to the Broker, and checks the response status.
   * The scan reads only {@code segment_id}, which holds the datasource name, and not the {@code datasource} column
   * that rows are authorized by.
   */
  private StatusResponseHolder nativeQuery(final HttpClient client, final HttpResponseStatus expectedStatus)
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(
                                      new SystemTableDataSource(ServerSegmentsTableDescriptor.TABLE_NAME)
                                  )
                                  .eternityInterval()
                                  .columns("segment_id")
                                  .build();
    return HttpUtil.makeRequest(
        client,
        HttpMethod.POST,
        getServerUrl(broker) + "/druid/v2/",
        query,
        expectedStatus
    );
  }

  /**
   * Checks that a native query's rows hold the segments of the allowed datasource only.
   */
  private static void assertOnlyAllowedDatasource(final String rows)
  {
    Assertions.assertTrue(rows.contains(ALLOWED_DATASOURCE), rows);
    Assertions.assertFalse(rows.contains(OTHER_DATASOURCE), rows);
  }

  /**
   * Checks that a native query returned no segment of either datasource.
   */
  private static void assertNoDatasource(final String rows)
  {
    Assertions.assertFalse(rows.contains(ALLOWED_DATASOURCE), rows);
    Assertions.assertFalse(rows.contains(OTHER_DATASOURCE), rows);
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

  private void ingest(final String dataSource)
  {
    final Task task = MoreResources.Task.BASIC_INDEX
        .get()
        .segmentGranularity("YEAR")
        .dataSource(dataSource)
        .withId(IdUtils.getRandomId());
    cluster.callApi().runTask(task, overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
  }

  private HttpClient client(final String user, final String password)
  {
    return new CredentialedHttpClient(new BasicCredentials(user, password), broker.bindings().globalHttpClient());
  }
}
