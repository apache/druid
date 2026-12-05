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

package org.apache.druid.testing.embedded.query;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedDruidServer;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.ws.rs.core.MediaType;

import java.util.List;
import java.util.Map;

public class NativeSysServerPropertiesQueryTest extends EmbeddedClusterTestBase
{
  private static final String SERVICE_NAME = "native/mvp/broker";
  private static final String COORDINATOR_PROPERTY = "native.sys.server.properties.coordinator";
  private static final String OVERLORD_PROPERTY = "native.sys.server.properties.overlord";
  private static final String BROKER_PROPERTY = "native.sys.server.properties.broker";
  private static final String HISTORICAL_PROPERTY = "native.sys.server.properties.historical";
  private static final String INDEXER_PROPERTY = "native.sys.server.properties.indexer";
  private static final String ROUTER_PROPERTY = "native.sys.server.properties.router";
  /**
   * Hidden by the default {@code druid.server.hiddenProperties}, which includes {@code password}.
   */
  private static final String HIDDEN_PROPERTY = "native.sys.server.properties.password";
  private static final String HIDDEN_VALUE = "native-sys-hidden-value";

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator()
      .addProperty(COORDINATOR_PROPERTY, "enabled");

  private final EmbeddedOverlord overlord = new EmbeddedOverlord()
      .addProperty(OVERLORD_PROPERTY, "enabled");

  private final EmbeddedBroker broker = new EmbeddedBroker()
      .addProperty("druid.service", SERVICE_NAME)
      .addProperty(BROKER_PROPERTY, "enabled")
      .addProperty(HIDDEN_PROPERTY, HIDDEN_VALUE);

  private final EmbeddedHistorical historical = new EmbeddedHistorical()
      .addProperty(HISTORICAL_PROPERTY, "enabled");

  private final EmbeddedIndexer indexer = new EmbeddedIndexer()
      .addProperty(INDEXER_PROPERTY, "enabled");

  private final EmbeddedRouter router = new EmbeddedRouter()
      .addProperty(ROUTER_PROPERTY, "enabled")
      .addProperty(HIDDEN_PROPERTY, HIDDEN_VALUE);

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .useLatchableEmitter()
                               .addCommonProperty("druid.centralizedDatasourceSchema.enabled", "true")
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .addServer(coordinator)
                               .addServer(overlord)
                               .addServer(broker)
                               .addServer(historical)
                               .addServer(indexer)
                               .addServer(router);
  }

  /**
   * Verifies that a native query for {@code sys.server_properties} reaches every persistent node type in the
   * embedded cluster. In particular, the Router row proves that the Router answers the Broker's node query with its own
   * rows, rather than forwarding it to a Broker.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testServerPropertiesFansOutToAllNodes(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        """
        SELECT service_name, COUNT(*)
        FROM sys.server_properties
        WHERE property IN ('%s', '%s', '%s', '%s', '%s', '%s')
        GROUP BY service_name
        ORDER BY service_name
        """,
        nativeQueryContext(plannerStrategy),
        COORDINATOR_PROPERTY,
        OVERLORD_PROPERTY,
        BROKER_PROPERTY,
        HISTORICAL_PROPERTY,
        INDEXER_PROPERTY,
        ROUTER_PROPERTY
    );

    Assertions.assertEquals(
        StringUtils.format(
            """
            druid/coordinator,1
            druid/historical,1
            druid/indexer,1
            druid/overlord,1
            druid/router,1
            %s,1""",
            SERVICE_NAME
        ),
        result
    );
  }

  /**
   * A filtered window-function query runs as a {@code WindowOperatorQuery} over the rows gathered from every service,
   * and applies its filter to those rows.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testNativeWindowFunction(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        """
        SELECT service_name, ROW_NUMBER() OVER (ORDER BY service_name)
        FROM sys.server_properties
        WHERE property IN ('%s', '%s', '%s', '%s', '%s', '%s')
        ORDER BY service_name
        """,
        nativeQueryContext(plannerStrategy),
        COORDINATOR_PROPERTY,
        OVERLORD_PROPERTY,
        BROKER_PROPERTY,
        HISTORICAL_PROPERTY,
        INDEXER_PROPERTY,
        ROUTER_PROPERTY
    );

    Assertions.assertEquals(
        StringUtils.format(
            """
            druid/coordinator,1
            druid/historical,2
            druid/indexer,3
            druid/overlord,4
            druid/router,5
            %s,6""",
            SERVICE_NAME
        ),
        result
    );
  }

  /**
   * An IN subquery on the same system table is planned as a join of two system-table leaves, each fanned out
   * separately. This is the query reported in review to return no rows.
   * Every returned row must belong to the Broker, the only server that the subquery selects.
   * The rows of all servers are gathered in no fixed order, so {@code LIMIT 5} alone may return only Broker rows even
   * without the IN filter.
   * The {@code DISTINCT} query reads every matching row, so it fails if the IN filter is dropped.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testInSubqueryOnSameSystemTable(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    final String result = cluster.runSql(
        """
        SELECT service_name
        FROM sys.server_properties
        WHERE server IN (SELECT server FROM sys.server_properties WHERE service_name = '%s')
        LIMIT 5
        """,
        nativeQueryContext(plannerStrategy),
        SERVICE_NAME
    );

    final String[] rows = result.split("\n");
    Assertions.assertEquals(5, rows.length, result);
    for (final String row : rows) {
      Assertions.assertEquals(SERVICE_NAME, row, result);
    }

    final String distinctServices = cluster.runSql(
        """
        SELECT DISTINCT service_name
        FROM sys.server_properties
        WHERE server IN (SELECT server FROM sys.server_properties WHERE service_name = '%s')
        """,
        nativeQueryContext(plannerStrategy),
        SERVICE_NAME
    );
    Assertions.assertEquals(SERVICE_NAME, distinctServices.strip());
  }

  /**
   * Each query of a UNION ALL gathers the table's rows from every service. Only the DECOUPLED planner supports a union
   * of inputs that aren't regular tables.
   */
  @Test
  public void testUnionAll()
  {
    Assertions.assertEquals(
        "2",
        cluster.runSql(
            """
            SELECT COUNT(*) FROM (
              SELECT server FROM sys.server_properties WHERE property = '%s'
              UNION ALL
              SELECT server FROM sys.server_properties WHERE property = '%s'
            )
            """,
            nativeQueryContext(QueryContexts.PlannerStrategy.DECOUPLED),
            COORDINATOR_PROPERTY,
            ROUTER_PROPERTY
        )
    );
  }

  /**
   * Hidden properties are removed by the native SQL path, as they are by the SQL interpreter on the Broker.
   */
  @ParameterizedTest(name = "plannerStrategy = {0}")
  @EnumSource(QueryContexts.PlannerStrategy.class)
  public void testHiddenPropertiesAreNotReturnedBySql(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    Assertions.assertEquals(
        "0",
        cluster.runSql(
            "SELECT COUNT(*) FROM sys.server_properties WHERE property = '%s' OR \"value\" = '%s'",
            nativeQueryContext(plannerStrategy),
            HIDDEN_PROPERTY,
            HIDDEN_VALUE
        )
    );
  }

  /**
   * Hidden properties are removed from native {@code /druid/v2/} queries, which read the rows of the service that
   * receives them.
   */
  @Test
  public void testHiddenPropertiesAreNotReturnedByNativeQueries()
  {
    // Each response must contain a visible property from the contacted node, to show the query read that node.
    assertNativeQueryHidesProperties(broker, BROKER_PROPERTY);
    assertNativeQueryHidesProperties(router, ROUTER_PROPERTY);
    assertNativeQueryHidesProperties(coordinator, COORDINATOR_PROPERTY);
  }

  /**
   * Services that don't process queries, including the Router, accept only Scan queries on a system table. Other query
   * types are rejected instead of failing for lack of processing resources, such as the merge buffers of a GroupBy.
   */
  @Test
  public void testNonScanNativeQueryIsRejectedByServicesThatDoNotProcessQueries()
  {
    final GroupByQuery query = GroupByQuery.builder()
                                           .setDataSource(new SystemTableDataSource("server_properties"))
                                           .setInterval(Intervals.ETERNITY)
                                           .setGranularity(Granularities.ALL)
                                           .addDimension("server")
                                           .build();
    for (final EmbeddedDruidServer<?> server : List.of(router, coordinator)) {
      final StatusResponseHolder response = postNativeQuery(server, query);
      Assertions.assertEquals(HttpResponseStatus.NOT_IMPLEMENTED, response.getStatus(), response.getContent());
      Assertions.assertTrue(
          response.getContent().contains("accepts only Scan queries on a systemTable datasource"),
          response.getContent()
      );
    }
  }

  private void assertNativeQueryHidesProperties(
      final EmbeddedDruidServer<?> server,
      final String expectedVisibleProperty
  )
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(new SystemTableDataSource("server_properties"))
                                  .eternityInterval()
                                  .columns("property", "value")
                                  .build();
    final StatusResponseHolder response = postNativeQuery(server, query);

    Assertions.assertEquals(HttpResponseStatus.OK, response.getStatus(), response.getContent());
    Assertions.assertTrue(response.getContent().contains(expectedVisibleProperty), response.getContent());
    Assertions.assertFalse(response.getContent().contains(HIDDEN_PROPERTY), response.getContent());
    Assertions.assertFalse(response.getContent().contains(HIDDEN_VALUE), response.getContent());
  }

  private StatusResponseHolder postNativeQuery(final EmbeddedDruidServer<?> server, final Query<?> query)
  {
    try {
      final Request request = new Request(HttpMethod.POST, URIs.toURL(getServerUrl(server) + "/druid/v2/"))
          .setContent(MediaType.APPLICATION_JSON, server.bindings().jsonMapper().writeValueAsBytes(query));
      return server.bindings()
                   .globalHttpClient()
                   .go(request, StatusResponseHandler.getInstance())
                   .get();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static Map<String, Object> nativeQueryContext(final QueryContexts.PlannerStrategy plannerStrategy)
  {
    return QueryContext.ofMap(
        QueryContextParameters.ENGINE,
        NativeSqlEngine.NAME,
        QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
        true,
        QueryContextParameters.PLANNER_STRATEGY,
        plannerStrategy
    );
  }
}
