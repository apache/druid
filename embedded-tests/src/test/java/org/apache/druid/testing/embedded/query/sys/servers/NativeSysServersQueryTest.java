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

package org.apache.druid.testing.embedded.query.sys.servers;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.server.system.table.ServersTableDescriptor;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.ws.rs.core.MediaType;

import java.util.Map;

public class NativeSysServersQueryTest extends EmbeddedClusterTestBase
{
  /**
   * Context that runs SQL on the Druid engine for system tables. Only the coupled planner explains the native query,
   * which lets a test check that the Druid engine ran it.
   */
  private static final Map<String, Object> DRUID_ENGINE_CONTEXT = QueryContext.ofMap(
      QueryContextParameters.ENGINE,
      NativeSqlEngine.NAME,
      QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
      true,
      QueryContextParameters.PLANNER_STRATEGY,
      QueryContexts.PlannerStrategy.COUPLED
  );

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedBroker broker = new EmbeddedBroker()
      .addProperty("druid.labels", "{\"environment\":\"test\"}");
  /**
   * A second Broker, whose view of the cluster would repeat every row if SQL gathered {@code sys.servers} from every
   * Broker instead of reading the querying Broker's rows.
   */
  private final EmbeddedBroker secondBroker = new EmbeddedBroker()
      .addProperty("druid.plaintextPort", "7093");

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .useLatchableEmitter()
                               .addServer(coordinator)
                               .addServer(new EmbeddedOverlord())
                               .addServer(broker)
                               .addServer(secondBroker);
  }

  /**
   * The Druid engine can parse the {@code labels} JSON string, which the Broker's SQL interpreter can't, so this
   * passes only on the Druid engine.
   */
  @Test
  public void testJsonValueOnLabels()
  {
    final String result = cluster.runSql(
        """
        SELECT JSON_VALUE(PARSE_JSON(labels), '$.environment')
        FROM sys.servers
        WHERE server = '%s'
        """,
        DRUID_ENGINE_CONTEXT,
        broker.bindings().selfNode().getHostAndPortToUse()
    );

    Assertions.assertEquals("test", result);
  }

  /**
   * The Druid engine returns the same rows as the Broker's SQL interpreter, which builds them with the same code. With
   * two Brokers, it also shows that only the querying Broker's rows are read, since gathering them from both would
   * repeat every row.
   */
  @Test
  public void testSameRowsAsSqlInterpreter()
  {
    final String sql = "SELECT * FROM sys.servers ORDER BY server";
    final String plan = cluster.runSql("EXPLAIN PLAN FOR " + sql, DRUID_ENGINE_CONTEXT);
    Assertions.assertTrue(plan.contains("systemTable"), plan);

    final String interpreterRows = cluster.runSql(
        sql,
        QueryContext.ofMap(QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES, false)
    );
    Assertions.assertFalse(interpreterRows.isEmpty());
    Assertions.assertEquals(interpreterRows, cluster.runSql(sql, DRUID_ENGINE_CONTEXT));
  }

  /**
   * Only Brokers serve {@code sys.servers}: a native query on the Coordinator is rejected.
   */
  @Test
  public void testCoordinatorRejectsNativeQuery() throws Exception
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(new SystemTableDataSource(ServersTableDescriptor.TABLE_NAME))
                                  .eternityInterval()
                                  .build();
    final Request request = new Request(HttpMethod.POST, URIs.toURL(getServerUrl(coordinator) + "/druid/v2/"))
        .setContent(MediaType.APPLICATION_JSON, coordinator.bindings().jsonMapper().writeValueAsBytes(query));
    final StatusResponseHolder response = coordinator.bindings()
                                                     .globalHttpClient()
                                                     .go(request, StatusResponseHandler.getInstance())
                                                     .get();

    Assertions.assertEquals(HttpResponseStatus.BAD_REQUEST, response.getStatus(), response.getContent());
    Assertions.assertTrue(response.getContent().contains("System table[servers]"), response.getContent());
  }
}
