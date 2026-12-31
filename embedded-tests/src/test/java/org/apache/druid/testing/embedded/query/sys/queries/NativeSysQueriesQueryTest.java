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

package org.apache.druid.testing.embedded.query.sys.queries;

import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.http.ClientSqlQuery;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.query.QueryTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class NativeSysQueriesQueryTest extends QueryTestBase
{
  private final EmbeddedBroker otherBroker = new EmbeddedBroker().addProperty("druid.plaintextPort", "7082");
  private String dataSource;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return super.createCluster()
                .addServer(otherBroker)
                .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                .addCommonProperty("druid.sql.planner.enableSysQueriesTable", "true");
  }

  @Override
  public void beforeAll()
  {
    dataSource = ingestBasicData();
    // Ingestion waits until either Broker can query the data, but the tests query this one.
    cluster.callApi().waitForResult(
        () -> cluster.callApi().onTargetBroker(
            broker,
            b -> b.submitSqlQuery(
                new ClientSqlQuery(
                    StringUtils.format(
                        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = '%s'",
                        dataSource
                    ),
                    "CSV",
                    false,
                    false,
                    false,
                    Map.of(),
                    null
                )
            )
        ).trim(),
        "1"::equals
    ).go();
  }

  /**
   * While a query runs, the Broker reports it as the initial query and the Historical reports its distributed
   * execution, and both share the SQL query ID.
   * The nested query covers a Broker that runs a subquery first: its row must be for the user's query, not the
   * subquery.
   * SLEEP takes a non-constant argument, so that it runs for each row instead of once during planning.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT __time FROM \"%s\" WHERE SLEEP(TIMESTAMP_TO_MILLIS(__time) * 0 + 1) IS NULL LIMIT 1000",
      """
      SELECT COUNT(*) FROM (
        SELECT __time FROM "%s" WHERE SLEEP(TIMESTAMP_TO_MILLIS(__time) * 0 + 1) IS NULL GROUP BY __time
      )
      """
  })
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  public void testShowsRunningQueryOnBrokerAndHistorical(final String sql) throws Exception
  {
    final String sqlQueryId = UUID.randomUUID().toString();
    final Map<String, Object> context = QueryContext.ofMap(
        QueryContextParameters.ENGINE,
        NativeSqlEngine.NAME,
        QueryContextParameters.SQL_QUERY_ID,
        sqlQueryId
    );
    final ListenableFuture<String> queryFuture = cluster.callApi().onTargetBrokerAsync(
        broker,
        b -> b.submitSqlQuery(
            new ClientSqlQuery(StringUtils.format(sql, dataSource), null, false, false, false, context, null)
        )
    );

    final String expected = StringUtils.format(
        "broker,%s,1,RUNNING\nhistorical,%s,0,RUNNING",
        broker.bindings().selfNode().getHostAndPortToUse(),
        historical.bindings().selfNode().getHostAndPortToUse()
    );
    cluster.callApi().waitForResult(() -> runningExecutions(sqlQueryId), expected::equals).go();

    queryFuture.get(40, TimeUnit.SECONDS);
    Assertions.assertEquals("", runningExecutions(sqlQueryId));
  }

  /**
   * A query on the table shows itself, and the scans that the Broker sends to the other servers to gather the rows.
   * The other Broker receives such a scan too, which isn't an initial query.
   */
  @Test
  public void testShowsItsOwnScans()
  {
    final String sqlQueryId = UUID.randomUUID().toString();
    final String result = cluster.runSql(
        """
        SELECT server_type, is_initial_query
        FROM sys.queries
        WHERE initial_query_id = '%s' AND server_type IN ('broker', 'historical')
        ORDER BY server_type, is_initial_query
        """,
        QueryContext.ofMap(
            QueryContextParameters.ENGINE,
            NativeSqlEngine.NAME,
            QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
            true,
            QueryContextParameters.SQL_QUERY_ID,
            sqlQueryId
        ),
        sqlQueryId
    );
    Assertions.assertEquals("broker,0\nbroker,1\nhistorical,0", result);
  }

  private String runningExecutions(final String sqlQueryId)
  {
    return cluster.runSql(
        """
        SELECT server_type, server, is_initial_query, state
        FROM sys.queries
        WHERE initial_query_id = '%s' AND engine = 'native'
        ORDER BY server_type
        """,
        QueryContext.ofMap(
            QueryContextParameters.ENGINE,
            NativeSqlEngine.NAME,
            QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
            true
        ),
        sqlQueryId
    );
  }
}
