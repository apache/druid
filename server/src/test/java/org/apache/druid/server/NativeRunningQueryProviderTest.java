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

package org.apache.druid.server;

import com.google.common.collect.Iterables;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.system.table.query.QueriesTableDescriptor;
import org.apache.druid.server.system.table.query.RunningQueryProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class NativeRunningQueryProviderTest
{
  private static final AuthenticationResult AUTHENTICATION_RESULT =
      new AuthenticationResult("alice", "authorizer", "basic", null);

  private final RunningQueryRegistry registry = new RunningQueryRegistry();

  @Test
  public void testSqlQueryOnBrokerIsInitialQuery()
  {
    final Query<?> query = scan(new TableDataSource("foo"), "native-1")
        .withOverriddenContext(QueryContext.ofMap(QueryContextParameters.SQL_QUERY_ID, "sql-1"));
    final RunningQueryRegistry.Entry entry = registry.register(query, "SELECT * FROM foo", AUTHENTICATION_RESULT);

    final NativeRunningQueryProvider provider = createProvider(NodeRole.BROKER);
    final RunningQueryProvider.Query queryInfo = Iterables.getOnlyElement(provider.getQueries());

    Assertions.assertEquals("native", provider.getEngine());
    Assertions.assertEquals("native-1", queryInfo.id());
    Assertions.assertEquals("RUNNING", queryInfo.state());
    Assertions.assertEquals("sql-1", queryInfo.initialQueryId());
    Assertions.assertTrue(queryInfo.initialQuery());
    Assertions.assertEquals("localhost:8082", queryInfo.server());
    Assertions.assertEquals("broker", queryInfo.serverType());
    Assertions.assertEquals(
        Map.of(
            "engine", "native",
            "state", "RUNNING",
            "queryId", "native-1",
            "sqlQueryId", "sql-1",
            "queryType", "scan",
            "datasources", List.of("foo"),
            "identity", "alice",
            "authenticator", "basic",
            "startTime", entry.getStartTime().toString()
        ),
        queryInfo.info().get()
    );
  }

  /**
   * A query without a SQL query ID uses its own ID as the initial query ID. On a data server it is a distributed
   * execution of a Broker's query, not the initial query.
   */
  @Test
  public void testNativeQueryOnHistoricalIsNotInitialQuery()
  {
    registry.register(scan(new TableDataSource("foo"), "native-1"), null, AUTHENTICATION_RESULT);

    final RunningQueryProvider.Query queryInfo = Iterables.getOnlyElement(createProvider(NodeRole.HISTORICAL).getQueries());

    Assertions.assertEquals("native-1", queryInfo.initialQueryId());
    Assertions.assertFalse(queryInfo.initialQuery());
    Assertions.assertEquals("historical", queryInfo.serverType());
  }

  /**
   * Only a scan that has both the node query ID prefix and a system table datasource is left out. A user may choose an
   * ID with that prefix, and may query a system table.
   */
  @Test
  public void testLeavesOutSystemTableNodeQueries()
  {
    final DataSource systemTable = new SystemTableDataSource(QueriesTableDescriptor.TABLE_NAME);
    final String prefixedId = SystemTableDataSource.NODE_QUERY_ID_PREFIX + "user-query";
    registry.register(scan(systemTable, SystemTableDataSource.NODE_QUERY_ID_PREFIX + "1"), null, AUTHENTICATION_RESULT);
    registry.register(scan(new TableDataSource("foo"), prefixedId), null, AUTHENTICATION_RESULT);
    registry.register(scan(systemTable, "user-query"), null, AUTHENTICATION_RESULT);

    final Set<String> ids = new HashSet<>();
    createProvider(NodeRole.HISTORICAL).getQueries().forEach(query -> ids.add(query.id()));

    Assertions.assertEquals(Set.of(prefixedId, "user-query"), ids);
  }

  private NativeRunningQueryProvider createProvider(final NodeRole nodeRole)
  {
    return new NativeRunningQueryProvider(
        registry,
        new DruidNode(nodeRole.getJsonName(), "localhost", false, 8082, null, true, false),
        Set.of(nodeRole)
    );
  }

  private static Query<?> scan(final DataSource dataSource, final String queryId)
  {
    return Druids.newScanQueryBuilder().dataSource(dataSource).eternityInterval().build().withId(queryId);
  }
}
