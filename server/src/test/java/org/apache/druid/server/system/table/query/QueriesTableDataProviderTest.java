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


package org.apache.druid.server.system.table.query;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.system.table.JsonString;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

public class QueriesTableDataProviderTest
{
  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();
  private static final int ID = QueriesTableDescriptor.COL_ID.index;
  private static final int ENGINE = QueriesTableDescriptor.COL_ENGINE.index;
  private static final int INITIAL_QUERY_ID = QueriesTableDescriptor.COL_INITIAL_QUERY_ID.index;
  private static final int IS_INITIAL_QUERY = QueriesTableDescriptor.COL_IS_INITIAL_QUERY.index;
  private static final int INFO = QueriesTableDescriptor.COL_INFO.index;

  private final AtomicInteger infoCalls = new AtomicInteger();

  @Test
  public void testMapsRowsFromAllLocalProviders()
  {
    final List<Object[]> rows = rows(List.of(), null);

    Assertions.assertEquals(3, rows.size());
    Assertions.assertArrayEquals(
        new Object[]{
            "historical:8083",
            "historical",
            "native-1",
            "native",
            "RUNNING",
            "sql-1",
            0L,
            JsonString.of(Map.of("queryType", "scan"), JSON_MAPPER)
        },
        rows.stream().filter(row -> "native-1".equals(row[ID])).findFirst().orElseThrow()
    );
    Assertions.assertEquals(
        1L,
        rows.stream().filter(row -> "dart-1".equals(row[ID])).findFirst().orElseThrow()[IS_INITIAL_QUERY]
    );
  }

  /**
   * An equality filter on each pushdown column skips non-matching rows.
   * One case per column catches a column wired to the wrong field.
   */
  @ParameterizedTest(name = "{0} = {1}")
  @CsvSource({
      "id, native-2, native-2",
      "engine, msq-dart, dart-1",
      "initial_query_id, sql-1, native-1|dart-1",
      "server, broker:8082, dart-1|native-2",
      "server_type, historical, native-1"
  })
  public void testPushesDownEqualityFilter(final String column, final String value, final String expectedIds)
  {
    Assertions.assertEquals(
        Set.of(expectedIds.split("\\|")),
        rowIds(new EqualityFilter(column, ColumnType.STRING, value, null))
    );
  }

  /**
   * Only the columns the query reads are filled.
   * The info column, the only costly one, is built only when the query reads it.
   */
  @Test
  public void testFillsOnlyColumnsRead()
  {
    final List<Object[]> withoutInfo = rows(List.of(), Set.of("id", "initial_query_id"));
    Assertions.assertEquals(3, withoutInfo.size());
    Assertions.assertTrue(withoutInfo.stream().allMatch(row -> row[ID] != null && row[INITIAL_QUERY_ID] != null));
    Assertions.assertTrue(
        withoutInfo.stream().allMatch(row -> row[ENGINE] == null && row[INFO] == null && row[IS_INITIAL_QUERY] == null)
    );
    Assertions.assertEquals(0, infoCalls.get());

    final List<Object[]> withInfo = rows(List.of(), Set.of("id", "info"));
    Assertions.assertTrue(withInfo.stream().allMatch(row -> "{\"queryType\":\"scan\"}".equals(row[INFO].toString())));
    Assertions.assertEquals(3, infoCalls.get());
  }

  @Test
  public void testRowAuthorizerRequiresStateRead()
  {
    final Authorizer denyState = (authenticationResult, resource, action) ->
        ResourceType.STATE.equals(resource.getType()) ? Access.DENIED : Access.OK;
    final AuthorizerMapper authorizerMapper = new AuthorizerMapper(Map.of("denyState", denyState));
    final AuthenticationResult caller = new AuthenticationResult("caller", "denyState", null, null);

    final ForbiddenException e = Assertions.assertThrows(
        ForbiddenException.class,
        () -> new QueriesTableDescriptor().getRowAuthorizer().authorize(caller, authorizerMapper)
    );
    Assertions.assertTrue(e.getMessage().startsWith("Insufficient permission to view queries"), e.getMessage());
  }

  private Set<Object> rowIds(final Filter... filters)
  {
    return rows(List.of(filters), null).stream().map(row -> row[ID]).collect(Collectors.toSet());
  }

  private List<Object[]> rows(final List<Filter> filters, @Nullable final Set<String> columns)
  {
    final RunningQueryProvider nativeQueryProvider = new TestQueryProvider(
        "native",
        List.of(
            queryInfo("native-1", "sql-1", false, "historical:8083", "historical"),
            queryInfo("native-2", "sql-2", true, "broker:8082", "broker")
        )
    );
    final RunningQueryProvider dartQueryProvider = new TestQueryProvider(
        "msq-dart",
        List.of(queryInfo("dart-1", "sql-1", true, "broker:8082", "broker"))
    );
    final QueriesTableDataProvider provider = new QueriesTableDataProvider(
        Set.of(nativeQueryProvider, dartQueryProvider),
        JSON_MAPPER
    );
    final SystemTableColumnSelection selectedColumns =
        SystemTableColumnSelection.of(QueriesTableDescriptor.ROW_SIGNATURE, columns, Set.of());
    // Two rows per group, so the three rows span two groups.
    final Iterable<Object[]> rows =
        SystemTableRowGroup.toRows(provider.getRowGroups(filters, selectedColumns, 2), selectedColumns);
    return StreamSupport.stream(rows.spliterator(), false).toList();
  }

  private RunningQueryProvider.Query queryInfo(
      final String id,
      final String initialQueryId,
      final boolean initialQuery,
      final String server,
      final String serverType
  )
  {
    return new RunningQueryProvider.Query(
        id,
        "RUNNING",
        () -> {
          infoCalls.incrementAndGet();
          return Map.of("queryType", "scan");
        },
        initialQueryId,
        initialQuery,
        server,
        serverType
    );
  }

  private record TestQueryProvider(String getEngine, List<RunningQueryProvider.Query> getQueries) implements RunningQueryProvider
  {
  }
}
