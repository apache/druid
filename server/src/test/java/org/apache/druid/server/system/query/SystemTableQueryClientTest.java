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

package org.apache.druid.server.system.query;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.SettableFuture;
import org.apache.druid.client.DirectDruidClient;
import org.apache.druid.client.DirectDruidClientFactory;
import org.apache.druid.client.DruidServer;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.JodaUtils;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.guava.Yielder;
import org.apache.druid.java.util.common.guava.Yielders;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.ExpressionDimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.union.UnionQuery;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.SegmentWrangler;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableSegmentWrangler;
import org.apache.druid.server.system.table.thread.ThreadsTableDescriptor;
import org.joda.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

public class SystemTableQueryClientTest
{
  @RegisterExtension
  public static final QueryStackTests.ConglomerateExtension CONGLOMERATE =
      new QueryStackTests.ConglomerateExtension();

  private static final DiscoveryDruidNode BROKER_NODE = new DiscoveryDruidNode(
      new DruidNode("druid/broker", "localhost", false, 8082, null, true, false),
      NodeRole.BROKER,
      Collections.emptyMap()
  );
  private static final DruidNode COORDINATOR_DRUID_NODE =
      new DruidNode("druid/coordinator", "localhost", false, 8081, null, true, false);
  private static final DiscoveryDruidNode COORDINATOR_NODE = new DiscoveryDruidNode(
      COORDINATOR_DRUID_NODE,
      NodeRole.COORDINATOR,
      Collections.emptyMap()
  );
  /**
   * The Overlord role of the Coordinator process in {@link #COORDINATOR_NODE}, which discovery announces separately.
   */
  private static final DiscoveryDruidNode OVERLORD_ROLE_OF_COORDINATOR_NODE = new DiscoveryDruidNode(
      COORDINATOR_DRUID_NODE,
      NodeRole.OVERLORD,
      Collections.emptyMap()
  );
  private static final DiscoveryDruidNode HISTORICAL_NODE = new DiscoveryDruidNode(
      new DruidNode("druid/historical", "localhost", false, 8083, null, true, false),
      NodeRole.HISTORICAL,
      Collections.emptyMap()
  );
  /**
   * A node with TLS enabled, whose plaintext port 8888 differs from its TLS port 9088.
   * Peers reach it at the TLS {@code host:port}.
   */
  private static final DiscoveryDruidNode TLS_ROUTER_NODE = new DiscoveryDruidNode(
      new DruidNode("druid/router", "localhost", false, 8888, 9088, true, true),
      NodeRole.ROUTER,
      Collections.emptyMap()
  );
  private static final List<String> ALL_NARROWING_NODES =
      List.of("localhost:8081", "localhost:8082", "localhost:8083", "localhost:9088");

  /**
   * The Broker reads its own rows of the table without an HTTP request, through the system-table segment.
   */
  @Test
  public void testBrokerNodeExecutesLocallyWithoutHttp()
  {
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    final TestClient client = makeBrokerLocalClient(descriptor, directClientFactory);
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final List<ScanResultValue> results = client.createRunner(query)
                                                .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                                                .toList();

    Assertions.assertEquals(1, results.size());
    final List<?> events = (List<?>) results.get(0).getEvents();
    Assertions.assertEquals(1, events.size());
    Assertions.assertArrayEquals(new Object[]{"local"}, (Object[]) events.get(0));
    Mockito.verifyNoInteractions(directClientFactory);
  }

  /**
   * The Broker's scan of its own rows stops at the query's deadline, like the scans sent to other services.
   */
  @Test
  public void testBrokerNodeScanHonorsQueryDeadline()
  {
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    final TestClient client = makeBrokerLocalClient(descriptor, Mockito.mock(DirectDruidClientFactory.class));
    final ScanQuery query = query(
        descriptor,
        QueryContext.ofMap(QueryContextParameters.QUERY_FAIL_TIME, System.currentTimeMillis() - 1_000L)
    );

    Assertions.assertThrows(QueryTimeoutException.class, () -> runToList(client, query));
  }

  private static TestClient makeBrokerLocalClient(
      final SystemTableDescriptor descriptor,
      final DirectDruidClientFactory directClientFactory
  )
  {
    final DiscoveryDruidNode brokerNode = testNode();
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    final SystemTableNode node = new SystemTableNode(brokerNode);
    node.addNodeRole(brokerNode.getNodeRole());
    Mockito.when(nodeLocator.locate(Mockito.eq(descriptor), Mockito.any())).thenReturn(List.of(node));

    final SystemTableDataProvider provider = (filters, columns, maxRows) ->
        SystemTableRowGroup.fromRows(List.<Object[]>of(new Object[]{"local"}), columns, maxRows);
    final SystemTableSegmentWrangler segmentWrangler = new SystemTableSegmentWrangler(
        Map.of(descriptor.getTableName(), provider),
        Map.of(descriptor.getTableName(), descriptor)
    );
    return new TestClient(
        new SystemTableQueryClient(
            nodeLocator,
            directClientFactory,
            Mockito.mock(QueryScheduler.class),
            segmentWrangler,
            CONGLOMERATE.getConglomerate(),
            Map.of(descriptor.getTableName(), descriptor),
            new ServerConfig(),
            brokerNode.getDruidNode()
        ),
        passthroughRunner(descriptor.getRowSignature())
    );
  }


  /**
   * Nodes are queried with the escalated identity and return every row, so the rows are filtered on the Broker with the
   * caller's access, which the Broker attached when it authorized the query.
   */
  @Test
  public void testCallerAccessFiltersGatheredRows()
  {
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> Sequences.simple(
            List.of(scanResult(new Object[]{"allowed"}, new Object[]{"secret"}))
        )
    );
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final SystemTableAccess access = new SystemTableAccess(row -> "allowed".equals(row[0]));
    final List<ScanResultValue> results = client.createRunner(query, access)
                                                .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                                                .toList();

    Assertions.assertEquals(1, results.size());
    Assertions.assertArrayEquals(new Object[]{"allowed"}, (Object[]) ((List<?>) results.get(0).getEvents()).get(0));
  }

  /**
   * A system table that wasn't authorized on this Broker can't be gathered, and no node is queried.
   */
  @Test
  public void testUnauthorizedSystemTableIsNotGathered()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    final SystemTableQueryClient client = newClient(
        nodeLocator,
        directClientFactory,
        Mockito.mock(QueryScheduler.class),
        Map.of(descriptor.getTableName(), descriptor),
        nonMatchingSelfNode()
    );
    final ScanQuery query = Druids.ScanQueryBuilder
        .copy(query(descriptor, Collections.emptyMap()))
        .dataSource(new SystemTableDataSource(descriptor.getTableName()).withScope(SystemTableDataSource.Scope.CLUSTER))
        .build();

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> client.resolve(query));
    Assertions.assertEquals(DruidException.Category.DEFENSIVE, e.getCategory());
    Assertions.assertEquals(
        "System table[server_properties] was not authorized before execution",
        e.getMessage()
    );
    Mockito.verifyNoInteractions(nodeLocator, directClientFactory);
  }

  /**
   * Node scans filter rows before the Broker masks them, so an access that masks values can't gather rows, and no
   * node is queried.
   */
  @Test
  public void testMaskedSystemTableIsNotGathered()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    final SystemTableQueryClient client = newClient(
        nodeLocator,
        directClientFactory,
        Mockito.mock(QueryScheduler.class),
        Map.of(descriptor.getTableName(), descriptor),
        nonMatchingSelfNode()
    );
    final SystemTableAccess maskingAccess = new SystemTableAccess(null, Map.of("value", "hidden"));
    final ScanQuery query = Druids.ScanQueryBuilder
        .copy(query(descriptor, Collections.emptyMap()))
        .dataSource(
            new SystemTableDataSource(descriptor.getTableName()).withScope(SystemTableDataSource.Scope.CLUSTER)
                                                                .withAccess(maskingAccess)
        )
        .build();

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> client.resolve(query));
    Assertions.assertEquals(DruidException.Category.DEFENSIVE, e.getCategory());
    Assertions.assertEquals(
        "System table[server_properties] masks values, so its rows can't be gathered from other services",
        e.getMessage()
    );
    Mockito.verifyNoInteractions(nodeLocator, directClientFactory);
  }

  /**
   * A local-only table whose access masks values is read on this Broker, so the guard against gathering masked tables
   * doesn't reject it.
   * SQL plans every system table with the cluster scope, so this is how every masked query on the Druid engine runs.
   */
  @Test
  public void testMaskedLocalOnlySystemTableIsReadLocally() throws IOException
  {
    final QueryContextParametersTableDescriptor descriptor = new QueryContextParametersTableDescriptor();
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    final SystemTableQueryClient client = newClient(
        nodeLocator,
        Mockito.mock(DirectDruidClientFactory.class),
        Mockito.mock(QueryScheduler.class),
        Map.of(descriptor.getTableName(), descriptor),
        nonMatchingSelfNode()
    );
    final SystemTableAccess maskingAccess = new SystemTableAccess(null, Map.of("effective_source", "UNAUTHORIZED"));
    final ScanQuery query = Druids.ScanQueryBuilder
        .copy(query(descriptor, Collections.emptyMap()))
        .dataSource(clusterTable(descriptor).withAccess(maskingAccess))
        .build();

    final SystemTableQueryClient.ResolvedQuery<ScanResultValue> resolved = client.resolve(query);
    resolved.closer().close();

    final SystemTableDataSource dataSource =
        Assertions.assertInstanceOf(SystemTableDataSource.class, resolved.query().getDataSource());
    Assertions.assertEquals(SystemTableDataSource.Scope.LOCAL, dataSource.getScope());
    Assertions.assertSame(maskingAccess, dataSource.getAccess());
    Mockito.verifyNoInteractions(nodeLocator);
  }

  /**
   * The Broker validates the Scan it sends to every service,
   * which carries the owning query's filter only when that query reads the system table directly.
   * A {@code server} filter on a join over {@code sys.threads} isn't sent to the services,
   * so the Broker rejects the query before it queries any service.
   */
  @Test
  public void testThreadsServerFilterOnCompositeQueryIsRejectedBeforeFanout()
  {
    final ThreadsTableDescriptor descriptor = new ThreadsTableDescriptor();
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    final SystemTableQueryClient client = newClient(
        nodeLocator,
        directClientFactory,
        Mockito.mock(QueryScheduler.class),
        Map.of(descriptor.getTableName(), descriptor),
        nonMatchingSelfNode()
    );
    final SystemTableDataSource threads = new SystemTableDataSource(descriptor.getTableName())
        .withScope(SystemTableDataSource.Scope.CLUSTER)
        .withAccess(SystemTableAccess.ALL_ROWS);
    final DataSource join = JoinDataSource.create(
        threads,
        threads,
        "j.",
        "thread_id == \"j.thread_id\"",
        JoinType.INNER,
        null,
        ExprMacroTable.nil(),
        null,
        JoinAlgorithm.BROADCAST
    );
    final ScanQuery query = Druids.newScanQueryBuilder()
                                 .dataSource(join)
                                 .eternityInterval()
                                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                 .filters(new SelectorDimFilter("server", "localhost:8082", null))
                                 .build();

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> client.resolve(query));
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
    Assertions.assertTrue(
        e.getMessage().contains("requires a filter on the server column using '=' or 'IN' that applies directly"),
        e.getMessage()
    );
    Mockito.verifyNoInteractions(nodeLocator, directClientFactory);
  }

  /**
   * In a join of a table that only the receiving Broker serves with one gathered from every service, only the
   * gathered table's nodes are located, and the other table is read on this Broker with its own access.
   */
  @Test
  public void testLocalOnlySystemTableInJoinIsNotGathered() throws IOException
  {
    final SystemTableDescriptor localOnly = new TestSystemTableDescriptor()
    {
      @Override
      public String getTableName()
      {
        return "local";
      }

      @Override
      public boolean isLocalOnly()
      {
        return true;
      }
    };
    final SystemTableDescriptor gathered = new TestSystemTableDescriptor()
    {
      @Override
      public boolean isEmptyDiscoveryAllowed()
      {
        return true;
      }
    };
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    Mockito.when(nodeLocator.locate(Mockito.eq(gathered), Mockito.any())).thenReturn(List.of());
    final SystemTableQueryClient client = newClient(
        nodeLocator,
        Mockito.mock(DirectDruidClientFactory.class),
        Mockito.mock(QueryScheduler.class),
        Map.of(localOnly.getTableName(), localOnly, gathered.getTableName(), gathered),
        nonMatchingSelfNode()
    );
    final SystemTableAccess localAccess = new SystemTableAccess(row -> "allowed".equals(row[0]));
    final DataSource join = JoinDataSource.create(
        clusterTable(localOnly).withAccess(localAccess),
        clusterTable(gathered),
        "j.",
        "value == \"j.value\"",
        JoinType.INNER,
        null,
        ExprMacroTable.nil(),
        null,
        JoinAlgorithm.BROADCAST
    );
    final ScanQuery query = Druids.ScanQueryBuilder.copy(query(gathered, Collections.emptyMap()))
                                                   .dataSource(join)
                                                   .build();

    final SystemTableQueryClient.ResolvedQuery<ScanResultValue> resolved = client.resolve(query);
    resolved.closer().close();

    final List<DataSource> children = resolved.query().getDataSource().getChildren();
    final SystemTableDataSource left = Assertions.assertInstanceOf(SystemTableDataSource.class, children.get(0));
    Assertions.assertEquals(SystemTableDataSource.Scope.LOCAL, left.getScope());
    Assertions.assertSame(localAccess, left.getAccess());
    Assertions.assertInstanceOf(InlineDataSource.class, children.get(1));
    Mockito.verify(nodeLocator).locate(Mockito.eq(gathered), Mockito.any());
    Mockito.verifyNoMoreInteractions(nodeLocator);
  }

  private static SystemTableDataSource clusterTable(final SystemTableDescriptor descriptor)
  {
    return new SystemTableDataSource(descriptor.getTableName())
        .withScope(SystemTableDataSource.Scope.CLUSTER)
        .withAccess(SystemTableAccess.ALL_ROWS);
  }

  /**
   * Each node reads only the columns of the table that the query reads, here a column it selects and a column it
   * filters on. The gathered rows hold every column of the table, in the table's order, with the others null.
   */
  @Test
  public void testNodeScansReadOnlyQueriedColumns()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final ScanQuery query = Druids.ScanQueryBuilder.copy(query(descriptor, Collections.emptyMap()))
                                                   .columns("property")
                                                   .filters(new SelectorDimFilter("service_name", "broker-service", null))
                                                   .build();
    final AtomicReference<ScanQuery> nodeQuery = new AtomicReference<>();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          nodeQuery.set((ScanQuery) queryPlus.getQuery());
          return Sequences.simple(
              List.of(
                  // The columns come back in another order than the table's: rows are filled in by column name.
                  new ScanResultValue(
                      null,
                      List.of("property", "service_name"),
                      List.of((Object) new Object[]{"druid.host", "broker-service"})
                  )
              )
          );
        }
    );

    final List<ScanResultValue> results = runToList(client, query);

    Assertions.assertEquals(List.of("service_name", "property"), nodeQuery.get().getColumns());
    Assertions.assertArrayEquals(
        new Object[]{null, "broker-service", null, "druid.host", null, null},
        (Object[]) ((List<?>) results.get(0).getEvents()).get(0)
    );
  }

  /**
   * Each node also reads the columns that the table's row authorizer reads, since the gathered rows are authorized on
   * the Broker. A query that reads no column of the table, as COUNT(*) does, reads one column.
   */
  @Test
  public void testNodeScansReadAuthorizationColumns()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor()
    {
      @Override
      public Set<String> getAuthorizationColumns()
      {
        return Set.of("server");
      }
    };
    final ScanQuery query = Druids.ScanQueryBuilder.copy(query(descriptor, Collections.emptyMap()))
                                                   .columns("property")
                                                   .build();
    final ServerPropertiesTableDescriptor plainDescriptor = new ServerPropertiesTableDescriptor();
    final ScanQuery countQuery = Druids.ScanQueryBuilder.copy(query(plainDescriptor, Collections.emptyMap()))
                                                        .columns("__time")
                                                        .build();

    Assertions.assertEquals(List.of("server", "property"), captureNodeQuery(descriptor, query).getColumns());
    Assertions.assertEquals(List.of("server"), captureNodeQuery(plainDescriptor, countQuery).getColumns());
  }

  /**
   * An aggregation reads the columns of its aggregators, including the columns their filters read, so each node reads
   * them too.
   */
  @Test
  public void testNodeScansReadColumnsOfAggregations()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource(new SystemTableDataSource(descriptor.getTableName()))
                                        .intervals(List.of(Intervals.ETERNITY))
                                        .aggregators(
                                            new FilteredAggregatorFactory(
                                                new CountAggregatorFactory("count"),
                                                new SelectorDimFilter("node_roles", "[broker]", null)
                                            )
                                        )
                                        .build();

    Assertions.assertEquals(List.of("node_roles"), captureNodeQuery(descriptor, query).getColumns());
  }

  /**
   * The columns that a join reads can't be attributed to one of its system tables, so each node reads every column.
   */
  @Test
  public void testNodeScansOfJoinReadEveryColumn()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();

    final List<ScanQuery> nodeQueries = captureNodeQueries(descriptor, selfJoin(descriptor), null, List.of("property"));

    Assertions.assertFalse(nodeQueries.isEmpty());
    for (final ScanQuery nodeQuery : nodeQueries) {
      Assertions.assertEquals(descriptor.getRowSignature().getColumnNames(), nodeQuery.getColumns());
    }
  }

  /**
   * Node scans must not share the caller's response context. A Scan with a limit returns no rows once the context's
   * scanned-row count reaches the limit, so counting node rows there emptied limited Scans over joins.
   */
  @Test
  public void testNodeScansDoNotShareCallerResponseContext()
  {
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    final ResponseContext callerResponseContext = ResponseContext.createEmpty();
    callerResponseContext.initializeRowScanCount();
    final List<ResponseContext> nodeResponseContexts = new ArrayList<>();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          nodeResponseContexts.add(responseContext);
          responseContext.addRowScanCount(100);
          return Sequences.simple(List.of(scanResult(new Object[]{"remote"})));
        }
    );
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final List<ScanResultValue> results = client.createRunner(query)
                                                .run(QueryPlus.wrap(query), callerResponseContext)
                                                .toList();

    Assertions.assertEquals(1, results.size());
    Assertions.assertEquals(1, nodeResponseContexts.size());
    Assertions.assertNotSame(callerResponseContext, nodeResponseContexts.get(0));
    Assertions.assertEquals(0L, callerResponseContext.getRowScanCount());
  }

  /**
   * Delayed node responses verify concurrent fanout through the real {@link DirectDruidClient} transport path.
   */
  @Test
  public void testDirectClientsStartRequestsBeforeWaitingForDelayedResponses() throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final DelayedHttpClient httpClient = new DelayedHttpClient(2);
    final ScheduledExecutorService cancellationExecutor = Executors.newSingleThreadScheduledExecutor();
    final ExecutorService consumerExecutor = Executors.newSingleThreadExecutor();
    try {
      final ScanQuery nodeQuery = Druids.newScanQueryBuilder()
                                             .dataSource(new SystemTableDataSource("test"))
                                             .eternityInterval()
                                             .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                             .context(
                                                 QueryContext.ofMap(QueryContextParameters.QUERY_FAIL_TIME, Long.MAX_VALUE)
                                             )
                                             .build();
      final List<QueryRunner<ScanResultValue>> nodeRunners = List.of(
          directClient(objectMapper, httpClient, "localhost:8081", cancellationExecutor),
          directClient(objectMapper, httpClient, "localhost:8082", cancellationExecutor)
      );
      final Iterable<Object[]> rows = SystemTableQueryClient.scanNodeRows(
          nodeRunners,
          nodeQuery,
          DirectDruidClient.makeResponseContextForQuery()
      );

      final CompletableFuture<List<Object[]>> consumedRows = CompletableFuture.supplyAsync(
          () -> {
            final List<Object[]> result = new ArrayList<>();
            rows.forEach(result::add);
            return result;
          },
          consumerExecutor
      );

      Assertions.assertTrue(httpClient.awaitRequests());
      httpClient.respond(
          0,
          objectMapper.writeValueAsBytes(List.of(scanResult(new Object[]{"first"})))
      );
      httpClient.respond(
          1,
          objectMapper.writeValueAsBytes(List.of(scanResult(new Object[]{"second"})))
      );

      final List<Object[]> result = consumedRows.get(10, TimeUnit.SECONDS);
      Assertions.assertEquals(2, result.size());
      Assertions.assertArrayEquals(new Object[]{"first"}, result.get(0));
      Assertions.assertArrayEquals(new Object[]{"second"}, result.get(1));
    }
    finally {
      consumerExecutor.shutdownNow();
      cancellationExecutor.shutdownNow();
    }
  }

  /**
   * Closing the result of a query that gathered rows from other services cancels every node query, and nothing cancels
   * them before.
   * {@link SystemTableQueryClient#resolve} reads every node response before it returns, so the node responses are
   * already closed by then.
   * The node queries can still be running on their services, which is why the resolved query's closer cancels them.
   */
  @Test
  public void testNodeQueriesAreCancelledOnlyWhenResultIsClosed() throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final DelayedHttpClient httpClient = new DelayedHttpClient(2);
    final ScheduledExecutorService cancellationExecutor = Executors.newSingleThreadScheduledExecutor();
    final ExecutorService consumerExecutor = Executors.newSingleThreadExecutor();
    final QueryScheduler queryScheduler = Mockito.mock(QueryScheduler.class);
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    try {
      final TestClient client = makeDirectClientBackedClient(
          descriptor,
          List.of(testNode(8081), testNode(8082)),
          objectMapper,
          httpClient,
          cancellationExecutor,
          queryScheduler
      );
      final ScanQuery query = query(descriptor, Collections.emptyMap());
      final CompletableFuture<Yielder<ScanResultValue>> yielderFuture = CompletableFuture.supplyAsync(
          () -> Yielders.each(
              client.createRunner(query)
                    .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
          ),
          consumerExecutor
      );

      Assertions.assertTrue(httpClient.awaitRequests());
      httpClient.respond(
          0,
          objectMapper.writeValueAsBytes(
              List.of(scanResult(new Object[]{"first"}), scanResult(new Object[]{"first-extra"}))
          )
      );
      httpClient.respond(
          1,
          objectMapper.writeValueAsBytes(
              List.of(scanResult(new Object[]{"second"}), scanResult(new Object[]{"second-extra"}))
          )
      );
      final Yielder<ScanResultValue> yielder = yielderFuture.get(10, TimeUnit.SECONDS);
      Assertions.assertFalse(yielder.isDone());
      Mockito.verify(queryScheduler, Mockito.never()).cancelQuery(ArgumentMatchers.anyString());

      yielder.close();

      Mockito.verify(queryScheduler, Mockito.times(2)).cancelQuery(
          ArgumentMatchers.argThat(queryId -> queryId.startsWith(SystemTableDataSource.NODE_QUERY_ID_PREFIX))
      );
    }
    finally {
      consumerExecutor.shutdownNow();
      cancellationExecutor.shutdownNow();
    }
  }

  /**
   * A system table wrapped in a filtered datasource, as the DECOUPLED planner plans filtered window queries, is
   * gathered too.
   */
  @Test
  public void testResolvesSystemTableInsideFilteredDataSource()
  {
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();

    assertWrappedSystemTableIsResolved(
        descriptor,
        FilteredDataSource.create(
            new SystemTableDataSource(descriptor.getTableName()),
            new SelectorDimFilter("type", "index_parallel", null)
        )
    );
  }

  /**
   * The DECOUPLED planner plans a filtered window query,
   * such as {@code SELECT thread_name, ROW_NUMBER() OVER (ORDER BY thread_id) FROM sys.threads WHERE server = 'x'},
   * as a window query on a filtered datasource, with no filter of its own.
   * The node scans get the filtered datasource's filter,
   * which {@code sys.threads} requires,
   * and read the columns that it reads.
   */
  @Test
  public void testFilteredDataSourceFilterIsPushedToNodeScans()
  {
    final SystemTableDescriptor descriptor = new ThreadsTableDescriptor();
    final DimFilter serverFilter = new SelectorDimFilter("server", "localhost:8082", null);

    final List<ScanQuery> nodeQueries = captureNodeQueries(
        descriptor,
        FilteredDataSource.create(new SystemTableDataSource(descriptor.getTableName()), serverFilter),
        null,
        List.of("thread_name")
    );

    Assertions.assertEquals(1, nodeQueries.size());
    Assertions.assertEquals(serverFilter, nodeQueries.getFirst().getFilter());
    Assertions.assertEquals(List.of("server", "thread_name"), nodeQueries.getFirst().getColumns());
  }

  /**
   * A filtered datasource's filter is applied with the query's virtual columns,
   * so a filter on a virtual column that replaces a column of the table isn't pushed down,
   * as with the query's own filter.
   */
  @Test
  public void testFilteredDataSourceFilterOnShadowingVirtualColumnIsNotPushed() throws IOException
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final AtomicReference<ScanQuery> nodeQuery = new AtomicReference<>();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          nodeQuery.set((ScanQuery) queryPlus.getQuery());
          return Sequences.empty();
        }
    );
    final ScanQuery query =
        Druids.newScanQueryBuilder()
              .dataSource(
                  FilteredDataSource.create(
                      new SystemTableDataSource(descriptor.getTableName()),
                      new SelectorDimFilter("server", "spoofed", null)
                  )
              )
              .eternityInterval()
              .virtualColumns(
                  VirtualColumns.create(
                      new ExpressionVirtualColumn("server", "'spoofed'", ColumnType.STRING, ExprMacroTable.nil())
                  )
              )
              .build();

    // The resolved query keeps the filtered datasource, which the test client's runner can't run, so only resolve it.
    client.client()
          .resolve(query.withDataSource(authorizedAndGathered(query.getDataSource(), SystemTableAccess.ALL_ROWS)))
          .closer()
          .close();

    Assertions.assertNotNull(nodeQuery.get(), "the node was not queried");
    Assertions.assertNull(nodeQuery.get().getFilter());
  }

  /**
   * Native query form of:
   *
   * <pre>{@code
   * SELECT l.value
   * FROM sys.server_properties AS l
   * JOIN sys.server_properties AS r ON l.property = r.property
   * WHERE r.value = 'match'   -- or the unprefixed l.value = 'match'
   * }</pre>
   *
   * A root filter belongs to the join result, whether or not it uses the right-side join prefix. It must remain on
   * the Broker instead of being copied into either node-local system table scan.
   */
  @ParameterizedTest
  @ValueSource(strings = {"j.value", "value"})
  public void testJoinRootFilterIsNotPushedIntoSystemTableLeaves(final String filterColumn)
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final List<ScanQuery> nodeQueries = captureNodeQueries(
        descriptor,
        selfJoin(descriptor),
        new SelectorDimFilter(filterColumn, "match", null)
    );

    Assertions.assertEquals(2, nodeQueries.size());
    Assertions.assertNull(nodeQueries.get(0).getFilter());
    Assertions.assertNull(nodeQueries.get(1).getFilter());
  }

  /**
   * Native query form of two filtered subqueries joined together:
   *
   * <pre>{@code
   * SELECT l.value
   * FROM (SELECT property, value FROM sys.server_properties WHERE value = 'left') AS l
   * JOIN (SELECT property, value FROM sys.server_properties WHERE value = 'right') AS r
   *   ON l.property = r.property
   * }</pre>
   *
   * Each subquery filter is owned by its own system table leaf and remains eligible for node pushdown.
   */
  @Test
  public void testQueryDataSourceFiltersArePushedOnlyIntoTheirOwningLeaves()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final SelectorDimFilter leftFilter = new SelectorDimFilter("value", "left", null);
    final SelectorDimFilter rightFilter = new SelectorDimFilter("value", "right", null);
    final DataSource dataSource = JoinDataSource.create(
        new QueryDataSource(
            Druids.ScanQueryBuilder.copy(query(descriptor, Collections.emptyMap())).filters(leftFilter).build()
        ),
        new QueryDataSource(
            Druids.ScanQueryBuilder.copy(query(descriptor, Collections.emptyMap())).filters(rightFilter).build()
        ),
        "j.",
        "property == \"j.property\"",
        JoinType.INNER,
        null,
        ExprMacroTable.nil(),
        null,
        JoinAlgorithm.BROADCAST
    );

    final List<ScanQuery> nodeQueries = captureNodeQueries(descriptor, dataSource, null);

    Assertions.assertEquals(2, nodeQueries.size());
    Assertions.assertEquals(leftFilter, nodeQueries.get(0).getFilter());
    Assertions.assertEquals(rightFilter, nodeQueries.get(1).getFilter());
  }

  /**
   * Each query of a union gathers its own system table, with its own filter and deadline.
   * The first query has a filter and the union's deadline.
   * The second query has no filter and its own deadline, which is tighter than the union's.
   */
  @Test
  public void testUnionQueriesGatherWithTheirOwnFilterAndDeadline()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final SelectorDimFilter filter = new SelectorDimFilter("server", "localhost:8082", null);
    final long armDeadline = System.currentTimeMillis() + 60_000L;
    final DataSource dataSource = new QueryDataSource(
        new UnionQuery(
            List.of(
                Druids.ScanQueryBuilder.copy(query(descriptor, Collections.emptyMap())).filters(filter).build(),
                query(descriptor, QueryContext.ofMap(QueryContextParameters.QUERY_FAIL_TIME, armDeadline))
            )
        )
    );

    final List<ScanQuery> nodeQueries = captureNodeQueries(descriptor, dataSource, null);

    Assertions.assertEquals(2, nodeQueries.size());
    Assertions.assertEquals(filter, nodeQueries.get(0).getFilter());
    Assertions.assertNull(nodeQueries.get(1).getFilter());
    Assertions.assertTrue(
        nodeQueries.get(0).context().get(QueryContextParameters.QUERY_FAIL_TIME) > armDeadline
    );
    Assertions.assertEquals(armDeadline, nodeQueries.get(1).context().get(QueryContextParameters.QUERY_FAIL_TIME));
  }

  /**
   * An AND filter is split into its conjuncts, and only the conjuncts that read columns of the table are pushed into
   * node scans.
   * Here {@code other_column} isn't a column of the table, so its conjunct stays on the Broker.
   */
  @Test
  public void testOnlyTableColumnConjunctsArePushed()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    // Matches the test node, which the Broker would otherwise not query.
    final SelectorDimFilter tableFilter = new SelectorDimFilter("service_name", "broker-service", null);
    final ScanQuery nodeQuery = captureNodeQuery(
        descriptor,
        Druids.newScanQueryBuilder()
              .dataSource(new SystemTableDataSource(descriptor.getTableName()))
              .eternityInterval()
              .filters(new AndDimFilter(new SelectorDimFilter("other_column", "match", null), tableFilter))
              .build()
    );

    Assertions.assertEquals(tableFilter, nodeQuery.getFilter());
  }

  /**
   * A table with row-level authorization keeps conjuncts that could fail on a hidden row, such as an expression, off
   * the node scans, which run before the caller's access is applied. The resolved query still applies them.
   */
  @Test
  public void testRowAuthorizedTableKeepsUnsafeConjunctsOffNodeScans()
  {
    final SystemTableDescriptor descriptor = new SupervisorTableDescriptor();
    final EqualityFilter dataSourceFilter = new EqualityFilter("datasource", ColumnType.STRING, "secret", null);
    final ScanQuery nodeQuery = captureNodeQuery(
        descriptor,
        Druids.newScanQueryBuilder()
              .dataSource(new SystemTableDataSource(descriptor.getTableName()))
              .eternityInterval()
              .filters(
                  new AndDimFilter(
                      dataSourceFilter,
                      new ExpressionDimFilter("strlen(spec) > 100", ExprMacroTable.nil())
                  )
              )
              .build()
    );

    Assertions.assertEquals(dataSourceFilter, nodeQuery.getFilter());
  }

  /**
   * The node scans of a table with row-level authorization use the server's scatter-gather limit, since a lower limit
   * set by the caller would fail with the bytes of rows the caller may not see.
   */
  @Test
  public void testRowAuthorizedTableIgnoresCallerScatterGatherLimit()
  {
    final SystemTableDescriptor descriptor = new SupervisorTableDescriptor();
    final ScanQuery nodeQuery = captureNodeQuery(
        descriptor,
        Druids.newScanQueryBuilder()
              .dataSource(new SystemTableDataSource(descriptor.getTableName()))
              .eternityInterval()
              .context(QueryContext.ofMap(QueryContextParameters.MAX_SCATTER_GATHER_BYTES, 1L))
              .build()
    );

    Assertions.assertEquals(
        new ServerConfig().getMaxScatterGatherBytes(),
        nodeQuery.context().get(QueryContextParameters.MAX_SCATTER_GATHER_BYTES)
    );
  }

  /**
   * A virtual column that replaces a column of the table must not reach the node scans: the gathered rows must hold the
   * table's own values, which are authorized on the Broker after they are gathered. Filters on such a column aren't
   * pushed down either.
   */
  @Test
  public void testVirtualColumnShadowingTableColumnIsNotPushed()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final ScanQuery nodeQuery = captureNodeQuery(
        descriptor,
        Druids.newScanQueryBuilder()
              .dataSource(new SystemTableDataSource(descriptor.getTableName()))
              .eternityInterval()
              .virtualColumns(
                  VirtualColumns.create(
                      new ExpressionVirtualColumn("server", "'spoofed'", ColumnType.STRING, ExprMacroTable.nil())
                  )
              )
              .filters(new SelectorDimFilter("server", "spoofed", null))
              .build()
    );

    // The filter on the virtual column must not narrow the nodes queried, so the only node is still queried.
    Assertions.assertNotNull(nodeQuery, "the node was not queried");
    Assertions.assertNull(nodeQuery.getFilter());
    Assertions.assertEquals(VirtualColumns.EMPTY, nodeQuery.getVirtualColumns());
    Assertions.assertEquals(descriptor.getRowSignature().getColumnNames(), nodeQuery.getColumns());
  }

  /**
   * The private node transport always uses plain scan results even when the user query requests by-segment results.
   */
  @Test
  public void testNodeQueryDisablesBySegmentContext()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final AtomicReference<ScanQuery> capturedNodeQuery = new AtomicReference<>();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          capturedNodeQuery.set((ScanQuery) queryPlus.getQuery());
          return Sequences.empty();
        }
    );
    final ScanQuery query = query(descriptor, QueryContext.ofMap(QueryContextParameters.BY_SEGMENT, true));

    client.createRunner(query)
          .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
          .toList();

    Assertions.assertFalse(capturedNodeQuery.get().context().isBySegment());
  }

  /**
   * SELECT * FROM (SELECT * FROM sys.server_properties) must retain the outer query deadline.
   */
  @ParameterizedTest
  @ValueSource(longs = {0L, 7_000L, Long.MAX_VALUE})
  public void testSubqueryRetainsOuterDeadline(final long innerTimeout)
  {
    final AtomicReference<ScanQuery> captured = new AtomicReference<>();
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        ignored -> (queryPlus, responseContext) -> {
          captured.set((ScanQuery) queryPlus.getQuery());
          return Sequences.empty();
        },
        (queryPlus, responseContext) -> {
          final QueryDataSource subquery = (QueryDataSource) queryPlus.getQuery().getDataSource();
          final InlineDataSource inline = (InlineDataSource) subquery.getQuery().getDataSource();
          Assertions.assertFalse(inline.getRows().iterator().hasNext());
          return Sequences.empty();
        }
    );
    final long deadline = System.currentTimeMillis() + 1_000L;
    final ScanQuery inner = query(descriptor, QueryContext.ofMap(QueryContextParameters.TIMEOUT, innerTimeout));
    final ScanQuery outer = query(
        descriptor,
        QueryContext.ofMap(
            QueryContextParameters.QUERY_FAIL_TIME,
            deadline,
            QueryContextParameters.MAX_SCATTER_GATHER_BYTES,
            1_234L
        )
    )
        .withDataSource(new QueryDataSource(inner));

    client.createRunner(outer)
          .run(QueryPlus.wrap(outer), ResponseContext.createEmpty())
          .toList();

    Assertions.assertEquals(deadline, captured.get().context().get(QueryContextParameters.QUERY_FAIL_TIME));
    Assertions.assertEquals(1_234L, captured.get().context().getMaxScatterGatherBytes());
  }

  /**
   * A node query with {@code timeout = 0} retains Druid's no-timeout semantics.
   */
  @Test
  public void testNoTimeoutNodeQueryDoesNotGetImmediateDeadline()
  {
    final AtomicReference<ScanQuery> capturedNodeQuery = new AtomicReference<>();
    final SystemTableDescriptor descriptor = new TestSystemTableDescriptor();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          capturedNodeQuery.set((ScanQuery) queryPlus.getQuery());
          return Sequences.empty();
        }
    );
    final ScanQuery query = query(
        descriptor,
        QueryContext.ofMap(
            QueryContextParameters.TIMEOUT,
            QueryContexts.NO_TIMEOUT,
            QueryContextParameters.QUERY_FAIL_TIME,
            0L
        )
    );

    client.createRunner(query)
          .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
          .toList();

    Assertions.assertEquals(
        JodaUtils.MAX_INSTANT,
        capturedNodeQuery.get().context().get(QueryContextParameters.QUERY_FAIL_TIME)
    );
  }

  /**
   * A node made unavailable by a network failure contributes an {@code error_message} row.
   */
  @Test
  public void testServerPropertiesNodeFailureBecomesErrorRow()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final DiscoveryDruidNode healthyNode = testNode(8081);
    final DiscoveryDruidNode failedNode = testNode(8082);
    final Object[] healthyRow = new Object[]{
        healthyNode.getDruidNode().getHostAndPortToUse(),
        healthyNode.getDruidNode().getServiceName(),
        "[broker]",
        "property",
        "value",
        null
    };
    final AtomicInteger nodeNumber = new AtomicInteger();
    final TestClient client = makeClient(
        descriptor,
        List.of(healthyNode, failedNode),
        ignored -> {
          if (nodeNumber.getAndIncrement() == 0) {
            return (queryPlus, responseContext) -> Sequences.simple(
                List.of(
                    new ScanResultValue(
                        null,
                        descriptor.getRowSignature().getColumnNames(),
                        List.of((Object) healthyRow)
                    )
                )
            );
          }
          return (queryPlus, responseContext) -> {
            throw new QueryInterruptedException(new ConnectException("node unavailable"));
          };
        }
    );
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final List<ScanResultValue> results = client.createRunner(query)
                                                .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                                                .toList();

    Assertions.assertEquals(2, results.size());
    Assertions.assertArrayEquals(healthyRow, (Object[]) ((List<?>) results.get(0).getEvents()).get(0));
    Assertions.assertArrayEquals(
        new Object[]{
            failedNode.getDruidNode().getHostAndPortToUse(),
            failedNode.getDruidNode().getServiceName(),
            "[broker]",
            null,
            null,
            "node unavailable"
        },
        (Object[]) ((List<?>) results.get(1).getEvents()).get(0)
    );
  }

  /**
   * No discovered nodes produce an empty {@code sys.server_properties} result, as in the Bindable path.
   */
  @Test
  public void testServerPropertiesWithNoDiscoveredNodesReturnsEmptyResult()
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final TestClient client = makeClient(
        descriptor,
        Collections.emptyList(),
        (queryPlus, responseContext) -> Sequences.empty()
    );
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final List<ScanResultValue> results = client.createRunner(query)
                                                .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                                                .toList();

    Assertions.assertTrue(results.isEmpty());
  }

  /**
   * Timeouts, cancellations, interruptions, and other failures that do not indicate an unreachable node terminate
   * {@code sys.server_properties} instead of becoming an error row.
   */
  @ParameterizedTest
  @MethodSource("nonAvailabilityFailures")
  public void testServerPropertiesNonAvailabilityFailureIsPropagated(final RuntimeException failure)
  {
    assertServerPropertiesQueryFailureIsPropagated(failure);
  }

  private static Stream<RuntimeException> nonAvailabilityFailures()
  {
    // Only failures to reach a node become failure rows. These cover a query error, an I/O error that isn't a
    // connection failure, and an unexpected error.
    return Stream.of(
        new QueryTimeoutException("node timed out"),
        new QueryInterruptedException(new IOException("malformed response")),
        new RuntimeException("unexpected")
    );
  }

  /**
   * A timeout raised while reading a node response is also propagated.
   */
  @Test
  public void testServerPropertiesMidStreamTimeoutIsPropagated()
  {
    final QueryTimeoutException failure = new QueryTimeoutException("node timed out while streaming");
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> Sequences.simple(List.of(scanResult(new Object[]{"ignored"})))
                                                    .map(result -> {
                                                      throw failure;
                                                    })
    );
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final QueryTimeoutException thrown = Assertions.assertThrows(
        QueryTimeoutException.class,
        () -> client.createRunner(query)
                    .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                    .toList()
    );
    Assertions.assertSame(failure, thrown);
  }

  private static void assertServerPropertiesQueryFailureIsPropagated(final RuntimeException failure)
  {
    final ServerPropertiesTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          throw failure;
        }
    );
    final ScanQuery query = query(descriptor, Collections.emptyMap());

    final RuntimeException thrown = Assertions.assertThrows(
        failure.getClass(),
        () -> client.createRunner(query)
                    .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                    .toList()
    );
    Assertions.assertSame(failure, thrown);
  }

  /**
   * Only filters that compare raw column values with literals can be pushed to node scans, since node scans read rows
   * before they are authorized.
   */
  @Test
  public void testFiltersOnRawValuesCanBePushedToNode()
  {
    final DimFilter pushable = new SelectorDimFilter("supervisor_id", "supervisor-a", null);

    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(pushable));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(
        new InDimFilter("supervisor_id", Set.of("supervisor-a", "supervisor-b"))
    ));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(
        new EqualityFilter("datasource", ColumnType.STRING, "wikipedia", null)
    ));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(
        new LikeDimFilter("supervisor_id", "supervisor-%", null, null)
    ));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(bound(null)));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(
        new TypedInFilter("supervisor_id", ColumnType.STRING, List.of("supervisor-a", "supervisor-b"), null, null)
    ));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(
        new RangeFilter("supervisor_id", ColumnType.STRING, "supervisor-a", "supervisor-c", null, null, null)
    ));
    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(new NullFilter("supervisor_id", null)));
  }

  /**
   * Expressions and extraction functions run code on the row, which may fail or reveal a hidden row, so filters that
   * use them can't be pushed to node scans.
   */
  @Test
  public void testFiltersThatTransformValuesCannotBePushedToNode()
  {
    final DimFilter notPushable = new ExpressionDimFilter("strlen(spec) > 10", ExprMacroTable.nil());

    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(notPushable));
    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(
        new SelectorDimFilter("supervisor_id", "SUPERVISOR-A", new UpperExtractionFn(null))
    ));
    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(
        new LikeDimFilter("supervisor_id", "SUPERVISOR-%", null, new UpperExtractionFn(null))
    ));
    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(bound(new UpperExtractionFn(null))));
  }

  /**
   * NOT, OR and AND filters can be pushed to node scans only if all their children can.
   * One child that can't be pushed, even under an OR that another child would satisfy, keeps the whole filter back.
   */
  @Test
  public void testCompositeFiltersCanBePushedToNodeOnlyIfAllChildrenCan()
  {
    final DimFilter pushable = new SelectorDimFilter("supervisor_id", "supervisor-a", null);
    final DimFilter notPushable = new ExpressionDimFilter("strlen(spec) > 10", ExprMacroTable.nil());

    Assertions.assertTrue(SystemTableQueryClient.canPushToNode(
        new AndDimFilter(new OrDimFilter(pushable, bound(null)), new NotDimFilter(pushable))
    ));

    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(new NotDimFilter(notPushable)));
    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(new OrDimFilter(pushable, notPushable)));
    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(new AndDimFilter(pushable, notPushable)));
    // The filter that can't be pushed is nested two levels deep.
    Assertions.assertFalse(SystemTableQueryClient.canPushToNode(
        new AndDimFilter(pushable, new OrDimFilter(pushable, new NotDimFilter(notPushable)))
    ));
  }

  private static BoundDimFilter bound(@Nullable final UpperExtractionFn extractionFn)
  {
    return new BoundDimFilter(
        "supervisor_id",
        "supervisor-a",
        "supervisor-z",
        false,
        true,
        null,
        extractionFn,
        StringComparators.LEXICOGRAPHIC
    );
  }

  private static Stream<SystemTableDescriptor> nodeColumnDescriptors()
  {
    return Stream.of(new ServerPropertiesTableDescriptor(), new ThreadsTableDescriptor());
  }

  /**
   * An {@code =} filter on {@code server} queries only the matching node, for each table with node columns.
   * Discovery announces the node at {@code localhost:8081} once as a Coordinator and once as an Overlord,
   * and the {@link SystemTableNodeLocator} merges the two, so the node is queried once.
   */
  @ParameterizedTest
  @MethodSource("nodeColumnDescriptors")
  public void testServerEqualityFilterQueriesOnlyMatchingNode(final SystemTableDescriptor descriptor)
  {
    final NarrowingClient client = makeNarrowingClient(descriptor);

    client.run(new EqualityFilter("server", ColumnType.STRING, "localhost:8081", null));

    Assertions.assertEquals(List.of("localhost:8081"), client.createdClients());
    Assertions.assertEquals(List.of("localhost:8081"), client.queriedNodes());
  }

  /**
   * A node with TLS enabled is matched by its TLS {@code host:port},
   * which it reports in its own rows, and not by its plaintext {@code host:port}.
   */
  @Test
  public void testServerFilterMatchesTlsHostAndPort()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final NarrowingClient tlsClient = makeNarrowingClient(descriptor);
    tlsClient.run(new EqualityFilter("server", ColumnType.STRING, "localhost:9088", null));
    Assertions.assertEquals(List.of("localhost:9088"), tlsClient.queriedNodes());

    final NarrowingClient plaintextClient = makeNarrowingClient(descriptor);
    plaintextClient.run(new EqualityFilter("server", ColumnType.STRING, "localhost:8888", null));
    Assertions.assertEquals(List.of(), plaintextClient.queriedNodes());
  }

  /**
   * Filters on {@code server} and {@code service_name} must both allow a node.
   */
  @Test
  public void testServerAndServiceNameFiltersIntersect()
  {
    final SystemTableDescriptor descriptor = new ServerPropertiesTableDescriptor();
    final NarrowingClient client = makeNarrowingClient(descriptor);

    client.run(
        new AndDimFilter(
            new InDimFilter("server", Set.of("localhost:8081", "localhost:8082")),
            new InDimFilter("service_name", Set.of("druid/broker", "druid/historical"))
        )
    );

    Assertions.assertEquals(List.of("localhost:8082"), client.createdClients());
    Assertions.assertEquals(List.of("localhost:8082"), client.queriedNodes());
  }

  /**
   * Filters that don't restrict {@code server} or {@code service_name} to a set of values query every node.
   */
  @ParameterizedTest
  @MethodSource("nonNarrowingFilters")
  public void testNonNarrowingFilterQueriesEveryNode(final DimFilter filter)
  {
    final NarrowingClient client = makeNarrowingClient(new ServerPropertiesTableDescriptor());

    client.run(filter);

    Assertions.assertEquals(ALL_NARROWING_NODES, client.createdClients());
    Assertions.assertEquals(ALL_NARROWING_NODES, client.queriedNodes());
  }

  private static Stream<DimFilter> nonNarrowingFilters()
  {
    // Filters that SystemTableStringFilters can't read, such as LIKE or NOT, are covered by SystemTableStringFiltersTest.
    return Stream.of(
        new OrDimFilter(
            new EqualityFilter("server", ColumnType.STRING, "localhost:8082", null),
            new EqualityFilter("service_name", ColumnType.STRING, "druid/historical", null)
        ),
        new EqualityFilter("property", ColumnType.STRING, "druid.host", null)
    );
  }

  /**
   * A filter that no discovered node matches returns an empty result without querying any node,
   * even for a table whose empty discovery is an error: nodes were discovered, and none of them has rows that match.
   * Tables whose empty discovery is allowed return an empty result either way.
   */
  @Test
  public void testUnmatchedNodeFilterReturnsEmptyResult()
  {
    final NarrowingClient client = makeNarrowingClient(new NoEmptyDiscoveryServerPropertiesTableDescriptor());

    final List<Object[]> rows = client.run(
        new AndDimFilter(
            new EqualityFilter("server", ColumnType.STRING, "localhost:8082", null),
            new EqualityFilter("service_name", ColumnType.STRING, "druid/historical", null)
        )
    );

    Assertions.assertTrue(rows.isEmpty());
    Assertions.assertEquals(List.of(), client.createdClients());
    Assertions.assertEquals(List.of(), client.queriedNodes());
  }

  /**
   * A table whose empty discovery is an error still fails when no node is discovered, whatever the filter.
   */
  @Test
  public void testNoDiscoveredNodeFailsTableWithoutEmptyDiscovery()
  {
    final SystemTableDescriptor descriptor = new NoEmptyDiscoveryServerPropertiesTableDescriptor();
    final TestClient client = makeClient(descriptor, List.of(), (queryPlus, responseContext) -> Sequences.empty());
    final ScanQuery query = Druids.newScanQueryBuilder()
                                 .dataSource(new SystemTableDataSource(descriptor.getTableName()))
                                 .eternityInterval()
                                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                 .filters(new EqualityFilter("server", ColumnType.STRING, "localhost:8082", null))
                                 .build();

    final DruidException e = Assertions.assertThrows(DruidException.class, () -> runToList(client, query));
    Assertions.assertEquals(DruidException.Category.SERVICE_UNAVAILABLE, e.getCategory());
    Assertions.assertEquals("No node is available to serve system table[server_properties]", e.getMessage());
  }

  /**
   * Creates a client for a table served by a Broker, a Coordinator that also runs as an Overlord, a Historical,
   * and a Router with TLS enabled, located by a real {@link SystemTableNodeLocator} from mocked discovery.
   * The client records the nodes it creates clients for and queries.
   * Each node returns one row with its {@code server} and {@code service_name}, whatever the filter.
   */
  private static NarrowingClient makeNarrowingClient(final SystemTableDescriptor descriptor)
  {
    final Map<NodeRole, List<DiscoveryDruidNode>> discoveredNodes = Map.of(
        NodeRole.BROKER, List.of(BROKER_NODE),
        NodeRole.COORDINATOR, List.of(COORDINATOR_NODE),
        NodeRole.OVERLORD, List.of(OVERLORD_ROLE_OF_COORDINATOR_NODE),
        NodeRole.HISTORICAL, List.of(HISTORICAL_NODE),
        NodeRole.ROUTER, List.of(TLS_ROUTER_NODE)
    );
    final DruidNodeDiscoveryProvider discoveryProvider = Mockito.mock(DruidNodeDiscoveryProvider.class);
    Mockito.when(discoveryProvider.getForNodeRole(ArgumentMatchers.any())).thenAnswer(invocation -> {
      final DruidNodeDiscovery discovery = Mockito.mock(DruidNodeDiscovery.class);
      Mockito.when(discovery.getAllNodes())
             .thenReturn(discoveredNodes.getOrDefault(invocation.<NodeRole>getArgument(0), List.of()));
      return discovery;
    });
    final SystemTableNodeLocator nodeLocator = new SystemTableNodeLocator(discoveryProvider, Mockito.mock(OverlordClient.class));

    final Map<String, String> serviceNames = Map.of(
        "localhost:8082", "druid/broker",
        "localhost:8081", "druid/coordinator",
        "localhost:8083", "druid/historical",
        "localhost:9088", "druid/router"
    );
    final List<String> createdClients = Collections.synchronizedList(new ArrayList<>());
    final List<String> queriedNodes = Collections.synchronizedList(new ArrayList<>());
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    Mockito.when(directClientFactory.makeDirectClient(ArgumentMatchers.any())).thenAnswer(invocation -> {
      final String server = ((DruidServer) invocation.getArgument(0)).getHost();
      createdClients.add(server);
      @SuppressWarnings("unchecked")
      final DirectDruidClient<ScanResultValue> directClient = Mockito.mock(DirectDruidClient.class);
      Mockito.when(directClient.run(ArgumentMatchers.any(), ArgumentMatchers.any())).thenAnswer(runInvocation -> {
        queriedNodes.add(server);
        final Object[] row = new Object[descriptor.getRowSignature().size()];
        row[0] = server;
        row[1] = serviceNames.get(server);
        return Sequences.simple(
            List.of(new ScanResultValue(null, descriptor.getRowSignature().getColumnNames(), List.of((Object) row)))
        );
      });
      return directClient;
    });

    final TestClient client = new TestClient(
        newClient(
            nodeLocator,
            directClientFactory,
            Mockito.mock(QueryScheduler.class),
            Map.of(descriptor.getTableName(), descriptor),
            nonMatchingSelfNode()
        ),
        passthroughRunner(descriptor.getRowSignature())
    );
    return new NarrowingClient(client, descriptor, createdClients, queriedNodes);
  }

  /**
   * A client from {@link #makeNarrowingClient}, with the nodes it created clients for and queried.
   */
  private record NarrowingClient(
      TestClient client,
      SystemTableDescriptor descriptor,
      List<String> createdClientLog,
      List<String> queriedNodeLog
  )
  {
    /**
     * Runs a Scan of the table with the filter, and returns the gathered rows.
     */
    List<Object[]> run(final DimFilter filter)
    {
      final ScanQuery query = Druids.newScanQueryBuilder()
                                   .dataSource(new SystemTableDataSource(descriptor.getTableName()))
                                   .eternityInterval()
                                   .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                   .filters(filter)
                                   .build();
      final List<Object[]> rows = new ArrayList<>();
      for (final ScanResultValue result : runToList(client, query)) {
        for (final Object event : (List<?>) result.getEvents()) {
          rows.add((Object[]) event);
        }
      }
      return rows;
    }

    /**
     * The nodes that clients were created for, sorted, since discovery order isn't fixed.
     */
    List<String> createdClients()
    {
      return sorted(createdClientLog);
    }

    /**
     * The nodes that were queried, sorted, since discovery order isn't fixed.
     */
    List<String> queriedNodes()
    {
      return sorted(queriedNodeLog);
    }

    private static List<String> sorted(final List<String> nodes)
    {
      synchronized (nodes) {
        return nodes.stream().sorted().toList();
      }
    }
  }

  /**
   * {@code sys.server_properties}, except that an empty discovery result is an error.
   */
  private static class NoEmptyDiscoveryServerPropertiesTableDescriptor extends ServerPropertiesTableDescriptor
  {
    @Override
    public boolean isEmptyDiscoveryAllowed()
    {
      return false;
    }
  }

  private static TestClient makeClient(
      final SystemTableDescriptor descriptor,
      final List<DiscoveryDruidNode> discoveryNodes,
      final QueryRunner<ScanResultValue> nodeRunner
  )
  {
    return makeClient(descriptor, discoveryNodes, ignored -> nodeRunner);
  }

  private static TestClient makeDirectClientBackedClient(
      final SystemTableDescriptor descriptor,
      final List<DiscoveryDruidNode> discoveryNodes,
      final ObjectMapper objectMapper,
      final HttpClient httpClient,
      final ScheduledExecutorService cancellationExecutor,
      final QueryScheduler queryScheduler
  )
  {
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    Mockito.when(nodeLocator.locate(Mockito.eq(descriptor), Mockito.any())).thenReturn(
        discoveryNodes.stream().map(discoveryNode -> {
          final SystemTableNode systemTableNode = new SystemTableNode(discoveryNode);
          systemTableNode.addNodeRole(discoveryNode.getNodeRole());
          return systemTableNode;
        }).toList()
    );
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    Mockito.when(directClientFactory.makeDirectClient(ArgumentMatchers.any())).thenAnswer(
        invocation -> directClient(
            objectMapper,
            httpClient,
            ((DruidServer) invocation.getArgument(0)).getHost(),
            cancellationExecutor
        )
    );
    final QueryRunner<?> queryRunner = passthroughRunner(descriptor.getRowSignature());
    return new TestClient(
        newClient(
            nodeLocator,
            directClientFactory,
            queryScheduler,
            Map.of(descriptor.getTableName(), descriptor),
            nonMatchingSelfNode()
        ),
        queryRunner
    );
  }

  private static TestClient makeClient(
      final SystemTableDescriptor descriptor,
      final List<DiscoveryDruidNode> discoveryNodes,
      final Function<DruidServer, QueryRunner<ScanResultValue>> nodeRunnerFactory
  )
  {
    return makeClient(
        descriptor,
        discoveryNodes,
        nodeRunnerFactory,
        passthroughRunner(descriptor.getRowSignature())
    );
  }

  private static TestClient makeClient(
      final SystemTableDescriptor descriptor,
      final List<DiscoveryDruidNode> discoveryNodes,
      final Function<DruidServer, QueryRunner<ScanResultValue>> nodeRunnerFactory,
      final QueryRunner<?> queryRunner
  )
  {
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    Mockito.when(nodeLocator.locate(Mockito.eq(descriptor), Mockito.any())).thenReturn(
        discoveryNodes.stream().map(discoveryNode -> {
          final SystemTableNode systemTableNode = new SystemTableNode(discoveryNode);
          systemTableNode.addNodeRole(discoveryNode.getNodeRole());
          return systemTableNode;
        }).toList()
    );

    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    Mockito.when(directClientFactory.makeDirectClient(ArgumentMatchers.any())).thenAnswer(invocation -> {
      final QueryRunner<ScanResultValue> nodeRunner = nodeRunnerFactory.apply(invocation.getArgument(0));
      @SuppressWarnings("unchecked")
      final DirectDruidClient<ScanResultValue> directClient = Mockito.mock(DirectDruidClient.class);
      Mockito.when(directClient.run(ArgumentMatchers.any(), ArgumentMatchers.any())).thenAnswer(
          runInvocation -> nodeRunner.run(
              runInvocation.getArgument(0),
              runInvocation.getArgument(1)
          )
      );
      return directClient;
    });

    return new TestClient(
        newClient(
            nodeLocator,
            directClientFactory,
            Mockito.mock(QueryScheduler.class),
            Map.of(descriptor.getTableName(), descriptor),
            nonMatchingSelfNode()
        ),
        queryRunner
    );
  }

  /**
   * Creates a client that reads no system table locally, for tests whose nodes are all remote.
   */
  private static SystemTableQueryClient newClient(
      final SystemTableNodeLocator nodeLocator,
      final DirectDruidClientFactory directClientFactory,
      final QueryScheduler queryScheduler,
      final Map<String, SystemTableDescriptor> descriptors,
      final DruidNode selfNode
  )
  {
    return new SystemTableQueryClient(
        nodeLocator,
        directClientFactory,
        queryScheduler,
        Mockito.mock(SegmentWrangler.class),
        CONGLOMERATE.getConglomerate(),
        descriptors,
        new ServerConfig(),
        selfNode
    );
  }

  /**
   * A client paired with the runner that stands in for the Broker's walker. {@link #createRunner} resolves the query
   * with the client, as {@code NativeQueryMaker} does, and runs the resolved query with that runner.
   */
  private record TestClient(SystemTableQueryClient client, QueryRunner<?> queryRunner)
  {
    <T> QueryRunner<T> createRunner(final Query<T> query)
    {
      return createRunner(query, SystemTableAccess.ALL_ROWS);
    }

    /**
     * Gives each system table in the query the cluster scope, with the given access attached, as
     * {@code NativeQueryMaker} and {@code QueryLifecycle} do before the Broker walker resolves the query.
     */
    @SuppressWarnings("unchecked")
    <T> QueryRunner<T> createRunner(final Query<T> query, final SystemTableAccess access)
    {
      return (queryPlus, responseContext) -> {
        final SystemTableQueryClient.ResolvedQuery<T> resolvedQuery =
            client.resolve(query.withDataSource(authorizedAndGathered(query.getDataSource(), access)));
        return Sequences.withBaggage(
            ((QueryRunner<T>) queryRunner).run(queryPlus.withQuery(resolvedQuery.query()), responseContext),
            resolvedQuery.closer()
        );
      };
    }
  }

  private static <T> List<T> runToList(final TestClient client, final Query<T> query)
  {
    return client.createRunner(query)
                 .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
                 .toList();
  }

  private static DataSource authorizedAndGathered(final DataSource dataSource, final SystemTableAccess access)
  {
    if (dataSource instanceof SystemTableDataSource systemTable) {
      return systemTable.withAccess(access).withScope(SystemTableDataSource.Scope.CLUSTER);
    }
    return dataSource.withChildren(
        dataSource.getChildren().stream().map(child -> authorizedAndGathered(child, access)).toList()
    );
  }

  private static DruidNode nonMatchingSelfNode()
  {
    return new DruidNode("broker-service", "localhost", false, 9082, null, true, false);
  }

  private static DataSource selfJoin(final SystemTableDescriptor descriptor)
  {
    return JoinDataSource.create(
        new SystemTableDataSource(descriptor.getTableName()),
        new SystemTableDataSource(descriptor.getTableName()),
        "j.",
        "property == \"j.property\"",
        JoinType.INNER,
        null,
        ExprMacroTable.nil(),
        null,
        JoinAlgorithm.BROADCAST
    );
  }

  /**
   * Resolves the query and returns the Scan sent to its only node.
   */
  private static ScanQuery captureNodeQuery(final SystemTableDescriptor descriptor, final Query<?> query)
  {
    final AtomicReference<ScanQuery> capturedNodeQuery = new AtomicReference<>();
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        (queryPlus, responseContext) -> {
          capturedNodeQuery.set((ScanQuery) queryPlus.getQuery());
          return Sequences.empty();
        }
    );
    runToList(client, query);
    return capturedNodeQuery.get();
  }

  private static List<ScanQuery> captureNodeQueries(
      final SystemTableDescriptor descriptor,
      final DataSource dataSource,
      @Nullable final DimFilter filter
  )
  {
    return captureNodeQueries(descriptor, dataSource, filter, null);
  }

  /**
   * Resolves a Scan of the given columns, or of every column if null, on the datasource, and returns the Scans sent
   * to its only node.
   */
  private static List<ScanQuery> captureNodeQueries(
      final SystemTableDescriptor descriptor,
      final DataSource dataSource,
      @Nullable final DimFilter filter,
      @Nullable final List<String> columns
  )
  {
    final List<ScanQuery> nodeQueries = new ArrayList<>();
    final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
    final DiscoveryDruidNode discoveryNode = testNode();
    final SystemTableNode systemTableNode = new SystemTableNode(discoveryNode);
    systemTableNode.addNodeRole(discoveryNode.getNodeRole());
    Mockito.when(nodeLocator.locate(Mockito.eq(descriptor), Mockito.any())).thenReturn(List.of(systemTableNode));
    final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
    Mockito.when(directClientFactory.makeDirectClient(ArgumentMatchers.any())).thenAnswer(ignored -> {
      @SuppressWarnings("unchecked")
      final DirectDruidClient<ScanResultValue> directClient = Mockito.mock(DirectDruidClient.class);
      Mockito.when(directClient.run(ArgumentMatchers.any(), ArgumentMatchers.any())).thenAnswer(invocation -> {
        nodeQueries.add((ScanQuery) ((QueryPlus<?>) invocation.getArgument(0)).getQuery());
        return Sequences.empty();
      });
      return directClient;
    });
    final QueryRunner<?> queryRunner = (queryPlus, responseContext) -> Sequences.empty();
    final TestClient client = new TestClient(
        newClient(
            nodeLocator,
            directClientFactory,
            Mockito.mock(QueryScheduler.class),
            Map.of(descriptor.getTableName(), descriptor),
            nonMatchingSelfNode()
        ),
        queryRunner
    );
    final ScanQuery query = Druids.newScanQueryBuilder()
                                 .dataSource(dataSource)
                                 .eternityInterval()
                                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                 .filters(filter)
                                 .columns(columns)
                                 .build();

    client.createRunner(query)
          .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
          .toList();
    return nodeQueries;
  }

  private static void assertWrappedSystemTableIsResolved(
      final SystemTableDescriptor descriptor,
      final DataSource wrappedDataSource
  )
  {
    final AtomicReference<DataSource> resolvedDataSource = new AtomicReference<>();
    final QueryRunner<ScanResultValue> resolvedQueryRunner = (queryPlus, responseContext) -> {
      resolvedDataSource.set(queryPlus.getQuery().getDataSource());
      return Sequences.empty();
    };
    final TestClient client = makeClient(
        descriptor,
        List.of(testNode()),
        ignored -> (queryPlus, responseContext) -> Sequences.simple(List.of(scanResult(new Object[]{"value"}))),
        resolvedQueryRunner
    );
    final ScanQuery query = Druids.newScanQueryBuilder()
                                 .dataSource(wrappedDataSource)
                                 .eternityInterval()
                                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                 .build();

    client.createRunner(query)
          .run(QueryPlus.wrap(query), ResponseContext.createEmpty())
          .toList();

    Assertions.assertNotNull(resolvedDataSource.get());
    Assertions.assertFalse(containsSystemTableDataSource(resolvedDataSource.get()));
  }

  private static boolean containsSystemTableDataSource(final DataSource dataSource)
  {
    if (dataSource instanceof SystemTableDataSource) {
      return true;
    }
    return dataSource.getChildren().stream().anyMatch(SystemTableQueryClientTest::containsSystemTableDataSource);
  }

  private static QueryRunner<ScanResultValue> passthroughRunner(final RowSignature rowSignature)
  {
    return (queryPlus, responseContext) -> {
      final InlineDataSource dataSource = (InlineDataSource) queryPlus.getQuery().getDataSource();
      return Sequences.simple(dataSource.getRows())
                      .map(row -> new ScanResultValue(null, rowSignature.getColumnNames(), List.of((Object) row)));
    };
  }

  private static ScanQuery query(final SystemTableDescriptor descriptor, final Map<String, Object> context)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource(descriptor.getTableName()))
                 .eternityInterval()
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                 .context(context)
                 .build();
  }

  private static ScanResultValue scanResult(final Object[]... rows)
  {
    return new ScanResultValue(null, List.of("value"), List.of(rows));
  }

  private static DirectDruidClient<ScanResultValue> directClient(
      final ObjectMapper objectMapper,
      final HttpClient httpClient,
      final String host,
      final ScheduledExecutorService cancellationExecutor
  )
  {
    return new DirectDruidClient<>(
        CONGLOMERATE.getConglomerate(),
        QueryRunnerTestHelper.NOOP_QUERYWATCHER,
        objectMapper,
        httpClient,
        "http",
        host,
        new NoopServiceEmitter(),
        cancellationExecutor
    );
  }

  private static class DelayedHttpClient implements HttpClient
  {
    private final List<SettableFuture<java.io.InputStream>> responses;
    private final CountDownLatch requestLatch;
    private final AtomicInteger requestNumber = new AtomicInteger();

    private DelayedHttpClient(final int requestCount)
    {
      responses = new ArrayList<>(requestCount);
      for (int i = 0; i < requestCount; i++) {
        responses.add(SettableFuture.create());
      }
      requestLatch = new CountDownLatch(requestCount);
    }

    private boolean awaitRequests() throws InterruptedException
    {
      return requestLatch.await(10, TimeUnit.SECONDS);
    }

    private void respond(final int request, final byte[] response)
    {
      responses.get(request).set(new ByteArrayInputStream(response));
    }

    @Override
    @SuppressWarnings("unchecked")
    public <Intermediate, Final> com.google.common.util.concurrent.ListenableFuture<Final> go(
        final Request request,
        final HttpResponseHandler<Intermediate, Final> handler,
        final Duration readTimeout
    )
    {
      final SettableFuture<java.io.InputStream> response = responses.get(requestNumber.getAndIncrement());
      requestLatch.countDown();
      return (com.google.common.util.concurrent.ListenableFuture<Final>) response;
    }

    @Override
    public <Intermediate, Final> com.google.common.util.concurrent.ListenableFuture<Final> go(
        final Request request,
        final HttpResponseHandler<Intermediate, Final> handler
    )
    {
      throw new UnsupportedOperationException();
    }
  }

  private static DiscoveryDruidNode testNode()
  {
    return testNode(8082);
  }

  private static DiscoveryDruidNode testNode(final int port)
  {
    return new DiscoveryDruidNode(
        new DruidNode("broker-service", "localhost", false, port, null, true, false),
        NodeRole.BROKER,
        Collections.emptyMap()
    );
  }

  private static class TestSystemTableDescriptor implements SystemTableDescriptor
  {
    private static final RowSignature ROW_SIGNATURE = RowSignature.builder().add("value", null).build();

    @Override
    public String getTableName()
    {
      return "test";
    }

    @Override
    public Set<NodeRole> getNodeRoles()
    {
      return Set.of(NodeRole.BROKER);
    }

    @Override
    public RowSignature getRowSignature()
    {
      return ROW_SIGNATURE;
    }

    @Override
    public org.apache.druid.server.system.table.SystemTableRowAuthorizer getRowAuthorizer()
    {
      return (authenticationResult, authorizerMapper) -> SystemTableAccess.ALL_ROWS;
    }
  }
}
