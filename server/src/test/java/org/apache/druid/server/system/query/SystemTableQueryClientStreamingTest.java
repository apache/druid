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

import org.apache.druid.client.DirectDruidClient;
import org.apache.druid.client.DirectDruidClientFactory;
import org.apache.druid.client.DruidServer;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.ExpressionDimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.topn.TopNQueryBuilder;
import org.apache.druid.segment.SegmentWrangler;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.segment.UnusedSegmentsTableDescriptor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.io.IOException;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Tests how {@link SystemTableQueryClient} reads a table such as {@code sys.unused_segments},
 * which is {@link SystemTableDescriptor#isStreamable() streamable},
 * and which {@link org.apache.druid.server.system.table.SystemTableTargetNodes#ANY_NODE any one} service serves:
 * which services it reads, whether it streams the rows into the query,
 * and whether it pushes the query's limit to the service.
 */
public class SystemTableQueryClientStreamingTest
{
  private static final SystemTableDescriptor DESCRIPTOR = new UnusedSegmentsTableDescriptor();
  private static final DiscoveryDruidNode COORDINATOR_1 = coordinator(8081);
  private static final DiscoveryDruidNode COORDINATOR_2 = coordinator(8091);
  private static final int DATASOURCE = DESCRIPTOR.getRowSignature().indexOf("datasource");

  private static Closer closer;
  private static QueryRunnerFactoryConglomerate conglomerate;

  @BeforeAll
  public static void setUpClass()
  {
    closer = Closer.create();
    conglomerate = QueryStackTests.createQueryRunnerFactoryConglomerate(closer);
  }

  @AfterAll
  public static void tearDownClass() throws IOException
  {
    closer.close();
  }

  /**
   * One service serves the whole table, so only the first of the located services is read.
   */
  @Test
  public void testReadsOnlyFirstService()
  {
    final List<String> hosts = new ArrayList<>();
    final Harness harness = new Harness(server -> {
      hosts.add(server.getHost());
      return rows(row("wiki"));
    });

    Assertions.assertEquals(1, harness.run(scan(null, 0, 0), SystemTableAccess.ALL_ROWS).size());
    Assertions.assertEquals(List.of(COORDINATOR_1.getDruidNode().getHostAndPortToUse()), hosts);
  }

  /**
   * A service that can't be reached is replaced by the next one, before any row is returned.
   */
  @Test
  public void testTriesNextServiceWhenFirstCantBeReached()
  {
    final List<String> hosts = new ArrayList<>();
    final Harness harness = new Harness(server -> {
      hosts.add(server.getHost());
      if (server.getHost().equals(COORDINATOR_1.getDruidNode().getHostAndPortToUse())) {
        return Sequences.simple(() -> {
          throw new QueryInterruptedException(new ConnectException("refused"));
        });
      }
      return rows(row("wiki"));
    });

    final List<Object[]> rows = harness.run(scan(null, 0, 0), SystemTableAccess.ALL_ROWS);
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals("wiki", rows.get(0)[DATASOURCE]);
    Assertions.assertEquals(
        List.of(
            COORDINATOR_1.getDruidNode().getHostAndPortToUse(),
            COORDINATOR_2.getDruidNode().getHostAndPortToUse()
        ),
        hosts
    );
  }

  /**
   * A failure that isn't about reaching the service fails the query, rather than repeating it on another service.
   */
  @Test
  public void testOtherFailureIsNotRetried()
  {
    final AtomicInteger requests = new AtomicInteger();
    final Harness harness = new Harness(server -> {
      requests.incrementAndGet();
      return Sequences.simple(() -> {
        throw new IllegalStateException("metadata store failed");
      });
    });

    Assertions.assertThrows(
        IllegalStateException.class,
        () -> harness.run(scan(null, 0, 0), SystemTableAccess.ALL_ROWS)
    );
    Assertions.assertEquals(1, requests.get());
  }

  /**
   * A Scan over the table reads its rows as they arrive, in small batches, rather than once they have all arrived.
   */
  @Test
  public void testScanStreamsRows()
  {
    final Harness harness = new Harness(server -> rows(row("wiki"), row("koala")));

    final List<Object[]> rows = harness.run(scan(null, 0, 0), SystemTableAccess.ALL_ROWS);
    Assertions.assertEquals(2, rows.size());
    final ScanQuery resolvedQuery = (ScanQuery) harness.resolvedQuery.get();
    Assertions.assertFalse(((InlineDataSource) resolvedQuery.getDataSource()).rowsAreArrayList());
    Assertions.assertEquals(SystemTableQueryClient.STREAMING_BATCH_SIZE, resolvedQuery.getBatchSize());
    final ScanQuery nodeQuery = harness.nodeQueries.get(0);
    Assertions.assertEquals(SystemTableQueryClient.STREAMING_BATCH_SIZE, nodeQuery.getBatchSize());
    Assertions.assertEquals(
        new DruidHttpClientConfig().getMaxQueuedBytes(),
        nodeQuery.context().getMaxQueuedBytes(0)
    );
  }

  /**
   * Timeseries queries, and GROUP BY queries without subtotals, read their rows once, so the rows stream into them too.
   */
  @Test
  public void testTimeseriesAndGroupByStreamRows()
  {
    final DataSource table = new SystemTableDataSource(DESCRIPTOR.getTableName());
    final TimeseriesQuery timeseries = Druids.newTimeseriesQueryBuilder()
                                             .dataSource(table)
                                             .intervals(List.of(Intervals.ETERNITY))
                                             .aggregators(new CountAggregatorFactory("rows"))
                                             .build();
    for (final Query<?> query : List.of(timeseries, groupBy(table))) {
      final Harness harness = new Harness(server -> rows(row("wiki")));
      harness.resolve(query, SystemTableAccess.ALL_ROWS);
      Assertions.assertFalse(
          ((InlineDataSource) harness.resolvedQuery.get().getDataSource()).rowsAreArrayList(),
          query.getType()
      );
    }
  }

  /**
   * A subquery that stops reading early would hold the node scans open until the whole query ends,
   * so the rows of a subquery's table are collected first, even when the subquery reads them once.
   */
  @Test
  public void testSubqueryCollectsRows()
  {
    final Harness harness = new Harness(server -> rows(row("wiki")));
    final GroupByQuery query = groupBy(new QueryDataSource(scan(null, 10, 0)));

    harness.resolve(query, SystemTableAccess.ALL_ROWS);
    final Query<?> subquery = ((QueryDataSource) harness.resolvedQuery.get().getDataSource()).getQuery();
    Assertions.assertTrue(((InlineDataSource) subquery.getDataSource()).rowsAreArrayList());
  }

  /**
   * A TopN query may read its rows more than once, so they are collected first.
   */
  @Test
  public void testTopNCollectsRows()
  {
    final Harness harness = new Harness(server -> rows(row("wiki")));
    final Query<?> query = new TopNQueryBuilder()
        .dataSource(new SystemTableDataSource(DESCRIPTOR.getTableName()))
        .intervals(List.of(Intervals.ETERNITY))
        .dimension("datasource")
        .metric("rows")
        .threshold(10)
        .aggregators(new CountAggregatorFactory("rows"))
        .build();

    harness.resolve(query, SystemTableAccess.ALL_ROWS);
    Assertions.assertTrue(((InlineDataSource) harness.resolvedQuery.get().getDataSource()).rowsAreArrayList());
  }

  /**
   * A limited Scan whose whole filter reaches the service needs only its limit plus its offset in rows from it.
   */
  @Test
  public void testLimitIsPushedDown()
  {
    final ScanQuery nodeQuery = captureNodeQuery(scan(datasourceIs("wiki"), 10, 5), SystemTableAccess.ALL_ROWS);
    Assertions.assertEquals(15, nodeQuery.getScanRowsLimit());
    Assertions.assertEquals(0, nodeQuery.getScanRowsOffset());
  }

  /**
   * A filter the service doesn't get could drop rows the service returned, so the service must return them all.
   */
  @Test
  public void testLimitIsNotPushedDownWithPartOfFilter()
  {
    final ScanQuery nodeQuery = captureNodeQuery(
        scan(new ExpressionDimFilter("strlen(datasource) > 1", ExprMacroTable.nil()), 10, 0),
        SystemTableAccess.ALL_ROWS
    );
    Assertions.assertFalse(nodeQuery.isLimited());
  }

  /**
   * The limit applies after sorting, so every row is needed.
   */
  @Test
  public void testLimitIsNotPushedDownWithOrdering()
  {
    final ScanQuery query = Druids.ScanQueryBuilder.copy(scan(null, 10, 0))
                                                   .orderBy(List.of(OrderBy.descending("start")))
                                                   .build();
    Assertions.assertFalse(captureNodeQuery(query, SystemTableAccess.ALL_ROWS).isLimited());
  }

  /**
   * A caller who may read only some rows gets the limit pushed down only when the filter keeps it to rows it may read.
   */
  @Test
  public void testLimitIsPushedDownOnlyForReadableDatasources()
  {
    final SystemTableAccess wikiOnly = new SystemTableAccess(row -> "wiki".equals(row[DATASOURCE]));

    Assertions.assertTrue(captureNodeQuery(scan(datasourceIs("wiki"), 10, 0), wikiOnly).isLimited());
    Assertions.assertFalse(
        captureNodeQuery(scan(new InDimFilter("datasource", Set.of("wiki", "koala")), 10, 0), wikiOnly).isLimited()
    );
    Assertions.assertFalse(captureNodeQuery(scan(null, 10, 0), wikiOnly).isLimited());
  }

  /**
   * Rows the caller may not read are dropped as they stream, and the closer closes the node scan when reading stops.
   */
  @Test
  public void testStreamedRowsAreAuthorizedAndClosed()
  {
    final AtomicInteger closed = new AtomicInteger();
    final Harness harness = new Harness(
        server -> Sequences.withBaggage(rows(row("wiki"), row("koala"), row("wiki")), closed::incrementAndGet)
    );
    final List<Object[]> rows =
        harness.run(scan(null, 0, 0), new SystemTableAccess(row -> "wiki".equals(row[DATASOURCE])));

    Assertions.assertEquals(2, rows.size());
    Assertions.assertEquals(1, closed.get());
  }

  private static ScanQuery captureNodeQuery(final ScanQuery query, final SystemTableAccess access)
  {
    final Harness harness = new Harness(server -> Sequences.empty());
    harness.run(query, access);
    return harness.nodeQueries.get(0);
  }

  private static ScanQuery scan(@Nullable final DimFilter filter, final long limit, final long offset)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(new SystemTableDataSource(DESCRIPTOR.getTableName()))
                 .eternityInterval()
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                 .filters(filter)
                 .limit(limit)
                 .offset(offset)
                 .context(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 60_000L))
                 .build();
  }

  private static GroupByQuery groupBy(final DataSource dataSource)
  {
    return GroupByQuery.builder()
                       .setDataSource(dataSource)
                       .setInterval(Intervals.ETERNITY)
                       .setGranularity(Granularities.ALL)
                       .setDimensions(new DefaultDimensionSpec("datasource", "d0"))
                       .setAggregatorSpecs(new CountAggregatorFactory("rows"))
                       .setContext(QueryContext.ofMap(QueryContextParameters.TIMEOUT, 60_000L))
                       .build();
  }

  private static DimFilter datasourceIs(final String datasource)
  {
    return new EqualityFilter("datasource", ColumnType.STRING, datasource, null);
  }

  private static Object[] row(final String datasource)
  {
    final Object[] row = new Object[DESCRIPTOR.getRowSignature().size()];
    row[DATASOURCE] = datasource;
    return row;
  }

  private static Sequence<ScanResultValue> rows(final Object[]... rows)
  {
    return Sequences.simple(
        List.of(new ScanResultValue(null, DESCRIPTOR.getRowSignature().getColumnNames(), List.of((Object[]) rows)))
    );
  }

  private static DiscoveryDruidNode coordinator(final int port)
  {
    return new DiscoveryDruidNode(
        new DruidNode("druid/coordinator", "localhost", false, port, null, true, false),
        NodeRole.COORDINATOR,
        Collections.emptyMap()
    );
  }

  /**
   * A client whose located services are {@link #COORDINATOR_1} and then {@link #COORDINATOR_2},
   * each answering node scans with the given function,
   * and which runs the resolved query by returning the rows of its inline datasource.
   */
  private static class Harness
  {
    private final SystemTableQueryClient client;
    private final List<ScanQuery> nodeQueries = new ArrayList<>();
    private final AtomicReference<Query<?>> resolvedQuery = new AtomicReference<>();

    private Harness(final Function<DruidServer, Sequence<ScanResultValue>> nodeResults)
    {
      final SystemTableNodeLocator nodeLocator = Mockito.mock(SystemTableNodeLocator.class);
      Mockito.when(nodeLocator.locate(ArgumentMatchers.eq(DESCRIPTOR), ArgumentMatchers.any())).thenReturn(
          List.of(node(COORDINATOR_1), node(COORDINATOR_2))
      );
      final DirectDruidClientFactory directClientFactory = Mockito.mock(DirectDruidClientFactory.class);
      Mockito.when(directClientFactory.makeDirectClient(ArgumentMatchers.any())).thenAnswer(invocation -> {
        final DruidServer server = invocation.getArgument(0);
        @SuppressWarnings("unchecked")
        final DirectDruidClient<ScanResultValue> directClient = Mockito.mock(DirectDruidClient.class);
        Mockito.when(directClient.run(ArgumentMatchers.any(), ArgumentMatchers.any())).thenAnswer(run -> {
          nodeQueries.add((ScanQuery) ((QueryPlus<?>) run.getArgument(0)).getQuery());
          return nodeResults.apply(server);
        });
        return directClient;
      });
      this.client = new SystemTableQueryClient(
          nodeLocator,
          directClientFactory,
          Mockito.mock(QueryScheduler.class),
          Mockito.mock(SegmentWrangler.class),
          conglomerate,
          Map.of(DESCRIPTOR.getTableName(), DESCRIPTOR),
          new ServerConfig(),
          new DruidHttpClientConfig(),
          new DruidNode("druid/broker", "localhost", false, 8082, null, true, false)
      );
    }

    private static SystemTableNode node(final DiscoveryDruidNode discoveryNode)
    {
      final SystemTableNode node = new SystemTableNode(discoveryNode);
      node.addNodeRole(discoveryNode.getNodeRole());
      return node;
    }

    private SystemTableQueryClient.ResolvedQuery<?> resolve(final Query<?> query, final SystemTableAccess access)
    {
      final SystemTableQueryClient.ResolvedQuery<?> resolved =
          client.resolve(query.withDataSource(gathered(query, access)));
      resolvedQuery.set(resolved.query());
      return resolved;
    }

    /**
     * Resolves the query and reads the rows of its inline datasource, as a Scan over it would, then closes the query.
     */
    private List<Object[]> run(final Query<?> query, final SystemTableAccess access)
    {
      final SystemTableQueryClient.ResolvedQuery<?> resolved = resolve(query, access);
      try (Closer queryCloser = Closer.create()) {
        queryCloser.register(resolved.closer());
        final List<Object[]> rows = new ArrayList<>();
        ((InlineDataSource) resolved.query().getDataSource()).getRows().forEach(rows::add);
        return rows;
      }
      catch (IOException e) {
        throw new RuntimeException(e);
      }
    }

    /**
     * Returns the query's datasource with its system table authorized and gathered from the cluster,
     * as the Broker plans it.
     */
    private static DataSource gathered(final Query<?> query, final SystemTableAccess access)
    {
      return gathered(query.getDataSource(), access);
    }

    private static DataSource gathered(final DataSource dataSource, final SystemTableAccess access)
    {
      if (dataSource instanceof SystemTableDataSource systemTable) {
        return systemTable.withAccess(access).withScope(SystemTableDataSource.Scope.CLUSTER);
      }
      if (dataSource instanceof QueryDataSource queryDataSource) {
        final Query<?> subquery = queryDataSource.getQuery();
        return new QueryDataSource(subquery.withDataSource(gathered(subquery, access)));
      }
      return dataSource;
    }
  }
}
