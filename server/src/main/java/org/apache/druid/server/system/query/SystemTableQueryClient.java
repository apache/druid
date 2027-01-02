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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Iterables;
import com.google.inject.Inject;
import io.netty.channel.ChannelException;
import org.apache.druid.client.DirectDruidClient;
import org.apache.druid.client.DirectDruidClientFactory;
import org.apache.druid.client.DruidServer;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Client;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.java.util.common.JodaUtils;
import org.apache.druid.java.util.common.guava.BaseSequence;
import org.apache.druid.java.util.common.guava.LazySequence;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.guava.Yielder;
import org.apache.druid.java.util.common.guava.Yielders;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContextBuilder;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerFactory;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanResultValue;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.union.UnionQuery;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentWrangler;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.filter.Filters;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.SetAndVerifyContextQueryRunner;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableStringFilters;
import org.apache.druid.server.system.table.SystemTableTargetNodes;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Gathers the rows of system tables from the services that serve them, for the Broker.
 *
 * <p>{@link #resolve} replaces each system table with the {@link SystemTableDataSource.Scope#CLUSTER} scope with an
 * {@link InlineDataSource} holding the rows that the caller may read, gathered with a Scan of the table on each
 * service. The caller then runs the resolved query as usual. Services read the table with an escalated identity, so
 * the rows are filtered here with the caller's {@link SystemTableAccess}, which the Broker attached when it authorized
 * the query.</p>
 */
public class SystemTableQueryClient
{
  private static final String SYSTEM_TABLE_TIER = "_system";
  private static final Logger log = new Logger(SystemTableQueryClient.class);

  /**
   * Rows per batch of the scans of a {@link SystemTableDescriptor#isStreamable() streamable} table,
   * on the service that serves it and on the Broker.
   * A Scan returns a batch only once it is full,
   * so small batches let rows reach the client soon after the service reads them.
   */
  static final int STREAMING_BATCH_SIZE = 512;

  /**
   * Most services that a query on a {@link SystemTableTargetNodes#ANY_NODE} table tries.
   */
  private static final int ANY_NODE_ATTEMPTS = 2;

  /**
   * Most values of the authorization column that a pushed-down limit may be checked against.
   */
  private static final int MAX_LIMIT_PUSHDOWN_AUTHORIZATION_VALUES = 1000;

  private final SystemTableNodeLocator nodeLocator;
  private final DirectDruidClientFactory directDruidClientFactory;
  private final QueryScheduler queryScheduler;
  private final SegmentWrangler segmentWrangler;
  private final QueryRunnerFactoryConglomerate conglomerate;
  private final Map<String, SystemTableDescriptor> tableDescriptors;
  private final ServerConfig serverConfig;
  private final DruidHttpClientConfig httpClientConfig;
  private final DruidNode selfNode;

  @Inject
  public SystemTableQueryClient(
      final SystemTableNodeLocator nodeLocator,
      final DirectDruidClientFactory directDruidClientFactory,
      final QueryScheduler queryScheduler,
      final SegmentWrangler segmentWrangler,
      final QueryRunnerFactoryConglomerate conglomerate,
      final Map<String, SystemTableDescriptor> tableDescriptors,
      final ServerConfig serverConfig,
      @Client final DruidHttpClientConfig httpClientConfig,
      @Self final DruidNode selfNode
  )
  {
    this.nodeLocator = nodeLocator;
    this.directDruidClientFactory = directDruidClientFactory;
    this.queryScheduler = queryScheduler;
    this.segmentWrangler = segmentWrangler;
    this.conglomerate = conglomerate;
    this.tableDescriptors = tableDescriptors;
    this.serverConfig = serverConfig;
    this.httpClientConfig = httpClientConfig;
    this.selfNode = selfNode;
  }

  /**
   * Replaces each system table in the query that has the cluster scope with the rows of the table that the caller may read.
   * The rows are gathered from every service before this method returns,
   * except those of a {@link SystemTableDescriptor#isStreamable() streamable} table that the query reads once,
   * which are read while the resolved query runs.
   * The returned closer cancels any node queries that are still running;
   * the caller must close it once the resolved query is done.
   */
  public <T> ResolvedQuery<T> resolve(final Query<T> query)
  {
    // Node queries derive their timeout and scatter-gather limit from the query, so apply the server's limits first.
    final Query<T> limitedQuery = new SetAndVerifyContextQueryRunner<T>(serverConfig, null)
        .withTimeoutAndMaxScatterGatherBytes(query, serverConfig);
    final NodeSequencesCloser nodeSequencesCloser = new NodeSequencesCloser(queryScheduler);
    try {
      // Rows stream only into the top-level query, which the caller closes as soon as it stops reading.
      // A subquery that stops reading early would hold its node scans open until the whole query ends.
      final DataSource resolvedDataSource =
          limitedQuery.getDataSource() instanceof SystemTableDataSource systemTableDataSource
          ? resolveSystemTable(systemTableDataSource, limitedQuery, nodeSequencesCloser, true)
          : resolveDataSource(limitedQuery.getDataSource(), limitedQuery, nodeSequencesCloser);
      return new ResolvedQuery<>(
          withStreamingBatchSize(limitedQuery.withDataSource(resolvedDataSource)),
          nodeSequencesCloser
      );
    }
    catch (Throwable t) {
      throw CloseableUtils.closeAndWrapInCatch(t, nodeSequencesCloser);
    }
  }

  /**
   * Returns a Scan over rows that stream from a service with batches of at most {@link #STREAMING_BATCH_SIZE} rows,
   * so that it returns its rows as they arrive rather than once it has read a full batch of the default size.
   */
  @SuppressWarnings("unchecked")
  private static <T> Query<T> withStreamingBatchSize(final Query<T> query)
  {
    if (query instanceof ScanQuery scanQuery
        && scanQuery.getDataSource() instanceof InlineDataSource inlineDataSource
        && !inlineDataSource.rowsAreArrayList()
        && scanQuery.getBatchSize() > STREAMING_BATCH_SIZE) {
      return (Query<T>) Druids.ScanQueryBuilder.copy(scanQuery).batchSize(STREAMING_BATCH_SIZE).build();
    }
    return query;
  }

  /**
   * A query whose system tables were replaced with inline rows.
   *
   * @param query  the resolved query
   * @param closer cancels the node queries that are still running; close it once the query is done
   */
  public record ResolvedQuery<T>(Query<T> query, Closeable closer)
  {
  }

  private DataSource resolveDataSource(
      final DataSource dataSource,
      final Query<?> owningQuery,
      final NodeSequencesCloser nodeSequencesCloser
  )
  {
    if (dataSource instanceof SystemTableDataSource systemTableDataSource) {
      return resolveSystemTable(systemTableDataSource, owningQuery, nodeSequencesCloser, false);
    }

    final Query<?> childOwningQuery;
    final DataSource resolvedParent;
    if (dataSource instanceof QueryDataSource queryDataSource) {
      final Query<?> childQuery = queryDataSource.getQuery();
      // An inner query may tighten the outer guardrails, but must not discard them before node fanout.
      childOwningQuery = withGuardrails(childQuery, owningQuery);
      if (childQuery instanceof UnionQuery unionQuery) {
        // Each child of a union is the datasource of one of its queries, which owns that child. Guard the original
        // queries: the guarded union has given every query the union's limits, losing any tighter limits of its own.
        final List<Query<?>> resolvedArms = new ArrayList<>();
        for (final Query<?> arm : unionQuery.getQueries()) {
          final Query<?> guardedArm = withGuardrails(arm, childOwningQuery);
          resolvedArms.add(
              guardedArm.withDataSource(
                  resolveDataSource(guardedArm.getDataSource(), guardedArm, nodeSequencesCloser)
              )
          );
        }
        return new QueryDataSource(new UnionQuery(resolvedArms, childOwningQuery.getContext()));
      }
      resolvedParent = new QueryDataSource(childOwningQuery);
    } else {
      childOwningQuery = owningQuery;
      resolvedParent = dataSource;
    }
    final List<DataSource> resolvedChildren = new ArrayList<>();
    for (final DataSource child : dataSource.getChildren()) {
      resolvedChildren.add(
          resolveDataSource(
              child,
              childOwningQuery,
              nodeSequencesCloser
          )
      );
    }
    return resolvedParent.withChildren(resolvedChildren);
  }

  /**
   * Resolves a system table that the owning query reads.
   *
   * @param isTopLevel whether the owning query is the query being resolved, rather than one of its subqueries
   */
  private DataSource resolveSystemTable(
      final SystemTableDataSource dataSource,
      final Query<?> owningQuery,
      final NodeSequencesCloser nodeSequencesCloser,
      final boolean isTopLevel
  )
  {
    if (dataSource.getScope() != SystemTableDataSource.Scope.CLUSTER) {
      return dataSource;
    }
    final SystemTableDescriptor descriptor = tableDescriptors.get(dataSource.getTable());
    if (descriptor != null && descriptor.isLocalOnly()) {
      // This Broker serves the whole table, so read its own rows rather than gathering them from every service.
      return dataSource.withScope(SystemTableDataSource.Scope.LOCAL);
    }
    return resolveSystemTableDataSource(dataSource, owningQuery, nodeSequencesCloser, isTopLevel);
  }

  /**
   * Returns the inner query with the outer query's deadline and scatter-gather limit, where they are tighter.
   */
  private static Query<?> withGuardrails(final Query<?> innerQuery, final Query<?> outerQuery)
  {
    return innerQuery.withOverriddenContext(
        QueryContext.ofMap(
            QueryContextParameters.QUERY_FAIL_TIME,
            Math.min(getNodeFailTime(outerQuery), getNodeFailTime(innerQuery)),
            QueryContextParameters.MAX_SCATTER_GATHER_BYTES,
            Math.min(outerQuery.context().getMaxScatterGatherBytes(), innerQuery.context().getMaxScatterGatherBytes())
        )
    );
  }

  private InlineDataSource resolveSystemTableDataSource(
      final SystemTableDataSource dataSource,
      final Query<?> owningQuery,
      final NodeSequencesCloser nodeSequencesCloser,
      final boolean isTopLevel
  )
  {
    final SystemTableDescriptor descriptor = tableDescriptors.get(dataSource.getTable());
    if (descriptor == null) {
      throw DruidException.defensive("No routing descriptor is registered for system table[%s]", dataSource.getTable());
    }

    final SystemTableAccess access = dataSource.getAccess();
    if (access == null) {
      throw DruidException.defensive("System table[%s] was not authorized before execution", dataSource.getTable());
    }
    if (access.masksValues()) {
      // Node scans filter rows before the Broker masks them, so a filter on a masked value could reveal it.
      // Tables whose access masks values are read on the Broker that receives the query.
      throw DruidException.defensive(
          "System table[%s] masks values, so its rows can't be gathered from other services",
          dataSource.getTable()
      );
    }
    final ScanQuery nodeQuery = makeNodeQuery(dataSource, descriptor, owningQuery, access);
    final List<SystemTableNode> nodes = nodeLocator.locate(descriptor, nodeQuery);
    if (nodes.isEmpty() && !descriptor.isEmptyDiscoveryAllowed()) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                          .build("No node is available to serve system table[%s]", dataSource.getTable());
    }

    final List<QueryRunner<ScanResultValue>> nodeRunners =
        descriptor.getTargetNodes() == SystemTableTargetNodes.ANY_NODE && !nodes.isEmpty()
        ? List.of(makeAnyNodeRunner(nodeQuery, nodes, nodeSequencesCloser))
        : makeNodeRunners(nodeQuery, descriptor, nodes, nodeSequencesCloser);

    final NodeSequenceCloser nodeSequenceCloser = new NodeSequenceCloser();
    nodeSequencesCloser.add(nodeSequenceCloser);
    // Node scans get their own response context. Sharing the caller's would add the node scans' row counts to the
    // Broker query's, and a Scan with a limit returns no rows once that count reaches the limit. For example, the
    // node scans of a join's right side would empty a limited Scan over the join before it read its left side.
    final Iterable<Object[]> nodeRows = scanNodeRows(
        nodeRunners,
        nodeQuery,
        DirectDruidClient.makeResponseContextForQuery(),
        descriptor.getRowSignature(),
        nodeSequenceCloser
    );
    if (isTopLevel && descriptor.isStreamable() && readsRowsOnce(dataSource, owningQuery)) {
      // The query reads the rows once, as they arrive, so stream them into it rather than holding them all.
      // Their iterable can be read only once, and the query's closer closes the node scans if it stops reading early.
      return InlineDataSource.fromIterable(
          access.apply(nodeRows, descriptor.getRowSignature()),
          descriptor.getRowSignature()
      );
    }
    // Collect the rows into a list: an inline datasource backed by a list can be read more than once, and window
    // queries can read it as RowsAndColumns. The node scans' scatter-gather limit bounds the rows held here, per
    // table, and the Broker's own rows aren't counted against it.
    final ArrayList<Object[]> rows = new ArrayList<>();
    access.apply(nodeRows, descriptor.getRowSignature()).forEach(rows::add);
    return InlineDataSource.fromIterable(rows, descriptor.getRowSignature());
  }

  /**
   * Whether the owning query reads the table's rows only once, in order, so they can stream into it:
   * a Scan, a timeseries query, or a GROUP BY query without subtotals, directly over the table.
   * Other queries, such as TopN queries, joins and window queries, may read their rows more than once or as a list.
   */
  private static boolean readsRowsOnce(final SystemTableDataSource dataSource, final Query<?> owningQuery)
  {
    if (!owningQuery.getDataSource().equals(dataSource)) {
      return false;
    }
    return owningQuery instanceof ScanQuery
           || owningQuery instanceof TimeseriesQuery
           || (owningQuery instanceof GroupByQuery groupByQuery && groupByQuery.getSubtotalsSpec() == null);
  }

  private ScanQuery makeNodeQuery(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor,
      final Query<?> owningQuery,
      final SystemTableAccess access
  )
  {
    // The node endpoint always returns plain ScanResultValue objects. bySegment belongs to the user-facing query and
    // would make DirectDruidClient deserialize this private transport using an incompatible result type.
    final DimFilter nodeFilter = getNodeScanFilter(dataSource, descriptor, owningQuery);
    final Druids.ScanQueryBuilder builder =
        Druids.newScanQueryBuilder()
              .dataSource(dataSource)
              .eternityInterval()
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
              .limit(getNodeLimit(dataSource, nodeFilter, descriptor, owningQuery, access))
              .filters(nodeFilter)
              .columns(getNodeScanColumns(dataSource, descriptor, owningQuery))
              .context(owningQuery.withOverriddenContext(makeNodeContextOverrides(descriptor, owningQuery))
                                  .getContext());
    if (descriptor.isStreamable()) {
      builder.batchSize(STREAMING_BATCH_SIZE);
    }
    // The service that runs the Scan derives the row limit its provider may stop at from the Scan's limit.
    return builder.build();
  }

  /**
   * Returns the most rows the node Scan needs to return, or {@link Long#MAX_VALUE} for every row.
   * A limited Scan over a {@link SystemTableDescriptor#isStreamable() streamable} table, without an ordering,
   * needs only its limit plus its offset in rows, as long as every row the node Scan returns reaches it:
   * when the node Scan has the Scan's whole filter, and the caller may read every row the filter matches.
   * Otherwise the Broker drops some returned rows, so the node Scan must return them all;
   * the Broker still stops reading them once the Scan has its rows.
   */
  private static long getNodeLimit(
      final SystemTableDataSource dataSource,
      @Nullable final DimFilter nodeFilter,
      final SystemTableDescriptor descriptor,
      final Query<?> owningQuery,
      final SystemTableAccess access
  )
  {
    if (!descriptor.isStreamable()
        || !dataSource.equals(owningQuery.getDataSource())
        || !(owningQuery instanceof ScanQuery scanQuery)
        || !scanQuery.isLimited()
        || !scanQuery.getOrderBys().isEmpty()) {
      return Long.MAX_VALUE;
    }
    final List<DimFilter> nodeConjuncts = getConjuncts(nodeFilter);
    if (getConjuncts(scanQuery.getFilter()).size() != nodeConjuncts.size()
        || !allowsEveryRow(nodeConjuncts, descriptor, access)) {
      return Long.MAX_VALUE;
    }
    final long limit = scanQuery.getScanRowsLimit() + scanQuery.getScanRowsOffset();
    // A sum that overflows means no useful limit.
    return limit <= 0 ? Long.MAX_VALUE : limit;
  }

  /**
   * Whether the caller may read every row that matches all the given filters.
   * That holds when the caller may read every row,
   * or when the table's access reads one column and the filters require it to equal one of a few values,
   * each of which the access allows.
   */
  private static boolean allowsEveryRow(
      final List<DimFilter> filters,
      final SystemTableDescriptor descriptor,
      final SystemTableAccess access
  )
  {
    if (access.rowPredicate() == null) {
      return true;
    }
    if (descriptor.getAuthorizationColumns().size() != 1) {
      return false;
    }
    final String column = Iterables.getOnlyElement(descriptor.getAuthorizationColumns());
    final Set<String> values =
        SystemTableStringFilters.getStringValues(filters.stream().map(Filters::toFilter).toList()).get(column);
    if (values == null || values.size() > MAX_LIMIT_PUSHDOWN_AUTHORIZATION_VALUES) {
      return false;
    }
    final int columnNumber = descriptor.getRowSignature().indexOf(column);
    for (final String value : values) {
      final Object[] row = new Object[descriptor.getRowSignature().size()];
      row[columnNumber] = value;
      if (!access.rowPredicate().test(row)) {
        return false;
      }
    }
    return true;
  }

  private Map<String, Object> makeNodeContextOverrides(
      final SystemTableDescriptor descriptor,
      final Query<?> owningQuery
  )
  {
    final QueryContextBuilder overrides =
        QueryContext.builder()
                    .put(QueryContextParameters.QUERY_FAIL_TIME, getNodeFailTime(owningQuery))
                    .put(QueryContextParameters.BY_SEGMENT, false);
    if (descriptor.isStreamable()) {
      // Let a slow reader slow the service down, rather than queue the table's rows on this Broker.
      overrides.put(
          QueryContextParameters.MAX_QUEUED_BYTES,
          owningQuery.context().getMaxQueuedBytes(httpClientConfig.getMaxQueuedBytes())
      );
    }
    if (descriptor.hasRowLevelAuthorization()) {
      // The node scans read rows the caller may not see, so a limit the caller lowered must not report their bytes.
      overrides.put(QueryContextParameters.MAX_SCATTER_GATHER_BYTES, serverConfig.getMaxScatterGatherBytes());
    }
    return overrides.toMap();
  }

  private List<QueryRunner<ScanResultValue>> makeNodeRunners(
      final ScanQuery nodeQuery,
      final SystemTableDescriptor descriptor,
      final List<SystemTableNode> nodes,
      final NodeSequencesCloser nodeSequencesCloser
  )
  {
    final List<QueryRunner<ScanResultValue>> nodeRunners = new ArrayList<>();
    for (final SystemTableNode node : nodes) {
      nodeRunners.add(
          (queryPlus, responseContext) -> recoverNodeFailure(
              () -> runNodeQuery(nodeQuery, node, nodeSequencesCloser, queryPlus, responseContext),
              node,
              descriptor
          )
      );
    }
    return nodeRunners;
  }

  private Sequence<ScanResultValue> runNodeQuery(
      final ScanQuery nodeQuery,
      final SystemTableNode node,
      final NodeSequencesCloser nodeSequencesCloser,
      final QueryPlus<ScanResultValue> queryPlus,
      final ResponseContext responseContext
  )
  {
    final String nodeResourceId = UUID.randomUUID().toString();
    final String nodeQueryId = SystemTableDataSource.NODE_QUERY_ID_PREFIX + UUID.randomUUID();
    final ScanQuery subNativeQuery = nodeQuery.withOverriddenContext(
        QueryContext.ofMap(
            QueryContextParameters.QUERY_ID,
            nodeQueryId,
            QueryContextParameters.QUERY_RESOURCE_ID,
            nodeResourceId
        )
    );
    if (SystemTableNodeLocator.sameServer(
        selfNode.getUriToUse(),
        node.getDiscoveryNode().getDruidNode().getUriToUse()
    )) {
      // Read this Broker's rows directly rather than over HTTP. Like the other services, which read the table with an
      // escalated identity, return every row: the rows are authorized once they are gathered. This doesn't go through
      // a walker, so the node scan doesn't take a second scheduler lane besides the query's own.
      final SystemTableDataSource localDataSource =
          ((SystemTableDataSource) subNativeQuery.getDataSource()).withAccess(SystemTableAccess.ALL_ROWS);
      // Derive the row limit the provider may stop at from the Scan's limit, as the other services do.
      final ScanQuery localQuery = SystemTableQuerySegmentWalker.withRowLimit(subNativeQuery.withDataSource(localDataSource));
      final Segment segment = Iterables.getOnlyElement(
          segmentWrangler.getSegmentsForIntervals(localQuery.getDataSource(), localQuery.getIntervals())
      );
      final QueryRunnerFactory<ScanResultValue, ScanQuery> factory = conglomerate.findFactory(localQuery);
      // The Scan runner reads the deadline from the response context, and has none without it.
      if (responseContext.getTimeoutTime() == null) {
        responseContext.putTimeoutTime(getNodeFailTime(localQuery));
      }
      return factory.createRunner(segment).run(queryPlus.withQuery(localQuery), responseContext);
    }

    final QueryRunner<ScanResultValue> nodeRunner =
        directDruidClientFactory.makeDirectClient(toDruidServer(node.getDiscoveryNode()));
    nodeSequencesCloser.addQueryId(nodeQueryId);
    return nodeRunner.run(queryPlus.withQuery(subNativeQuery), responseContext);
  }

  /**
   * Returns a runner that reads the table from the first of the given services, each of which serves the whole table.
   * If that service can't be reached before it returns its first batch of rows, it reads from the next one instead,
   * up to {@link #ANY_NODE_ATTEMPTS} services.
   * A failure after the first batch fails the query, since retrying would return the earlier rows again.
   */
  private QueryRunner<ScanResultValue> makeAnyNodeRunner(
      final ScanQuery nodeQuery,
      final List<SystemTableNode> nodes,
      final NodeSequencesCloser nodeSequencesCloser
  )
  {
    final int attempts = Math.min(ANY_NODE_ATTEMPTS, nodes.size());
    return (queryPlus, responseContext) -> new LazySequence<>(() -> {
      Exception previousFailure = null;
      for (int attempt = 0; ; attempt++) {
        final SystemTableNode node = nodes.get(attempt);
        final Yielder<ScanResultValue> yielder;
        try {
          // Reading the first batch waits for the service's response, so a service that can't be reached fails here.
          yielder = Yielders.each(runNodeQuery(nodeQuery, node, nodeSequencesCloser, queryPlus, responseContext));
        }
        catch (Exception e) {
          if (previousFailure != null) {
            e.addSuppressed(previousFailure);
          }
          // A query that was closed meanwhile can fail like an unreachable service, so don't retry it.
          if (attempt + 1 >= attempts || !isNodeAvailabilityFailure(e) || nodeSequencesCloser.isClosed()) {
            throw propagate(e);
          }
          previousFailure = e;
          log.warn(
              e,
              "Could not reach service[%s] for system table[%s]; trying another.",
              node.getDiscoveryNode().getDruidNode().getHostAndPortToUse(),
              ((SystemTableDataSource) nodeQuery.getDataSource()).getTable()
          );
          continue;
        }
        return yielderSequence(yielder);
      }
    });
  }

  /**
   * Returns a sequence of the values of a yielder that has read its first value, which can be read once.
   */
  private static <T> Sequence<T> yielderSequence(final Yielder<T> firstYielder)
  {
    return new BaseSequence<>(
        new BaseSequence.IteratorMaker<T, YielderIterator<T>>()
        {
          @Override
          public YielderIterator<T> make()
          {
            return new YielderIterator<>(firstYielder);
          }

          @Override
          public void cleanup(final YielderIterator<T> iterator)
          {
            CloseableUtils.closeAndWrapExceptions(iterator);
          }
        }
    );
  }

  private static class YielderIterator<T> implements Iterator<T>, Closeable
  {
    @Nullable
    private Yielder<T> yielder;

    private YielderIterator(final Yielder<T> yielder)
    {
      this.yielder = yielder;
    }

    @Override
    public boolean hasNext()
    {
      return yielder != null && !yielder.isDone();
    }

    @Override
    public T next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      final Yielder<T> currentYielder = Preconditions.checkNotNull(yielder);
      final T value = currentYielder.get();
      yielder = currentYielder.next(null);
      return value;
    }

    @Override
    public void close() throws IOException
    {
      final Yielder<T> currentYielder = yielder;
      yielder = null;
      if (currentYielder != null) {
        currentYielder.close();
      }
    }
  }

  /**
   * Returns the rows returned by the node scan runners, which can be read once. Reading them starts every node scan
   * before waiting for any response, and the rows are read while the responses arrive.
   */
  static Iterable<Object[]> scanNodeRows(
      final List<QueryRunner<ScanResultValue>> nodeRunners,
      final Query<ScanResultValue> nodeQuery,
      final ResponseContext responseContext
  )
  {
    return scanNodeRows(
        nodeRunners,
        nodeQuery,
        responseContext,
        null,
        new NodeSequenceCloser()
    );
  }

  /**
   * @param signature if not null, the table's row signature.
   *                  Each row is returned with the table's columns, in the signature's order, and the columns the node
   *                  scans didn't read are null.
   */
  private static Iterable<Object[]> scanNodeRows(
      final List<QueryRunner<ScanResultValue>> nodeRunners,
      final Query<ScanResultValue> nodeQuery,
      final ResponseContext responseContext,
      @Nullable final RowSignature signature,
      final NodeSequenceCloser nodeSequenceCloser
  )
  {
    final Sequence<Object[]> rows = new LazySequence<>(() -> {
      final List<Sequence<ScanResultValue>> nodeSequences = new ArrayList<>();
      for (final QueryRunner<ScanResultValue> nodeRunner : nodeRunners) {
        // DirectDruidClient.run starts its asynchronous HTTP request. Start every request before waiting for any
        // response so slow nodes do not serialize the entire system-table query.
        nodeSequences.add(nodeRunner.run(QueryPlus.wrap(nodeQuery), responseContext));
      }
      // Node scans have no cross-node ordering. Consume them in discovery order so a ready node can yield rows without
      // MergeSequence first initializing every other node sequence. The HTTP requests were all started above.
      return Sequences.concat(nodeSequences).flatMap(scanResult -> rowsFromScanResult(scanResult, signature));
    });
    return sequenceAsIterable(rows, nodeSequenceCloser);
  }

  private static Sequence<ScanResultValue> recoverNodeFailure(
      final Supplier<Sequence<ScanResultValue>> sequenceSupplier,
      final SystemTableNode node,
      final SystemTableDescriptor descriptor
  )
  {
    final Sequence<ScanResultValue> sequence;
    try {
      sequence = sequenceSupplier.get();
    }
    catch (Exception failure) {
      return failureSequence(failure, node, descriptor);
    }
    return recoveringSequence(new NodeQuerySequence(node, sequence), descriptor);
  }

  private static Sequence<ScanResultValue> recoveringSequence(
      final NodeQuerySequence nodeQuerySequence,
      final SystemTableDescriptor descriptor
  )
  {
    return new BaseSequence<>(
        new BaseSequence.IteratorMaker<ScanResultValue, RecoveringNodeIterator>()
        {
          @Override
          public RecoveringNodeIterator make()
          {
            return new RecoveringNodeIterator(nodeQuerySequence, descriptor);
          }

          @Override
          public void cleanup(final RecoveringNodeIterator iterator)
          {
            CloseableUtils.closeAndWrapExceptions(iterator);
          }
        }
    );
  }

  private static Sequence<ScanResultValue> failureSequence(
      final Exception failure,
      final SystemTableNode node,
      final SystemTableDescriptor descriptor
  )
  {
    if (!isNodeAvailabilityFailure(failure)) {
      throw propagate(failure);
    }
    return descriptor.getNodeFailureRow(
        node.getDiscoveryNode().getDruidNode(),
        node.getNodeRoles(),
        failure
    ).map(
        row -> Sequences.simple(
            List.of(
                new ScanResultValue(
                    null,
                    descriptor.getRowSignature().getColumnNames(),
                    List.of((Object) row)
                )
            )
        )
    ).orElseThrow(() -> QueryInterruptedException.wrapIfNeeded(failure));
  }

  private static boolean isNodeAvailabilityFailure(final Throwable failure)
  {
    Throwable cause = failure;
    while (cause != null) {
      if (cause instanceof SocketException
          || cause instanceof UnknownHostException
          || cause instanceof EOFException
          || cause instanceof ClosedChannelException
          || cause instanceof ChannelException) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  private static RuntimeException propagate(final Exception failure)
  {
    if (failure instanceof RuntimeException runtimeException) {
      return runtimeException;
    } else if (failure instanceof TimeoutException) {
      return new QueryTimeoutException(failure.getMessage());
    } else {
      if (failure instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return QueryInterruptedException.wrapIfNeeded(failure);
    }
  }

  private static Sequence<Object[]> rowsFromScanResult(
      final ScanResultValue scanResult,
      @Nullable final RowSignature signature
  )
  {
    final Sequence<Object[]> rows =
        Sequences.simple((List<?>) scanResult.getEvents())
                 .map(event -> event instanceof Object[] ? (Object[]) event : ((List<?>) event).toArray());
    final List<String> columns = scanResult.getColumns();
    if (signature == null || signature.getColumnNames().equals(columns)) {
      return rows;
    }
    // The node scan read only some columns of the table.
    // Return its rows with every column of the table, in the table's order, as the gathered rows are given the table's
    // row signature.
    // Failure rows already have every column.
    final int[] positions = new int[columns.size()];
    for (int i = 0; i < positions.length; i++) {
      positions[i] = signature.indexOf(columns.get(i));
    }
    return rows.map(row -> {
      final Object[] tableRow = new Object[signature.size()];
      for (int i = 0; i < positions.length; i++) {
        if (positions[i] >= 0) {
          tableRow[positions[i]] = row[i];
        }
      }
      return tableRow;
    });
  }

  /**
   * Returns the columns to read on each node, with their types, in the table's order.
   * They are the columns of the table that the query reads, and the columns that the table's row authorizer reads,
   * since the gathered rows are authorized on the Broker.
   * Every column is read when the query reads the table through another datasource, such as a join, a union datasource
   * or an unnest, whose columns can't be attributed to the table, or when the query can't say which columns it reads.
   * A subquery owns the table it reads, so its own columns are read.
   */
  private static RowSignature getNodeScanColumns(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor,
      final Query<?> query
  )
  {
    final RowSignature signature = descriptor.getRowSignature();
    final Set<String> requiredColumns = dataSource.equals(query.getDataSource()) ? query.getRequiredColumns() : null;
    final SystemTableColumnSelection columns =
        SystemTableColumnSelection.of(signature, requiredColumns, descriptor.getAuthorizationColumns());
    final RowSignature.Builder nodeScanColumns = RowSignature.builder();
    boolean anyColumn = false;
    for (int column = 0; column < signature.size(); column++) {
      if (columns.isRead(column)) {
        nodeScanColumns.add(signature.getColumnName(column), signature.getColumnType(column).orElse(null));
        anyColumn = true;
      }
    }
    if (!anyColumn) {
      // A Scan without columns reads every column, so read one column when the query reads none, as COUNT(*) does.
      nodeScanColumns.add(signature.getColumnName(0), signature.getColumnType(0).orElse(null));
    }
    return nodeScanColumns.build();
  }

  private static long getNodeFailTime(final Query<?> query)
  {
    final long existingFailTime = query.context().getOrDefault(QueryContextParameters.QUERY_FAIL_TIME, -1L);
    if (existingFailTime > 0) {
      return existingFailTime;
    } else if (query.context().hasTimeout()) {
      final long failTime = System.currentTimeMillis() + query.context().getTimeout();
      return failTime <= 0 ? Long.MAX_VALUE : failTime;
    } else {
      return JodaUtils.MAX_INSTANT;
    }
  }

  /**
   * Adapts a Druid {@link Sequence} to an {@link Iterable} that can be read once.
   *
   * <p>The iterator owns the sequence yielder and closes it when the sequence is exhausted, or registers it with the
   * closer if reading stops early, so the node response streams are always closed.</p>
   */
  private static <T> Iterable<T> sequenceAsIterable(
      final Sequence<T> sequence,
      final NodeSequenceCloser nodeSequenceCloser
  )
  {
    return new Iterable<>()
    {
      private boolean iterated;

      @Override
      public Iterator<T> iterator()
      {
        if (iterated) {
          throw DruidException.defensive("A native system table result sequence can only be consumed once");
        }
        iterated = true;

        return new Iterator<>()
        {
          @Nullable
          private Yielder<T> yielder = Yielders.each(sequence);
          private boolean closed;

          {
            nodeSequenceCloser.setYielder(yielder);
          }

          @Override
          public boolean hasNext()
          {
            if (yielder == null) {
              return false;
            }
            if (yielder.isDone()) {
              close();
              return false;
            }
            return true;
          }

          @Override
          public T next()
          {
            if (!hasNext()) {
              throw new NoSuchElementException();
            }
            final Yielder<T> currentYielder = Preconditions.checkNotNull(yielder);
            final T value = currentYielder.get();
            yielder = currentYielder.next(null);
            nodeSequenceCloser.setYielder(yielder);
            return value;
          }

          private void close()
          {
            if (!closed) {
              closed = true;
              yielder = null;
              nodeSequenceCloser.close();
            }
          }
        };
      }
    };
  }

  private static class NodeSequenceCloser implements Closeable
  {
    @Nullable
    private Yielder<?> yielder;
    private boolean closed;

    synchronized void setYielder(final Yielder<?> newYielder)
    {
      if (closed) {
        CloseableUtils.closeAndWrapExceptions(newYielder);
      } else {
        yielder = newYielder;
      }
    }

    @Override
    public synchronized void close()
    {
      if (!closed) {
        closed = true;
        final Yielder<?> currentYielder = yielder;
        yielder = null;
        CloseableUtils.closeAndWrapExceptions(currentYielder);
      }
    }
  }

  private static class NodeSequencesCloser implements Closeable
  {
    private final List<NodeSequenceCloser> nodeSequenceClosers = new ArrayList<>();
    private final List<String> nodeQueryIds = new ArrayList<>();
    private final QueryScheduler queryScheduler;
    private boolean closed;

    private NodeSequencesCloser(final QueryScheduler queryScheduler)
    {
      this.queryScheduler = queryScheduler;
    }

    synchronized boolean isClosed()
    {
      return closed;
    }

    synchronized void addQueryId(final String nodeQueryId)
    {
      if (closed) {
        queryScheduler.cancelQuery(nodeQueryId);
      } else {
        nodeQueryIds.add(nodeQueryId);
      }
    }

    synchronized void add(final NodeSequenceCloser nodeSequenceCloser)
    {
      if (closed) {
        CloseableUtils.closeAndWrapExceptions(nodeSequenceCloser);
      } else {
        nodeSequenceClosers.add(nodeSequenceCloser);
      }
    }

    @Override
    public synchronized void close() throws IOException
    {
      if (!closed) {
        closed = true;
        try {
          CloseableUtils.closeAll(nodeSequenceClosers);
        }
        finally {
          nodeSequenceClosers.clear();
          nodeQueryIds.forEach(queryScheduler::cancelQuery);
          nodeQueryIds.clear();
        }
      }
    }
  }

  private static class RecoveringNodeIterator implements Iterator<ScanResultValue>, Closeable
  {
    private final SystemTableDescriptor descriptor;
    private final NodeQuerySequence nodeQuerySequence;

    @Nullable
    private Yielder<ScanResultValue> yielder;
    @Nullable
    private ScanResultValue failureResult;
    private boolean started;
    private boolean finished;

    private RecoveringNodeIterator(
        final NodeQuerySequence nodeQuerySequence,
        final SystemTableDescriptor descriptor
    )
    {
      this.nodeQuerySequence = nodeQuerySequence;
      this.descriptor = descriptor;
    }

    @Override
    public boolean hasNext()
    {
      if (failureResult != null) {
        return true;
      }
      if (finished) {
        return false;
      }

      try {
        if (!started) {
          started = true;
          yielder = Yielders.each(nodeQuerySequence.sequence());
        }
        if (Preconditions.checkNotNull(yielder).isDone()) {
          finished = true;
          close();
          return false;
        }
        return true;
      }
      catch (Exception e) {
        // A failure row is now pending.
        recoverOrThrow(e);
        return true;
      }
    }

    @Override
    public ScanResultValue next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      if (failureResult != null) {
        final ScanResultValue result = failureResult;
        failureResult = null;
        finished = true;
        return result;
      }

      final Yielder<ScanResultValue> currentYielder = Preconditions.checkNotNull(yielder);
      final ScanResultValue result;
      try {
        result = currentYielder.get();
      }
      catch (Exception e) {
        // A failure row is now pending, and next() serves it.
        recoverOrThrow(e);
        return next();
      }
      try {
        yielder = currentYielder.next(null);
      }
      catch (Exception e) {
        recoverOrThrow(e);
      }
      return result;
    }

    /**
     * Turns a failure to reach the node into the table's failure row, which {@link #next()} returns. Other failures,
     * and failures of tables without failure rows, fail the query.
     */
    private void recoverOrThrow(final Exception failure)
    {
      if (!isNodeAvailabilityFailure(failure)) {
        throw CloseableUtils.closeAndWrapInCatch(failure, this);
      }
      final Optional<Object[]> failureRow = descriptor.getNodeFailureRow(
          nodeQuerySequence.node().getDiscoveryNode().getDruidNode(),
          nodeQuerySequence.node().getNodeRoles(),
          failure
      );
      if (failureRow.isEmpty()) {
        throw CloseableUtils.closeAndWrapInCatch(failure, this);
      }
      try {
        close();
      }
      catch (RuntimeException closeException) {
        failure.addSuppressed(closeException);
      }
      failureResult = new ScanResultValue(
          null,
          descriptor.getRowSignature().getColumnNames(),
          List.of((Object) failureRow.get())
      );
    }

    @Override
    public void close()
    {
      final Yielder<ScanResultValue> currentYielder = yielder;
      yielder = null;
      CloseableUtils.closeAndWrapExceptions(currentYielder);
    }
  }

  private record NodeQuerySequence(SystemTableNode node, Sequence<ScanResultValue> sequence)
  {
  }

  /**
   * Returns the filter to put on the Scan sent to each node, or null: the part of the query filter that the nodes can
   * apply themselves. It doesn't choose which nodes are queried; {@link SystemTableNodeLocator} does. Filtering on the
   * nodes only reduces the rows they return: the resolved query applies its whole filter to the gathered rows.
   *
   * <p>Only conjuncts that read columns of the table are pushed down, and only for a query that reads the table
   * directly. Virtual columns are never pushed down: a virtual column can replace a column of the table, and the
   * gathered rows must hold the table's own values, which are authorized after they are gathered.</p>
   *
   * <p>For example, take a Scan on {@code sys.server_properties} with the virtual column
   * {@code v0 = upper("property")} and this filter:</p>
   *
   * <pre>
   * AND(
   *   service_name == 'druid/broker',   // reads service_name, a column of the table: pushed down
   *   v0 == 'DRUID.HOST'                // reads v0, a virtual column: not pushed down
   * )
   * </pre>
   *
   * <p>The node scans get only {@code service_name == 'druid/broker'}, and return every column of the matching rows.
   * The resolved query then applies the whole filter, including {@code v0 == 'DRUID.HOST'}, to the gathered rows.</p>
   *
   * <p>Likewise, if the query defines a virtual column named {@code server}, a filter on {@code server} reads that
   * virtual column rather than the table's column, so it isn't pushed down. A filter on the root of a join of two
   * system tables isn't pushed into either table.</p>
   */
  @Nullable
  private static DimFilter getNodeScanFilter(
      final SystemTableDataSource dataSource,
      final SystemTableDescriptor descriptor,
      final Query<?> query
  )
  {
    // A filter on a join or another composite datasource can't be attributed to one of its system tables.
    if (!dataSource.equals(query.getDataSource())) {
      return null;
    }

    final RowSignature tableSignature = descriptor.getRowSignature();
    final List<DimFilter> nodeConjuncts = new ArrayList<>();
    for (final DimFilter conjunct : getConjuncts(query.getFilter())) {
      final Set<String> requiredColumns = conjunct.getRequiredColumns();
      if (requiredColumns.stream().allMatch(tableSignature::contains)
          && requiredColumns.stream().noneMatch(query.getVirtualColumns()::exists)
          && (!descriptor.hasRowLevelAuthorization() || canPushToNode(conjunct))) {
        nodeConjuncts.add(conjunct);
      }
    }
    if (nodeConjuncts.isEmpty()) {
      return null;
    }
    return nodeConjuncts.size() == 1 ? nodeConjuncts.getFirst() : new AndDimFilter(nodeConjuncts);
  }

  /**
   * Returns the filters that a filter requires all of, or none if there is no filter.
   */
  private static List<DimFilter> getConjuncts(@Nullable final DimFilter filter)
  {
    if (filter == null) {
      return List.of();
    }
    return filter instanceof AndDimFilter andFilter ? andFilter.getFields() : List.of(filter);
  }

  /**
   * Whether a filter may be pushed to the node scans of a table with row-level authorization.
   * Those scans run with the Broker's escalated identity, so the filter is evaluated on rows the caller can't see.
   * Only filters that compare raw column values with literals are pushed, since evaluating them on a row can't fail or
   * have effects that depend on the row, and so can't reveal hidden rows.
   */
  @VisibleForTesting
  static boolean canPushToNode(final DimFilter filter)
  {
    return switch (filter) {
      case SelectorDimFilter selector -> selector.getExtractionFn() == null;
      case InDimFilter in -> in.getExtractionFn() == null;
      case BoundDimFilter bound -> bound.getExtractionFn() == null;
      case LikeDimFilter like -> like.getExtractionFn() == null;
      case EqualityFilter _, TypedInFilter _, NullFilter _, RangeFilter _ -> true;
      case AndDimFilter and -> and.getFields().stream().allMatch(SystemTableQueryClient::canPushToNode);
      case OrDimFilter or -> or.getFields().stream().allMatch(SystemTableQueryClient::canPushToNode);
      case NotDimFilter not -> canPushToNode(not.getField());
      default -> false;
    };
  }

  private static DruidServer toDruidServer(final DiscoveryDruidNode discoveryNode)
  {
    final DruidNode node = discoveryNode.getDruidNode();
    return new DruidServer(
        node.getHostAndPortToUse(),
        node.getHostAndPort(),
        node.getHostAndTlsPort(),
        0,
        null,
        ServerType.HISTORICAL,
        SYSTEM_TABLE_TIER,
        0
    );
  }
}
