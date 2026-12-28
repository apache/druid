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

package org.apache.druid.sql.calcite.schema;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.client.BrokerSegmentWatcherConfig;
import org.apache.druid.client.DirectDruidClientFactory;
import org.apache.druid.client.InternalQueryConfig;
import org.apache.druid.client.TimelineServerView;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.coordinator.NoopCoordinatorClient;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.collections.StupidResourceHolder;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.DefaultGenericQueryMetricsFactory;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.rpc.indexing.NoopOverlordClient;
import org.apache.druid.segment.MapSegmentWrangler;
import org.apache.druid.segment.join.JoinableFactory;
import org.apache.druid.segment.join.JoinableFactoryWrapper;
import org.apache.druid.segment.metadata.AvailableSegmentMetadata;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.server.QueryLifecycleFactory;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.log.NoopRequestLogger;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthTestUtils;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.query.SystemTableGatheringQuerySegmentWalker;
import org.apache.druid.server.system.query.SystemTableNodeLocator;
import org.apache.druid.server.system.query.SystemTableQueryClient;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableSegmentWrangler;
import org.apache.druid.sql.SqlStatementFactory;
import org.apache.druid.sql.calcite.planner.CalciteRulesManager;
import org.apache.druid.sql.calcite.planner.CatalogResolver;
import org.apache.druid.sql.calcite.planner.DruidPlanner;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.planner.PlannerFactory;
import org.apache.druid.sql.calcite.planner.PlannerResult;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.calcite.util.TestTimelineServerView;
import org.apache.druid.sql.calcite.view.NoopViewManager;
import org.apache.druid.sql.hook.DruidHookDispatcher;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentStatusInCluster;
import org.apache.druid.timeline.partition.LinearShardSpec;
import org.easymock.EasyMock;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Compares Bindable and native execution of the Web Console datasource-tab query over 500,000 segments, of a
 * COUNT(*) over them, and of queries that order them by a column other than {@code __time}.
 * Filtered workloads also include a native control that disables provider pushdown while preserving the residual query
 * filter, isolating the amount of work avoided by pushdown.
 */
@State(Scope.Benchmark)
@Fork(
    value = 1,
    jvmArgsAppend = {
        "-Xmx12g",
        "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED"
    }
)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class SysSegmentsSqlBenchmark
{
  private static final int NUM_SEGMENTS = 500_000;
  private static final int NUM_DATASOURCES = 1_000;
  private static final String FIRST_SEGMENT_ID = SegmentId.of(
      "datasource_0",
      Intervals.utc(0, 86_400_000L),
      "1",
      new LinearShardSpec(0)
  ).toString();

  public enum Workload
  {
    ALL_DATASOURCES(SQL_PREFIX + SQL_SUFFIX, NUM_DATASOURCES),
    SINGLE_DATASOURCE_EQUALS(SQL_PREFIX + "WHERE datasource = 'datasource_0'\n" + SQL_SUFFIX, 1),
    MULTI_DATASOURCE_IN(
        SQL_PREFIX + "WHERE datasource IN ('datasource_0', 'datasource_1', 'datasource_2')\n" + SQL_SUFFIX,
        3
    ),
    SEGMENT_ID_EQUALS(SQL_PREFIX + "WHERE segment_id = '" + FIRST_SEGMENT_ID + "'\n" + SQL_SUFFIX, 1),
    /**
     * Counts every segment, which reads no column of the table, so no column has to be converted or serialized.
     */
    COUNT_ALL("SELECT COUNT(*) FROM sys.segments", 1),
    /**
     * Orders one datasource's segments by a column other than {@code __time}, which a native scan can't do, so the
     * native query is a window query.
     */
    FILTERED_SORT(
        "SELECT segment_id, \"start\", \"size\" FROM sys.segments WHERE datasource = 'datasource_0'\n"
        + "ORDER BY segment_id LIMIT 100",
        100
    ),
    /**
     * Orders every segment by start, as the Web Console's segments tab does, reading two columns.
     */
    UNFILTERED_SORT("SELECT segment_id, \"start\" FROM sys.segments ORDER BY \"start\" DESC, segment_id LIMIT 25", 25),
    /**
     * The Web Console's segments tab, which reads every column of the segments it shows.
     */
    CONSOLE_SEGMENTS_PAGE(
        "SELECT segment_id, datasource, \"start\", \"end\", \"size\", version, partition_num, num_replicas,\n"
        + "num_rows, is_published, is_available, is_realtime, is_overshadowed, shard_spec, dimensions, metrics,\n"
        + "last_compaction_state, replication_factor\n"
        + "FROM sys.segments ORDER BY \"start\" DESC, segment_id LIMIT 25",
        25
    );

    private final String sql;
    private final int expectedResultRows;

    Workload(final String sql, final int expectedResultRows)
    {
      this.sql = sql;
      this.expectedResultRows = expectedResultRows;
    }
  }

  private static final String BINDABLE = "bindable";
  private static final String NATIVE_PROVIDER = "nativeProvider";
  private static final String NATIVE_PROVIDER_NO_PUSHDOWN = "nativeProviderNoPushdown";
  private static final String SQL_PREFIX = """
      SELECT
      datasource,
      COUNT(*) FILTER (WHERE is_active = 1) AS num_segments,
      COUNT(*) FILTER (WHERE is_published = 1 AND is_overshadowed = 0 AND replication_factor = 0)
        AS num_zero_replica_segments,
      COUNT(*) FILTER (WHERE is_published = 1 AND is_overshadowed = 0 AND is_available = 0 AND replication_factor > 0)
        AS num_segments_to_load,
      COUNT(*) FILTER (WHERE is_available = 1 AND is_active = 0) AS num_segments_to_drop,
      SUM("size") FILTER (WHERE is_active = 1) AS total_data_size,
      MIN("num_rows") FILTER (WHERE is_available = 1 AND is_realtime = 0) AS min_segment_rows,
      AVG("num_rows") FILTER (WHERE is_available = 1 AND is_realtime = 0) AS avg_segment_rows,
      MAX("num_rows") FILTER (WHERE is_available = 1 AND is_realtime = 0) AS max_segment_rows,
      SUM("num_rows") FILTER (WHERE is_active = 1) AS total_rows,
      CASE WHEN SUM("num_rows") FILTER (WHERE is_available = 1) <> 0
        THEN (SUM("size") FILTER (WHERE is_available = 1) / SUM("num_rows") FILTER (WHERE is_available = 1))
        ELSE 0
      END AS avg_row_size,
      SUM("size" * "num_replicas") FILTER (WHERE is_active = 1) AS replicated_size
      FROM sys.segments
      """;
  private static final String SQL_SUFFIX = "GROUP BY 1\nORDER BY 1";

  private static final Map<String, Object> BINDABLE_CONTEXT = QueryContext.ofMap(
      QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
      false
  );
  private static final Map<String, Object> NATIVE_CONTEXT = QueryContext.ofMap(
      QueryContextParameters.USE_DRUID_ENGINE_FOR_SYSTEM_TABLES,
      true
  );

  private final Closer closer = Closer.create();
  private PlannerFactory plannerFactory;
  private SqlEngine providerEngine;
  private SqlEngine noPushdownProviderEngine;

  @Param
  private Workload workload;

  @State(Scope.Thread)
  public static class ExecutionState
  {
    @Param({BINDABLE, NATIVE_PROVIDER, NATIVE_PROVIDER_NO_PUSHDOWN})
    private String executionPath;
    private PreparedQuery preparedQuery;

    @Setup(Level.Invocation)
    public void setup(final SysSegmentsSqlBenchmark benchmark)
    {
      preparedQuery = benchmark.prepare(executionPath);
    }

    @TearDown(Level.Invocation)
    public void tearDown()
    {
      preparedQuery.close();
    }
  }

  private static class PreparedQuery implements AutoCloseable
  {
    private final DruidPlanner planner;
    private final PlannerResult plannerResult;

    PreparedQuery(final DruidPlanner planner, final PlannerResult plannerResult)
    {
      this.planner = planner;
      this.plannerResult = plannerResult;
    }

    @Override
    public void close()
    {
      planner.close();
    }
  }

  /**
   * A metadata cache in which every published segment is loaded on one server, as on a healthy cluster.
   */
  private static class LoadedBrokerSegmentMetadataCache extends BrokerSegmentMetadataCache
  {
    private final Map<SegmentId, AvailableSegmentMetadata> segments = new LinkedHashMap<>();

    LoadedBrokerSegmentMetadataCache(final List<SegmentStatusInCluster> publishedSegments)
    {
      super(
          EasyMock.mock(QueryLifecycleFactory.class),
          EasyMock.mock(TimelineServerView.class),
          BrokerSegmentMetadataCacheConfig.create(),
          EasyMock.mock(org.apache.druid.server.security.Escalator.class),
          EasyMock.mock(InternalQueryConfig.class),
          new NoopServiceEmitter(),
          new PhysicalDatasourceMetadataFactory(
              EasyMock.mock(JoinableFactory.class),
              EasyMock.mock(SegmentManager.class)
          ),
          new NoopCoordinatorClient(),
          CentralizedDatasourceSchemaConfig.create()
      );
      final DruidServerMetadata server =
          new DruidServerMetadata("historical", "historical:8083", null, 0L, null, ServerType.HISTORICAL, "_default", 0);
      for (final SegmentStatusInCluster published : publishedSegments) {
        final DataSegment segment = published.getDataSegment();
        segments.put(
            segment.getId(),
            AvailableSegmentMetadata.builder(segment, 0L, Set.of(server), null, segment.getTotalRows()).build()
        );
      }
    }

    @Override
    public AvailableSegmentMetadata getAvailableSegmentMetadata(final String datasource, final SegmentId segmentId)
    {
      return segments.get(segmentId);
    }

    @Override
    public Iterator<AvailableSegmentMetadata> iterateSegmentMetadata(@Nullable final Set<String> dataSources)
    {
      final Iterator<AvailableSegmentMetadata> iterator = segments.values().iterator();
      return dataSources == null
             ? iterator
             : Iterators.filter(iterator, metadata -> dataSources.contains(metadata.getSegment().getDataSource()));
    }

    @Override
    public int getTotalSegments()
    {
      return segments.size();
    }
  }

  @Setup(Level.Trial)
  public void setup()
  {
    final List<SegmentStatusInCluster> segments = buildSegments();
    final CoordinatorClient coordinatorClient = new NoopCoordinatorClient()
    {
      @Override
      public ListenableFuture<ResourceHolder<Iterator<SegmentStatusInCluster>>> fetchAllUsedSegmentsWithOvershadowedStatus(
          final Set<String> watchedDataSources,
          final boolean includeRealtimeSegments
      )
      {
        return Futures.immediateFuture(StupidResourceHolder.create(segments.iterator()));
      }
    };
    final BrokerSegmentMetadataCacheConfig metadataConfig = CalciteTests.getJsonMapper().convertValue(
        ImmutableMap.of("metadataSegmentCacheEnable", false),
        BrokerSegmentMetadataCacheConfig.class
    );
    final MetadataSegmentView metadataView = new MetadataSegmentView(
        coordinatorClient,
        new BrokerSegmentWatcherConfig(),
        metadataConfig,
        NoopServiceEmitter.instance()
    );
    final BrokerSegmentMetadataCache segmentMetadataCache = new LoadedBrokerSegmentMetadataCache(segments);
    final SegmentsTableDescriptor descriptor = new SegmentsTableDescriptor();
    final SegmentsTableDataProvider dataProvider = new SegmentsTableDataProvider(
        () -> segmentMetadataCache,
        metadataView,
        CalciteTests.getJsonMapper()
    );
    final SegmentsTableDataProvider noPushdownDataProvider = new SegmentsTableDataProvider(
        () -> segmentMetadataCache,
        metadataView,
        CalciteTests.getJsonMapper()
    )
    {
      /**
       * Keeps all other provider behavior identical while preventing provider-level filtering.
       */
      @Override
      public Set<String> getPushdownColumns()
      {
        return Set.of();
      }
    };

    final QueryRunnerFactoryConglomerate conglomerate = QueryStackTests.createQueryRunnerFactoryConglomerate(closer);
    final SpecificSegmentsQuerySegmentWalker walker = makeWalker(conglomerate, new MapSegmentWrangler(Map.of()));
    providerEngine = makeEngine(conglomerate, descriptor, dataProvider);
    noPushdownProviderEngine = makeEngine(conglomerate, descriptor, noPushdownDataProvider);

    final PlannerConfig plannerConfig = new PlannerConfig();
    final TimelineServerView timelineServerView = new TestTimelineServerView(Collections.emptyList());
    final DruidSchemaProvider druidSchemaProvider = QueryFrameworkUtils.createMockSchemaProvider(
        CalciteTests.INJECTOR,
        conglomerate,
        walker,
        new NoopDruidSchemaManager(),
        plannerConfig,
        AuthTestUtils.TEST_AUTHORIZER_MAPPER,
        CatalogResolver.NULL_RESOLVER,
        timelineServerView
    );
    final SystemSchemaProvider systemSchemaProvider = new SystemSchemaProvider(
        segmentMetadataCache,
        metadataView,
        timelineServerView,
        EasyMock.mock(org.apache.druid.client.FilteredServerInventoryView.class),
        AuthTestUtils.TEST_AUTHORIZER_MAPPER,
        coordinatorClient,
        new NoopOverlordClient(),
        CalciteTests.mockDruidNodeDiscoveryProvider(CalciteTests.mockCoordinatorNode()),
        CalciteTests.getJsonMapper(),
        EasyMock.mock(org.apache.druid.java.util.http.client.HttpClient.class),
        () -> new org.apache.druid.sql.http.SqlEngineRegistry(Collections.emptySet()),
        plannerConfig,
        new DefaultQueryConfig(null),
        enabledDruidEngineProperties(),
        new AuthConfig()
    );
    final DruidSchemaCatalogProvider schemaProvider = QueryFrameworkUtils.createMockRootSchemaProvider(
        new NoopViewManager(),
        AuthTestUtils.TEST_AUTHORIZER_MAPPER,
        druidSchemaProvider,
        systemSchemaProvider,
        QueryFrameworkUtils.createMockLookupSchema(CalciteTests.INJECTOR),
        QueryFrameworkUtils.createOperatorTable(CalciteTests.INJECTOR),
        plannerConfig
    );

    plannerFactory = new PlannerFactory(
        schemaProvider,
        CalciteTests.createOperatorTable(),
        CalciteTests.createExprMacroTable(),
        plannerConfig,
        AuthTestUtils.TEST_AUTHORIZER_MAPPER,
        CalciteTests.getJsonMapper(),
        CalciteTests.DRUID_SCHEMA_NAME,
        new CalciteRulesManager(ImmutableSet.of()),
        CalciteTests.createJoinableFactoryWrapper(),
        CatalogResolver.NULL_RESOLVER,
        new AuthConfig(),
        NoopPolicyEnforcer.instance(),
        new DruidHookDispatcher()
    );

    final List<Object[]> bindableResults = runQuery(BINDABLE);
    for (final String executionPath : List.of(NATIVE_PROVIDER, NATIVE_PROVIDER_NO_PUSHDOWN)) {
      final List<Object[]> nativeResults = runQuery(executionPath);
      if (bindableResults.size() != workload.expectedResultRows || !rowsEqual(bindableResults, nativeResults)) {
        throw DruidException.defensive("Bindable and native benchmark results do not match for [%s]", executionPath);
      }
    }
  }

  /**
   * Returns an engine that reads {@code sys.segments} from the given provider, the way the Broker's walker does.
   */
  private SqlEngine makeEngine(
      final QueryRunnerFactoryConglomerate conglomerate,
      final SystemTableDescriptor descriptor,
      final SystemTableDataProvider dataProvider
  )
  {
    final Map<String, SystemTableDescriptor> descriptors = Map.of(descriptor.getTableName(), descriptor);
    final SystemTableSegmentWrangler segmentWrangler = new SystemTableSegmentWrangler(
        Map.of(descriptor.getTableName(), dataProvider),
        descriptors
    );
    final SpecificSegmentsQuerySegmentWalker walker = makeWalker(
        conglomerate,
        new MapSegmentWrangler(Map.of(SystemTableDataSource.class, segmentWrangler))
    );
    final SystemTableQueryClient queryClient = new SystemTableQueryClient(
        EasyMock.mock(SystemTableNodeLocator.class),
        EasyMock.mock(DirectDruidClientFactory.class),
        EasyMock.mock(QueryScheduler.class),
        segmentWrangler,
        conglomerate,
        descriptors,
        new ServerConfig(),
        new DruidHttpClientConfig(),
        CalciteTests.mockCoordinatorNode()
    );
    final QueryLifecycleFactory queryLifecycleFactory = new QueryLifecycleFactory(
        conglomerate,
        new SystemTableGatheringQuerySegmentWalker(walker, queryClient, new ServerConfig()),
        new DefaultGenericQueryMetricsFactory(),
        NoopServiceEmitter.instance(),
        NoopRequestLogger.instance(),
        new AuthConfig(),
        NoopPolicyEnforcer.instance(),
        AuthTestUtils.TEST_AUTHORIZER_MAPPER,
        new DefaultQueryConfig(Map.of()),
        descriptors,
        null
    );
    return new NativeSqlEngine(queryLifecycleFactory, CalciteTests.getJsonMapper(), (SqlStatementFactory) null);
  }

  private SpecificSegmentsQuerySegmentWalker makeWalker(
      final QueryRunnerFactoryConglomerate conglomerate,
      final MapSegmentWrangler segmentWrangler
  )
  {
    return closer.register(
        SpecificSegmentsQuerySegmentWalker.createWalker(
            QueryStackTests.injectorWithLookup(),
            conglomerate,
            segmentWrangler,
            new JoinableFactoryWrapper(QueryStackTests.makeJoinableFactoryFromDefault(null, null, null)),
            QueryStackTests.DEFAULT_NOOP_SCHEDULER
        )
    );
  }

  private static Properties enabledDruidEngineProperties()
  {
    final Properties properties = new Properties();
    properties.setProperty(SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY, "true");
    return properties;
  }

  private static List<SegmentStatusInCluster> buildSegments()
  {
    final List<SegmentStatusInCluster> segments = new ArrayList<>(NUM_SEGMENTS);
    for (int i = 0; i < NUM_SEGMENTS; i++) {
      final String dataSource = StringUtils.format("datasource_%d", i % NUM_DATASOURCES);
      final int dayOffset = i / NUM_DATASOURCES;
      final SegmentId segmentId = SegmentId.of(
          dataSource,
          Intervals.utc(dayOffset * 86_400_000L, (dayOffset + 1) * 86_400_000L),
          "1",
          new LinearShardSpec(0)
      );
      final DataSegment segment = DataSegment.builder(segmentId).size(1_000L).totalRows(100).build();
      segments.add(new SegmentStatusInCluster(segment, false, 1, 100L, false, true));
    }
    segments.sort(Comparator.naturalOrder());
    return ImmutableList.copyOf(segments);
  }

  private static boolean rowsEqual(final List<Object[]> left, final List<Object[]> right)
  {
    if (left.size() != right.size()) {
      return false;
    }
    for (int i = 0; i < left.size(); i++) {
      if (!java.util.Arrays.deepEquals(left.get(i), right.get(i))) {
        return false;
      }
    }
    return true;
  }

  private PreparedQuery prepare(final String executionPath)
  {
    final SqlEngine engine;
    final Map<String, Object> context;
    switch (executionPath) {
      case BINDABLE:
        engine = providerEngine;
        context = BINDABLE_CONTEXT;
        break;
      case NATIVE_PROVIDER:
        engine = providerEngine;
        context = NATIVE_CONTEXT;
        break;
      case NATIVE_PROVIDER_NO_PUSHDOWN:
        engine = noPushdownProviderEngine;
        context = NATIVE_CONTEXT;
        break;
      default:
        throw DruidException.defensive("Unknown execution path[%s]", executionPath);
    }

    final DruidPlanner planner = plannerFactory.createPlannerForTesting(
        engine,
        workload.sql,
        context
    );
    try {
      return new PreparedQuery(planner, planner.plan());
    }
    catch (RuntimeException | Error t) {
      planner.close();
      throw t;
    }
  }

  private List<Object[]> runQuery(final String executionPath)
  {
    try (final PreparedQuery preparedQuery = prepare(executionPath)) {
      return preparedQuery.plannerResult.run().getResults().toList();
    }
  }

  @Benchmark
  public void queryBindable(final Blackhole blackhole)
  {
    blackhole.consume(runQuery(BINDABLE));
  }

  @Benchmark
  public void queryNativeProvider(final Blackhole blackhole)
  {
    blackhole.consume(runQuery(NATIVE_PROVIDER));
  }

  @Benchmark
  public void queryNativeProviderWithoutPushdown(final Blackhole blackhole)
  {
    blackhole.consume(runQuery(NATIVE_PROVIDER_NO_PUSHDOWN));
  }

  @Benchmark
  public void queryExecutionOnly(final ExecutionState state, final Blackhole blackhole)
  {
    final Sequence<Object[]> resultSequence = state.preparedQuery.plannerResult.run().getResults();
    blackhole.consume(resultSequence.toList());
  }

  @TearDown(Level.Trial)
  public void tearDown() throws Exception
  {
    closer.close();
  }
}
