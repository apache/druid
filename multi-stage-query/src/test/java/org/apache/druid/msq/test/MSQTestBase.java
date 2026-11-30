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

package org.apache.druid.msq.test;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.TypeLiteral;
import com.google.inject.util.Modules;
import com.google.inject.util.Providers;
import org.apache.calcite.avatica.remote.TypedValue;
import org.apache.druid.client.ImmutableSegmentLoadInfo;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.coordinator.NoopCoordinatorClient;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.error.ThrowableMatcher;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.channel.FrameChannelSequence;
import org.apache.druid.frame.processor.Bouncer;
import org.apache.druid.frame.testutil.FrameTestUtil;
import org.apache.druid.guice.BuiltInTypesModule;
import org.apache.druid.guice.DruidSecondaryModule;
import org.apache.druid.guice.ExpressionModule;
import org.apache.druid.guice.IndexingServiceTuningConfigModule;
import org.apache.druid.guice.JoinableFactoryModule;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.SegmentWranglerModule;
import org.apache.druid.guice.StartupInjectorBuilder;
import org.apache.druid.guice.annotations.EscalatedGlobal;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.indexing.common.SegmentCacheManagerFactory;
import org.apache.druid.indexing.common.task.CompactionTask;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexTuningConfig;
import org.apache.druid.initialization.CoreInjectorBuilder;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.metadata.input.InputSourceModule;
import org.apache.druid.msq.counters.ChannelCounters;
import org.apache.druid.msq.counters.CounterNames;
import org.apache.druid.msq.counters.CounterSnapshots;
import org.apache.druid.msq.counters.CounterSnapshotsTree;
import org.apache.druid.msq.counters.QueryCounterSnapshot;
import org.apache.druid.msq.exec.ClusterStatisticsMergeMode;
import org.apache.druid.msq.exec.Controller;
import org.apache.druid.msq.exec.DataServerQueryHandler;
import org.apache.druid.msq.exec.DataServerQueryHandlerFactory;
import org.apache.druid.msq.exec.InputChannelFactory;
import org.apache.druid.msq.exec.ResultsContext;
import org.apache.druid.msq.exec.WorkerMemoryParameters;
import org.apache.druid.msq.guice.MSQDurableStorageModule;
import org.apache.druid.msq.guice.MSQExternalDataSourceModule;
import org.apache.druid.msq.guice.MSQIndexingModule;
import org.apache.druid.msq.guice.MSQSqlModule;
import org.apache.druid.msq.guice.MultiStageQuery;
import org.apache.druid.msq.indexing.LegacyMSQSpec;
import org.apache.druid.msq.indexing.MSQControllerTask;
import org.apache.druid.msq.indexing.MSQTuningConfig;
import org.apache.druid.msq.indexing.destination.DataSourceMSQDestination;
import org.apache.druid.msq.indexing.destination.SegmentGenerationTerminalStageSpecFactory;
import org.apache.druid.msq.indexing.destination.TaskReportMSQDestination;
import org.apache.druid.msq.indexing.error.InsertLockPreemptedFaultTest;
import org.apache.druid.msq.indexing.error.MSQErrorReport;
import org.apache.druid.msq.indexing.error.MSQFault;
import org.apache.druid.msq.indexing.error.MSQFaultUtils;
import org.apache.druid.msq.indexing.error.TooManyAttemptsForWorker;
import org.apache.druid.msq.indexing.report.MSQResultsReport;
import org.apache.druid.msq.indexing.report.MSQSegmentReport;
import org.apache.druid.msq.indexing.report.MSQTaskReport;
import org.apache.druid.msq.indexing.report.MSQTaskReportPayload;
import org.apache.druid.msq.input.AdaptedLoadableSegment;
import org.apache.druid.msq.input.LoadableSegment;
import org.apache.druid.msq.kernel.StageDefinition;
import org.apache.druid.msq.shuffle.input.DurableStorageInputChannelFactory;
import org.apache.druid.msq.sql.MSQTaskQueryKitSpecFactory;
import org.apache.druid.msq.sql.MSQTaskQueryMaker;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.msq.sql.entity.PageInformation;
import org.apache.druid.msq.test.MSQTestBase.MSQBaseComponentSupplier;
import org.apache.druid.msq.util.SqlStatementResourceHelper;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.ForwardingQueryProcessingPool;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContextTestUtils;
import org.apache.druid.query.QueryProcessingPool;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FloatSumAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByQueryRunnerTest;
import org.apache.druid.query.groupby.GroupingEngine;
import org.apache.druid.query.groupby.TestGroupByBuffers;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.query.policy.PolicyEnforcer;
import org.apache.druid.rpc.ServiceClientFactory;
import org.apache.druid.segment.AggregateProjectionMetadata;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.Metadata;
import org.apache.druid.segment.PhysicalSegmentColumnInspector;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.QueryableIndexPhysicalSegmentInspector;
import org.apache.druid.segment.RowCountInspector;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.loading.AcquireMode;
import org.apache.druid.segment.loading.AcquireSegmentAction;
import org.apache.druid.segment.loading.DataSegmentPusher;
import org.apache.druid.segment.loading.DeepStorageSegmentConfig;
import org.apache.druid.segment.loading.LeastBytesUsedStorageLocationSelectorStrategy;
import org.apache.druid.segment.loading.LocalDataSegmentPusher;
import org.apache.druid.segment.loading.LocalDataSegmentPusherConfig;
import org.apache.druid.segment.loading.LocalLoadSpec;
import org.apache.druid.segment.loading.SegmentCacheManager;
import org.apache.druid.segment.loading.StorageLoadingThreadPool;
import org.apache.druid.segment.loading.external.StorageLocationVirtualStorageManager;
import org.apache.druid.segment.loading.external.VirtualStorageManager;
import org.apache.druid.segment.realtime.appenderator.AppenderatorsManager;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.SegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.TmpFileSegmentWriteOutMediumFactory;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.server.coordination.DataSegmentAnnouncer;
import org.apache.druid.server.coordination.NoopDataSegmentAnnouncer;
import org.apache.druid.server.lookup.cache.LookupLoadingSpec;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.DirectStatement;
import org.apache.druid.sql.SqlQueryPlus;
import org.apache.druid.sql.SqlStatementFactory;
import org.apache.druid.sql.SqlToolbox;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.external.ExternalDataSource;
import org.apache.druid.sql.calcite.external.ExternalOperatorConversion;
import org.apache.druid.sql.calcite.external.HttpOperatorConversion;
import org.apache.druid.sql.calcite.external.InlineOperatorConversion;
import org.apache.druid.sql.calcite.external.LocalOperatorConversion;
import org.apache.druid.sql.calcite.planner.CalciteRulesManager;
import org.apache.druid.sql.calcite.planner.CatalogResolver;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.planner.PlannerFactory;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.schema.DruidSchemaCatalogProvider;
import org.apache.druid.sql.calcite.schema.NoopDruidSchemaManager;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.sql.calcite.util.LookylooModule;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.calcite.util.SqlTestFramework;
import org.apache.druid.sql.calcite.util.SqlTestFramework.StandardComponentSupplier;
import org.apache.druid.sql.calcite.util.TestAuthorizer;
import org.apache.druid.sql.calcite.util.TestDataBuilder;
import org.apache.druid.sql.calcite.view.InProcessViewManager;
import org.apache.druid.sql.guice.SqlBindings;
import org.apache.druid.sql.hook.DruidHookDispatcher;
import org.apache.druid.storage.StorageConfig;
import org.apache.druid.storage.StorageConnector;
import org.apache.druid.storage.StorageConnectorModule;
import org.apache.druid.storage.StorageConnectorProvider;
import org.apache.druid.storage.local.LocalFileStorageConnector;
import org.apache.druid.test.utils.TestSegmentManager;
import org.apache.druid.timeline.ClusterGroupTuples;
import org.apache.druid.timeline.CompactionState;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.PruneLoadSpec;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;
import org.apache.druid.timeline.partition.TombstoneShardSpec;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.Mockito;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.druid.sql.calcite.util.CalciteTests.DATASOURCE1;
import static org.apache.druid.sql.calcite.util.CalciteTests.DATASOURCE2;
import static org.apache.druid.sql.calcite.util.CalciteTests.RESTRICTED_DATASOURCE;
import static org.apache.druid.sql.calcite.util.CalciteTests.WIKIPEDIA;
import static org.apache.druid.sql.calcite.util.TestDataBuilder.ROWS1;
import static org.apache.druid.sql.calcite.util.TestDataBuilder.ROWS2;
import static org.mockito.Mockito.mock;

/**
 * Base test runner for running MSQ unit tests. It sets up multi-stage query execution environment
 * and populates data for the datasources. The runner does not go via the HTTP layer for communication between the
 * various MSQ processes.
 * <p>
 * Controller -> Coordinator (Coordinator is mocked)
 * <p>
 * In the Ut's we go from:
 * {@link MSQTaskQueryMaker} -> {@link MSQTestOverlordServiceClient} -> {@link Controller}
 * <p>
 * <p>
 * Controller -> Worker communication happens in {@link MSQTestControllerContext}
 * <p>
 * Worker -> Controller communication happens in {@link MSQTestControllerClient}
 * <p>
 * Controller -> Overlord communication happens in {@link MSQTestTaskActionClient}
 */
@SqlTestFrameworkConfig.ComponentSupplier(MSQBaseComponentSupplier.class)
public class MSQTestBase extends BaseCalciteQueryTest
{
  public static final Map<String, Object> DEFAULT_MSQ_CONTEXT =
      QueryContext.builder()
                  .put(QueryContextParameters.SQL_QUERY_ID, "test-query")
                  .put(QueryContextParameters.FINALIZE, true)
                  .put(QueryContextParameters.SQL_STRINGIFY_ARRAYS, false)
                  .put(QueryContextParameters.MAX_NUM_TASKS, 2)
                  .put(QueryContextParameters.MAX_PARSE_EXCEPTIONS, 0L)
                  .put(QueryContextParameters.USER, CalciteTests.REGULAR_USER_AUTH_RESULT.getIdentity())
                  .put(QueryContextParameters.WINDOW_FUNCTION_OPERATOR_TRANSFORMATION, true)
                  .put(QueryContextParameters.ROW_BASED_FRAME_TYPE, (int) FrameType.latestRowBased().version())
                  .toMap();

  public static final Map<String, Object> SUPERUSER_MSQ_CONTEXT =
      QueryContext.builder()
                  .putAll(DEFAULT_MSQ_CONTEXT)
                  .put(QueryContextParameters.USER, CalciteTests.SUPER_USER_AUTH_RESULT.getIdentity())
                  .toMap();

  public static final Map<String, Object> DURABLE_STORAGE_MSQ_CONTEXT =
      QueryContext.builder()
                  .putAll(DEFAULT_MSQ_CONTEXT)
                  .put(QueryContextParameters.DURABLE_SHUFFLE_STORAGE, true)
                  .toMap();


  public static final Map<String, Object> FAULT_TOLERANCE_MSQ_CONTEXT =
      QueryContext.builder()
                  .putAll(DEFAULT_MSQ_CONTEXT)
                  .put(QueryContextParameters.FAULT_TOLERANCE, true)
                  .toMap();

  public static final Map<String, Object> PARALLEL_MERGE_MSQ_CONTEXT =
      QueryContext.builder()
                  .putAll(DEFAULT_MSQ_CONTEXT)
                  .put(
                      QueryContextParameters.CLUSTER_STATISTICS_MERGE_MODE,
                      ClusterStatisticsMergeMode.PARALLEL.toString()
                  )
                  .toMap();

  public static final Map<String, Object> USE_COMBINER_MSQ_CONTEXT =
      QueryContext.builder()
                  .putAll(DEFAULT_MSQ_CONTEXT)
                  .put(QueryContextParameters.USE_COMBINER, true)
                  .toMap();

  public static final Map<String, Object> FAIL_EMPTY_INSERT_ENABLED_MSQ_CONTEXT =
      QueryContext.builder()
                  .putAll(DEFAULT_MSQ_CONTEXT)
                  .put(QueryContextParameters.FAIL_ON_EMPTY_INSERT, true)
                  .toMap();

  public static final Map<String, Object>
      ROLLUP_CONTEXT_PARAMS = QueryContext.builder()
                                          .put(QueryContextParameters.FINALIZE_AGGREGATIONS, false)
                                          .put(QueryContextParameters.GROUP_BY_ENABLE_MULTI_VALUE_UNNESTING, false)
                                          .toMap();

  public static final String FAULT_TOLERANCE = "fault_tolerance";
  public static final String DURABLE_STORAGE = "durable_storage";
  public static final String DEFAULT = "default";
  public static final String PARALLEL_MERGE = "parallel_merge";
  public static final String SUPERUSER = "superuser";
  public static final String USE_COMBINER = "use_combiner";

  protected File localFileStorageDir;
  protected LocalFileStorageConnector localFileStorageConnector;
  private static final Logger log = new Logger(MSQTestBase.class);
  protected Injector injector;
  protected ObjectMapper objectMapper;
  protected MSQTestOverlordServiceClient indexingServiceClient;
  protected MSQTestTaskActionClient testTaskActionClient;
  protected SqlStatementFactory sqlStatementFactory;
  private SqlEngine sqlEngine;
  private PlannerFactory plannerFactory;
  protected AuthorizerMapper authorizerMapper;
  private IndexIO indexIO;
  // Contains the metadata of loaded segments
  protected List<ImmutableSegmentLoadInfo> loadedSegmentsMetadata = new ArrayList<>();
  // Mocks the return of data from data servers
  protected DataServerQueryHandler dataServerQueryHandler = mock(DataServerQueryHandler.class);

  private TestSegmentManager testSegmentManager;
  private SegmentCacheManager segmentCacheManager;

  private TestGroupByBuffers groupByBuffers;
  protected final WorkerMemoryParameters workerMemoryParameters = Mockito.spy(makeTestWorkerMemoryParameters());
  protected static final String TEST_CONTROLLER_TASK_ID = "query-test-query";
  // Fields in the query context to ignore during assertion.
  protected Set<String> ignoreFields = Set.of(
      QueryContextParameters.START_TIME.getName(),
      QueryContextParameters.QUERY_DEADLINE.getName()
  );

  protected static class MSQBaseComponentSupplier extends StandardComponentSupplier
  {
    public MSQBaseComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(
          super.getCoreModule(),
          new HllSketchModule(),
          new LocalMsqSqlModule(),
          new ExpressionModule(),
          binder -> {
            binder.bind(DataSegment.PruneSpecsHolder.class).toInstance(DataSegment.PruneSpecsHolder.DEFAULT);
            binder.bind(ColumnConfig.class).to(DruidProcessingConfig.class).in(LazySingleton.class);
          }
      );
    }

    @Override
    public DruidModule getOverrideModule()
    {
      return new DruidModule() {
        @Override
        public void configure(Binder binder)
        {
          binder.bind(StorageConfig.class).toInstance(new StorageConfig("/"));
          binder.bind(SegmentWriteOutMediumFactory.class)
                .toInstance(TmpFileSegmentWriteOutMediumFactory.instance());
        }

        @Override
        public List<? extends com.fasterxml.jackson.databind.Module> getJacksonModules()
        {
          return ImmutableList.<com.fasterxml.jackson.databind.Module>builder()
                              .addAll(new StorageConnectorModule().getJacksonModules())
                              .addAll(new MSQIndexingModule().getJacksonModules())
                              .addAll(new MSQSqlModule().getJacksonModules())
                              .addAll(BuiltInTypesModule.getJacksonModulesList())
                              .build();
        }
      };
    }

    private static final class LocalMsqSqlModule implements DruidModule
    {
      // Small subset of MsqSqlModule
      @Override
      public void configure(Binder binder)
      {
        // We want this module to bring InputSourceModule along for the ride.
        binder.install(new InputSourceModule());
        BuiltInTypesModule.registerHandlersAndSerde();
        SqlBindings.addOperatorConversion(binder, ExternalOperatorConversion.class);
        SqlBindings.addOperatorConversion(binder, HttpOperatorConversion.class);
        SqlBindings.addOperatorConversion(binder, InlineOperatorConversion.class);
        SqlBindings.addOperatorConversion(binder, LocalOperatorConversion.class);
      }

      @Override
      public List<? extends com.fasterxml.jackson.databind.Module> getJacksonModules()
      {
        // We want this module to bring input sources along for the ride.
        return new InputSourceModule().getJacksonModules();
      }
    }
  }

  @AfterEach
  public void tearDown2()
  {
    groupByBuffers.close();

    // Wait for workers to exit, so we don't pollute the shared executor for the next test.
    MSQTestControllerContext.waitForWorkersToExit();
  }

  // This test is a Frankenstein creation: it uses the injector set up by the
  // SqlTestFramework to pull items from that are then used to create another
  // injector that has the MSQ dependencies. This allows the test to create a
  // "shadow" statement factory that is used for tests. It works... kinda.
  @BeforeEach
  public void setUp2()
  {
    groupByBuffers = TestGroupByBuffers.createDefault();

    SqlTestFramework qf = queryFramework();

    objectMapper = setupObjectMapper(qf.injector());
    indexIO = new IndexIO(objectMapper, ColumnConfig.DEFAULT);

    segmentCacheManager =
        SegmentCacheManagerFactory.createWithOwnedPool(indexIO, objectMapper)
                                  .manufacturate(newTempFolder("cacheManager"), null, true, false);

    testSegmentManager = new TestSegmentManager();

    // Sync segments from the walker to TestSegmentManager so that RegularLoadableSegment
    // can find them via SegmentManager.getTimeline()
    // Also populate loadedSegmentsMetadata so CoordinatorClient.fetchSegment() can find them for reindex operations
    for (DataSegment dataSegment : qf.walker().getSegments()) {
      SpecificSegmentsQuerySegmentWalker.CompleteSegment cs = qf.walker().getSegment(dataSegment.getId());
      testSegmentManager.addSegment(cs.dataSegment, cs.segment);
      loadedSegmentsMetadata.add(new ImmutableSegmentLoadInfo(cs.dataSegment, Collections.emptySet()));
    }

    List<Module> modules = ImmutableList.of(
        binder -> {
          DruidProcessingConfig druidProcessingConfig = new DruidProcessingConfig()
          {
            @Override
            public int getNumThreads()
            {
              return 1;
            }

            @Override
            public int intermediateComputeSizeBytes()
            {
              return 10_000_000;
            }

            @Override
            public String getFormatString()
            {
              return "test";
            }
          };

          GroupByQueryConfig groupByQueryConfig = new GroupByQueryConfig();
          GroupingEngine groupingEngine = GroupByQueryRunnerTest.makeQueryRunnerFactory(
              groupByQueryConfig,
              groupByBuffers
          ).getGroupingEngine();
          binder.bind(GroupingEngine.class).toInstance(groupingEngine);

          binder.bind(DruidProcessingConfig.class).toInstance(druidProcessingConfig);
          binder.bind(new TypeLiteral<Set<NodeRole>>()
          {
          }).annotatedWith(Self.class).toInstance(ImmutableSet.of(NodeRole.PEON));
          binder.bind(QueryProcessingPool.class)
                .toInstance(new ForwardingQueryProcessingPool(Execs.singleThreaded("Test-runner-processing-pool")));
          binder.bind(SegmentWriteOutMediumFactory.class)
                .toInstance(TmpFileSegmentWriteOutMediumFactory.instance());
          binder.bind(DataServerQueryHandlerFactory.class).toInstance(getTestDataServerQueryHandlerFactory());
          binder.bind(IndexIO.class).toInstance(indexIO);
          binder.bind(SpecificSegmentsQuerySegmentWalker.class).toInstance(qf.walker());

          LocalDataSegmentPusherConfig config = new LocalDataSegmentPusherConfig();
          config.storageDirectory = newTempFolder("storageDir");
          binder.bind(DataSegmentPusher.class).toInstance(new MSQTestDelegateDataSegmentPusher(
              new LocalDataSegmentPusher(config, new DeepStorageSegmentConfig()),
              testSegmentManager
          ));
          binder.bind(DataSegmentAnnouncer.class).toInstance(new NoopDataSegmentAnnouncer());
          binder.bindConstant().annotatedWith(PruneLoadSpec.class).to(false);
          // Client is not used in tests
          binder.bind(Key.get(ServiceClientFactory.class, EscalatedGlobal.class))
                .toProvider(Providers.of(null));
          // fault tolerance module
          try {
            JsonConfigProvider.bind(
                binder,
                MSQDurableStorageModule.MSQ_INTERMEDIATE_STORAGE_PREFIX,
                StorageConnectorProvider.class,
                MultiStageQuery.class
            );
            localFileStorageDir = newTempFolder("faultStorageDir");
            localFileStorageConnector = Mockito.spy(
                new LocalFileStorageConnector(localFileStorageDir)
            );
            binder.bind(Key.get(StorageConnector.class, MultiStageQuery.class))
                  .toProvider(() -> localFileStorageConnector);
          }
          catch (IOException e) {
            throw new ISE(e, "Unable to create setup storage connector");
          }

          binder.bind(DataSegment.PruneSpecsHolder.class).toInstance(DataSegment.PruneSpecsHolder.DEFAULT);
        },
        // Requirement of WorkerMemoryParameters.createProductionInstanceForWorker(injector)
        binder -> binder.bind(AppenderatorsManager.class).toProvider(() -> null),
        binder -> binder.bind(SegmentManager.class).toInstance(testSegmentManager.getSegmentManager()),
        binder -> binder.bind(VirtualStorageManager.class).toInstance(
            new StorageLocationVirtualStorageManager(
                segmentCacheManager.getLocations(),
                new LeastBytesUsedStorageLocationSelectorStrategy(segmentCacheManager.getLocations()),
                segmentCacheManager.getLoadingThreadPool()
            )
        ),
        new JoinableFactoryModule(),
        new IndexingServiceTuningConfigModule(),
        Modules.override(new MSQSqlModule()).with(
            binder -> {
              // Our Guice configuration currently requires bindings to exist even if they aren't ever used, the
              // following bindings are overriding other bindings that end up needing a lot more dependencies.
              // We replace the bindings with something that returns null to make things more brittle in case they
              // actually are used somewhere in the test.
              binder.bind(SqlStatementFactory.class)
                    .annotatedWith(MultiStageQuery.class)
                    .toProvider(Providers.of(null));
              binder.bind(SqlToolbox.class).toProvider(Providers.of(null));
              binder.bind(MSQTaskSqlEngine.class).toProvider(Providers.of(null));
            }
        ),
        new ExpressionModule(),
        new MSQIndexingModule(),
        new MSQExternalDataSourceModule(),
        new LookylooModule(),
        new SegmentWranglerModule(),
        new HllSketchModule(),
        binder -> binder.bind(Bouncer.class).toInstance(new Bouncer(1)),
        binder -> binder.bind(PolicyEnforcer.class).toInstance(NoopPolicyEnforcer.instance()),
        binder -> binder.bind(CoordinatorClient.class).to(NoopCoordinatorClient.class).in(LazySingleton.class)
    );
    // adding node role injection to the modules, since CliPeon would also do that through run method
    injector = new CoreInjectorBuilder(new StartupInjectorBuilder().build(), ImmutableSet.of(NodeRole.PEON))
        .addAll(modules)
        .build();

    testTaskActionClient = Mockito.spy(new MSQTestTaskActionClient(objectMapper, injector));
    indexingServiceClient = new MSQTestOverlordServiceClient(
        objectMapper,
        injector,
        testTaskActionClient,
        workerMemoryParameters,
        loadedSegmentsMetadata
    );
    CatalogResolver catalogResolver = createMockCatalogResolver();
    final InProcessViewManager viewManager = new InProcessViewManager(SqlTestFramework.DRUID_VIEW_MACRO_FACTORY);
    DruidSchemaCatalogProvider schemaProvider = QueryFrameworkUtils.createMockRootSchemaProvider(
        CalciteTests.INJECTOR,
        qf.conglomerate(),
        qf.walker(),
        new PlannerConfig(),
        viewManager,
        new NoopDruidSchemaManager(),
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        CatalogResolver.NULL_RESOLVER
    );


    final SqlEngine engine = new MSQTaskSqlEngine(
        indexingServiceClient,
        qf.queryJsonMapper().copy().registerModules(new MSQSqlModule().getJacksonModules()),
        new SegmentGenerationTerminalStageSpecFactory(),
        injector.getInstance(MSQTaskQueryKitSpecFactory.class),
        null
    );

    authorizerMapper = new AuthorizerMapper(null)
    {
      @Override
      public Authorizer getAuthorizer(String name)
      {
        // default allow read/write access to external resources
        return (authenticationResult, resource, action) ->
            new TestAuthorizer(authenticationResult, resource, action)
                .defaultPolicyOnReadTable(CalciteTests.POLICY_RESTRICTION)
                .allowIfSuperuser(CalciteTests.TEST_SUPERUSER_NAME)
                .denyIfResourceNameHasKeyword("forbidden")
                .denyWriteIfResourceNameHasKeyword("readOnly")
                .allowIfResourceTypeIs(Set.of(
                    ResourceType.DATASOURCE,
                    ResourceType.VIEW,
                    ResourceType.QUERY_CONTEXT,
                    ResourceType.EXTERNAL
                ))
                .access()
                .orElse(Access.DENIED);
      }
    };
    PlannerFactory plannerFactory = new PlannerFactory(
        schemaProvider,
        qf.operatorTable(),
        qf.macroTable(),
        PLANNER_CONFIG_DEFAULT,
        authorizerMapper,
        objectMapper,
        CalciteTests.DRUID_SCHEMA_NAME,
        new CalciteRulesManager(ImmutableSet.of()),
        CalciteTests.createJoinableFactoryWrapper(),
        catalogResolver,
        new AuthConfig(),
        NoopPolicyEnforcer.instance(),
        new DruidHookDispatcher()
    );

    sqlStatementFactory = QueryFrameworkUtils.createSqlMultiStatementFactory(engine, plannerFactory);
    this.sqlEngine = engine;
    this.plannerFactory = plannerFactory;

    EmittingLogger.registerEmitter(new NoopServiceEmitter());
  }

  /**
   * Same as {@link #sqlStatementFactory}, but statements apply the given error-response transform strategy.
   */
  protected SqlStatementFactory makeSqlStatementFactory(ErrorResponseTransformStrategy errorResponseTransformStrategy)
  {
    return QueryFrameworkUtils.createSqlMultiStatementFactory(sqlEngine, plannerFactory, errorResponseTransformStrategy);
  }

  // Better would be to sort through the Guice stuff and move it into the
  // configureGuice() method above: use the SQL test framework injector so
  // that everything is coordinated. Use the planner factory provided by that
  // framework.
  //
  // Leaving well enough alone for now because any change should be done by
  // someone familiar with the rather complex setup code below.
  //
  // One brute-force attempt ran afoul of circular dependencies: the SQL engine
  // is created in the main injector, but it depends on the SegmentCacheManagerFactory
  // which depends on the object mapper that the injector will provide, once it
  // is built, but has not yet been build while we build the SQL engine.
  //

  protected CatalogResolver createMockCatalogResolver()
  {
    return CatalogResolver.NULL_RESOLVER;
  }

  /**
   * Creates an array of length and containing values decided by the parameters.
   */
  protected long[] createExpectedFrameArray(int length, int value)
  {
    long[] array = new long[length];
    Arrays.fill(array, value);
    return array;
  }

  private DataServerQueryHandlerFactory getTestDataServerQueryHandlerFactory()
  {
    return (inputNumber, dataSourceName, channelCounters, dataServerRequestDescriptor) -> dataServerQueryHandler;
  }

  protected List<Number> getEmittedMetrics(String metricName, Map<String, Object> dimensionFilters)
  {
    return indexingServiceClient.getEmittedMetrics(metricName, dimensionFilters);
  }

  @Nonnull
  protected LoadableSegment getLoadableSegment(
      Function<String, File> tempFolderProducer,
      SegmentId segmentId,
      SegmentDescriptor descriptor,
      ChannelCounters counters
  )
  {
    Segment acquiredSegment = testSegmentManager.getSegment(segmentId);
    if (acquiredSegment == null) {
      final QueryableIndex index;
      switch (segmentId.getDataSource()) {
        case DATASOURCE1:
        case RESTRICTED_DATASOURCE: // RESTRICTED_DATASOURCE share the same index as DATASOURCE1.
          IncrementalIndexSchema foo1Schema = new IncrementalIndexSchema.Builder()
              .withMetrics(
                  new CountAggregatorFactory("cnt"),
                  new FloatSumAggregatorFactory("m1", "m1"),
                  new DoubleSumAggregatorFactory("m2", "m2"),
                  new HyperUniquesAggregatorFactory("unique_dim1", "dim1")
              )
              .withRollup(false)
              .build();
          index = IndexBuilder
              .create()
              .tmpDir(new File(tempFolderProducer.apply("tmpDir"), "1"))
              .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
              .schema(foo1Schema)
              .rows(ROWS1)
              .buildMMappedIndex();
          break;
        case DATASOURCE2:
          final IncrementalIndexSchema indexSchemaDifferentDim3M1Types = new IncrementalIndexSchema.Builder()
              .withDimensionsSpec(
                  new DimensionsSpec(
                      ImmutableList.of(
                          new StringDimensionSchema("dim1"),
                          new StringDimensionSchema("dim2"),
                          new LongDimensionSchema("dim3")
                      )
                  )
              )
              .withMetrics(
                  new CountAggregatorFactory("cnt"),
                  new LongSumAggregatorFactory("m1", "m1"),
                  new DoubleSumAggregatorFactory("m2", "m2"),
                  new HyperUniquesAggregatorFactory("unique_dim1", "dim1")
              )
              .withRollup(false)
              .build();
          index = IndexBuilder
              .create()
              .tmpDir(new File(tempFolderProducer.apply("tmpDir"), "1"))
              .segmentWriteOutMediumFactory(OffHeapMemorySegmentWriteOutMediumFactory.instance())
              .schema(indexSchemaDifferentDim3M1Types)
              .rows(ROWS2)
              .buildMMappedIndex();
          break;
        case WIKIPEDIA:
          index = TestDataBuilder.makeWikipediaIndex(newTempFolder());
          break;
        default:
          throw new ISE("Cannot query segment %s in test runner", segmentId);
      }
      Segment segment = new Segment()
      {
        @Override
        public SegmentId getId()
        {
          return segmentId;
        }

        @Override
        public Interval getDataInterval()
        {
          return segmentId.getInterval();
        }

        @Nullable
        @Override
        public <T> T as(@Nonnull Class<T> clazz)
        {
          if (CursorFactory.class.equals(clazz)) {
            return (T) new QueryableIndexCursorFactory(index);
          } else if (RowCountInspector.class.equals(clazz) || PhysicalSegmentColumnInspector.class.equals(clazz)) {
            return (T) new QueryableIndexPhysicalSegmentInspector(index);
          } else if (QueryableIndex.class.equals(clazz)) {
            return (T) index;
          } else if (Metadata.class.equals(clazz)) {
            return (T) index.getMetadata();
          }
          return null;
        }

        @Override
        public void close()
        {
        }
      };
      DataSegment dataSegment = TestSegmentManager.createDataSegmentForTest(segmentId);
      testSegmentManager.addSegment(dataSegment, segment);
      acquiredSegment = testSegmentManager.getSegment(segmentId);
    }
    return AdaptedLoadableSegment.fromUnmanagedSegment(acquiredSegment, descriptor, null, counters);
  }

  public SelectTester testSelectQuery()
  {
    return new SelectTester();
  }

  public IngestTester testIngestQuery()
  {
    return new IngestTester();
  }

  public static ObjectMapper setupObjectMapper(Injector injector)
  {
    ObjectMapper mapper = injector.getInstance(ObjectMapper.class)
                                  .registerModules(new SimpleModule(IndexingServiceTuningConfigModule.class.getSimpleName())
                                                       .registerSubtypes(
                                                           new NamedType(IndexTask.IndexTuningConfig.class, "index"),
                                                           new NamedType(
                                                               ParallelIndexTuningConfig.class,
                                                               "index_parallel"
                                                           ),
                                                           new NamedType(
                                                               CompactionTask.CompactionTuningConfig.class,
                                                               "compaction"
                                                           )
                                                       ).registerSubtypes(ExternalDataSource.class));
    DruidSecondaryModule.setupJackson(injector, mapper, Collections.emptyMap(), true);

    mapper.registerSubtypes(new NamedType(LocalLoadSpec.class, "local"));

    // This should be reusing guice instead of using static classes
    InsertLockPreemptedFaultTest.LockPreemptedHelper.preempt(false);

    return mapper;
  }

  public static WorkerMemoryParameters makeTestWorkerMemoryParameters()
  {
    return new WorkerMemoryParameters(
        100_000_000,
        WorkerMemoryParameters.DEFAULT_FRAME_SIZE,
        1,
        50,
        10_000_000,
        10_000_000
    );
  }

  /**
   * Creates an non-functional {@link VirtualStorageManager} suitable for tests.
   */
  public static VirtualStorageManager makeNilVirtualStorageManager()
  {
    return new StorageLocationVirtualStorageManager(
        ImmutableList.of(),
        new LeastBytesUsedStorageLocationSelectorStrategy(ImmutableList.of()),
        StorageLoadingThreadPool.none()
    );
  }

  private String runMultiStageQuery(
      String query,
      Map<String, Object> context,
      AuthenticationResult authenticationResult,
      List<TypedValue> parameters
  )
  {
    final DirectStatement stmt = sqlStatementFactory.directStatement(
        SqlQueryPlus.builder()
                    .sql(query)
                    .queryContext(QueryContext.of(QueryContextTestUtils.asJsonContext(objectMapper, context)))
                    .auth(authenticationResult)
                    .build()
                    .withParameters(parameters)
    );

    final List<Object[]> sequence = stmt.execute().getResults().toList();
    return (String) Iterables.getOnlyElement(sequence)[0];
  }

  private MSQTaskReportPayload getPayloadOrThrow(String controllerTaskId)
  {
    MSQTaskReportPayload payload =
        (MSQTaskReportPayload) indexingServiceClient.getReportForTask(controllerTaskId)
                                                    .get(MSQTaskReport.REPORT_KEY)
                                                    .getPayload();
    if (payload.getStatus().getStatus().isFailure()) {
      throw new ISE(
          "Query task [%s] failed due to %s",
          controllerTaskId,
          payload.getStatus().getErrorReport().toString()
      );
    }

    if (!payload.getStatus().getStatus().isComplete()) {
      throw new ISE("Query task [%s] should have finished", controllerTaskId);
    }

    return payload;
  }

  private MSQErrorReport getErrorReportOrThrow(String controllerTaskId)
  {
    MSQTaskReportPayload payload =
        (MSQTaskReportPayload) indexingServiceClient.getReportForTask(controllerTaskId)
                                                    .get(MSQTaskReport.REPORT_KEY)
                                                    .getPayload();
    if (!payload.getStatus().getStatus().isFailure()) {
      throw new ISE(
          "Query task [%s] was supposed to fail",
          controllerTaskId
      );
    }

    if (!payload.getStatus().getStatus().isComplete()) {
      throw new ISE("Query task [%s] should have finished", controllerTaskId);
    }

    return payload.getStatus().getErrorReport();
  }

  private void assertMSQSpec(LegacyMSQSpec expectedMSQSpec, LegacyMSQSpec querySpecForTask)
  {
    final Map<String, Object> ignoredContext = new HashMap<>();
    final Map<String, Object> actualQueryContext = querySpecForTask.getQuery().getContext();
    for (String ignoredField : ignoreFields) {
      if (actualQueryContext.containsKey(ignoredField)) {
        ignoredContext.put(ignoredField, actualQueryContext.get(ignoredField));
      }
    }

    // Compare the queries in their JSON form, since the test submits its context as a client does: the contexts of the
    // query and its subqueries then hold the JSON form of their values on both sides
    Assertions.assertEquals(
        jsonRoundTrip(expectedMSQSpec.getQuery().withOverriddenContext(ignoredContext)),
        jsonRoundTrip(querySpecForTask.getQuery())
    );
    Assertions.assertEquals(expectedMSQSpec.getAssignmentStrategy(), querySpecForTask.getAssignmentStrategy());
    Assertions.assertEquals(expectedMSQSpec.getColumnMappings(), querySpecForTask.getColumnMappings());
    Assertions.assertEquals(expectedMSQSpec.getDestination(), querySpecForTask.getDestination());

  }

  private Query<?> jsonRoundTrip(final Query<?> query)
  {
    try {
      return objectMapper.readValue(objectMapper.writeValueAsBytes(query), Query.class);
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void assertTuningConfig(
      MSQTuningConfig expectedTuningConfig,
      MSQTuningConfig tuningConfig
  )
  {
    Assertions.assertEquals(
        expectedTuningConfig.getMaxNumWorkers(),
        tuningConfig.getMaxRowsInMemory()
    );
    Assertions.assertEquals(
        expectedTuningConfig.getMaxRowsInMemory(),
        tuningConfig.getMaxRowsInMemory()
    );
    Assertions.assertEquals(
        expectedTuningConfig.getRowsPerSegment(),
        tuningConfig.getRowsPerSegment()
    );
    Assertions.assertEquals(
        expectedTuningConfig.getMaxNumSegments(),
        tuningConfig.getMaxNumSegments()
    );
  }

  @Nullable
  public static List<Object[]> getRows(@Nullable MSQResultsReport resultsReport)
  {
    if (resultsReport == null) {
      return null;
    } else {
      return resultsReport.getResults();
    }
  }

  public abstract class MSQTester<Builder extends MSQTester<Builder>>
  {
    protected String sql = null;
    protected AuthenticationResult authenticationResult = CalciteTests.REGULAR_USER_AUTH_RESULT;
    protected MSQControllerTask taskSpec = null;
    protected Map<String, Object> queryContext = DEFAULT_MSQ_CONTEXT;
    protected List<TypedValue> dynamicParameters = new ArrayList<>();
    protected List<MSQResultsReport.ColumnAndType> expectedRowSignature = null;
    protected LegacyMSQSpec expectedMSQSpec = null;
    protected MSQTuningConfig expectedTuningConfig = null;
    protected Set<SegmentId> expectedSegments = null;
    protected CompactionState expectedLastCompactionState = null;
    protected Set<Interval> expectedTombstoneIntervals = null;
    protected List<Object[]> expectedResultRows = null;
    protected LookupLoadingSpec expectedLookupLoadingSpec = LookupLoadingSpec.NONE;
    protected Consumer<Throwable> expectedValidationErrorAssertion = null;
    protected List<Pair<Predicate<MSQTaskReportPayload>, String>> adhocReportAssertionAndReasons = new ArrayList<>();
    protected Consumer<Throwable> expectedExecutionErrorAssertion = null;
    protected MSQFault expectedMSQFault = null;
    protected Class<? extends MSQFault> expectedMSQFaultClass = null;
    protected MSQSegmentReport expectedSegmentReport = null;
    protected Map<Integer, Integer> expectedStageVsWorkerCount = new HashMap<>();
    protected final Map<Integer, Map<Integer, Map<String, CounterSnapshotMatcher>>>
        expectedStageWorkerChannelToCounters = new HashMap<>();
    protected Map<String, Object> expectedMetricDimensions = null;

    private boolean hasRun = false;

    public Builder setSql(String sql)
    {
      this.sql = sql;
      return asBuilder();
    }

    public Builder setTaskSpec(MSQControllerTask taskSpec)
    {
      this.taskSpec = taskSpec;
      return asBuilder();
    }

    public Builder setQueryContext(Map<String, Object> queryContext)
    {
      this.queryContext = queryContext;
      if (CalciteTests.TEST_SUPERUSER_NAME.equals(QueryContext.of(queryContext).get(QueryContextParameters.USER))) {
        this.authenticationResult = CalciteTests.SUPER_USER_AUTH_RESULT;
      }
      return asBuilder();
    }

    public Builder setDynamicParameters(List<TypedValue> dynamicParameters)
    {
      this.dynamicParameters = dynamicParameters;
      return asBuilder();
    }

    public Builder setExpectedRowSignature(List<MSQResultsReport.ColumnAndType> expectedRowSignature)
    {
      Preconditions.checkArgument(!expectedRowSignature.isEmpty(), "Row signature cannot be empty");
      this.expectedRowSignature = expectedRowSignature;
      return asBuilder();
    }

    public Builder setExpectedRowSignature(RowSignature expectedRowSignature)
    {
      Preconditions.checkArgument(!expectedRowSignature.equals(RowSignature.empty()), "Row signature cannot be empty");
      this.expectedRowSignature = resultSignatureFromRowSignature(expectedRowSignature);
      return asBuilder();
    }

    public Builder setExpectedSegments(Set<SegmentId> expectedSegments)
    {
      Preconditions.checkArgument(expectedSegments != null, "Segments cannot be null");
      this.expectedSegments = expectedSegments;
      return asBuilder();
    }

    public Builder setExpectedLastCompactionState(CompactionState expectedLastCompactionState)
    {
      this.expectedLastCompactionState = expectedLastCompactionState;
      return asBuilder();
    }

    public Builder setExpectedTombstoneIntervals(Set<Interval> tombstoneIntervals)
    {
      this.expectedTombstoneIntervals = tombstoneIntervals;
      return asBuilder();
    }

    public Builder setExpectedResultRows(List<Object[]> expectedResultRows)
    {
      this.expectedResultRows = expectedResultRows;
      return asBuilder();
    }

    public Builder setExpectedLookupLoadingSpec(LookupLoadingSpec lookupLoadingSpec)
    {
      this.expectedLookupLoadingSpec = lookupLoadingSpec;
      return asBuilder();
    }

    public Builder setExpectedMSQSpec(LegacyMSQSpec expectedMSQSpec)
    {
      this.expectedMSQSpec = expectedMSQSpec;
      return asBuilder();
    }

    public Builder addAdhocReportAssertions(Predicate<MSQTaskReportPayload> predicate, String reason)
    {
      this.adhocReportAssertionAndReasons.add(Pair.of(predicate, reason));
      return asBuilder();
    }

    public Builder setExpectedValidationErrorMatcher(final DruidExceptionMatcher expectedValidationErrorMatcher)
    {
      this.expectedValidationErrorAssertion = e -> DruidExceptionMatcher.assertThat(e, expectedValidationErrorMatcher);
      return asBuilder();
    }

    public Builder setExpectedValidationErrorMatcher(final ThrowableMatcher expectedValidationErrorMatcher)
    {
      this.expectedValidationErrorAssertion = expectedValidationErrorMatcher::assertThat;
      return asBuilder();
    }

    public Builder setExpectedValidationErrorMatcher(final Consumer<Throwable> expectedValidationErrorAssertion)
    {
      this.expectedValidationErrorAssertion = expectedValidationErrorAssertion;
      return asBuilder();
    }

    public Builder setExpectedExecutionErrorMatcher(final DruidExceptionMatcher expectedExecutionErrorMatcher)
    {
      this.expectedExecutionErrorAssertion = e -> DruidExceptionMatcher.assertThat(e, expectedExecutionErrorMatcher);
      return asBuilder();
    }

    public Builder setExpectedExecutionErrorMatcher(final ThrowableMatcher expectedExecutionErrorMatcher)
    {
      this.expectedExecutionErrorAssertion = expectedExecutionErrorMatcher::assertThat;
      return asBuilder();
    }

    public Builder setExpectedExecutionErrorMatcher(final Consumer<Throwable> expectedExecutionErrorAssertion)
    {
      this.expectedExecutionErrorAssertion = expectedExecutionErrorAssertion;
      return asBuilder();
    }

    public Builder setExpectedMSQFault(MSQFault MSQFault)
    {
      this.expectedMSQFault = MSQFault;
      return asBuilder();
    }

    public Builder setExpectedMSQFaultClass(Class<? extends MSQFault> expectedMSQFaultClass)
    {
      this.expectedMSQFaultClass = expectedMSQFaultClass;
      return asBuilder();
    }

    public Builder setExpectedMSQSegmentReport(MSQSegmentReport expectedSegmentReport)
    {
      this.expectedSegmentReport = expectedSegmentReport;
      return asBuilder();
    }

    public Builder setExpectedCountersForStageWorkerChannel(
        CounterSnapshotMatcher counterSnapshot,
        int stage,
        int worker,
        String channel
    )
    {
      this.expectedStageWorkerChannelToCounters.computeIfAbsent(stage, s -> new HashMap<>())
                                               .computeIfAbsent(worker, w -> new HashMap<>())
                                               .put(channel, counterSnapshot);
      return asBuilder();
    }

    public Builder setExpectedWorkerCount(Map<Integer, Integer> stageVsWorkerCount)
    {
      this.expectedStageVsWorkerCount = stageVsWorkerCount;
      return asBuilder();
    }

    public Builder setExpectedSegmentGenerationProgressCountersForStageWorker(
        CounterSnapshotMatcher counterSnapshot,
        int stage,
        int worker
    )
    {
      this.expectedStageWorkerChannelToCounters.computeIfAbsent(stage, s -> new HashMap<>())
                                               .computeIfAbsent(worker, w -> new HashMap<>())
                                               .put(CounterNames.getSegmentGenerationProgress(), counterSnapshot);
      return asBuilder();
    }

    public Builder setExpectedMetricDimensions(Map<String, Object> expectedMetricDimensions)
    {
      this.expectedMetricDimensions = expectedMetricDimensions;
      return asBuilder();
    }

    @SuppressWarnings("unchecked")
    private Builder asBuilder()
    {
      return (Builder) this;
    }

    public void verifyPlanningErrors()
    {
      Preconditions.checkArgument(expectedValidationErrorAssertion != null, "Validation error matcher cannot be null");
      Preconditions.checkArgument(sql != null, "Sql cannot be null");
      readyToRun();

      final Throwable e = Assertions.assertThrows(
          Throwable.class,
          () -> runMultiStageQuery(sql, queryContext, authenticationResult, dynamicParameters)
      );

      expectedValidationErrorAssertion.accept(e);
    }

    protected void verifyMetrics()
    {
      if (expectedMetricDimensions != null) {
        Map<String, Object> controllerDims = new HashMap<>(expectedMetricDimensions);
        controllerDims.put(MSQTestOverlordServiceClient.TEST_METRIC_DIMENSION, MSQTestOverlordServiceClient.METRIC_CONTROLLER_TASK_TYPE);

        Map<String, Object> workerDims = new HashMap<>(expectedMetricDimensions);
        workerDims.put(MSQTestOverlordServiceClient.TEST_METRIC_DIMENSION, MSQTestOverlordServiceClient.METRIC_WORKER_TASK_TYPE);

        // Since the time could vary, it can't be asserted, but the dimensions are asserted by using them as a filter.
        // The value should be greater than 0 as a basic sanity check.
        List<Number> metric = getEmittedMetrics("query/time", controllerDims);
        Assertions.assertEquals(1, metric.size());
        Assertions.assertTrue(metric.get(0).longValue() > 0);

        metric = getEmittedMetrics("query/time", workerDims);
        Assertions.assertEquals(1, metric.size());
        Assertions.assertTrue(metric.get(0).longValue() > 0);

        metric = getEmittedMetrics("query/cpu/time", workerDims);
        Assertions.assertEquals(1, metric.size());
        Assertions.assertTrue(metric.get(0).longValue() > 0);
      }
    }

    protected void verifyLookupLoadingInfoInTaskContext(Map<String, Object> context)
    {
      LookupLoadingSpec specFromContext = LookupLoadingSpec.createFromContext(context, LookupLoadingSpec.ALL);
      Assertions.assertEquals(expectedLookupLoadingSpec, specFromContext);
    }

    protected void verifyWorkerCount(CounterSnapshotsTree counterSnapshotsTree)
    {
      Map<Integer, Map<Integer, CounterSnapshots>> counterMap = counterSnapshotsTree.copyMap();
      for (Map.Entry<Integer, Integer> stageWorkerCount : expectedStageVsWorkerCount.entrySet()) {
        Assertions.assertEquals(stageWorkerCount.getValue().intValue(), counterMap.get(stageWorkerCount.getKey()).size());
      }
    }

    protected void verifyCounters(CounterSnapshotsTree counterSnapshotsTree)
    {
      Assertions.assertNotNull(counterSnapshotsTree);

      final Map<Integer, Map<Integer, CounterSnapshots>> stageWorkerToSnapshots = counterSnapshotsTree.copyMap();
      expectedStageWorkerChannelToCounters.forEach((stage, expectedWorkerChannelToCounters) -> {
        final Map<Integer, CounterSnapshots> workerToCounters = stageWorkerToSnapshots.get(stage);
        Assertions.assertNotNull(workerToCounters, "No counters for stage " + stage);

        expectedWorkerChannelToCounters.forEach((worker, expectedChannelToCounters) -> {
          CounterSnapshots counters = workerToCounters.get(worker);
          Assertions.assertNotNull(
              counters,
              StringUtils.format("No counters for stage [%d], worker [%d]", stage, worker)
          );

          final Map<String, QueryCounterSnapshot> channelToCounters = counters.getMap();
          expectedChannelToCounters.forEach(
              (channel, counter) -> {
                String errorMessageFormat = StringUtils.format(
                    "Counter mismatch for stage [%d], worker [%d], channel [%s]",
                    stage,
                    worker,
                    channel
                );
                Assertions.assertTrue(
                    channelToCounters.containsKey(channel),
                    StringUtils.format(
                    "Counters not found for stage [%d], worker [%d], channel [%s]",
                    stage,
                    worker,
                    channel
                    )
                );
                counter.matchQuerySnapshot(errorMessageFormat, channelToCounters.get(channel));
              }
          );
        });
      });
    }

    protected void readyToRun()
    {
      if (!hasRun) {
        hasRun = true;
      } else {
        throw new ISE("Use one @Test method per tester");
      }
    }
  }

  public class IngestTester extends MSQTester<IngestTester>
  {
    private String expectedDataSource;

    private Class<? extends ShardSpec> expectedShardSpec = NumberedShardSpec.class;

    private boolean expectedRollUp = false;

    private Granularity expectedQueryGranularity = Granularities.NONE;

    private List<AggregatorFactory> expectedAggregatorFactories = new ArrayList<>();

    private List<Interval> expectedDestinationIntervals = null;

    private List<AggregateProjectionMetadata> expectedProjections = null;

    private ClusterGroupTuples expectedClusterGroups = null;

    private IngestTester()
    {
      // nothing to do
    }

    public IngestTester setExpectedDataSource(String expectedDataSource)
    {
      this.expectedDataSource = expectedDataSource;
      return this;
    }

    public IngestTester setExpectedShardSpec(Class<? extends ShardSpec> expectedShardSpec)
    {
      this.expectedShardSpec = expectedShardSpec;
      return this;
    }

    public IngestTester setExpectedDestinationIntervals(List<Interval> expectedDestinationIntervals)
    {
      this.expectedDestinationIntervals = expectedDestinationIntervals;
      return this;
    }

    public IngestTester setExpectedRollUp(boolean expectedRollUp)
    {
      this.expectedRollUp = expectedRollUp;
      return this;
    }

    public IngestTester setExpectedQueryGranularity(Granularity expectedQueryGranularity)
    {
      this.expectedQueryGranularity = expectedQueryGranularity;
      return this;
    }

    public IngestTester addExpectedAggregatorFactory(AggregatorFactory aggregatorFactory)
    {
      expectedAggregatorFactories.add(aggregatorFactory);
      return this;
    }

    public IngestTester setExpectedProjections(List<AggregateProjectionMetadata> expectedProjections)
    {
      this.expectedProjections = expectedProjections;
      return this;
    }

    public IngestTester setExpectedClusterGroups(ClusterGroupTuples expectedClusterGroups)
    {
      this.expectedClusterGroups = expectedClusterGroups;
      return this;
    }

    public void verifyResults()
    {
      Preconditions.checkArgument(
          sql != null || taskSpec != null,
          "sql and taskSpec both cannot be null"
      );
      Preconditions.checkArgument(
          sql == null || taskSpec == null,
          "sql and taskSpec both cannot be provided in the same test"
      );
      Preconditions.checkArgument(sql == null || queryContext != null, "queryContext cannot be null");
      Preconditions.checkArgument(
          (expectedResultRows != null && expectedResultRows.isEmpty()) || expectedDataSource != null,
          "dataSource cannot be null when expectedResultRows is non-empty"
      );
      Preconditions.checkArgument(
          (expectedResultRows != null && expectedResultRows.isEmpty()) || expectedRowSignature != null,
          "expectedRowSignature cannot be null when expectedResultRows is non-empty"
      );
      Preconditions.checkArgument(
          expectedResultRows != null || expectedMSQFault != null || expectedMSQFaultClass != null,
          "at least one of expectedResultRows, expectedMSQFault or expectedMSQFaultClass should be set to non null"
      );
      Preconditions.checkArgument(expectedShardSpec != null, "shardSpecClass cannot be null");
      readyToRun();
      try {
        String controllerId;
        if (sql != null) {
          // Run the sql command.
          controllerId = runMultiStageQuery(sql, queryContext, authenticationResult, dynamicParameters);
        } else {
          // Run the task spec directly instead.
          controllerId = TEST_CONTROLLER_TASK_ID;
          indexingServiceClient.runTask(controllerId, taskSpec);
        }
        if (expectedMSQFault != null || expectedMSQFaultClass != null) {
          MSQErrorReport msqErrorReport = getErrorReportOrThrow(controllerId);
          if (expectedMSQFault != null) {
            String errorMessage = msqErrorReport.getFault() instanceof TooManyAttemptsForWorker
                                  ? ((TooManyAttemptsForWorker) msqErrorReport.getFault()).getRootErrorMessage()
                                  : MSQFaultUtils.generateMessageWithErrorCode(msqErrorReport.getFault());
            Assertions.assertEquals(
                MSQFaultUtils.generateMessageWithErrorCode(expectedMSQFault),
                errorMessage
            );
          }
          if (expectedMSQFaultClass != null) {
            Assertions.assertEquals(
                expectedMSQFaultClass,
                msqErrorReport.getFault().getClass()
            );
          }

          return;
        }
        MSQTaskReportPayload reportPayload = getPayloadOrThrow(controllerId);
        verifyWorkerCount(reportPayload.getCounters());
        verifyCounters(reportPayload.getCounters());
        verifyMetrics();

        MSQControllerTask msqControllerTask = indexingServiceClient.getMSQControllerTask(controllerId);
        LegacyMSQSpec foundSpec = msqControllerTask.getQuerySpec();
        verifyLookupLoadingInfoInTaskContext(msqControllerTask.getContext());
        log.info(
            "found generated segments: %s",
            testSegmentManager.getGeneratedSegments().stream().map(s -> s.toString()).collect(
                Collectors.joining("\n"))
        );
        // check if segments are created
        if (!expectedResultRows.isEmpty()) {
          Assertions.assertNotEquals(0, testSegmentManager.getGeneratedSegments().size());
        }

        String foundDataSource = null;
        SortedMap<SegmentId, List<List<Object>>> segmentIdVsOutputRowsMap = new TreeMap<>();
        for (DataSegment dataSegment : testSegmentManager.getGeneratedSegments()) {

          //Assert shard spec class
          Assertions.assertEquals(expectedShardSpec, dataSegment.getShardSpec().getClass());
          if (foundDataSource == null) {
            foundDataSource = dataSegment.getDataSource();

          } else if (!foundDataSource.equals(dataSegment.getDataSource())) {
            throw new ISE(
                "Expected only one datasource in the list of generated segments found [%s,%s]",
                foundDataSource,
                dataSegment.getDataSource()
            );
          }
          // Keep the acquire open across the direct file reads below so the (possibly ephemeral) cache keeps the
          // segment files on disk; closing the un-released action afterwards releases everything.
          try (AcquireSegmentAction acquireAction = segmentCacheManager.acquireSegment(dataSegment, AcquireMode.FULL)) {
            acquireAction.await();
            final QueryableIndex queryableIndex = indexIO.loadIndex(segmentCacheManager.getSegmentFiles(dataSegment));
            final CursorFactory cursorFactory = new QueryableIndexCursorFactory(queryableIndex);

            // assert rowSignature
            Assertions.assertEquals(expectedRowSignature, resultSignatureFromRowSignature(cursorFactory.getRowSignature()));

            // assert rollup
            Assertions.assertEquals(expectedRollUp, queryableIndex.getMetadata().isRollup());

            // assert query granularity
            Assertions.assertEquals(expectedQueryGranularity, queryableIndex.getMetadata().getQueryGranularity());

            // assert aggregator factories; clustered base table segments have no aggregator metadata (never rollup),
            // so treat null as empty
            Assertions.assertArrayEquals(
                expectedAggregatorFactories.toArray(new AggregatorFactory[0]),
                queryableIndex.getMetadata().getAggregators() == null
                ? new AggregatorFactory[0]
                : queryableIndex.getMetadata().getAggregators()
            );

            if (expectedProjections != null) {
              Assertions.assertEquals(expectedProjections, queryableIndex.getMetadata().getProjections());
            }

            if (expectedClusterGroups != null) {
              Assertions.assertEquals(expectedClusterGroups, dataSegment.getClusterGroups());
              Assertions.assertNotNull(queryableIndex.getMetadata().getClusteredBaseTable());
            }

            for (List<Object> row : FrameTestUtil.readRowsFromCursorFactory(cursorFactory).toList()) {
              // transforming rows for sketch assertions
              List<Object> transformedRow = row.stream()
                                               .map(MSQTestBase.this::segmentToAssertionValueMapper)
                                               .collect(Collectors.toList());
              segmentIdVsOutputRowsMap.computeIfAbsent(dataSegment.getId(), r -> new ArrayList<>()).add(transformedRow);
            }
          }
        }

        log.info("Found spec: %s", objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(foundSpec));
        List<Object[]> transformedOutputRows = segmentIdVsOutputRowsMap.values()
                                                                       .stream()
                                                                       .flatMap(Collection::stream)
                                                                       .map(List::toArray)
                                                                       .collect(Collectors.toList());

        log.info(
            "Found rows which are sorted forcefully\n%s",
            transformedOutputRows.stream().map(Arrays::deepToString).collect(Collectors.joining("\n"))
        );


        // assert data source name when result rows is non-empty
        if (!expectedResultRows.isEmpty()) {
          Assertions.assertEquals(expectedDataSource, foundDataSource);
        }
        // assert spec
        if (expectedMSQSpec != null) {
          assertMSQSpec(expectedMSQSpec, foundSpec);
        }
        if (expectedTuningConfig != null) {
          assertTuningConfig(expectedTuningConfig, foundSpec.getTuningConfig());
        }
        if (expectedSegmentReport != null) {
          Assertions.assertEquals(expectedSegmentReport, reportPayload.getStatus().getSegmentReport());
        }
        if (expectedDestinationIntervals != null) {
          Assertions.assertNotNull(foundSpec);
          DataSourceMSQDestination destination = (DataSourceMSQDestination) foundSpec.getDestination();
          Assertions.assertEquals(expectedDestinationIntervals, destination.getReplaceTimeChunks());
        }
        if (expectedSegments != null) {
          final int timeIndex =
              MSQResultsReport.ColumnAndType.toRowSignature(expectedRowSignature)
                                            .indexOf(ColumnHolder.TIME_COLUMN_NAME);
          Assertions.assertEquals(expectedSegments, segmentIdVsOutputRowsMap.keySet());
          for (Object[] row : transformedOutputRows) {
            List<SegmentId> diskSegmentList = segmentIdVsOutputRowsMap
                .keySet()
                .stream()
                .filter(segmentId -> segmentId.getInterval().contains((Long) row[timeIndex]))
                .filter(segmentId -> {
                  List<List<Object>> lists = segmentIdVsOutputRowsMap.get(segmentId);
                  return lists.contains(Arrays.asList(row));
                })
                .collect(Collectors.toList());
            if (diskSegmentList.size() != 1) {
              throw new IllegalStateException("Single key in multiple partitions");
            }
            SegmentId diskSegment = diskSegmentList.get(0);
            // Checking if the row belongs to the correct segment interval
            Assertions.assertTrue(segmentIdVsOutputRowsMap.get(diskSegment).contains(Arrays.asList(row)));
          }
        }

        // Assert on the tombstone intervals
        // Tombstone segments are only published, but since they do not have any data, they are not pushed by the
        // SegmentGeneratorStageProcessor. We can get the tombstone segment ids published by taking a set
        // difference of all the segments published with the segments that are created by the SegmentGeneratorStageProcessor
        if (!testTaskActionClient.getPublishedSegments().isEmpty()) {
          if (expectedLastCompactionState != null) {
            CompactionState compactionState = testTaskActionClient.getPublishedSegments().stream().findFirst().get()
                                                                  .getLastCompactionState();
            Assertions.assertEquals(expectedLastCompactionState, compactionState);

          }
          Set<SegmentId> publishedSegmentIds = testTaskActionClient.getPublishedSegments()
                                                                   .stream()
                                                                   .map(DataSegment::getId)
                                                                   .collect(Collectors.toSet());
          Set<SegmentId> nonEmptySegmentIds = segmentIdVsOutputRowsMap.keySet();
          Set<SegmentId> tombstoneSegmentIds = Sets.difference(publishedSegmentIds, nonEmptySegmentIds);

          // Generate the expected tombstone segment ids
          Map<String, Object> tombstoneLoadSpec = new HashMap<>();
          tombstoneLoadSpec.put("type", DataSegment.TOMBSTONE_LOADSPEC_TYPE);
          tombstoneLoadSpec.put("path", null); // tombstones do not have any backing file
          Set<SegmentId> expectedTombstoneSegmentIds = new HashSet<>();
          if (expectedTombstoneIntervals != null) {
            expectedTombstoneSegmentIds.addAll(
                expectedTombstoneIntervals.stream()
                                          .map(interval -> DataSegment.builder(SegmentId.of(expectedDataSource, interval, MSQTestTaskActionClient.VERSION, 0))
                                                                      .shardSpec(new TombstoneShardSpec())
                                                                      .loadSpec(tombstoneLoadSpec)
                                                                      .size(1)
                                                                      .build())
                                          .map(DataSegment::getId)
                                          .collect(Collectors.toSet())
            );
          }
          Assertions.assertEquals(expectedTombstoneSegmentIds, tombstoneSegmentIds);
        }

        for (Pair<Predicate<MSQTaskReportPayload>, String> adhocReportAssertionAndReason : adhocReportAssertionAndReasons) {
          Assertions.assertTrue(adhocReportAssertionAndReason.lhs.test(reportPayload), adhocReportAssertionAndReason.rhs);
        }

        // assert results
        assertResultsEquals(sql, expectedResultRows, transformedOutputRows);
      }
      catch (Exception e) {
        throw new ISE(e, "Query %s failed", sql != null ? sql : taskSpec);
      }
    }

    public void verifyExecutionError()
    {
      Preconditions.checkArgument(
          sql != null || taskSpec != null,
          "sql and taskSpec both cannot be null"
      );
      Preconditions.checkArgument(
          sql == null || taskSpec == null,
          "sql and taskSpec both cannot be provided in the same test"
      );
      Preconditions.checkArgument(sql == null || queryContext != null, "queryContext cannot be null");
      Preconditions.checkArgument(expectedExecutionErrorAssertion != null, "Execution error matcher cannot be null");
      readyToRun();
      try {
        String controllerId;
        if (sql != null) {
          controllerId = runMultiStageQuery(sql, queryContext, authenticationResult, dynamicParameters);
        } else {
          // Run the task spec directly instead.
          controllerId = TEST_CONTROLLER_TASK_ID;
          indexingServiceClient.runTask(controllerId, taskSpec);
        }
        getPayloadOrThrow(controllerId);
        Assertions.fail(StringUtils.format("Query did not throw an exception (sql = [%s])", sql));
      }
      catch (Exception e) {
        assertExpectedExecutionError(
            StringUtils.format("Query error did not match expectations (sql = [%s])", sql),
            e
        );
      }
      verifyMetrics();
    }

    private void assertExpectedExecutionError(final String reason, final Throwable e)
    {
      try {
        expectedExecutionErrorAssertion.accept(e);
      }
      catch (AssertionError assertionError) {
        throw new AssertionError(reason + ": " + assertionError.getMessage(), assertionError);
      }
    }
  }

  /**
   * Maps certain fields on the segment to a different equivalent value, which is easier to assert against.
   * For example, the HLL collector can't really be directly asserted as part of the test, so it is converted to its
   * cardinality.
   */
  protected Object segmentToAssertionValueMapper(Object r)
  {
    if (r instanceof HyperLogLogCollector) {
      return ((HyperLogLogCollector) r).estimateCardinalityRound();
    } else {
      return r;
    }
  }

  public class SelectTester extends MSQTester<SelectTester>
  {
    private SelectTester()
    {
      // nothing to do
    }

    // Made the visibility public to aid adding ut's easily with minimum parameters to set.
    @Nullable
    public Pair<LegacyMSQSpec, Pair<List<MSQResultsReport.ColumnAndType>, List<Object[]>>> runQueryWithResult()
    {
      readyToRun();
      Preconditions.checkArgument(
          sql != null || taskSpec != null,
          "sql and taskSpec both cannot be null"
      );
      Preconditions.checkArgument(
          sql == null || taskSpec == null,
          "sql and taskSpec both cannot be provided in the same test"
      );
      Preconditions.checkArgument(sql == null || queryContext != null, "queryContext cannot be null");

      try {
        String controllerId = runMultiStageQuery(sql, queryContext, authenticationResult, dynamicParameters);

        if (expectedMSQFault != null || expectedMSQFaultClass != null) {
          MSQErrorReport msqErrorReport = getErrorReportOrThrow(controllerId);
          if (expectedMSQFault != null) {
            String errorMessage = msqErrorReport.getFault() instanceof TooManyAttemptsForWorker
                                  ? ((TooManyAttemptsForWorker) msqErrorReport.getFault()).getRootErrorMessage()
                                  : MSQFaultUtils.generateMessageWithErrorCode(msqErrorReport.getFault());
            Assertions.assertEquals(
                MSQFaultUtils.generateMessageWithErrorCode(expectedMSQFault),
                errorMessage
            );
          }
          if (expectedMSQFaultClass != null) {
            Assertions.assertEquals(
                expectedMSQFaultClass,
                msqErrorReport.getFault().getClass()
            );
          }
          return null;
        }

        MSQTaskReportPayload payload = getPayloadOrThrow(controllerId);

        if (payload.getStatus().getErrorReport() != null) {
          throw new ISE("Query %s failed due to %s", sql, payload.getStatus().getErrorReport().toString());
        } else {
          MSQControllerTask msqControllerTask = indexingServiceClient.getMSQControllerTask(controllerId);
          verifyLookupLoadingInfoInTaskContext(msqControllerTask.getContext());

          final LegacyMSQSpec spec = msqControllerTask.getQuerySpec();
          final List<Object[]> rows;

          if (spec.getDestination() instanceof TaskReportMSQDestination) {
            rows = getRows(payload.getResults());
          } else {
            StageDefinition finalStage = Objects.requireNonNull(SqlStatementResourceHelper.getFinalStage(
                payload)).getStageDefinition();

            Optional<List<PageInformation>> pages = SqlStatementResourceHelper.populatePageList(
                payload,
                spec.getDestination()
            );

            if (!pages.isPresent()) {
              throw new ISE("No query results found");
            }

            rows = new ArrayList<>();
            for (PageInformation pageInformation : pages.get()) {
              Closer closer = Closer.create();
              InputChannelFactory inputChannelFactory = DurableStorageInputChannelFactory.createStandardImplementation(
                  controllerId,
                  localFileStorageConnector,
                  closer,
                  true,
                  null
              );
              rows.addAll(new FrameChannelSequence(inputChannelFactory.openChannel(
                  finalStage.getId(),
                  pageInformation.getWorker() == null ? 0 : pageInformation.getWorker(),
                  pageInformation.getPartition() == null ? 0 : pageInformation.getPartition()
              )).flatMap(rac -> SqlStatementResourceHelper.getResultSequence(
                  rac.as(Frame.class),
                  finalStage.getFrameReader(),
                  msqControllerTask.getQuerySpec().getColumnMappings(),
                  new ResultsContext(msqControllerTask.getSqlTypeNames(), msqControllerTask.getSqlResultsContext()),
                  objectMapper
              )).withBaggage(closer).toList());
            }
          }
          if (rows == null) {
            throw new ISE("Query successful but no results found");
          }
          log.info("found row signature %s", payload.getResults().getSignature());
          log.info(rows.stream().map(Arrays::toString).collect(Collectors.joining("\n")));

          for (Pair<Predicate<MSQTaskReportPayload>, String> adhocReportAssertionAndReason : adhocReportAssertionAndReasons) {
            Assertions.assertTrue(adhocReportAssertionAndReason.lhs.test(payload), adhocReportAssertionAndReason.rhs);
          }

          log.info("Found spec: %s", objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(spec));

          verifyCounters(payload.getCounters());
          verifyWorkerCount(payload.getCounters());

          return new Pair<>(spec, Pair.of(payload.getResults().getSignature(), rows));
        }
      }
      catch (JsonProcessingException ex) {
        throw new RuntimeException(ex);
      }
      catch (Exception e) {
        if (expectedExecutionErrorAssertion == null) {
          throw new ISE(e, "Query %s failed", sql != null ? sql : taskSpec);
        }
        expectedExecutionErrorAssertion.accept(e);
        return null;
      }
    }

    public void verifyResults()
    {
      if (expectedMSQFault == null) {
        Preconditions.checkArgument(expectedResultRows != null, "Result rows cannot be null");
        Preconditions.checkArgument(expectedRowSignature != null, "Row signature cannot be null");
        Preconditions.checkArgument(expectedMSQSpec != null, "MultiStageQuery Query spec cannot be null ");
      }
      Pair<LegacyMSQSpec, Pair<List<MSQResultsReport.ColumnAndType>, List<Object[]>>> specAndResults = runQueryWithResult();

      if (specAndResults == null) { // A fault was expected and the assertion has been done in the runQueryWithResult
        return;
      }

      Assertions.assertEquals(expectedRowSignature, specAndResults.rhs.lhs);
      assertResultsEquals(sql != null ? sql : taskSpec.toString(), expectedResultRows, specAndResults.rhs.rhs);
      assertMSQSpec(expectedMSQSpec, specAndResults.lhs);
      verifyMetrics();
    }

    public void verifyExecutionError()
    {
      Preconditions.checkArgument(expectedExecutionErrorAssertion != null, "Execution error matcher cannot be null");
      if (runQueryWithResult() != null) {
        throw new ISE("Query %s did not throw an exception", sql != null ? sql : taskSpec);
      }
      verifyMetrics();
    }
  }

  private static List<MSQResultsReport.ColumnAndType> resultSignatureFromRowSignature(final RowSignature signature)
  {
    final List<MSQResultsReport.ColumnAndType> retVal = new ArrayList<>(signature.size());
    for (int i = 0; i < signature.size(); i++) {
      retVal.add(
          new MSQResultsReport.ColumnAndType(
              signature.getColumnName(i),
              signature.getColumnType(i).orElse(null)
          )
      );
    }
    return retVal;
  }

}
