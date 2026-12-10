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

package org.apache.druid.server.coordination;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Function;
import com.google.common.base.Functions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.testing.fieldbinder.Bind;
import com.google.inject.testing.fieldbinder.BoundFieldModule;
import org.apache.druid.client.cache.Cache;
import org.apache.druid.client.cache.CacheConfig;
import org.apache.druid.client.cache.CachePopulator;
import org.apache.druid.client.cache.CachePopulatorStats;
import org.apache.druid.client.cache.ForegroundCachePopulator;
import org.apache.druid.client.cache.LocalCacheProvider;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Smile;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.guava.Yielder;
import org.apache.druid.java.util.common.guava.YieldingAccumulator;
import org.apache.druid.java.util.common.guava.YieldingSequenceBase;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.query.BySegmentResultValue;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.DefaultQueryMetrics;
import org.apache.druid.query.DefaultQueryRunnerFactoryConglomerate;
import org.apache.druid.query.Druids;
import org.apache.druid.query.EmittingQueryMetrics;
import org.apache.druid.query.ForwardingQueryProcessingPool;
import org.apache.druid.query.NoopQueryRunner;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryProcessingPool;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerFactory;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.QueryToolChest;
import org.apache.druid.query.QueryUnsupportedException;
import org.apache.druid.query.RestrictedDataSource;
import org.apache.druid.query.Result;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.MetricManipulationFn;
import org.apache.druid.query.context.DefaultResponseContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.groupby.GroupByQueryRunnerTestHelper;
import org.apache.druid.query.groupby.ResultRow;
import org.apache.druid.query.planning.ExecutionVertex;
import org.apache.druid.query.policy.NoRestrictionPolicy;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.query.policy.PolicyEnforcer;
import org.apache.druid.query.policy.RestrictAllTablesPolicyEnforcer;
import org.apache.druid.query.search.SearchQuery;
import org.apache.druid.query.search.SearchResultValue;
import org.apache.druid.query.spec.MultipleSpecificSegmentSpec;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.TestSegmentUtils;
import org.apache.druid.segment.TestSegmentUtils.SegmentForTesting;
import org.apache.druid.segment.loading.SegmentLoadingException;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.ServerManager;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.test.utils.TestSegmentCacheManager;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.apache.druid.timeline.TimelineObjectHolder;
import org.apache.druid.timeline.VersionedIntervalTimeline;
import org.apache.druid.timeline.partition.PartitionChunk;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;


public class ServerManagerTest
{
  private static ImmutableSet<DataSegment> DATA_SEGMENTS = new ImmutableSet.Builder<DataSegment>()
      .add(TestSegmentUtils.makeSegment("test", "1", Intervals.of("P1d/2011-04-01")))
      .add(TestSegmentUtils.makeSegment("test", "1", Intervals.of("P1d/2011-04-02")))
      .add(TestSegmentUtils.makeSegment("test", "2", Intervals.of("P1d/2011-04-02")))
      .add(TestSegmentUtils.makeSegment("test", "1", Intervals.of("P1d/2011-04-03")))
      .add(TestSegmentUtils.makeSegment("test", "1", Intervals.of("P1d/2011-04-04")))
      .add(TestSegmentUtils.makeSegment("test", "1", Intervals.of("P1d/2011-04-05")))
      .add(TestSegmentUtils.makeSegment("test", "2", Intervals.of("PT1h/2011-04-04T01")))
      .add(TestSegmentUtils.makeSegment("test", "2", Intervals.of("PT1h/2011-04-04T02")))
      .add(TestSegmentUtils.makeSegment("test", "2", Intervals.of("PT1h/2011-04-04T03")))
      .add(TestSegmentUtils.makeSegment("test", "2", Intervals.of("PT1h/2011-04-04T05")))
      .add(TestSegmentUtils.makeSegment("test", "2", Intervals.of("PT1h/2011-04-04T06")))
      .add(TestSegmentUtils.makeSegment("test2", "1", Intervals.of("P1d/2011-04-01")))
      .add(TestSegmentUtils.makeSegment("test2", "1", Intervals.of("P1d/2011-04-02")))
      .build();

  @Bind
  private QueryRunnerFactoryConglomerate conglomerate;
  @Bind
  private SegmentManager segmentManager;
  @Bind
  private PolicyEnforcer policyEnforcer;
  @Bind
  private ServerConfig serverConfig;
  @Bind
  private ServiceEmitter serviceEmitter;
  @Bind
  private QueryProcessingPool queryProcessingPool;
  @Bind
  private CachePopulator cachePopulator;
  @Bind
  @Smile
  private ObjectMapper objectMapper;
  @Bind
  private Cache cache;
  @Bind
  private CacheConfig cacheConfig;

  private MyQueryRunnerFactory factory;
  private ExecutorService serverManagerExec;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Inject
  private ServerManager serverManager;

  @BeforeEach
  public void setUp()
  {
    serviceEmitter = new NoopServiceEmitter();
    EmittingLogger.registerEmitter(new NoopServiceEmitter());
    segmentManager = new SegmentManager(new TestSegmentCacheManager(DATA_SEGMENTS));
    for (DataSegment segment : DATA_SEGMENTS) {
      loadQueryable(segment.getDataSource(), segment.getVersion(), segment.getInterval());
    }

    factory = new MyQueryRunnerFactory(new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1));
    // Only SearchQuery is supported in this test.
    conglomerate = DefaultQueryRunnerFactoryConglomerate.buildFromQueryRunnerFactories(ImmutableMap.of(
        SearchQuery.class,
        factory
    ));

    serverManagerExec = Execs.multiThreaded(2, "ServerManagerTest-%d");
    queryProcessingPool = new ForwardingQueryProcessingPool(serverManagerExec);
    cachePopulator = new ForegroundCachePopulator(new DefaultObjectMapper(), new CachePopulatorStats(), -1);
    objectMapper = new DefaultObjectMapper();
    cache = new LocalCacheProvider().get();
    cacheConfig = new CacheConfig();
    serverConfig = new ServerConfig();
    policyEnforcer = NoopPolicyEnforcer.instance();

    Guice.createInjector(BoundFieldModule.of(this)).injectMembers(this);
  }

  @Test
  public void testSimpleGet()
  {
    Future future = assertQueryable(
        Granularities.DAY,
        "test",
        Intervals.of("P1d/2011-04-01"),
        ImmutableList.of(new Pair<>("1", Intervals.of("P1d/2011-04-01")))
    );
    waitForTestVerificationAndCleanup(future);

    future = assertQueryable(
        Granularities.DAY,
        "test", Intervals.of("P2d/2011-04-02"),
        ImmutableList.of(
            new Pair<>("1", Intervals.of("P1d/2011-04-01")),
            new Pair<>("2", Intervals.of("P1d/2011-04-02"))
        )
    );
    waitForTestVerificationAndCleanup(future);
  }

  @Test
  public void testSimpleGetTombstone()
  {
    Future future = assertQueryable(
        Granularities.DAY,
        "testTombstone",
        Intervals.of("P1d/2011-04-01"),
        Collections.emptyList() // tombstone returns no data
    );
    waitForTestVerificationAndCleanup(future);
  }

  @Test
  public void testDelete1()
  {
    final String dataSouce = "test";
    final Interval interval = Intervals.of("2011-04-01/2011-04-02");

    Future future = assertQueryable(
        Granularities.DAY,
        dataSouce, interval,
        ImmutableList.of(
            new Pair<>("2", interval)
        )
    );
    waitForTestVerificationAndCleanup(future);

    dropQueryable(dataSouce, "2", interval);
    future = assertQueryable(
        Granularities.DAY,
        dataSouce, interval,
        ImmutableList.of(
            new Pair<>("1", interval)
        )
    );
    waitForTestVerificationAndCleanup(future);
  }

  @Test
  public void testDelete2()
  {
    loadQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    Future future = assertQueryable(
        Granularities.DAY,
        "test", Intervals.of("2011-04-04/2011-04-06"),
        ImmutableList.of(
            new Pair<>("3", Intervals.of("2011-04-04/2011-04-05"))
        )
    );
    waitForTestVerificationAndCleanup(future);

    dropQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));
    dropQueryable("test", "1", Intervals.of("2011-04-04/2011-04-05"));

    future = assertQueryable(
        Granularities.HOUR,
        "test", Intervals.of("2011-04-04/2011-04-04T06"),
        ImmutableList.of(
            new Pair<>("2", Intervals.of("2011-04-04T00/2011-04-04T01")),
            new Pair<>("2", Intervals.of("2011-04-04T01/2011-04-04T02")),
            new Pair<>("2", Intervals.of("2011-04-04T02/2011-04-04T03")),
            new Pair<>("2", Intervals.of("2011-04-04T04/2011-04-04T05")),
            new Pair<>("2", Intervals.of("2011-04-04T05/2011-04-04T06"))
        )
    );
    waitForTestVerificationAndCleanup(future);

    future = assertQueryable(
        Granularities.HOUR,
        "test", Intervals.of("2011-04-04/2011-04-04T03"),
        ImmutableList.of(
            new Pair<>("2", Intervals.of("2011-04-04T00/2011-04-04T01")),
            new Pair<>("2", Intervals.of("2011-04-04T01/2011-04-04T02")),
            new Pair<>("2", Intervals.of("2011-04-04T02/2011-04-04T03"))
        )
    );
    waitForTestVerificationAndCleanup(future);

    future = assertQueryable(
        Granularities.HOUR,
        "test", Intervals.of("2011-04-04T04/2011-04-04T06"),
        ImmutableList.of(
            new Pair<>("2", Intervals.of("2011-04-04T04/2011-04-04T05")),
            new Pair<>("2", Intervals.of("2011-04-04T05/2011-04-04T06"))
        )
    );
    waitForTestVerificationAndCleanup(future);
  }

  @Test
  public void testReferenceCounting() throws Exception
  {
    loadQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    Future future = assertQueryable(
        Granularities.DAY,
        "test", Intervals.of("2011-04-04/2011-04-06"),
        ImmutableList.of(
            new Pair<>("3", Intervals.of("2011-04-04/2011-04-05"))
        )
    );

    factory.notifyLatch.await(1000, TimeUnit.MILLISECONDS);

    Assertions.assertEquals(1, factory.getReferenceProviders().size());

    for (ReferenceCountedSegmentProvider referenceCountingSegment : factory.getReferenceProviders()) {
      Assertions.assertEquals(1, referenceCountingSegment.getNumReferences());
    }

    factory.waitYieldLatch.countDown();

    Assertions.assertEquals(1, factory.getSegments().size());

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertFalse(segment.isClosed());
    }

    factory.waitLatch.countDown();
    future.get();

    dropQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertTrue(segment.isClosed());
    }
  }

  @Test
  public void testReferenceCounting_whileQueryExecuting() throws Exception
  {
    loadQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    Future future = assertQueryable(
        Granularities.DAY,
        "test", Intervals.of("2011-04-04/2011-04-06"),
        ImmutableList.of(
            new Pair<>("3", Intervals.of("2011-04-04/2011-04-05"))
        )
    );

    factory.notifyLatch.await(1000, TimeUnit.MILLISECONDS);

    Assertions.assertEquals(1, factory.getReferenceProviders().size());

    for (ReferenceCountedSegmentProvider referenceCountingSegment : factory.getReferenceProviders()) {
      Assertions.assertEquals(1, referenceCountingSegment.getNumReferences());
    }

    factory.waitYieldLatch.countDown();

    Assertions.assertEquals(1, factory.getSegments().size());

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertFalse(segment.isClosed());
    }

    dropQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertFalse(segment.isClosed());
    }

    factory.waitLatch.countDown();
    future.get();

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertTrue(segment.isClosed());
    }
  }

  @Test
  public void testReferenceCounting_multipleDrops() throws Exception
  {
    loadQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    Future future = assertQueryable(
        Granularities.DAY,
        "test", Intervals.of("2011-04-04/2011-04-06"),
        ImmutableList.of(
            new Pair<>("3", Intervals.of("2011-04-04/2011-04-05"))
        )
    );

    factory.notifyLatch.await(1000, TimeUnit.MILLISECONDS);

    Assertions.assertEquals(1, factory.getReferenceProviders().size());

    for (ReferenceCountedSegmentProvider referenceCountingSegment : factory.getReferenceProviders()) {
      Assertions.assertEquals(1, referenceCountingSegment.getNumReferences());
    }

    factory.waitYieldLatch.countDown();

    Assertions.assertEquals(1, factory.getSegments().size());

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertFalse(segment.isClosed());
    }

    dropQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));
    dropQueryable("test", "3", Intervals.of("2011-04-04/2011-04-05"));

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertFalse(segment.isClosed());
    }

    factory.waitLatch.countDown();
    future.get();

    for (TestSegmentUtils.SegmentForTesting segment : factory.getSegments()) {
      Assertions.assertTrue(segment.isClosed());
    }
  }

  @Test
  public void testReferenceCounting_restrictedSegment() throws Exception
  {
    factory = new MyQueryRunnerFactory(new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(2));
    conglomerate = DefaultQueryRunnerFactoryConglomerate.buildFromQueryRunnerFactories(ImmutableMap.of(
        SearchQuery.class,
        factory
    ));
    serverManager = Guice.createInjector(BoundFieldModule.of(this)).getInstance(ServerManager.class);

    Interval interval = Intervals.of("P1d/2011-04-01");
    loadQueryable("test", "1", interval);
    SearchQuery query = searchQuery("test", interval, Granularities.ALL);
    SearchQuery queryOnRestricted = searchQuery(RestrictedDataSource.create(
        TableDataSource.create("test"),
        NoRestrictionPolicy.instance()
    ), interval, Granularities.ALL);

    Future<?> future = assertQuery(query, interval, ImmutableList.of(new Pair<>("1", interval)));
    // sleep for 1s to make sure the first query hits/finishes factory.createRunner first, since we can't test adapter
    // and segmentReference for RestrictedSegment unless there's already a ReferenceCountingSegment.
    Thread.sleep(1000L);
    Future<?> futureOnRestricted = assertQuery(
        queryOnRestricted,
        interval,
        ImmutableList.of(new Pair<>("1", interval))
    );

    Assertions.assertTrue(factory.notifyLatch.await(1000, TimeUnit.MILLISECONDS));
    Assertions.assertEquals(1, factory.getReferenceProviders().size());
    // Expect 2 references here: 1 for query and 1 for queryOnRestricted
    Assertions.assertEquals(2, factory.getReferenceProviders().get(0).getNumReferences());

    factory.waitYieldLatch.countDown();
    factory.waitLatch.countDown();
    future.get();
    futureOnRestricted.get();
    Assertions.assertEquals(1, factory.getReferenceProviders().size());
    // no references since both query are finished
    Assertions.assertEquals(0, factory.getReferenceProviders().get(0).getNumReferences());
  }

  @Test
  public void testGetQueryRunnerForIntervals_whenTimelineIsMissingReturningNoopQueryRunner()
  {
    final Interval interval = Intervals.of("0000-01-01/P1D");
    final QueryRunner<Result<SearchResultValue>> queryRunner = serverManager.getQueryRunnerForIntervals(
        searchQuery("unknown_datasource", interval, Granularities.ALL),
        Collections.singletonList(interval)
    );
    Assertions.assertSame(NoopQueryRunner.class, queryRunner.getClass());
  }

  @Test
  public void testGetQueryRunnerForIntervalsEmitsQueriedSegmentCountMetric()
  {
    final StubServiceEmitter stubServiceEmitter = StubServiceEmitter.createStarted();
    serviceEmitter = stubServiceEmitter;
    factory = new MyQueryRunnerFactory(new CountDownLatch(0), new CountDownLatch(0), new CountDownLatch(0));
    conglomerate = DefaultQueryRunnerFactoryConglomerate.buildFromQueryRunnerFactories(ImmutableMap.of(
        SearchQuery.class,
        factory
    ));
    serverManager = Guice.createInjector(BoundFieldModule.of(this)).getInstance(ServerManager.class);

    final Interval interval = Intervals.of("P2d/2011-04-02");
    final SearchQuery query = searchQuery("test", interval, Granularities.DAY);

    serverManager.getQueryRunnerForIntervals(query, ImmutableList.of(interval))
                 .run(QueryPlus.wrap(query))
                 .toList();

    stubServiceEmitter.verifyEmitted(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 1);
    stubServiceEmitter.verifyValue(DefaultQueryMetrics.QUERY_SEGMENTS_COUNT, 2L);
  }

  @Test
  public void testLoadAnnouncementOmitsBloomSummaryWhenSameIdReusesDifferentIndex() throws Exception
  {
    final TestSegmentCacheManager bloomCache = new TestSegmentCacheManager();
    final SegmentManager manager = new SegmentManager(bloomCache);
    final DataSegment segment = DATA_SEGMENTS.iterator().next().withLoadSpec(Map.of("type", "local", "path", "/first"));
    final DataSegment alternate = segment.withLoadSpec(Map.of("type", "local", "path", "/second"));
    try (final Segment original = buildBloomSegment(segment, "old-value");
         final Segment replacement = buildBloomSegment(alternate, "new-value")) {
      final var originalFilters = original.as(QueryableIndex.class).getSegmentBloomFilters();
      final var replacementFilters = replacement.as(QueryableIndex.class).getSegmentBloomFilters();
      final DataSegment published = segment.toBuilder()
                                          .bloomFilterFingerprint(SegmentBloomFilter.fingerprint(originalFilters))
                                          .build();
      final DataSegment alternatePublished = alternate.toBuilder()
          .bloomFilterFingerprint(SegmentBloomFilter.fingerprint(replacementFilters))
          .build();
      bloomCache.registerSegment(segment, original);
      final DataSegment verified = manager.loadSegment(published);
      final String fingerprint = verified.getBloomFilterFingerprint();
      Assertions.assertEquals(
          Map.of("dim", originalFilters.get("dim").maxUsefulInValues()),
          verified.getBloomFilterMaxInValues()
      );
      Assertions.assertEquals(SegmentBloomFilter.fingerprint(originalFilters), fingerprint);
      Assertions.assertEquals(originalFilters, manager.readVerifiedBloomFilters(published.getId(), fingerprint));
      Assertions.assertNull(manager.loadSegment(alternatePublished).getBloomFilterFingerprint());
    }
  }

  @Test
  public void testGroupByBloomCacheMissPrunesOnlyWithVerifiedLocalSummary() throws Exception
  {
    final StubServiceEmitter emitter = StubServiceEmitter.createStarted();
    serviceEmitter = emitter;
    final TestSegmentCacheManager bloomCache = new TestSegmentCacheManager();
    segmentManager = new SegmentManager(bloomCache);
    conglomerate = DefaultQueryRunnerFactoryConglomerate.buildFromQueryRunnerFactories(Map.of(
        GroupByQuery.class,
        GroupByQueryRunnerTestHelper.makeQueryRunnerFactory(new GroupByQueryConfig())
    ));
    serverManager = Guice.createInjector(BoundFieldModule.of(this)).getInstance(ServerManager.class);

    final DataSegment segment = DATA_SEGMENTS.iterator().next();
    final SegmentDescriptor descriptor = segment.getId().toDescriptor();
    final SegmentDescriptor missing = new SegmentDescriptor(descriptor.getInterval(), "missing", 0);
    final List<SegmentDescriptor> specs = List.of(descriptor, missing);
    final GroupByQuery query = GroupByQuery.builder()
                                           .setDataSource(segment.getDataSource())
                                           .setQuerySegmentSpec(new MultipleSpecificSegmentSpec(specs))
                                           .setGranularity(Granularities.ALL)
                                           .setDimensions(new DefaultDimensionSpec("dim", "dim"))
                                           .setDimFilter(new InDimFilter("dim", List.of("new-value", "other-value"), null))
                                           .setAggregatorSpecs(new CountAggregatorFactory("rows"))
                                           .build()
                                           .withOverriddenContext(Map.of(
                                               QueryContextParameters.SEGMENT_BLOOM_CACHE_MISSES.getName(), List.of(0, 1)
                                           ));

    try (final Segment original = buildBloomSegment(segment, "old-value");
         final Segment replacement = buildBloomSegment(segment, "new-value")) {
      final DataSegment published = segment.toBuilder()
                                          .bloomFilterFingerprint(SegmentBloomFilter.fingerprint(
                                              original.as(QueryableIndex.class).getSegmentBloomFilters()
                                          ))
                                          .build();
      bloomCache.registerSegment(published, original);
      segmentManager.loadSegment(published);

      // Broker cache population uses an empty bySegment response even when the Historical can skip aggregation.
      final Query<ResultRow> bySegment = query.withOverriddenContext(QueryContextParameters.BY_SEGMENT, true);
      final DefaultResponseContext responseContext = DefaultResponseContext.createEmpty();
      final List<?> results = serverManager.getQueryRunnerForSegments(bySegment, specs)
                                           .run(QueryPlus.wrap(bySegment), responseContext)
                                           .toList();
      Assertions.assertEquals(1, results.size());
      final Result<?> result = Assertions.assertInstanceOf(Result.class, results.getFirst());
      final BySegmentResultValue<?> value = Assertions.assertInstanceOf(BySegmentResultValue.class, result.getValue());
      Assertions.assertEquals(segment.getId().toString(), value.getSegmentId());
      Assertions.assertTrue(value.getResults().isEmpty());
      Assertions.assertEquals(List.of(missing), responseContext.getMissingSegments());
      emitter.verifyValue(DefaultQueryMetrics.QUERY_SEGMENTS_BLOOM_PRUNED, 1L);

      // A changed artifact must take the regular path even if the old descriptor would rule out the query.
      emitter.flush();
      bloomCache.registerSegment(published, replacement);
      Assertions.assertEquals(
          List.of(ResultRow.of("new-value", 1L)),
          serverManager.getQueryRunnerForSegments(query, specs).run(QueryPlus.wrap(query)).toList()
      );
      emitter.verifyEmitted(DefaultQueryMetrics.QUERY_SEGMENTS_BLOOM_PRUNED, 0);
    }
  }

  private Segment buildBloomSegment(DataSegment segment, String value) throws IOException
  {
    return new QueryableIndexSegment(
        IndexBuilder.create()
                    .rows(List.of(new MapBasedInputRow(
                        segment.getInterval().getStart(),
                        List.of("dim"),
                        Map.of("dim", value)
                    )))
                    .tmpDir(temporaryFolder.newFolder())
                    .indexSpec(IndexSpec.builder()
                                        .withSegmentBloomFilterColumns(List.of("dim"))
                                        .withSegmentBloomFilterBytesPerColumn(256)
                                        .build())
                    .buildMMappedIndex(segment.getInterval()),
        segment.getId()
    );
  }

  @Test
  public void testGetQueryRunnerForSegments_whenTimelineIsMissingReportingMissingSegmentsOnQueryDataSource()
  {
    final Interval interval = Intervals.of("0000-01-01/P1D");
    final SearchQuery query = searchQueryWithQueryDataSource("unknown_datasource", interval, Granularities.ALL);
    final List<SegmentDescriptor> unknownSegments = Collections.singletonList(
        new SegmentDescriptor(interval, "unknown_version", 0)
    );
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> serverManager.getQueryRunnerForSegments(query, unknownSegments)
    );
    Assertions.assertTrue(e.getMessage().startsWith("Base dataSource"));
    Assertions.assertTrue(e.getMessage().endsWith("is not a table!"));
  }

  @Test
  public void testGetQueryRunnerForSegments_whenTimelineIsMissingReportingMissingSegments()
  {
    final Interval interval = Intervals.of("0000-01-01/P1D");
    final SearchQuery query = searchQuery("unknown_datasource", interval, Granularities.ALL);
    final List<SegmentDescriptor> unknownSegments = Collections.singletonList(
        new SegmentDescriptor(interval, "unknown_version", 0)
    );
    final ResponseContext responseContext = DefaultResponseContext.createEmpty();

    final List<Result<SearchResultValue>> results = serverManager.getQueryRunnerForSegments(query, unknownSegments)
                                                                 .run(QueryPlus.wrap(query), responseContext)
                                                                 .toList();

    Assertions.assertTrue(results.isEmpty());
    Assertions.assertNotNull(responseContext.getMissingSegments());
    Assertions.assertEquals(unknownSegments, responseContext.getMissingSegments());
  }

  @Test
  public void testGetQueryRunnerForSegments_whenTimelineEntryIsMissingReportingMissingSegments()
  {
    final Interval interval = Intervals.of("P1d/2011-04-01");
    final SearchQuery query = searchQuery("test", interval, Granularities.ALL);
    final List<SegmentDescriptor> unknownSegments = Collections.singletonList(
        new SegmentDescriptor(interval, "unknown_version", 0)
    );
    final ResponseContext responseContext = DefaultResponseContext.createEmpty();

    final List<Result<SearchResultValue>> results = serverManager.getQueryRunnerForSegments(query, unknownSegments)
                                                                 .run(QueryPlus.wrap(query), responseContext)
                                                                 .toList();
    Assertions.assertTrue(results.isEmpty());
    Assertions.assertNotNull(responseContext.getMissingSegments());
    Assertions.assertEquals(unknownSegments, responseContext.getMissingSegments());
  }

  @Test
  public void testGetQueryRunnerForSegments_whenTimelinePartitionChunkIsMissingReportingMissingSegments()
  {
    final Interval interval = Intervals.of("P1d/2011-04-01");
    final int unknownPartitionId = 1000;
    final SearchQuery query = searchQuery("test", interval, Granularities.ALL);
    final List<SegmentDescriptor> unknownSegments = Collections.singletonList(
        new SegmentDescriptor(interval, "1", unknownPartitionId)
    );
    final ResponseContext responseContext = DefaultResponseContext.createEmpty();
    final List<Result<SearchResultValue>> results = serverManager.getQueryRunnerForSegments(query, unknownSegments)
                                                                 .run(QueryPlus.wrap(query), responseContext)
                                                                 .toList();
    Assertions.assertTrue(results.isEmpty());
    Assertions.assertNotNull(responseContext.getMissingSegments());
    Assertions.assertEquals(unknownSegments, responseContext.getMissingSegments());
  }

  @Test
  public void testGetQueryRunnerForSegments_whenSegmentIsClosedReportingMissingSegments()
  {
    final Interval interval = Intervals.of("P1d/2011-04-01");
    final SearchQuery query = searchQuery("test", interval, Granularities.ALL);
    final Optional<VersionedIntervalTimeline<String, DataSegment>> maybeTimeline = segmentManager
        .getTimeline(ExecutionVertex.of(query).getBaseTableDataSource());
    Assumptions.assumeTrue(maybeTimeline.isPresent());
    // close all segments in interval
    final List<TimelineObjectHolder<String, DataSegment>> holders = maybeTimeline.get().lookup(interval);
    final List<SegmentDescriptor> closedSegments = new ArrayList<>();
    for (TimelineObjectHolder<String, DataSegment> holder : holders) {
      for (PartitionChunk<DataSegment> chunk : holder.getObject()) {
        final DataSegment segment = chunk.getObject();
        Assertions.assertNotNull(segment.getId());
        closedSegments.add(
            new SegmentDescriptor(segment.getInterval(), segment.getVersion(), segment.getId().getPartitionNum())
        );
        segmentManager.dropSegment(segment);
      }
    }
    final ResponseContext responseContext = DefaultResponseContext.createEmpty();

    final List<Result<SearchResultValue>> results = serverManager.getQueryRunnerForSegments(query, closedSegments)
                                                                 .run(QueryPlus.wrap(query), responseContext)
                                                                 .toList();
    Assertions.assertTrue(results.isEmpty());
    Assertions.assertNotNull(responseContext.getMissingSegments());
    Assertions.assertEquals(closedSegments, responseContext.getMissingSegments());
  }

  @Test
  public void testGetQueryRunnerForSegments_forUnknownQueryThrowingException()
  {
    final Interval interval = Intervals.of("P1d/2011-04-01");
    final List<SegmentDescriptor> descriptors = Collections.singletonList(new SegmentDescriptor(interval, "1", 0));
    Query<?> query = Druids.newTimeBoundaryQueryBuilder()
                           .dataSource("test")
                           .intervals(interval.toString())
                           .build();
    // We only have QueryRunnerFactory for SearchQuery in test.
    QueryUnsupportedException e = Assertions.assertThrows(
        QueryUnsupportedException.class,
        () -> serverManager.getQueryRunnerForSegments(query, descriptors)
    );
    Assertions.assertTrue(e.getMessage().startsWith("Unknown query type"));
  }

  @Test
  public void testGetQueryRunnerForSegments_restricted() throws Exception
  {
    conglomerate = DefaultQueryRunnerFactoryConglomerate.buildFromQueryRunnerFactories(ImmutableMap.of(
        SearchQuery.class,
        factory
    ));
    serverManager = Guice.createInjector(BoundFieldModule.of(this)).getInstance(ServerManager.class);
    Interval interval = Intervals.of("P1d/2011-04-01");
    SearchQuery query = searchQuery("test", interval, Granularities.ALL);
    SearchQuery queryOnRestricted = searchQuery(RestrictedDataSource.create(
        TableDataSource.create("test"),
        NoRestrictionPolicy.instance()
    ), interval, Granularities.ALL);

    serverManager.getQueryRunnerForIntervals(query, ImmutableList.of(interval)).run(QueryPlus.wrap(query)).toList();
    // switch to a policy enforcer that restricts all tables
    policyEnforcer = new RestrictAllTablesPolicyEnforcer(ImmutableList.of(NoRestrictionPolicy.class.getName()));
    serverManager = Guice.createInjector(BoundFieldModule.of(this)).getInstance(ServerManager.class);
    // fail on query
    DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> serverManager.getQueryRunnerForIntervals(query, ImmutableList.of(interval))
                           .run(QueryPlus.wrap(query))
                           .toList()
    );
    Assertions.assertEquals(DruidException.Category.FORBIDDEN, e.getCategory());
    Assertions.assertEquals(DruidException.Persona.OPERATOR, e.getTargetPersona());
    Assertions.assertEquals(
        "Failed security validation with segment [test_2011-03-31T00:00:00.000Z_2011-04-01T00:00:00.000Z_1]",
        e.getMessage()
    );
    // succeed on queryOnRestricted
    serverManager.getQueryRunnerForIntervals(queryOnRestricted, ImmutableList.of(interval))
                 .run(QueryPlus.wrap(queryOnRestricted))
                 .toList();
  }

  private void waitForTestVerificationAndCleanup(Future future)
  {
    try {
      factory.notifyLatch.await(1000, TimeUnit.MILLISECONDS);
      factory.waitLatch.countDown();
      future.get();
      factory.clearSegments();
    }
    catch (Exception e) {
      throw new RuntimeException(e.getCause());
    }
  }

  private static SearchQuery searchQueryWithQueryDataSource(
      String datasource,
      Interval interval,
      Granularity granularity
  )
  {
    final ImmutableList<SegmentDescriptor> descriptors = ImmutableList.of(
        new SegmentDescriptor(Intervals.of("2000/3000"), "0", 0),
        new SegmentDescriptor(Intervals.of("2000/3000"), "0", 1)
    );
    return searchQuery(new QueryDataSource(Druids.newTimeseriesQueryBuilder()
                                                 .dataSource(datasource)
                                                 .intervals(new MultipleSpecificSegmentSpec(descriptors))
                                                 .granularity(Granularities.ALL)
                                                 .build()), interval, granularity);
  }

  private static SearchQuery searchQuery(String datasource, Interval interval, Granularity granularity)
  {
    return searchQuery(TableDataSource.create(datasource), interval, granularity);
  }

  private static SearchQuery searchQuery(DataSource datasource, Interval interval, Granularity granularity)
  {
    return Druids.newSearchQueryBuilder()
                 .dataSource(datasource)
                 .intervals(Collections.singletonList(interval))
                 .granularity(granularity)
                 .limit(10000)
                 .query("wow")
                 .build();
  }

  private Future<?> assertQueryable(
      Granularity granularity,
      String dataSource,
      Interval interval,
      List<Pair<String, Interval>> expected
  )
  {
    final SearchQuery query = searchQuery(dataSource, interval, granularity);
    return assertQuery(query, interval, expected);
  }

  private Future<?> assertQuery(
      SearchQuery query,
      Interval interval,
      List<Pair<String, Interval>> expected
  )
  {
    final Iterator<Pair<String, Interval>> expectedIter = expected.iterator();
    final List<Interval> intervals = Collections.singletonList(interval);
    final QueryRunner<Result<SearchResultValue>> runner = serverManager.getQueryRunnerForIntervals(query, intervals);
    return serverManagerExec.submit(
        () -> {
          Sequence<Result<SearchResultValue>> seq = runner.run(QueryPlus.wrap(query));
          seq.toList();
          Iterator<SegmentForTesting> adaptersIter = factory.getSegments().iterator();

          while (expectedIter.hasNext() && adaptersIter.hasNext()) {
            Pair<String, Interval> expectedVals = expectedIter.next();
            SegmentForTesting value = adaptersIter.next();

            Assertions.assertEquals(expectedVals.lhs, value.getVersion());
            Assertions.assertEquals(expectedVals.rhs, value.getInterval());
          }

          Assertions.assertFalse(expectedIter.hasNext());
          Assertions.assertFalse(adaptersIter.hasNext());
        }
    );
  }

  private void loadQueryable(String dataSource, String version, Interval interval)
  {
    try {
      DataSegment segment = "testTombstone".equals(dataSource) ?
                            TestSegmentUtils.makeTombstoneSegment(dataSource, version, interval) :
                            TestSegmentUtils.makeSegment(dataSource, version, interval);
      segmentManager.loadSegment(segment);
    }
    catch (SegmentLoadingException | IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void dropQueryable(String dataSource, String version, Interval interval)
  {
    segmentManager.dropSegment(TestSegmentUtils.makeSegment(dataSource, version, interval));
  }

  private static class MyQueryRunnerFactory implements QueryRunnerFactory<Result<SearchResultValue>, SearchQuery>
  {
    private final CountDownLatch waitLatch;
    private final CountDownLatch waitYieldLatch;
    private final CountDownLatch notifyLatch;
    private final List<TestSegmentUtils.SegmentForTesting> segments = new ArrayList<>();
    private final List<ReferenceCountedSegmentProvider> referenceProviders = new ArrayList<>();

    public MyQueryRunnerFactory(
        CountDownLatch waitLatch,
        CountDownLatch waitYieldLatch,
        CountDownLatch notifyLatch
    )
    {
      this.waitLatch = waitLatch;
      this.waitYieldLatch = waitYieldLatch;
      this.notifyLatch = notifyLatch;
    }

    @Override
    public QueryRunner<Result<SearchResultValue>> createRunner(Segment segment)
    {
      if (this.segments.stream()
                       .map(SegmentForTesting::getId)
                       .anyMatch(segmentId -> segment.getId().equals(segmentId))) {
        // Already have adapter for this segment, skip.
        // For RestrictedSegment, we don't have access to RestrictedSegment.delegate, but it'd be recorded in segmentReferences.
        // This means we can't test adapter and segmentReference unless there's already a ReferenceCountingSegment.
      } else if (segment instanceof ReferenceCountedSegmentProvider.ReferenceClosingSegment) {
        final ReferenceCountedSegmentProvider provider =
            ((ReferenceCountedSegmentProvider.ReferenceClosingSegment) segment).getProvider();
        referenceProviders.add(provider);
        segments.add((SegmentForTesting) provider.getBaseSegment());
      } else {
        throw new IAE("Unsupported segment instance: [%s]", segment.getClass());
      }

      return new BlockingQueryRunner<>(new NoopQueryRunner<>(), waitLatch, waitYieldLatch, notifyLatch);
    }

    @Override
    public QueryRunner<Result<SearchResultValue>> mergeRunners(
        QueryProcessingPool queryProcessingPool,
        Iterable<QueryRunner<Result<SearchResultValue>>> queryRunners
    )
    {
      return (queryPlus, responseContext) -> Sequences.concat(
          Sequences.map(
              Sequences.simple(queryRunners),
              runner -> runner.run(queryPlus, responseContext)
          )
      );
    }

    @Override
    public QueryToolChest<Result<SearchResultValue>, SearchQuery> getToolchest()
    {
      return new NoopQueryToolChest<>();
    }

    public List<SegmentForTesting> getSegments()
    {
      return segments;
    }

    public List<ReferenceCountedSegmentProvider> getReferenceProviders()
    {
      return referenceProviders;
    }

    public void clearSegments()
    {
      segments.clear();
    }
  }

  public static class NoopQueryToolChest<T, QueryType extends Query<T>> extends QueryToolChest<T, QueryType>
  {
    @Override
    public QueryRunner<T> mergeResults(QueryRunner<T> runner)
    {
      return runner;
    }

    @Override
    public QueryMetrics<Query<?>> makeMetrics(QueryType query)
    {
      return new EmittingQueryMetrics<>();
    }

    @Override
    public Function<T, T> makePreComputeManipulatorFn(QueryType query, MetricManipulationFn fn)
    {
      return Functions.identity();
    }

    @Override
    public TypeReference<T> getResultTypeReference()
    {
      return new TypeReference<>()
      {
      };
    }
  }

  private static class BlockingQueryRunner<T> implements QueryRunner<T>
  {
    private final QueryRunner<T> runner;
    private final CountDownLatch waitLatch;
    private final CountDownLatch waitYieldLatch;
    private final CountDownLatch notifyLatch;

    public BlockingQueryRunner(
        QueryRunner<T> runner,
        CountDownLatch waitLatch,
        CountDownLatch waitYieldLatch,
        CountDownLatch notifyLatch
    )
    {
      this.runner = runner;
      this.waitLatch = waitLatch;
      this.waitYieldLatch = waitYieldLatch;
      this.notifyLatch = notifyLatch;
    }

    @Override
    public Sequence<T> run(QueryPlus<T> queryPlus, ResponseContext responseContext)
    {
      return new BlockingSequence<>(runner.run(queryPlus, responseContext), waitLatch, waitYieldLatch, notifyLatch);
    }
  }

  /**
   * A Sequence that count-down {@code notifyLatch} when {@link #toYielder} is called, and the returned Yielder waits
   * for {@code waitYieldLatch} and {@code waitLatch} count-down.
   */
  private static class BlockingSequence<T> extends YieldingSequenceBase<T>
  {
    private final Sequence<T> baseSequence;
    private final CountDownLatch waitLatch;
    private final CountDownLatch waitYieldLatch;
    private final CountDownLatch notifyLatch;


    private BlockingSequence(
        Sequence<T> baseSequence,
        CountDownLatch waitLatch,
        CountDownLatch waitYieldLatch,
        CountDownLatch notifyLatch
    )
    {
      this.baseSequence = baseSequence;
      this.waitLatch = waitLatch;
      this.waitYieldLatch = waitYieldLatch;
      this.notifyLatch = notifyLatch;
    }

    @Override
    public <OutType> Yielder<OutType> toYielder(
        final OutType initValue,
        final YieldingAccumulator<OutType, T> accumulator
    )
    {
      notifyLatch.countDown();

      try {
        waitYieldLatch.await(1000, TimeUnit.MILLISECONDS);
      }
      catch (Exception e) {
        throw new RuntimeException(e);
      }

      final Yielder<OutType> baseYielder = baseSequence.toYielder(initValue, accumulator);
      return new Yielder<>()
      {
        @Override
        public OutType get()
        {
          try {
            waitLatch.await(1000, TimeUnit.MILLISECONDS);
          }
          catch (Exception e) {
            throw new RuntimeException(e);
          }
          return baseYielder.get();
        }

        @Override
        public Yielder<OutType> next(OutType initValue)
        {
          return baseYielder.next(initValue);
        }

        @Override
        public boolean isDone()
        {
          return baseYielder.isDone();
        }

        @Override
        public void close() throws IOException
        {
          baseYielder.close();
        }
      };
    }
  }
}
