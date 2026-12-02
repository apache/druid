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

package org.apache.druid.server.coordinator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import it.unimi.dsi.fastutil.objects.Object2IntMap;
import it.unimi.dsi.fastutil.objects.Object2LongMap;
import org.apache.druid.client.DataSourcesSnapshot;
import org.apache.druid.client.DruidDataSource;
import org.apache.druid.client.DruidServer;
import org.apache.druid.client.ImmutableDruidDataSource;
import org.apache.druid.client.ImmutableDruidServer;
import org.apache.druid.client.ServerInventoryView;
import org.apache.druid.common.config.JacksonConfigManager;
import org.apache.druid.discovery.DruidLeaderSelector;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.core.Event;
import org.apache.druid.java.util.emitter.service.AlertEvent;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.metadata.MetadataRuleManager;
import org.apache.druid.metadata.MetadataRuleManagerConfig;
import org.apache.druid.metadata.SegmentsMetadataManager;
import org.apache.druid.metadata.segment.cache.NoopSegmentMetadataCache;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.compaction.CompactionSimulateResult;
import org.apache.druid.server.compaction.CompactionStatusTracker;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.coordinator.balancer.CostBalancerStrategyFactory;
import org.apache.druid.server.coordinator.config.CoordinatorKillConfigs;
import org.apache.druid.server.coordinator.config.CoordinatorPeriodConfig;
import org.apache.druid.server.coordinator.config.CoordinatorRunConfig;
import org.apache.druid.server.coordinator.config.DruidCoordinatorConfig;
import org.apache.druid.server.coordinator.config.HttpLoadQueuePeonConfig;
import org.apache.druid.server.coordinator.config.MetadataCleanupConfig;
import org.apache.druid.server.coordinator.duty.CompactSegments;
import org.apache.druid.server.coordinator.duty.CoordinatorCustomDuty;
import org.apache.druid.server.coordinator.duty.CoordinatorCustomDutyGroup;
import org.apache.druid.server.coordinator.duty.CoordinatorCustomDutyGroups;
import org.apache.druid.server.coordinator.duty.DutyGroupStatus;
import org.apache.druid.server.coordinator.duty.KillSupervisorsCustomDuty;
import org.apache.druid.server.coordinator.loading.LoadPeonCallback;
import org.apache.druid.server.coordinator.loading.LoadQueuePeon;
import org.apache.druid.server.coordinator.loading.LoadQueueTaskMaster;
import org.apache.druid.server.coordinator.loading.SegmentAction;
import org.apache.druid.server.coordinator.loading.SegmentLoadQueueManager;
import org.apache.druid.server.coordinator.loading.SegmentReplicaCount;
import org.apache.druid.server.coordinator.loading.SegmentReplicationStatus;
import org.apache.druid.server.coordinator.loading.TestLoadQueuePeon;
import org.apache.druid.server.coordinator.rules.ForeverBroadcastDistributionRule;
import org.apache.druid.server.coordinator.rules.ForeverLoadRule;
import org.apache.druid.server.coordinator.rules.IntervalLoadRule;
import org.apache.druid.server.coordinator.rules.RetentionRulesSnapshot;
import org.apache.druid.server.coordinator.rules.Rule;
import org.apache.druid.server.coordinator.stats.Stats;
import org.apache.druid.server.http.BrokerDynamicConfigSyncer;
import org.apache.druid.server.http.CoordinatorDynamicConfigSyncer;
import org.apache.druid.server.http.SegmentLoadingCapabilities;
import org.apache.druid.server.lookup.cache.LookupCoordinatorManager;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedOverwriteShardSpec;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.PartitionIds;
import org.apache.druid.timeline.partition.ShardSpec;
import org.easymock.EasyMock;
import org.joda.time.Duration;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.io.ByteArrayInputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 */
public class DruidCoordinatorTest
{
  private static final String DATASOURCE = "wiki";
  private static final String TIER = "hot";
  private static final long COORDINATOR_START_DELAY = 1;
  private static final long COORDINATOR_PERIOD = 100;

  private DruidCoordinator coordinator;
  private SegmentsMetadataManager segmentsMetadataManager;
  private DataSourcesSnapshot dataSourcesSnapshot;

  private ServerInventoryView serverInventoryView;
  private ScheduledExecutorFactory scheduledExecutorFactory;
  private LoadQueueTaskMaster loadQueueTaskMaster;
  private MetadataRuleManager metadataRuleManager;
  private DruidCoordinatorConfig druidCoordinatorConfig;
  private DruidNode druidNode;
  private OverlordClient overlordClient;
  private CompactionStatusTracker statusTracker;
  private LatchableServiceEmitter serviceEmitter;
  private AtomicReference<CoordinatorDynamicConfig> dynamicConfig;

  @BeforeEach
  public void setUp() throws Exception
  {
    serverInventoryView = EasyMock.createMock(ServerInventoryView.class);
    segmentsMetadataManager = EasyMock.createNiceMock(SegmentsMetadataManager.class);
    dataSourcesSnapshot = EasyMock.createNiceMock(DataSourcesSnapshot.class);
    metadataRuleManager = EasyMock.createNiceMock(MetadataRuleManager.class);
    loadQueueTaskMaster = EasyMock.createMock(LoadQueueTaskMaster.class);
    overlordClient = EasyMock.createMock(OverlordClient.class);

    dynamicConfig = new AtomicReference<>(CoordinatorDynamicConfig.builder().build());
    JacksonConfigManager configManager = EasyMock.createNiceMock(JacksonConfigManager.class);
    EasyMock.expect(
        configManager.watch(
            EasyMock.eq(CoordinatorDynamicConfig.CONFIG_KEY),
            EasyMock.anyObject(Class.class),
            EasyMock.anyObject()
        )
    ).andReturn(dynamicConfig).anyTimes();
    EasyMock.expect(
        configManager.watch(
            EasyMock.eq(DruidCompactionConfig.CONFIG_KEY),
            EasyMock.anyObject(Class.class),
            EasyMock.anyObject()
        )
    ).andReturn(new AtomicReference<>(DruidCompactionConfig.empty())).anyTimes();
    EasyMock.replay(configManager);
    statusTracker = new CompactionStatusTracker();

    final MetadataCleanupConfig cleanupDisabled = new MetadataCleanupConfig(false, null, null);
    druidCoordinatorConfig = new DruidCoordinatorConfig(
        new CoordinatorRunConfig(new Duration(COORDINATOR_START_DELAY), new Duration(COORDINATOR_PERIOD)),
        new CoordinatorPeriodConfig(null, null),
        new CoordinatorKillConfigs(
            cleanupDisabled,
            cleanupDisabled,
            cleanupDisabled,
            cleanupDisabled,
            cleanupDisabled,
            cleanupDisabled,
            cleanupDisabled,
            false,
            null,
            null,
            null,
            null,
            null,
            null
        ),
        new CostBalancerStrategyFactory(),
        null
    );
    druidNode = new DruidNode("hey", "what", false, 1234, null, true, false);
    scheduledExecutorFactory = ScheduledExecutors::fixed;
    serviceEmitter = new LatchableServiceEmitter();
    coordinator = new DruidCoordinator(
        druidCoordinatorConfig,
        createMetadataManager(configManager),
        serverInventoryView,
        serviceEmitter,
        scheduledExecutorFactory,
        overlordClient,
        loadQueueTaskMaster,
        new SegmentLoadQueueManager(serverInventoryView, loadQueueTaskMaster),
        new CoordinatorCustomDutyGroups(ImmutableSet.of()),
        EasyMock.createNiceMock(LookupCoordinatorManager.class),
        new TestDruidLeaderSelector(),
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new CompactionStatusTracker(),
        EasyMock.niceMock(CoordinatorDynamicConfigSyncer.class),
        EasyMock.niceMock(BrokerDynamicConfigSyncer.class),
        new CloneStatusManager()
    );
  }

  private MetadataManager createMetadataManager(JacksonConfigManager configManager)
  {
    return new MetadataManager(
        null,
        new CoordinatorConfigManager(configManager, null, null, null),
        segmentsMetadataManager,
        null,
        metadataRuleManager,
        null,
        null,
        NoopSegmentMetadataCache.instance()
    );
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testCoordinatorRun() throws Exception
  {
    String dataSource = "dataSource1";
    String tier = "hot";

    // Setup MetadataRuleManager
    Rule foreverLoadRule = new ForeverLoadRule(ImmutableMap.of(tier, 2), null);
    EasyMock.expect(metadataRuleManager.getRulesSnapshot())
            .andReturn(clusterDefaultRules(foreverLoadRule)).atLeastOnce();

    metadataRuleManager.stop();
    EasyMock.expectLastCall().once();

    EasyMock.replay(metadataRuleManager);

    // Setup SegmentsMetadataManager
    DruidDataSource[] dataSources = {
        new DruidDataSource(dataSource, Collections.emptyMap())
    };
    final DataSegment dataSegment = DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2010-01-01/P1D"), "v1", 0))
                                               .binaryVersion(0x9)
                                               .size(0)
                                               .build();
    dataSources[0].addSegment(dataSegment);

    setupSegmentsMetadataMock(dataSources[0]);
    ImmutableDruidDataSource immutableDruidDataSource = EasyMock.createNiceMock(ImmutableDruidDataSource.class);
    EasyMock.expect(immutableDruidDataSource.getSegments())
            .andReturn(ImmutableSet.of(dataSegment)).atLeastOnce();
    EasyMock.replay(immutableDruidDataSource);

    // Setup ServerInventoryView
    final DruidServer druidServer = new DruidServer("server1", "localhost", null, 5L, null, ServerType.HISTORICAL, tier, 0);
    final LoadQueuePeon loadQueuePeon = createImmediateLoadPeonFor(druidServer);
    setupPeons(Collections.singletonMap("server1", loadQueuePeon));
    EasyMock.expect(serverInventoryView.getInventory()).andReturn(
        ImmutableList.of(druidServer)
    ).atLeastOnce();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(serverInventoryView, loadQueueTaskMaster);

    coordinator.start();

    Assertions.assertNull(coordinator.getReplicationFactor(dataSegment.getId()));
    Assertions.assertNull(coordinator.getBroadcastSegments());

    // Wait for this coordinator to become leader

    // This coordinator should be leader by now
    Assertions.assertTrue(coordinator.isLeader());
    Assertions.assertEquals(druidNode.getHostAndPort(), coordinator.getCurrentLeader());

    serviceEmitter.coordinatorRunLatch.await();

    Assertions.assertEquals(ImmutableMap.of(dataSource, 100.0), coordinator.getDatasourceToLoadStatus());

    Object2IntMap<String> numsUnavailableUsedSegmentsPerDataSource =
        coordinator.getDatasourceToUnavailableSegmentCount();
    Assertions.assertEquals(1, numsUnavailableUsedSegmentsPerDataSource.size());
    Assertions.assertEquals(0, numsUnavailableUsedSegmentsPerDataSource.getInt(dataSource));
    Assertions.assertEquals(0, coordinator.getBroadcastSegments().size());

    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTier =
        coordinator.getTierToDatasourceToUnderReplicatedCount(false, false);
    Assertions.assertNotNull(underReplicationCountsPerDataSourcePerTier);
    Assertions.assertEquals(1, underReplicationCountsPerDataSourcePerTier.size());

    Object2LongMap<String> underRepliicationCountsPerDataSource = underReplicationCountsPerDataSourcePerTier.get(tier);
    Assertions.assertNotNull(underRepliicationCountsPerDataSource);
    Assertions.assertEquals(1, underRepliicationCountsPerDataSource.size());
    //noinspection deprecation
    Assertions.assertNotNull(underRepliicationCountsPerDataSource.get(dataSource));
    // Simulated the adding of segment to druidServer during SegmentChangeRequestLoad event
    // The load rules asks for 2 replicas, therefore 1 replica should still be pending
    Assertions.assertEquals(1L, underRepliicationCountsPerDataSource.getLong(dataSource));

    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTierUsingClusterView =
        coordinator.getTierToDatasourceToUnderReplicatedCount(true, false);
    Assertions.assertNotNull(underReplicationCountsPerDataSourcePerTier);
    Assertions.assertEquals(1, underReplicationCountsPerDataSourcePerTier.size());

    Object2LongMap<String> underRepliicationCountsPerDataSourceUsingClusterView =
        underReplicationCountsPerDataSourcePerTierUsingClusterView.get(tier);
    Assertions.assertNotNull(underRepliicationCountsPerDataSourceUsingClusterView);
    Assertions.assertEquals(1, underRepliicationCountsPerDataSourceUsingClusterView.size());
    //noinspection deprecation
    Assertions.assertNotNull(underRepliicationCountsPerDataSourceUsingClusterView.get(dataSource));
    // Simulated the adding of segment to druidServer during SegmentChangeRequestLoad event
    // The load rules asks for 2 replicas, but only 1 historical server in cluster. Since computing using cluster view
    // the segments are replicated as many times as they can be given state of cluster, therefore should not be
    // under-replicated.
    Assertions.assertEquals(0L, underRepliicationCountsPerDataSourceUsingClusterView.getLong(dataSource));
    Assertions.assertEquals(Integer.valueOf(2), coordinator.getReplicationFactor(dataSegment.getId()));

    coordinator.stop();

    Assertions.assertFalse(coordinator.isLeader());
    Assertions.assertNull(coordinator.getCurrentLeader());

    EasyMock.verify(serverInventoryView);
    EasyMock.verify(metadataRuleManager);
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testCoordinatorTieredRun() throws Exception
  {
    final String dataSource = "dataSource", hotTierName = "hot", coldTierName = "cold";
    final Rule hotTier = new IntervalLoadRule(Intervals.of("2018-01-01/P1M"), ImmutableMap.of(hotTierName, 1), null);
    final Rule coldTier = new ForeverLoadRule(ImmutableMap.of(coldTierName, 1), null);
    final DruidServer hotServer = new DruidServer("hot", "hot", null, 5L, null, ServerType.HISTORICAL, hotTierName, 0);
    final DruidServer coldServer = new DruidServer("cold", "cold", null, 5L, null, ServerType.HISTORICAL, coldTierName, 0);

    final Set<DataSegment> dataSegments = Set.of(
        DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2018-01-02/P1D"), "v1", 0))
                   .binaryVersion(0x9)
                   .size(0)
                   .build(),
        DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2018-01-03/P1D"), "v1", 0))
                   .binaryVersion(0x9)
                   .size(0)
                   .build(),
        DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2017-01-01/P1D"), "v1", 0))
                   .binaryVersion(0x9)
                   .size(0)
                   .build()
    );

    final LoadQueuePeon loadQueuePeonHot = createImmediateLoadPeonFor(hotServer);
    final LoadQueuePeon loadQueuePeonCold = createImmediateLoadPeonFor(coldServer);
    setupPeons(ImmutableMap.of("hot", loadQueuePeonHot, "cold", loadQueuePeonCold));

    loadQueuePeonHot.start();
    loadQueuePeonCold.start();

    DruidDataSource[] druidDataSources = {new DruidDataSource(dataSource, Collections.emptyMap())};
    dataSegments.forEach(druidDataSources[0]::addSegment);

    setupSegmentsMetadataMock(druidDataSources[0]);

    EasyMock.expect(metadataRuleManager.getRulesSnapshot())
            .andReturn(clusterDefaultRules(hotTier, coldTier)).atLeastOnce();

    EasyMock.expect(serverInventoryView.getInventory())
            .andReturn(ImmutableList.of(hotServer, coldServer))
            .atLeastOnce();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();

    EasyMock.replay(metadataRuleManager, serverInventoryView, loadQueueTaskMaster);

    coordinator.start();

    serviceEmitter.coordinatorRunLatch.await();

    Assertions.assertEquals(ImmutableMap.of(dataSource, 100.0), coordinator.getDatasourceToLoadStatus());

    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTier =
        coordinator.getTierToDatasourceToUnderReplicatedCount(false, false);
    Assertions.assertEquals(2, underReplicationCountsPerDataSourcePerTier.size());
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTier.get(hotTierName).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTier.get(coldTierName).getLong(dataSource));

    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTierUsingClusterView =
        coordinator.getTierToDatasourceToUnderReplicatedCount(true, false);
    Assertions.assertEquals(2, underReplicationCountsPerDataSourcePerTierUsingClusterView.size());
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTierUsingClusterView.get(hotTierName).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTierUsingClusterView.get(coldTierName).getLong(dataSource));

    dataSegments.forEach(dataSegment -> Assertions.assertEquals(Integer.valueOf(1), coordinator.getReplicationFactor(dataSegment.getId())));

    coordinator.stop();

    EasyMock.verify(serverInventoryView);
    EasyMock.verify(segmentsMetadataManager);
    EasyMock.verify(metadataRuleManager);
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testComputeUnderReplicationCountsPerDataSourcePerTierForSegmentsWithBroadcastRule() throws Exception
  {
    final String dataSource = "dataSource";
    final String hotTierName = "hot";
    final String coldTierName = "cold";
    final String tierName1 = "tier1";
    final String tierName2 = "tier2";
    final DruidServer hotServer = new DruidServer("hot", "hot", null, 5L, null, ServerType.HISTORICAL, hotTierName, 0);
    final DruidServer coldServer = new DruidServer("cold", "cold", null, 5L, null, ServerType.HISTORICAL, coldTierName, 0);
    final DruidServer brokerServer1 = new DruidServer("broker1", "broker1", null, 5L, null, ServerType.BROKER, tierName1, 0);
    final DruidServer brokerServer2 = new DruidServer("broker2", "broker2", null, 5L, null, ServerType.BROKER, tierName2, 0);
    final DruidServer peonServer = new DruidServer("peon", "peon", null, 5L, null, ServerType.INDEXER_EXECUTOR, tierName2, 0);

    final Set<DataSegment> dataSegments = Set.of(
        DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2018-01-02/P1D"), "v1", 0))
                   .binaryVersion(0x9)
                   .size(0)
                   .build(),
        DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2018-01-03/P1D"), "v1", 0))
                   .binaryVersion(0x9)
                   .size(0)
                   .build(),
        DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2017-01-01/P1D"), "v1", 0))
                   .binaryVersion(0x9)
                   .size(0)
                   .build()
    );

    final LoadQueuePeon loadQueuePeonHot = createImmediateLoadPeonFor(hotServer);
    final LoadQueuePeon loadQueuePeonCold = createImmediateLoadPeonFor(coldServer);
    final LoadQueuePeon loadQueuePeonBroker1 = createImmediateLoadPeonFor(brokerServer1);
    final LoadQueuePeon loadQueuePeonBroker2 = createImmediateLoadPeonFor(brokerServer2);
    final LoadQueuePeon loadQueuePeonPoenServer = createImmediateLoadPeonFor(peonServer);
    setupPeons(ImmutableMap.of(
        "hot", loadQueuePeonHot,
        "cold", loadQueuePeonCold,
        "broker1", loadQueuePeonBroker1,
        "broker2", loadQueuePeonBroker2,
        "peon", loadQueuePeonPoenServer
    ));

    loadQueuePeonHot.start();
    loadQueuePeonCold.start();
    loadQueuePeonBroker1.start();
    loadQueuePeonBroker2.start();
    loadQueuePeonPoenServer.start();

    DruidDataSource druidDataSource = new DruidDataSource(dataSource, Collections.emptyMap());
    dataSegments.forEach(druidDataSource::addSegment);

    setupSegmentsMetadataMock(druidDataSource);

    final Rule broadcastDistributionRule = new ForeverBroadcastDistributionRule();
    EasyMock.expect(metadataRuleManager.getRulesSnapshot())
            .andReturn(clusterDefaultRules(broadcastDistributionRule)).atLeastOnce();

    EasyMock.expect(serverInventoryView.getInventory())
            .andReturn(ImmutableList.of(hotServer, coldServer, brokerServer1, brokerServer2, peonServer))
            .atLeastOnce();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();

    EasyMock.replay(metadataRuleManager, serverInventoryView, loadQueueTaskMaster);

    coordinator.start();

    serviceEmitter.coordinatorRunLatch.await();

    Assertions.assertEquals(ImmutableMap.of(dataSource, 100.0), coordinator.getDatasourceToLoadStatus());
    Assertions.assertEquals(dataSegments, coordinator.getBroadcastSegments());

    // Under-replicated counts are updated only after the next coordinator run
    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTier =
        coordinator.getTierToDatasourceToUnderReplicatedCount(false, false);
    Assertions.assertEquals(4, underReplicationCountsPerDataSourcePerTier.size());
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTier.get(hotTierName).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTier.get(coldTierName).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTier.get(tierName1).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTier.get(tierName2).getLong(dataSource));

    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTierUsingClusterView =
        coordinator.getTierToDatasourceToUnderReplicatedCount(true, false);
    Assertions.assertEquals(4, underReplicationCountsPerDataSourcePerTierUsingClusterView.size());
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTierUsingClusterView.get(hotTierName).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTierUsingClusterView.get(coldTierName).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTierUsingClusterView.get(tierName1).getLong(dataSource));
    Assertions.assertEquals(0L, underReplicationCountsPerDataSourcePerTierUsingClusterView.get(tierName2).getLong(dataSource));

    coordinator.stop();

    EasyMock.verify(serverInventoryView);
    EasyMock.verify(segmentsMetadataManager);
    EasyMock.verify(metadataRuleManager);
  }


  @Test
  public void testCompactSegmentsDutyWhenCustomDutyGroupEmpty()
  {
    EasyMock.expect(segmentsMetadataManager.isPollingDatabasePeriodically())
            .andReturn(true).anyTimes();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(segmentsMetadataManager, metadataRuleManager, serverInventoryView);

    CoordinatorCustomDutyGroups emptyCustomDutyGroups = new CoordinatorCustomDutyGroups(ImmutableSet.of());
    coordinator = new DruidCoordinator(
        druidCoordinatorConfig,
        createMetadataManager(null),
        serverInventoryView,
        serviceEmitter,
        scheduledExecutorFactory,
        overlordClient,
        loadQueueTaskMaster,
        null,
        emptyCustomDutyGroups,
        EasyMock.createNiceMock(LookupCoordinatorManager.class),
        new TestDruidLeaderSelector(),
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new CompactionStatusTracker(),
        EasyMock.niceMock(CoordinatorDynamicConfigSyncer.class),
        EasyMock.niceMock(BrokerDynamicConfigSyncer.class),
        new CloneStatusManager()
    );
    coordinator.start();

    // Since CompactSegments is not enabled in Custom Duty Group, then CompactSegments must be created in IndexingServiceDuties
    final List<DutyGroupStatus> duties = coordinator.getStatusOfDuties();
    Assertions.assertEquals(3, duties.size());

    Assertions.assertEquals("HistoricalManagementDuties", duties.get(0).getName());
    Assertions.assertEquals("IndexingServiceDuties", duties.get(1).getName());
    Assertions.assertEquals("MetadataStoreManagementDuties", duties.get(2).getName());

    final String compactDutyName = CompactSegments.class.getName();
    Assertions.assertTrue(duties.get(1).getDutyNames().contains(compactDutyName));

    // CompactSegments should not exist in other duty groups
    Assertions.assertFalse(duties.get(0).getDutyNames().contains(compactDutyName));
    Assertions.assertFalse(duties.get(2).getDutyNames().contains(compactDutyName));

    coordinator.stop();
  }

  @Test
  public void testInitializeCompactSegmentsDutyWhenCustomDutyGroupDoesNotContainsCompactSegments()
  {
    EasyMock.expect(segmentsMetadataManager.isPollingDatabasePeriodically())
            .andReturn(true).anyTimes();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(segmentsMetadataManager, metadataRuleManager, serverInventoryView);
    CoordinatorCustomDutyGroup group = new CoordinatorCustomDutyGroup(
        "group1",
        Duration.standardSeconds(1),
        ImmutableList.of(new KillSupervisorsCustomDuty(new Duration("PT1S"), null))
    );
    CoordinatorCustomDutyGroups customDutyGroups = new CoordinatorCustomDutyGroups(ImmutableSet.of(group));
    coordinator = new DruidCoordinator(
        druidCoordinatorConfig,
        createMetadataManager(null),
        serverInventoryView,
        serviceEmitter,
        scheduledExecutorFactory,
        overlordClient,
        loadQueueTaskMaster,
        null,
        customDutyGroups,
        EasyMock.createNiceMock(LookupCoordinatorManager.class),
        new TestDruidLeaderSelector(),
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new CompactionStatusTracker(),
        EasyMock.niceMock(CoordinatorDynamicConfigSyncer.class),
        EasyMock.niceMock(BrokerDynamicConfigSyncer.class),
        new CloneStatusManager()
    );
    coordinator.start();
    // Since CompactSegments is not enabled in Custom Duty Group, then CompactSegments must be created in IndexingServiceDuties
    final List<DutyGroupStatus> duties = coordinator.getStatusOfDuties();
    Assertions.assertEquals(4, duties.size());

    Assertions.assertEquals("HistoricalManagementDuties", duties.get(0).getName());
    Assertions.assertEquals("IndexingServiceDuties", duties.get(1).getName());
    Assertions.assertEquals("MetadataStoreManagementDuties", duties.get(2).getName());
    Assertions.assertEquals("group1", duties.get(3).getName());

    final String compactDutyName = CompactSegments.class.getName();
    Assertions.assertTrue(duties.get(1).getDutyNames().contains(compactDutyName));

    // CompactSegments should not exist in other duty groups
    Assertions.assertFalse(duties.get(0).getDutyNames().contains(compactDutyName));
    Assertions.assertFalse(duties.get(2).getDutyNames().contains(compactDutyName));

    coordinator.stop();
  }

  @Test
  public void testInitializeCompactSegmentsDutyWhenCustomDutyGroupContainsCompactSegments()
  {
    EasyMock.expect(segmentsMetadataManager.isPollingDatabasePeriodically())
            .andReturn(true).anyTimes();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(segmentsMetadataManager, metadataRuleManager, serverInventoryView);
    CoordinatorCustomDutyGroup compactSegmentCustomGroup = new CoordinatorCustomDutyGroup(
        "group1",
        Duration.standardSeconds(1),
        ImmutableList.of(new CompactSegments(statusTracker, null))
    );
    CoordinatorCustomDutyGroups customDutyGroups = new CoordinatorCustomDutyGroups(ImmutableSet.of(compactSegmentCustomGroup));
    coordinator = new DruidCoordinator(
        druidCoordinatorConfig,
        createMetadataManager(null),
        serverInventoryView,
        serviceEmitter,
        scheduledExecutorFactory,
        overlordClient,
        loadQueueTaskMaster,
        null,
        customDutyGroups,
        EasyMock.createNiceMock(LookupCoordinatorManager.class),
        new TestDruidLeaderSelector(),
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new CompactionStatusTracker(),
        EasyMock.niceMock(CoordinatorDynamicConfigSyncer.class),
        EasyMock.niceMock(BrokerDynamicConfigSyncer.class),
        new CloneStatusManager()
    );
    coordinator.start();

    // Since CompactSegments is enabled in Custom Duty Group, then CompactSegments must not be created in IndexingServiceDuties
    final List<DutyGroupStatus> duties = coordinator.getStatusOfDuties();
    Assertions.assertEquals(4, duties.size());

    Assertions.assertEquals("HistoricalManagementDuties", duties.get(0).getName());
    Assertions.assertEquals("IndexingServiceDuties", duties.get(1).getName());
    Assertions.assertEquals("MetadataStoreManagementDuties", duties.get(2).getName());
    Assertions.assertEquals("group1", duties.get(3).getName());

    // CompactSegments should exist in Custom Duty Group
    final String compactDutyName = CompactSegments.class.getName();
    Assertions.assertTrue(duties.get(3).getDutyNames().contains(compactDutyName));

    // CompactSegments should not exist in other duty groups
    Assertions.assertFalse(duties.get(0).getDutyNames().contains(compactDutyName));
    Assertions.assertFalse(duties.get(1).getDutyNames().contains(compactDutyName));
    Assertions.assertFalse(duties.get(2).getDutyNames().contains(compactDutyName));

    coordinator.stop();
  }

  @Test
  @Timeout(value = 3000, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testCoordinatorCustomDutyGroupsRunAsExpected() throws Exception
  {
    // Some nessesary setup to start the Coordinator
    setupPeons(Collections.emptyMap());
    JacksonConfigManager configManager = EasyMock.createNiceMock(JacksonConfigManager.class);
    EasyMock.expect(
        configManager.watch(
            EasyMock.eq(CoordinatorDynamicConfig.CONFIG_KEY),
            EasyMock.anyObject(Class.class),
            EasyMock.anyObject()
        )
    ).andReturn(new AtomicReference<>(CoordinatorDynamicConfig.builder().build())).anyTimes();
    EasyMock.expect(
        configManager.watch(
            EasyMock.eq(DruidCompactionConfig.CONFIG_KEY),
            EasyMock.anyObject(Class.class),
            EasyMock.anyObject()
        )
    ).andReturn(new AtomicReference<>(DruidCompactionConfig.empty())).anyTimes();
    EasyMock.replay(configManager);
    DataSegment dataSegment = DataSegment.builder(SegmentId.of("dataSource1", Intervals.of("2010-01-01/P1D"), "v1", 0))
                                         .binaryVersion(0x9)
                                         .size(0)
                                         .build();
    DataSourcesSnapshot dataSourcesSnapshot = DataSourcesSnapshot.fromUsedSegments(
        Collections.singleton(dataSegment)
    );
    EasyMock.expect(segmentsMetadataManager.getRecentDataSourcesSnapshot())
            .andReturn(dataSourcesSnapshot).anyTimes();
    EasyMock.expect(segmentsMetadataManager.isPollingDatabasePeriodically()).andReturn(true).anyTimes();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.expect(serverInventoryView.getInventory()).andReturn(Collections.emptyList()).anyTimes();
    EasyMock.replay(serverInventoryView, loadQueueTaskMaster, segmentsMetadataManager, metadataRuleManager);

    // Create CoordinatorCustomDutyGroups
    // We will have two groups and each group has one duty
    CountDownLatch latch1 = new CountDownLatch(1);
    CoordinatorCustomDuty duty1 = params -> {
      latch1.countDown();
      return params;
    };
    CoordinatorCustomDutyGroup group1 = new CoordinatorCustomDutyGroup(
        "group1",
        Duration.standardSeconds(1),
        ImmutableList.of(duty1)
    );

    CountDownLatch latch2 = new CountDownLatch(1);
    CoordinatorCustomDuty duty2 = params -> {
      latch2.countDown();
      return params;
    };
    CoordinatorCustomDutyGroup group2 = new CoordinatorCustomDutyGroup(
        "group2",
        Duration.standardSeconds(1),
        ImmutableList.of(duty2)
    );
    CoordinatorCustomDutyGroups groups = new CoordinatorCustomDutyGroups(ImmutableSet.of(group1, group2));

    coordinator = new DruidCoordinator(
        druidCoordinatorConfig,
        createMetadataManager(configManager),
        serverInventoryView,
        serviceEmitter,
        scheduledExecutorFactory,
        overlordClient,
        loadQueueTaskMaster,
        new SegmentLoadQueueManager(serverInventoryView, loadQueueTaskMaster),
        groups,
        EasyMock.createNiceMock(LookupCoordinatorManager.class),
        new TestDruidLeaderSelector(),
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new CompactionStatusTracker(),
        EasyMock.niceMock(CoordinatorDynamicConfigSyncer.class),
        EasyMock.niceMock(BrokerDynamicConfigSyncer.class),
        new CloneStatusManager()
    );
    coordinator.start();
    try {
      // Wait until group 1 duty ran for latch1 to countdown
      latch1.await();
      // Wait until group 2 duty ran for latch2 to countdown
      latch2.await();
    }
    finally {
      coordinator.stop();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testCoordinatorRun_queryFromDeepStorage() throws Exception
  {
    String dataSource = "dataSource1";

    String coldTier = "coldTier";
    String hotTier = "hotTier";

    // Setup MetadataRuleManager
    Rule intervalLoadRule = new IntervalLoadRule(Intervals.of("2010-02-01/P1M"), ImmutableMap.of(hotTier, 1), null);
    Rule foreverLoadRule = new ForeverLoadRule(ImmutableMap.of(coldTier, 0), null);
    EasyMock.expect(metadataRuleManager.getRulesSnapshot())
        .andReturn(clusterDefaultRules(intervalLoadRule, foreverLoadRule)).atLeastOnce();

    metadataRuleManager.stop();
    EasyMock.expectLastCall().once();

    EasyMock.replay(metadataRuleManager);

    // Setup SegmentsMetadataManager
    DruidDataSource[] dataSources = {
        new DruidDataSource(dataSource, Collections.emptyMap())
    };
    final DataSegment dataSegment = DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2010-01-01/P1D"), "v1", 0))
                                               .binaryVersion(0x9)
                                               .size(0)
                                               .build();
    final DataSegment dataSegmentHot = DataSegment.builder(SegmentId.of(dataSource, Intervals.of("2010-02-01/P1D"), "v1", 0))
                                                  .binaryVersion(0x9)
                                                  .size(0)
                                                  .build();
    dataSources[0].addSegment(dataSegment).addSegment(dataSegmentHot);

    setupSegmentsMetadataMock(dataSources[0]);
    ImmutableDruidDataSource immutableDruidDataSource = EasyMock.createNiceMock(ImmutableDruidDataSource.class);
    EasyMock.expect(immutableDruidDataSource.getSegments())
        .andReturn(ImmutableSet.of(dataSegment, dataSegmentHot)).atLeastOnce();
    EasyMock.replay(immutableDruidDataSource);

    // Setup ServerInventoryView
    final DruidServer druidServer1 = new DruidServer("server1", "localhost", null, 5L, null, ServerType.HISTORICAL, hotTier, 0);
    final DruidServer druidServer2 = new DruidServer("server2", "localhost", null, 5L, null, ServerType.HISTORICAL, coldTier, 0);

    // For hot server, use a load queue peon that does not perform immediate load
    setupPeons(ImmutableMap.of(
        "server1", new TestLoadQueuePeon(),
        "server2", createImmediateLoadPeonFor(druidServer2))
    );
    EasyMock.expect(serverInventoryView.getInventory()).andReturn(
        ImmutableList.of(druidServer1, druidServer2)
    ).atLeastOnce();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(serverInventoryView, loadQueueTaskMaster);

    coordinator.start();
    
    // Wait for this coordinator to become leader

    // This coordinator should be leader by now
    Assertions.assertTrue(coordinator.isLeader());
    Assertions.assertEquals(druidNode.getHostAndPort(), coordinator.getCurrentLeader());

    serviceEmitter.coordinatorRunLatch.await();

    Object2IntMap<String> numsUnavailableUsedSegmentsPerDataSource =
        coordinator.getDatasourceToUnavailableSegmentCount();
    Assertions.assertEquals(1, numsUnavailableUsedSegmentsPerDataSource.size());
    // The cold tier segment should not be unavailable, the hot one should be unavailable
    Assertions.assertEquals(1, numsUnavailableUsedSegmentsPerDataSource.getInt(dataSource));

    Map<String, Object2LongMap<String>> underReplicationCountsPerDataSourcePerTier =
        coordinator.getTierToDatasourceToUnderReplicatedCount(false, false);
    Assertions.assertNotNull(underReplicationCountsPerDataSourcePerTier);
    Assertions.assertEquals(2, underReplicationCountsPerDataSourcePerTier.size());

    Object2LongMap<String> underRepliicationCountsPerDataSourceHotTier = underReplicationCountsPerDataSourcePerTier.get(hotTier);
    Assertions.assertNotNull(underRepliicationCountsPerDataSourceHotTier);
    Assertions.assertEquals(1, underRepliicationCountsPerDataSourceHotTier.getLong(dataSource));

    Object2LongMap<String> underRepliicationCountsPerDataSourceColdTier = underReplicationCountsPerDataSourcePerTier.get(coldTier);
    Assertions.assertNotNull(underRepliicationCountsPerDataSourceColdTier);
    Assertions.assertEquals(0, underRepliicationCountsPerDataSourceColdTier.getLong(dataSource));

    Object2IntMap<String> numsDeepStorageOnlySegmentsPerDataSource =
            coordinator.getDatasourceToDeepStorageQueryOnlySegmentCount();

    Assertions.assertEquals(1, numsDeepStorageOnlySegmentsPerDataSource.getInt(dataSource));

    coordinator.stop();

    Assertions.assertFalse(coordinator.isLeader());
    Assertions.assertNull(coordinator.getCurrentLeader());

    EasyMock.verify(serverInventoryView);
    EasyMock.verify(metadataRuleManager);
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testGetTierToDatasourceToUnderReplicatedCount_queryableSegmentsOnly_skipsNewerVersions()
      throws Exception
  {
    // v1 is served. v2 and v3 overshadow v1 but are not loaded yet.
    final DataSegment v1 = createSegment("2024-01-01/P1D", "v1");
    final DataSegment v2 = createSegment("2024-01-01/P1D", "v2");
    final DataSegment v3 = createSegment("2024-01-01/P1D", "v3");
    final DataSegment otherDay = createSegment("2024-01-02/P1D", "v1");

    startCoordinatorAndAwaitRuns(List.of(v1, v2, v3, otherDay), List.of(v1));

    // v3 and otherDay are not loaded. The load rules skip v2 because v3 overshadows it.
    Assertions.assertEquals(2L, getUnderReplicatedCount(false));
    // Only otherDay is counted since v3 overshadows the served segment v1
    Assertions.assertEquals(1L, getUnderReplicatedCount(true));

    coordinator.stop();
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testGetTierToDatasourceToUnderReplicatedCount_queryableSegmentsOnly_skipsCoarserSegment()
      throws Exception
  {
    // The day segment v1 is served. The month segment v2 contains the interval of v1.
    final DataSegment v1 = createSegment("2024-01-01/P1D", "v1");
    final DataSegment v2 = createSegment("2024-01-01/P1M", "v2");

    startCoordinatorAndAwaitRuns(List.of(v1, v2), List.of(v1));

    Assertions.assertEquals(1L, getUnderReplicatedCount(false));
    Assertions.assertEquals(0L, getUnderReplicatedCount(true));

    coordinator.stop();
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testGetTierToDatasourceToUnderReplicatedCount_queryableSegmentsOnly_skipsOverwriteSegment()
      throws Exception
  {
    // Segment locking: the overwrite segment has the same major version and overshadows only root partition 0
    final Interval interval = Intervals.of("2024-01-01/P1D");
    final DataSegment partition0 = createSegment(interval, new NumberedShardSpec(0, 2));
    final DataSegment partition1 = createSegment(interval, new NumberedShardSpec(1, 2));
    final DataSegment overwrite = createSegment(
        interval,
        new NumberedOverwriteShardSpec(PartitionIds.NON_ROOT_GEN_START_PARTITION_ID, 0, 1, (short) 1, (short) 1)
    );
    final List<DataSegment> usedSegments = List.of(partition0, partition1, overwrite);
    final List<DataSegment> servedSegments = List.of(partition0, partition1);

    startCoordinatorAndAwaitRuns(usedSegments, servedSegments);

    Assertions.assertEquals(1L, getUnderReplicatedCount(false));
    Assertions.assertEquals(0L, getUnderReplicatedCount(true));

    coordinator.stop();
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testGetTierToDatasourceToUnderReplicatedCount_queryableSegmentsOnly_countsIfNoSegmentIsServed()
      throws Exception
  {
    // v2 overshadows v1, but v1 is not served. Thus, v2 is necessary for queries.
    final DataSegment v1 = createSegment("2024-01-01/P1D", "v1");
    final DataSegment v2 = createSegment("2024-01-01/P1D", "v2");

    startCoordinatorAndAwaitRuns(List.of(v1, v2), List.of());

    Assertions.assertEquals(1L, getUnderReplicatedCount(false));
    Assertions.assertEquals(1L, getUnderReplicatedCount(true));

    coordinator.stop();
  }

  /**
   * Starts the coordinator with the given used segments and waits for two runs of the
   * historical management duties. The load rule requires one replica of each segment in
   * {@link #TIER}. The only historical serves the given served segments and does not
   * load other segments.
   */
  private void startCoordinatorAndAwaitRuns(
      List<DataSegment> usedSegments,
      List<DataSegment> servedSegments
  ) throws InterruptedException
  {
    // Let MarkOvershadowedSegmentsAsUnused run in the first coordinator run
    dynamicConfig.set(CoordinatorDynamicConfig.builder().withMarkSegmentAsUnusedDelayMillis(0).build());

    EasyMock.expect(metadataRuleManager.getRulesSnapshot())
            .andReturn(clusterDefaultRules(new ForeverLoadRule(Map.of(TIER, 1), null)))
            .anyTimes();
    EasyMock.replay(metadataRuleManager);

    final DruidDataSource dataSource = new DruidDataSource(DATASOURCE, Collections.emptyMap());
    usedSegments.forEach(dataSource::addSegment);
    setupSegmentsMetadataMock(dataSource);

    final DruidServer historical =
        new DruidServer("server1", "localhost", null, 5L, null, ServerType.HISTORICAL, TIER, 0);
    servedSegments.forEach(historical::addDataSegment);
    setupPeons(Map.of("server1", new TestLoadQueuePeon()));
    EasyMock.expect(serverInventoryView.getInventory()).andReturn(List.of(historical)).anyTimes();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(serverInventoryView, loadQueueTaskMaster);

    coordinator.start();
    serviceEmitter.coordinatorRunLatch.await();
  }

  private long getUnderReplicatedCount(boolean queryableSegmentsOnly)
  {
    return coordinator.getTierToDatasourceToUnderReplicatedCount(false, queryableSegmentsOnly)
                      .get(TIER)
                      .getLong(DATASOURCE);
  }

  private static DataSegment createSegment(String interval, String version)
  {
    return DataSegment.builder(SegmentId.of(DATASOURCE, Intervals.of(interval), version, 0))
                      .size(0)
                      .build();
  }

  private static DataSegment createSegment(Interval interval, ShardSpec shardSpec)
  {
    return DataSegment.builder(SegmentId.of(DATASOURCE, interval, "v1", shardSpec))
                      .shardSpec(shardSpec)
                      .size(0)
                      .build();
  }

  @Test
  public void testGetHistoricalReplicationStatus_allSegmentsHaveAnotherReplica_fullyReplicated()
  {
    setupInventory(createHistorical("historical1:8083", 1, 2, 3));
    coordinator.segmentReplicationStatus = createReplicationStatus(Map.of(1, 2, 2, 2, 3, 2));

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 3, 0),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 1)
    );
  }

  @Test
  public void testGetHistoricalReplicationStatus_someSegmentsUnderReplicated_countsAllUnderReplicated()
  {
    setupInventory(createHistorical("historical1:8083", 1, 2, 3, 4, 5));
    coordinator.segmentReplicationStatus = createReplicationStatus(Map.of(1, 2, 2, 2, 3, 2, 4, 1, 5, 1));

    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 5, 2),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 1)
    );
  }

  @Test
  public void testGetHistoricalReplicationStatus_withMinReplicas_excludesTargetHistorical()
  {
    setupInventory(createHistorical("historical1:8083", 1, 2, 3));
    coordinator.segmentReplicationStatus = createReplicationStatus(Map.of(1, 3, 2, 3, 3, 2));

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 3, 0),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 1)
    );
    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 3, 1),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 2)
    );
    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 3, 3),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 3)
    );
  }

  @Test
  public void testGetHistoricalReplicationStatus_segmentMissingFromReplicationStatus_underReplicated()
  {
    setupInventory(createHistorical("historical1:8083", 1, 2));
    coordinator.segmentReplicationStatus = createReplicationStatus(Map.of(1, 2));

    Assertions.assertEquals(
        new HistoricalReplicationStatus(false, 2, 1),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 1)
    );
  }

  @Test
  public void testGetHistoricalReplicationStatus_historicalWithNoSegments_fullyReplicated()
  {
    setupInventory(createHistorical("historical1:8083"));
    coordinator.segmentReplicationStatus = createReplicationStatus(Map.of());

    Assertions.assertEquals(
        new HistoricalReplicationStatus(true, 0, 0),
        coordinator.getHistoricalReplicationStatus("historical1:8083", 1)
    );
  }

  @Test
  public void testGetHistoricalReplicationStatus_noReplicationStatus_returnsNull()
  {
    setupInventory(createHistorical("historical1:8083", 1));

    Assertions.assertNull(coordinator.getHistoricalReplicationStatus("historical1:8083", 1));
  }

  @Test
  public void testGetHistoricalReplicationStatus_unknownOrNonHistoricalServer_returnsNull()
  {
    setupInventory(
        createHistorical("historical1:8083", 1),
        createServer("broker1:8082", ServerType.BROKER, 1)
    );
    coordinator.segmentReplicationStatus = createReplicationStatus(Map.of(1, 2));

    Assertions.assertNull(coordinator.getHistoricalReplicationStatus("unknown:8083", 1));
    Assertions.assertNull(coordinator.getHistoricalReplicationStatus("broker1:8082", 1));
  }

  private static DruidServer createHistorical(String hostAndPort, int... segmentDays)
  {
    return createServer(hostAndPort, ServerType.HISTORICAL, segmentDays);
  }

  private static DruidServer createServer(String hostAndPort, ServerType type, int... segmentDays)
  {
    final DruidServer server = new DruidServer(hostAndPort, hostAndPort, null, 100L, null, type, "hot", 0);
    for (int day : segmentDays) {
      server.addDataSegment(createSegment(day));
    }
    return server;
  }

  private static DataSegment createSegment(int dayOfMonth)
  {
    return DataSegment.builder(SegmentId.of("ds", Intervals.of("2010-01-%02d/P1D", dayOfMonth), "v1", 0))
                      .binaryVersion(0x9)
                      .size(0)
                      .build();
  }

  /**
   * Creates a replication status. For each day, the segment of that day has the given number of loaded replicas
   * in the cluster.
   */
  private static SegmentReplicationStatus createReplicationStatus(Map<Integer, Integer> dayToLoadedReplicas)
  {
    final SegmentReplicationStatus replicationStatus = Mockito.mock(SegmentReplicationStatus.class);
    dayToLoadedReplicas.forEach((day, loadedReplicas) -> {
      final SegmentReplicaCount replicaCount = Mockito.mock(SegmentReplicaCount.class);
      Mockito.when(replicaCount.loadedNotDropping()).thenReturn(loadedReplicas);
      Mockito.when(replicationStatus.getReplicaCountsInCluster(createSegment(day).getId())).thenReturn(replicaCount);
    });
    return replicationStatus;
  }

  /**
   * Sets up the server inventory with the given servers.
   */
  private void setupInventory(DruidServer... servers)
  {
    EasyMock.expect(serverInventoryView.getInventoryValue(EasyMock.anyString())).andAnswer(
        () -> {
          final String serverKey = EasyMock.getCurrentArgument(0);
          for (DruidServer server : servers) {
            if (server.getName().equals(serverKey)) {
              return server;
            }
          }
          return null;
        }
    ).anyTimes();
    EasyMock.replay(serverInventoryView);
  }

  @Test
  public void testSimulateRunWithEmptyDatasourceCompactionConfigs()
  {
    DataSourcesSnapshot dataSourcesSnapshot = DataSourcesSnapshot.fromUsedSegments(Collections.emptyList());
    EasyMock
        .expect(segmentsMetadataManager.getRecentDataSourcesSnapshot())
        .andReturn(dataSourcesSnapshot)
        .anyTimes();
    EasyMock.replay(segmentsMetadataManager);
    CompactionSimulateResult result = coordinator.simulateRunWithConfigUpdate(
        new ClusterCompactionConfig(0.2, null, null, null, null, null)
    );
    Assertions.assertEquals(Collections.emptyMap(), result.getCompactionStates());
  }

  /**
   * A rules snapshot in which the given rules are the cluster defaults, so that they
   * apply to every datasource.
   */
  private static RetentionRulesSnapshot clusterDefaultRules(Rule... rules)
  {
    return new RetentionRulesSnapshot(
        Map.of(MetadataRuleManagerConfig.DEFAULT_RULE_NAME, List.of(rules)),
        MetadataRuleManagerConfig.DEFAULT_RULE_NAME
    );
  }

  private void setupSegmentsMetadataMock(DruidDataSource dataSource)
  {
    EasyMock.expect(segmentsMetadataManager.isPollingDatabasePeriodically()).andReturn(true).anyTimes();
    DataSourcesSnapshot dataSourcesSnapshot =
        DataSourcesSnapshot.fromUsedSegments(dataSource.getSegments());
    EasyMock
        .expect(segmentsMetadataManager.getRecentDataSourcesSnapshot())
        .andReturn(dataSourcesSnapshot)
        .anyTimes();
    EasyMock.replay(segmentsMetadataManager);

    EasyMock
        .expect(this.dataSourcesSnapshot.iterateAllUsedSegmentsInSnapshot())
        .andReturn(dataSource.getSegments())
        .anyTimes();
    EasyMock
        .expect(this.dataSourcesSnapshot.getDataSourcesWithAllUsedSegments())
        .andReturn(Collections.singleton(dataSource.toImmutableDruidDataSource()))
        .anyTimes();
    EasyMock.replay(this.dataSourcesSnapshot);
  }

  private void setupPeons(Map<String, LoadQueuePeon> peonMap)
  {
    loadQueueTaskMaster.resetPeonsForNewServers(EasyMock.anyObject());
    EasyMock.expectLastCall().anyTimes();
    loadQueueTaskMaster.onLeaderStart();
    EasyMock.expectLastCall().anyTimes();
    loadQueueTaskMaster.onLeaderStop();
    EasyMock.expectLastCall().anyTimes();

    EasyMock.expect(loadQueueTaskMaster.getAllPeons()).andReturn(peonMap).anyTimes();

    EasyMock.expect(loadQueueTaskMaster.getPeonForServer(EasyMock.anyObject())).andAnswer(
        () -> peonMap.get(((ImmutableDruidServer) EasyMock.getCurrentArgument(0)).getName())
    ).anyTimes();
  }
  
  private LoadQueuePeon createImmediateLoadPeonFor(DruidServer server)
  {
    return new TestLoadQueuePeon() {
      @Override
      public void loadSegment(DataSegment segment, SegmentAction action, @Nullable LoadPeonCallback callback)
      {
        server.addDataSegment(segment);
        super.loadSegment(segment, action, callback);
      }
    };
  }

  /**
   * End-to-end check via a real {@link DruidCoordinator} and {@link LoadQueueTaskMaster}:
   * a single server returning HTTP 503 on {@code loadCapabilities} must not abort the
   * {@code HistoricalManagementDuties} group. Asserts the group completes a run, no
   * capabilities-related failure alert is emitted, and the healthy servers are still managed.
   */
  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testUnhealthyHistoricalDoesNotAbortDutyGroup() throws Exception
  {
    EmittingLogger.registerEmitter(serviceEmitter);

    EasyMock.expect(metadataRuleManager.getRulesSnapshot())
            .andReturn(clusterDefaultRules(new ForeverLoadRule(ImmutableMap.of("tier1", 1), null)))
            .anyTimes();
    EasyMock.replay(metadataRuleManager);

    final DruidDataSource dataSource = new DruidDataSource("ds", Collections.emptyMap());
    dataSource.addSegment(DataSegment.builder(SegmentId.of("ds", Intervals.of("2010-01-01/P1D"), "v1", 0))
                                     .binaryVersion(0x9)
                                     .size(0)
                                     .build());
    setupSegmentsMetadataMock(dataSource);

    // A cluster of healthy historicals plus a single unhealthy one that 503s on the
    // loadCapabilities endpoint. The healthy servers must keep being managed.
    final DruidServer healthy1 = new DruidServer("healthy1", "healthy1:8088", null, 100L, null, ServerType.HISTORICAL, "tier1", 0);
    final DruidServer unhealthy = new DruidServer("unhealthy", "unhealthy:8088", null, 100L, null, ServerType.HISTORICAL, "tier1", 0);
    final DruidServer healthy2 = new DruidServer("healthy2", "healthy2:8088", null, 100L, null, ServerType.HISTORICAL, "tier1", 0);
    EasyMock.expect(serverInventoryView.getInventory())
            .andReturn(ImmutableList.of(healthy1, unhealthy, healthy2))
            .anyTimes();
    EasyMock.expect(serverInventoryView.isStarted()).andReturn(true).anyTimes();
    EasyMock.replay(serverInventoryView);

    // Build a coordinator wired with a REAL LoadQueueTaskMaster so that peon
    // creation (and the failing capabilities fetch) actually happens. Only the
    // unhealthy server 503s; the healthy ones answer normally.
    final ScheduledExecutorService peonExec = Execs.scheduledSingleThreaded("Coordinator-peon-%s");
    final ExecutorService callbackExec = Execs.singleThreaded("Coordinator-cb-%s");
    final LoadQueueTaskMaster realTaskMaster = new LoadQueueTaskMaster(
        TestHelper.makeJsonMapper(),
        peonExec,
        callbackExec,
        new HttpLoadQueuePeonConfig(null, null, 10),
        new SelectivelyFailingHttpClient("unhealthy"),
        () -> CoordinatorDynamicConfig.builder().build()
    );

    final JacksonConfigManager configManager = EasyMock.createNiceMock(JacksonConfigManager.class);
    EasyMock.expect(configManager.watch(EasyMock.eq(CoordinatorDynamicConfig.CONFIG_KEY), EasyMock.anyObject(Class.class), EasyMock.anyObject()))
            .andReturn(new AtomicReference<>(CoordinatorDynamicConfig.builder().build())).anyTimes();
    EasyMock.expect(configManager.watch(EasyMock.eq(DruidCompactionConfig.CONFIG_KEY), EasyMock.anyObject(Class.class), EasyMock.anyObject()))
            .andReturn(new AtomicReference<>(DruidCompactionConfig.empty())).anyTimes();
    EasyMock.replay(configManager);

    final DruidCoordinator coordinatorWithRealTaskMaster = new DruidCoordinator(
        druidCoordinatorConfig,
        createMetadataManager(configManager),
        serverInventoryView,
        serviceEmitter,
        scheduledExecutorFactory,
        overlordClient,
        realTaskMaster,
        new SegmentLoadQueueManager(serverInventoryView, realTaskMaster),
        new CoordinatorCustomDutyGroups(ImmutableSet.of()),
        EasyMock.createNiceMock(LookupCoordinatorManager.class),
        new TestDruidLeaderSelector(),
        null,
        CentralizedDatasourceSchemaConfig.create(),
        new CompactionStatusTracker(),
        EasyMock.niceMock(CoordinatorDynamicConfigSyncer.class),
        EasyMock.niceMock(BrokerDynamicConfigSyncer.class),
        new CloneStatusManager()
    );

    try {
      coordinatorWithRealTaskMaster.start();

      // The HistoricalManagementDuties group must actually complete a run despite the
      // sick historical. GROUP_RUN_TIME is emitted only at the end of a full group run,
      // so this latch (2 runs) only trips if the group is not being aborted.
      Assertions.assertTrue(
          serviceEmitter.coordinatorRunLatch.await(30, java.util.concurrent.TimeUnit.SECONDS),
          "HistoricalManagementDuties group did not complete a run; one unhealthy historical aborted it"
      );

      // And the coordinator must not have hit the catch-all that logs
      // "Caught exception, ignoring so that schedule keeps going." for a failure in the
      // load-queue/peon-preparation path.
      Assertions.assertNull(
          serviceEmitter.dutyGroupFailureAlert.get(),
          "Coordinator aborted the duty group with an exception for a single unhealthy historical"
      );

      Assertions.assertTrue(coordinatorWithRealTaskMaster.isLeader());

      // The healthy servers must still be managed (they have peons); only the
      // unhealthy one may be missing.
      Assertions.assertNotNull(
          realTaskMaster.getPeonForServer(healthy1.toImmutableDruidServer()),
          "Healthy server healthy1 was never managed because an unhealthy server aborted the reconcile"
      );
      Assertions.assertNotNull(
          realTaskMaster.getPeonForServer(healthy2.toImmutableDruidServer()),
          "Healthy server healthy2 was never managed because an unhealthy server aborted the reconcile"
      );
    }
    finally {
      coordinatorWithRealTaskMaster.stop();
      peonExec.shutdownNow();
      callbackExec.shutdownNow();
    }
  }

  /**
   * HttpClient that answers the {@code loadCapabilities} call, returning HTTP 503 for a
   * single named server and a valid capabilities payload for everyone else.
   */
  private static class SelectivelyFailingHttpClient implements HttpClient
  {
    private static final ObjectMapper MAPPER = TestHelper.makeJsonMapper();

    private final String failingServer;

    SelectivelyFailingHttpClient(String failingServer)
    {
      this.failingServer = failingServer;
    }

    @Override
    public <Intermediate, Final> ListenableFuture<Final> go(
        Request request,
        HttpResponseHandler<Intermediate, Final> handler
    )
    {
      return go(request, handler, null);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <Intermediate, Final> ListenableFuture<Final> go(
        Request request,
        HttpResponseHandler<Intermediate, Final> handler,
        Duration duration
    )
    {
      final String url = request.getUrl().toString();
      final boolean isFailing = failingServer != null && url.contains(failingServer);

      final HttpResponseStatus status = isFailing
                                        ? HttpResponseStatus.SERVICE_UNAVAILABLE
                                        : HttpResponseStatus.OK;
      final HttpResponse httpResponse = new DefaultHttpResponse(HttpVersion.HTTP_1_1, status);
      handler.handleResponse(httpResponse, null);

      try {
        final byte[] body = isFailing
                            ? new byte[0]
                            : MAPPER.writerFor(SegmentLoadingCapabilities.class)
                                    .writeValueAsBytes(new SegmentLoadingCapabilities(1, 3));
        return (ListenableFuture<Final>) Futures.immediateFuture(new ByteArrayInputStream(body));
      }
      catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  private static class TestDruidLeaderSelector implements DruidLeaderSelector
  {
    private volatile Listener listener;
    private volatile String leader;

    @Override
    public String getCurrentLeader()
    {
      return leader;
    }

    @Override
    public boolean isLeader()
    {
      return leader != null;
    }

    @Override
    public int localTerm()
    {
      return 0;
    }

    @Override
    public void registerListener(Listener listener)
    {
      this.listener = listener;
      leader = "what:1234";
      listener.becomeLeader();
    }

    /**
     * Calls {@link Listener#stopBeingLeader()} from another thread and waits for it, as K8sDruidLeaderSelector
     * does, so callers that hold a lock needed by stopBeingLeader() fail here instead of deadlocking.
     */
    @Override
    public void unregisterListener()
    {
      leader = null;

      final Thread thread = new Thread(listener::stopBeingLeader);
      thread.start();
      try {
        thread.join(10_000);
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
      Assertions.assertFalse(thread.isAlive(), "stopBeingLeader() did not finish");
    }
  }

  private static class LatchableServiceEmitter extends ServiceEmitter
  {
    private final CountDownLatch coordinatorRunLatch = new CountDownLatch(2);

    /**
     * Set when {@code DruidCoordinator.DutiesRunnable.run()} catches an exception thrown
     * while preparing the balancer / load queues (peon creation + capabilities fetch) and
     * emits its "Caught exception, ignoring so that schedule keeps going." alert.
     */
    private final AtomicReference<String> dutyGroupFailureAlert = new AtomicReference<>();

    private LatchableServiceEmitter()
    {
      super("", "", null);
    }

    @Override
    public void emit(Event event)
    {
      if (event instanceof ServiceMetricEvent) {
        final ServiceMetricEvent metricEvent = (ServiceMetricEvent) event;

        // Count down when the historical management duties group has finished
        String dutyGroupName = (String) metricEvent.getUserDims().get("dutyGroup");
        if (Stats.CoordinatorRun.GROUP_RUN_TIME.getMetricName().equals(metricEvent.getMetric())
            && "HistoricalManagementDuties".equals(dutyGroupName)) {
          coordinatorRunLatch.countDown();
        }
      } else if (event instanceof AlertEvent) {
        final AlertEvent alert = (AlertEvent) event;
        // The coordinator's top-level catch logs this exact description for a failure in ANY duty
        // group. This test's harness intentionally leaves several collaborators (audit manager,
        // supervisor manager, etc.) null, so unrelated duty groups such as IndexingServiceDuties emit
        // this alert too. Scope detection to the bug under test: an exception thrown while preparing
        // the balancer / load queues (peon creation + capabilities fetch) for HistoricalManagementDuties.
        if ("Caught exception, ignoring so that schedule keeps going.".equals(alert.getDescription())) {
          final Object stackTrace = alert.getDataMap().get("exceptionStackTrace");
          if (stackTrace != null
              && (stackTrace.toString().contains("HttpLoadQueuePeon")
                  || stackTrace.toString().contains("PrepareBalancerAndLoadQueues")
                  || stackTrace.toString().contains("resetPeonsForNewServers"))) {
            dutyGroupFailureAlert.set(alert.getDescription());
          }
        }
      }
    }
  }
}
