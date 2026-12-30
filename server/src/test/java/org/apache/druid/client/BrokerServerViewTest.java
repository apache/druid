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

package org.apache.druid.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.fasterxml.jackson.dataformat.smile.SmileGenerator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.druid.client.selector.HighestPriorityTierSelectorStrategy;
import org.apache.druid.client.selector.LowestPriorityTierSelectorStrategy;
import org.apache.druid.client.selector.RandomServerSelectorStrategy;
import org.apache.druid.client.selector.ServerSelector;
import org.apache.druid.client.selector.TierSelectorStrategy;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.query.CloneQueryMode;
import org.apache.druid.query.Druids;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.QueryRunnerTestHelper;
import org.apache.druid.query.QueryWatcher;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.realtime.appenderator.SegmentSchemas;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.coordination.TestCoordinatorClient;
import org.apache.druid.server.coordinator.simulate.BlockingExecutorService;
import org.apache.druid.server.coordinator.simulate.WrappingScheduledExecutorService;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.TimelineLookup;
import org.apache.druid.timeline.TimelineObjectHolder;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.apache.druid.timeline.partition.PartitionHolder;
import org.apache.druid.timeline.partition.SingleElementPartitionChunk;
import org.apache.druid.utils.RuntimeInfo;
import org.easymock.EasyMock;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;


public class BrokerServerViewTest
{
  private static final long AWAIT_SECONDS = 10;
  private static final long QUERY_TIMEOUT_MILLIS = 30_000;
  private static final long REMOVED_SERVER_FAILURE_SECONDS = 5;

  @RegisterExtension
  public static QueryStackTests.ConglomerateExtension conglomerateRule = new QueryStackTests.ConglomerateExtension();

  private CountDownLatch segmentViewInitLatch;
  private CountDownLatch serverAddedLatch;
  private CountDownLatch serverRemovedLatch;
  private CountDownLatch segmentAddedLatch;
  private CountDownLatch segmentRemovedLatch;

  private final List<RecordingDirectDruidClient> recordingClients = Collections.synchronizedList(new ArrayList<>());
  private final List<Long> removedServerDelaysMillis = Collections.synchronizedList(new ArrayList<>());
  private BlockingExecutorService removedServerTasks;

  private TestServerInventoryView baseView;
  private BrokerServerView brokerServerView;
  private final BrokerViewOfCoordinatorConfig brokerViewOfCoordinatorConfig;

  public BrokerServerViewTest()
  {
    brokerViewOfCoordinatorConfig = new BrokerViewOfCoordinatorConfig(new TestCoordinatorClient());
  }

  @BeforeEach
  public void setUp()
  {
    brokerViewOfCoordinatorConfig.start();
  }

  @Test
  public void testSingleServerAddedRemovedSegment() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(1);
    segmentRemovedLatch = new CountDownLatch(1);

    setupViews();

    final DruidServer druidServer = setupHistoricalServer("default_tier", "localhost:1234", 0);
    final DataSegment segment = dataSegmentWithIntervalAndVersion("2014-10-20T00:00:00Z/P1D", "v1");
    final int partition = segment.getShardSpec().getPartitionNum();
    final Interval intervals = Intervals.of("2014-10-20T00:00:00Z/P1D");
    baseView.addSegment(druidServer, segment);
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    TimelineLookup<String, ServerSelector> timeline = brokerServerView.getTimeline(
        new TableDataSource("test_broker_server_view")
    ).get();
    List<TimelineObjectHolder<String, ServerSelector>> serverLookupRes = timeline.lookup(intervals);
    Assertions.assertEquals(1, serverLookupRes.size());

    TimelineObjectHolder<String, ServerSelector> actualTimelineObjectHolder = serverLookupRes.get(0);
    Assertions.assertEquals(intervals, actualTimelineObjectHolder.getInterval());
    Assertions.assertEquals("v1", actualTimelineObjectHolder.getVersion());

    PartitionHolder<ServerSelector> actualPartitionHolder = actualTimelineObjectHolder.getObject();
    Assertions.assertTrue(actualPartitionHolder.isComplete());
    Assertions.assertEquals(1, Iterables.size(actualPartitionHolder));

    ServerSelector selector = (actualPartitionHolder.iterator().next()).getObject();
    Assertions.assertFalse(selector.isEmpty());
    Assertions.assertEquals(segment, selector.getSegment());
    Assertions.assertEquals(druidServer, selector.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    Assertions.assertNotNull(timeline.findChunk(intervals, "v1", partition));

    baseView.removeSegment(druidServer, segment);
    Assertions.assertTrue(awaitLatch(segmentRemovedLatch));

    Assertions.assertEquals(
        0,
        timeline.lookup(intervals).size()
    );
    Assertions.assertNull(timeline.findChunk(intervals, "v1", partition));
  }

  @Test
  public void testMultipleServerAddedRemovedSegment() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(5);

    // temporarily set latch count to 1
    segmentRemovedLatch = new CountDownLatch(1);

    setupViews();

    final List<DruidServer> druidServers = Lists.transform(
        ImmutableList.of("localhost:0", "localhost:1", "localhost:2", "localhost:3", "localhost:4"),
        hostname -> setupHistoricalServer("default_tier", hostname, 0)
    );

    final List<DataSegment> segments = Lists.transform(
        ImmutableList.of(
            Pair.of("2011-04-01/2011-04-03", "v1"),
            Pair.of("2011-04-03/2011-04-06", "v1"),
            Pair.of("2011-04-01/2011-04-09", "v2"),
            Pair.of("2011-04-06/2011-04-09", "v3"),
            Pair.of("2011-04-01/2011-04-02", "v3")
        ), input -> dataSegmentWithIntervalAndVersion(input.lhs, input.rhs)
    );

    for (int i = 0; i < 5; ++i) {
      baseView.addSegment(druidServers.get(i), segments.get(i));
    }
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    TimelineLookup timeline = brokerServerView.getTimeline(
        new TableDataSource("test_broker_server_view")
    ).get();
    assertValues(
        Arrays.asList(
            createExpected("2011-04-01/2011-04-02", "v3", druidServers.get(4), segments.get(4)),
            createExpected("2011-04-02/2011-04-06", "v2", druidServers.get(2), segments.get(2)),
            createExpected("2011-04-06/2011-04-09", "v3", druidServers.get(3), segments.get(3))
        ),
        timeline.lookup(
            Intervals.of(
                "2011-04-01/2011-04-09"
            )
        )
    );

    // unannounce the segment created by dataSegmentWithIntervalAndVersion("2011-04-01/2011-04-09", "v2")
    baseView.removeSegment(druidServers.get(2), segments.get(2));
    Assertions.assertTrue(awaitLatch(segmentRemovedLatch));

    // renew segmentRemovedLatch since we still have 4 segments to unannounce
    segmentRemovedLatch = new CountDownLatch(4);

    timeline = brokerServerView.getTimeline(
        new TableDataSource("test_broker_server_view")
    ).get();
    assertValues(
        Arrays.asList(
            createExpected("2011-04-01/2011-04-02", "v3", druidServers.get(4), segments.get(4)),
            createExpected("2011-04-02/2011-04-03", "v1", druidServers.get(0), segments.get(0)),
            createExpected("2011-04-03/2011-04-06", "v1", druidServers.get(1), segments.get(1)),
            createExpected("2011-04-06/2011-04-09", "v3", druidServers.get(3), segments.get(3))
        ),
        timeline.lookup(
            Intervals.of(
                "2011-04-01/2011-04-09"
            )
        )
    );

    // unannounce all the segments
    for (int i = 0; i < 5; ++i) {
      // skip the one that was previously unannounced
      if (i != 2) {
        baseView.removeSegment(druidServers.get(i), segments.get(i));
      }
    }
    Assertions.assertTrue(awaitLatch(segmentRemovedLatch));

    Assertions.assertEquals(
        0,
        ((List<TimelineObjectHolder>) timeline.lookup(Intervals.of("2011-04-01/2011-04-09"))).size()
    );
  }

  @Test
  public void testGetDruidServersMatchingFilter() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(2);
    segmentRemovedLatch = new CountDownLatch(0);

    setupViews();

    final DruidServer server = setupHistoricalServer("default_tier", "localhost:0", 0);
    final DruidServer otherServer = setupHistoricalServer("default_tier", "localhost:1", 0);
    final DataSegment segment = dataSegmentWithIntervalAndVersion("2011-04-01/2011-04-03", "v1");
    baseView.addSegment(server, segment);
    baseView.addSegment(otherServer, segment);
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    final List<ImmutableDruidServer> servers =
        brokerServerView.getDruidServers(metadata -> "localhost:0".equals(metadata.getHost()));
    Assertions.assertEquals(1, servers.size());
    Assertions.assertEquals(server.getMetadata(), servers.get(0).getMetadata());
    Assertions.assertEquals(List.of(segment), List.copyOf(servers.get(0).iterateAllSegments()));

    Assertions.assertEquals(List.of(), brokerServerView.getDruidServers(metadata -> false));
  }

  @Test
  public void testMultipleServerAndBroker() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    serverAddedLatch = new CountDownLatch(6);
    segmentAddedLatch = new CountDownLatch(6);

    // temporarily set latch count to 1
    segmentRemovedLatch = new CountDownLatch(1);

    setupViews();

    final DruidServer druidBroker = new DruidServer(
        "localhost:5",
        "localhost:5",
        null,
        10000000L,
        null,
        ServerType.BROKER,
        "default_tier",
        0
    );

    // Materialize this list so all servers are set up
    final List<DruidServer> druidServers =
        ImmutableList.copyOf(
            Lists.transform(
                ImmutableList.of("localhost:0", "localhost:1", "localhost:2", "localhost:3", "localhost:4"),
                hostname -> setupHistoricalServer("default_tier", hostname, 0)
            )
        );

    baseView.addServer(druidBroker);

    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(serverAddedLatch));

    // check server metadatas
    Assertions.assertEquals(
        druidServers.stream().map(DruidServer::getMetadata).collect(Collectors.toSet()),
        ImmutableSet.copyOf(brokerServerView.getDruidServerMetadatas())
    );

    final List<DataSegment> segments = Lists.transform(
        ImmutableList.of(
            Pair.of("2011-04-01/2011-04-03", "v1"),
            Pair.of("2011-04-03/2011-04-06", "v1"),
            Pair.of("2011-04-01/2011-04-09", "v2"),
            Pair.of("2011-04-06/2011-04-09", "v3"),
            Pair.of("2011-04-01/2011-04-02", "v3")
        ),
        input -> dataSegmentWithIntervalAndVersion(input.lhs, input.rhs)
    );

    DataSegment brokerSegment = dataSegmentWithIntervalAndVersion("2011-04-01/2011-04-11", "v4");
    baseView.addSegment(druidBroker, brokerSegment);
    for (int i = 0; i < 5; ++i) {
      baseView.addSegment(druidServers.get(i), segments.get(i));
    }
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    TimelineLookup timeline = brokerServerView.getTimeline(
        new TableDataSource("test_broker_server_view")
    ).get();

    assertValues(
        Arrays.asList(
            createExpected("2011-04-01/2011-04-02", "v3", druidServers.get(4), segments.get(4)),
            createExpected("2011-04-02/2011-04-06", "v2", druidServers.get(2), segments.get(2)),
            createExpected("2011-04-06/2011-04-09", "v3", druidServers.get(3), segments.get(3))
        ),
        timeline.lookup(
            Intervals.of(
                "2011-04-01/2011-04-09"
            )
        )
    );

    // unannounce the broker segment should do nothing to announcements
    baseView.removeSegment(druidBroker, brokerSegment);
    Assertions.assertTrue(awaitLatch(segmentRemovedLatch));

    // renew segmentRemovedLatch since we still have 5 segments to unannounce
    segmentRemovedLatch = new CountDownLatch(5);

    timeline = brokerServerView.getTimeline(
        new TableDataSource("test_broker_server_view")
    ).get();

    // expect same set of segments as before
    assertValues(
        Arrays.asList(
            createExpected("2011-04-01/2011-04-02", "v3", druidServers.get(4), segments.get(4)),
            createExpected("2011-04-02/2011-04-06", "v2", druidServers.get(2), segments.get(2)),
            createExpected("2011-04-06/2011-04-09", "v3", druidServers.get(3), segments.get(3))
        ),
        timeline.lookup(
            Intervals.of(
                "2011-04-01/2011-04-09"
            )
        )
    );

    // unannounce all the segments
    for (int i = 0; i < 5; ++i) {
      baseView.removeSegment(druidServers.get(i), segments.get(i));
    }
    Assertions.assertTrue(awaitLatch(segmentRemovedLatch));
  }

  @Test
  public void testMultipleTiers() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(4);
    segmentRemovedLatch = new CountDownLatch(0);

    // Setup a Broker that watches only Tier 2
    final String tier1 = "tier1";
    final String tier2 = "tier2";
    setupViews(Sets.newHashSet(tier2), null, true);

    // Historical Tier 1 has segments 1 and 2, Tier 2 has segments 2 and 3
    final DruidServer server11 = setupHistoricalServer(tier1, "localhost:1", 1);
    final DruidServer server21 = setupHistoricalServer(tier2, "localhost:2", 1);

    final DataSegment segment1 = dataSegmentWithIntervalAndVersion("2020-01-01/P1D", "v1");
    baseView.addSegment(server11, segment1);

    final DataSegment segment2 = dataSegmentWithIntervalAndVersion("2020-01-02/P1D", "v1");
    baseView.addSegment(server11, segment2);
    baseView.addSegment(server21, segment2);

    final DataSegment segment3 = dataSegmentWithIntervalAndVersion("2020-01-03/P1D", "v1");
    baseView.addSegment(server21, segment3);

    // Wait for the segments to be added
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    // Get the timeline for the datasource
    TimelineLookup<String, ServerSelector> timeline = brokerServerView.getTimeline(
        new TableDataSource(segment1.getDataSource())
    ).get();

    // Verify that the timeline has no entry for the interval of segment 1
    Assertions.assertTrue(timeline.lookup(segment1.getInterval()).isEmpty());

    // Verify that there is one entry for the interval of segment 2
    List<TimelineObjectHolder<String, ServerSelector>> timelineHolders =
        timeline.lookup(segment2.getInterval());
    Assertions.assertEquals(1, timelineHolders.size());

    TimelineObjectHolder<String, ServerSelector> timelineHolder = timelineHolders.get(0);
    Assertions.assertEquals(segment2.getInterval(), timelineHolder.getInterval());
    Assertions.assertEquals(segment2.getVersion(), timelineHolder.getVersion());

    PartitionHolder<ServerSelector> partitionHolder = timelineHolder.getObject();
    Assertions.assertTrue(partitionHolder.isComplete());
    Assertions.assertEquals(1, Iterables.size(partitionHolder));

    ServerSelector selector = (partitionHolder.iterator().next()).getObject();
    Assertions.assertFalse(selector.isEmpty());
    Assertions.assertEquals(segment2, selector.getSegment());

    // Verify that the ServerSelector always picks Tier 1
    for (int i = 0; i < 5; ++i) {
      Assertions.assertEquals(server21, selector.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    }
    Assertions.assertEquals(Collections.singletonList(server21.getMetadata()), selector.getCandidates(2, CloneQueryMode.EXCLUDECLONES));
  }

  @Test
  public void testRealtimeTasksNotWatched() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(4);
    segmentRemovedLatch = new CountDownLatch(0);

    // Setup a Broker that watches only Historicals
    setupViews(null, null, false);

    // Historical has segments 2 and 3, Realtime has segments 1 and 2
    final DruidServer realtimeServer = setupDruidServer(ServerType.INDEXER_EXECUTOR, null, "realtime:1", 1);
    final DruidServer historicalServer = setupHistoricalServer("tier1", "historical:2", 1);

    final DataSegment segment1 = dataSegmentWithIntervalAndVersion("2020-01-01/P1D", "v1");
    baseView.addSegment(realtimeServer, segment1);

    final DataSegment segment2 = dataSegmentWithIntervalAndVersion("2020-01-02/P1D", "v1");
    baseView.addSegment(realtimeServer, segment2);
    baseView.addSegment(historicalServer, segment2);

    final DataSegment segment3 = dataSegmentWithIntervalAndVersion("2020-01-03/P1D", "v1");
    baseView.addSegment(historicalServer, segment3);

    // Wait for the segments to be added
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    // Get the timeline for the datasource
    TimelineLookup<String, ServerSelector> timeline = brokerServerView.getTimeline(
        new TableDataSource(segment1.getDataSource())
    ).get();

    // Verify that the timeline has no entry for the interval of segment 1
    Assertions.assertTrue(timeline.lookup(segment1.getInterval()).isEmpty());

    // Verify that there is one entry for the interval of segment 2
    List<TimelineObjectHolder<String, ServerSelector>> timelineHolders =
        timeline.lookup(segment2.getInterval());
    Assertions.assertEquals(1, timelineHolders.size());

    TimelineObjectHolder<String, ServerSelector> timelineHolder = timelineHolders.get(0);
    Assertions.assertEquals(segment2.getInterval(), timelineHolder.getInterval());
    Assertions.assertEquals(segment2.getVersion(), timelineHolder.getVersion());

    PartitionHolder<ServerSelector> partitionHolder = timelineHolder.getObject();
    Assertions.assertTrue(partitionHolder.isComplete());
    Assertions.assertEquals(1, Iterables.size(partitionHolder));

    ServerSelector selector = (partitionHolder.iterator().next()).getObject();
    Assertions.assertFalse(selector.isEmpty());
    Assertions.assertEquals(segment2, selector.getSegment());

    // Verify that the ServerSelector always picks the Historical server
    for (int i = 0; i < 5; ++i) {
      Assertions.assertEquals(historicalServer, selector.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    }
    Assertions.assertEquals(Collections.singletonList(historicalServer.getMetadata()), selector.getCandidates(2, CloneQueryMode.EXCLUDECLONES));
  }

  @Test
  public void testIgnoredTiers() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(4);
    segmentRemovedLatch = new CountDownLatch(0);

    // Setup a Broker that does not watch Tier 1
    final String tier1 = "tier1";
    final String tier2 = "tier2";
    setupViews(null, Sets.newHashSet(tier1), false);

    // Historical Tier 1 has segments 1 and 2, Tier 2 has segments 2 and 3
    final DruidServer server11 = setupHistoricalServer(tier1, "localhost:1", 1);
    final DruidServer server21 = setupHistoricalServer(tier2, "localhost:2", 1);

    final DataSegment segment1 = dataSegmentWithIntervalAndVersion("2020-01-01/P1D", "v1");
    baseView.addSegment(server11, segment1);

    final DataSegment segment2 = dataSegmentWithIntervalAndVersion("2020-01-02/P1D", "v1");
    baseView.addSegment(server11, segment2);
    baseView.addSegment(server21, segment2);

    final DataSegment segment3 = dataSegmentWithIntervalAndVersion("2020-01-03/P1D", "v1");
    baseView.addSegment(server21, segment3);

    // Wait for the segments to be added
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    // Get the timeline for the datasource
    TimelineLookup<String, ServerSelector> timeline = brokerServerView.getTimeline(
        new TableDataSource(segment1.getDataSource())
    ).get();

    // Verify that the timeline has no entry for the interval of segment 1
    Assertions.assertTrue(timeline.lookup(segment1.getInterval()).isEmpty());

    // Verify that there is one entry for the interval of segment 2
    List<TimelineObjectHolder<String, ServerSelector>> timelineHolders =
        timeline.lookup(segment2.getInterval());
    Assertions.assertEquals(1, timelineHolders.size());

    TimelineObjectHolder<String, ServerSelector> timelineHolder = timelineHolders.get(0);
    Assertions.assertEquals(segment2.getInterval(), timelineHolder.getInterval());
    Assertions.assertEquals(segment2.getVersion(), timelineHolder.getVersion());

    PartitionHolder<ServerSelector> partitionHolder = timelineHolder.getObject();
    Assertions.assertTrue(partitionHolder.isComplete());
    Assertions.assertEquals(1, Iterables.size(partitionHolder));

    ServerSelector selector = (partitionHolder.iterator().next()).getObject();
    Assertions.assertFalse(selector.isEmpty());
    Assertions.assertEquals(segment2, selector.getSegment());

    // Verify that the ServerSelector always picks Tier 1
    for (int i = 0; i < 5; ++i) {
      Assertions.assertEquals(server21, selector.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    }
    Assertions.assertEquals(Collections.singletonList(server21.getMetadata()), selector.getCandidates(2, CloneQueryMode.EXCLUDECLONES));
  }

  @Test
  public void testInvalidWatchedTiersConfig()
  {
    Assertions.assertThrows(ISE.class, () -> {
      // Verify that specifying both ignoredTiers and watchedTiers fails startup
      final String tier1 = "tier1";
      final String tier2 = "tier2";
      setupViews(Sets.newHashSet(tier2), Sets.newHashSet(tier1), true);
    });
  }

  @Test
  public void testEmptyWatchedTiersConfig()
  {
    Assertions.assertThrows(ISE.class, () ->
      setupViews(Collections.emptySet(), null, true));
  }

  @Test
  public void testEmptyIgnoredTiersConfig()
  {
    Assertions.assertThrows(ISE.class, () ->
      setupViews(null, Collections.emptySet(), true));
  }

  @Test
  public void testFailRequestsOfRemovedServerAfterWithMonthsOrYearsConfig()
  {
    Assertions.assertThrows(ISE.class, () -> setupViewsFailingRemovedServerRequests(Period.months(1)));
    Assertions.assertThrows(ISE.class, () -> setupViewsFailingRemovedServerRequests(Period.years(1)));
  }

  @Test
  public void testDifferentTierStrategiesForHistoricalAndRealtimeServers() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    segmentAddedLatch = new CountDownLatch(7);
    segmentRemovedLatch = new CountDownLatch(0);

    // Setup a Broker with LowestPriority strategy for historicals and HighestPriority for realtime
    setupViews(
        new LowestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
        new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy())
    );

    // Setup multiple historicals with different priorities and realtime servers
    final DruidServer historicalLowPriority = setupHistoricalServer("tier1", "historical-low:1", 0);
    final DruidServer historicalHighPriority = setupHistoricalServer("tier1", "historical-high:2", 10);
    final DruidServer realtimeLowPriority = setupDruidServer(ServerType.INDEXER_EXECUTOR, null, "realtime-low:3", 0);
    final DruidServer realtimeHighPriority = setupDruidServer(ServerType.INDEXER_EXECUTOR, null, "realtime-high:4", 10);

    // Segment 1: only on historicals with different priorities
    final DataSegment segment1 = dataSegmentWithIntervalAndVersion("2020-01-01/P1D", "v1");
    baseView.addSegment(historicalLowPriority, segment1);
    baseView.addSegment(historicalHighPriority, segment1);

    // Segment 2: only on realtime with different priorities
    final DataSegment segment2 = dataSegmentWithIntervalAndVersion("2020-01-02/P1D", "v1");
    baseView.addSegment(realtimeLowPriority, segment2);
    baseView.addSegment(realtimeHighPriority, segment2);

    // Segment 3: on both historical and realtime, but pick should prefer historical
    final DataSegment segment3 = dataSegmentWithIntervalAndVersion("2020-01-03/P1D", "v1");
    baseView.addSegment(historicalHighPriority, segment3);
    baseView.addSegment(realtimeLowPriority, segment3);
    baseView.addSegment(realtimeHighPriority, segment3);

    // Wait for the segments to be added
    Assertions.assertTrue(awaitLatch(segmentViewInitLatch));
    Assertions.assertTrue(awaitLatch(segmentAddedLatch));

    // Get the timeline for the datasource
    TimelineLookup<String, ServerSelector> timeline = brokerServerView.getTimeline(
        new TableDataSource(segment1.getDataSource())
    ).get();

    // Test segment 1: should pick the lowest priority historical (priority 0)
    List<TimelineObjectHolder<String, ServerSelector>> holders1 = timeline.lookup(segment1.getInterval());
    Assertions.assertEquals(1, holders1.size());
    ServerSelector selector1 = holders1.get(0).getObject().iterator().next().getObject();
    Assertions.assertEquals(segment1, selector1.getSegment());

    // Historical LowestPriorityTierSelectorStrategy should pick the historical servers low and high in order
    Assertions.assertEquals(historicalLowPriority, selector1.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    Assertions.assertEquals(List.of(historicalLowPriority.getMetadata()), selector1.getCandidates(1, CloneQueryMode.EXCLUDECLONES));
    Assertions.assertEquals(List.of(historicalLowPriority.getMetadata(), historicalHighPriority.getMetadata()), selector1.getAllServers(CloneQueryMode.EXCLUDECLONES));

    // Test segment 2: should pick the highest priority realtime (priority 10)
    List<TimelineObjectHolder<String, ServerSelector>> holders2 = timeline.lookup(segment2.getInterval());
    Assertions.assertEquals(1, holders2.size());
    ServerSelector selector2 = holders2.get(0).getObject().iterator().next().getObject();
    Assertions.assertEquals(segment2, selector2.getSegment());

    // Realtime HighestPriorityTierSelectorStrategy for realtime should pick the realtime servers high and low in order
    Assertions.assertEquals(realtimeHighPriority, selector2.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    Assertions.assertEquals(List.of(realtimeHighPriority.getMetadata()), selector2.getCandidates(1, CloneQueryMode.EXCLUDECLONES));
    Assertions.assertEquals(List.of(realtimeHighPriority.getMetadata(), realtimeLowPriority.getMetadata()), selector2.getAllServers(CloneQueryMode.EXCLUDECLONES));

    // Test segment 3: when both historical and realtime exist, historical is preferred
    // and should pick based on historical strategy (lowest priority = 10)
    List<TimelineObjectHolder<String, ServerSelector>> holders3 = timeline.lookup(segment3.getInterval());
    Assertions.assertEquals(1, holders3.size());
    ServerSelector selector3 = holders3.get(0).getObject().iterator().next().getObject();
    Assertions.assertEquals(segment3, selector3.getSegment());

    // Should prefer historical over realtime servers and in order
    Assertions.assertEquals(historicalHighPriority, selector3.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
    Assertions.assertEquals(List.of(historicalHighPriority.getMetadata()), selector3.getCandidates(1, CloneQueryMode.EXCLUDECLONES));
    Assertions.assertEquals(
        List.of(historicalHighPriority.getMetadata(), realtimeHighPriority.getMetadata(), realtimeLowPriority.getMetadata()),
        selector3.getAllServers(CloneQueryMode.EXCLUDECLONES)
    );
  }

  @Test
  public void testOpenRequestToRemovedServerFails() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    serverAddedLatch = new CountDownLatch(1);
    serverRemovedLatch = new CountDownLatch(1);
    final ExecutorService consumer = Execs.singleThreaded("removed-server-consumer");
    try (SilentPeerHttpClient httpClient = new SilentPeerHttpClient()) {
      setupViews(
          new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
          new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
          new DefaultObjectMapper().readValue(
              "{\"failRequestsOfRemovedServerAfter\":\"PT0.2S\"}",
              BrokerSegmentWatcherConfig.class
          ),
          new DirectDruidClientFactory(
              new NoopServiceEmitter(),
              conglomerateRule.getConglomerate(),
              QueryRunnerTestHelper.NOOP_QUERYWATCHER,
              new DefaultObjectMapper(),
              httpClient,
              new RuntimeInfo()
          ),
          ScheduledExecutors::fixed
      );
      final DruidServer druidServer = setupHistoricalServer("default_tier", "localhost:1234", 0);
      Assertions.assertTrue(awaitLatch(serverAddedLatch));
      final QueryRunner runner = brokerServerView.getQueryRunner(druidServer);
      final QueryPlus queryPlus = QueryPlus.wrap(
          Druids.newTimeBoundaryQueryBuilder()
                .dataSource("test")
                .context(
                    QueryContext.ofMap(
                        QueryContextParameters.QUERY_FAIL_TIME,
                        System.currentTimeMillis() + QUERY_TIMEOUT_MILLIS
                    )
                )
                .randomQueryId()
                .build()
      );
      final Sequence results = runner.run(queryPlus, DirectDruidClient.makeResponseContextForQuery());
      final Future<List> result = consumer.submit(() -> results.toList());
      Assertions.assertThrows(
          TimeoutException.class,
          () -> result.get(500, TimeUnit.MILLISECONDS),
          "The request must wait while the server is in the view"
      );

      baseView.removeServer(druidServer);
      Assertions.assertTrue(awaitLatch(serverRemovedLatch));

      Assertions.assertThrows(
          ExecutionException.class,
          () -> result.get(REMOVED_SERVER_FAILURE_SECONDS, TimeUnit.SECONDS),
          "The open request to the removed server still waits"
      );
    }
    finally {
      consumer.shutdownNow();
    }
  }

  /**
   * Creates a DruidServer of type HISTORICAL and adds it to the test inventory view.
   */
  private DruidServer setupHistoricalServer(String tier, String name, int priority)
  {
    return setupDruidServer(ServerType.HISTORICAL, tier, name, priority);
  }

  /**
   * Creates a DruidServer of the specified type and adds it to the test inventory view.
   */
  private DruidServer setupDruidServer(ServerType serverType, String tier, String name, int priority)
  {
    final DruidServer druidServer = new DruidServer(
        name,
        name,
        null,
        1000000,
        null,
        serverType,
        tier,
        priority
    );
    baseView.addServer(druidServer);
    return druidServer;
  }

  private boolean awaitLatch(CountDownLatch latch) throws InterruptedException
  {
    return latch.await(AWAIT_SECONDS, TimeUnit.SECONDS);
  }

  private Pair<Interval, Pair<String, Pair<DruidServer, DataSegment>>> createExpected(
      String intervalStr,
      String version,
      DruidServer druidServer,
      DataSegment segment
  )
  {
    return Pair.of(Intervals.of(intervalStr), Pair.of(version, Pair.of(druidServer, segment)));
  }

  private void assertValues(
      List<Pair<Interval, Pair<String, Pair<DruidServer, DataSegment>>>> expected, List<TimelineObjectHolder> actual
  )
  {
    Assertions.assertEquals(expected.size(), actual.size());

    for (int i = 0; i < expected.size(); ++i) {
      Pair<Interval, Pair<String, Pair<DruidServer, DataSegment>>> expectedPair = expected.get(i);
      TimelineObjectHolder<String, ServerSelector> actualTimelineObjectHolder = actual.get(i);

      Assertions.assertEquals(expectedPair.lhs, actualTimelineObjectHolder.getInterval());
      Assertions.assertEquals(expectedPair.rhs.lhs, actualTimelineObjectHolder.getVersion());

      PartitionHolder<ServerSelector> actualPartitionHolder = actualTimelineObjectHolder.getObject();
      Assertions.assertTrue(actualPartitionHolder.isComplete());
      Assertions.assertEquals(1, Iterables.size(actualPartitionHolder));

      ServerSelector selector = ((SingleElementPartitionChunk<ServerSelector>) actualPartitionHolder.iterator()
                                                                                                    .next()).getObject();
      Assertions.assertFalse(selector.isEmpty());
      Assertions.assertEquals(expectedPair.rhs.rhs.lhs, selector.pick(null, CloneQueryMode.EXCLUDECLONES).getServer());
      Assertions.assertEquals(expectedPair.rhs.rhs.rhs, selector.getSegment());
    }
  }

  @Test
  public void testRemovedServerFailsItsRequestsAfterGrace() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    serverAddedLatch = new CountDownLatch(1);
    serverRemovedLatch = new CountDownLatch(1);
    setupViewsFailingRemovedServerRequests(Period.seconds(60));

    final DruidServer druidServer = setupHistoricalServer("default_tier", "localhost:1234", 0);
    Assertions.assertTrue(awaitLatch(serverAddedLatch));
    baseView.removeServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverRemovedLatch));

    Assertions.assertEquals(1, recordingClients.size());
    Assertions.assertTrue(removedServerTasks.hasPendingTasks());
    Assertions.assertEquals(Collections.singletonList(60_000L), removedServerDelaysMillis);
    Assertions.assertEquals(0, recordingClients.get(0).getFailCount());

    removedServerTasks.finishAllPendingTasks();

    Assertions.assertEquals(1, recordingClients.get(0).getFailCount());
  }

  @Test
  public void testRemovedServerThatReturnsWithinGraceKeepsItsRequests() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    serverAddedLatch = new CountDownLatch(1);
    serverRemovedLatch = new CountDownLatch(1);
    setupViewsFailingRemovedServerRequests(Period.seconds(60));

    final DruidServer druidServer = setupHistoricalServer("default_tier", "localhost:1234", 0);
    Assertions.assertTrue(awaitLatch(serverAddedLatch));
    baseView.removeServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverRemovedLatch));
    serverAddedLatch = new CountDownLatch(1);
    baseView.addServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverAddedLatch));

    Assertions.assertEquals(2, recordingClients.size());
    Assertions.assertTrue(removedServerTasks.hasPendingTasks());

    Assertions.assertEquals(1, removedServerTasks.finishNextPendingTask());

    Assertions.assertFalse(removedServerTasks.hasPendingTasks(), "A client without open requests needs no check");
    Assertions.assertEquals(0, recordingClients.get(0).getFailCount());
    Assertions.assertEquals(0, recordingClients.get(1).getFailCount());
  }

  @Test
  public void testReplacedClientFailsItsRequestsWhenServerIsRemovedAgain() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    serverAddedLatch = new CountDownLatch(1);
    serverRemovedLatch = new CountDownLatch(1);
    setupViewsFailingRemovedServerRequests(Period.seconds(60));

    final DruidServer druidServer = setupHistoricalServer("default_tier", "localhost:1234", 0);
    Assertions.assertTrue(awaitLatch(serverAddedLatch));
    recordingClients.get(0).setOpenRequests(true);
    baseView.removeServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverRemovedLatch));
    serverAddedLatch = new CountDownLatch(1);
    baseView.addServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverAddedLatch));

    Assertions.assertEquals(1, removedServerTasks.finishNextPendingTask());

    Assertions.assertEquals(0, recordingClients.get(0).getFailCount());
    Assertions.assertTrue(removedServerTasks.hasPendingTasks(), "A client with open requests needs another check");
    Assertions.assertEquals(Arrays.asList(60_000L, 60_000L), removedServerDelaysMillis);

    serverRemovedLatch = new CountDownLatch(1);
    baseView.removeServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverRemovedLatch));
    removedServerTasks.finishAllPendingTasks();

    Assertions.assertEquals(1, recordingClients.get(0).getFailCount());
    Assertions.assertEquals(1, recordingClients.get(1).getFailCount());
  }

  @Test
  public void testRemovedServerKeepsItsRequestsWhenGraceIsOff() throws Exception
  {
    segmentViewInitLatch = new CountDownLatch(1);
    serverAddedLatch = new CountDownLatch(1);
    serverRemovedLatch = new CountDownLatch(1);
    setupViewsFailingRemovedServerRequests(Period.ZERO);

    final DruidServer druidServer = setupHistoricalServer("default_tier", "localhost:1234", 0);
    Assertions.assertTrue(awaitLatch(serverAddedLatch));
    baseView.removeServer(druidServer);
    Assertions.assertTrue(awaitLatch(serverRemovedLatch));

    Assertions.assertFalse(removedServerTasks.hasPendingTasks());
    Assertions.assertEquals(0, recordingClients.get(0).getFailCount());
  }

  private void setupViewsFailingRemovedServerRequests(Period failAfter) throws InterruptedException
  {
    removedServerTasks = new BlockingExecutorService("BrokerServerViewTest-removedServer");
    setupViews(
        new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
        new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
        new BrokerSegmentWatcherConfig()
        {
          @Override
          public Period getFailRequestsOfRemovedServerAfter()
          {
            return failAfter;
          }
        },
        server -> {
          final RecordingDirectDruidClient client = new RecordingDirectDruidClient(server, getSmileMapper());
          recordingClients.add(client);
          return new QueryableDruidServer(server, client);
        },
        (corePoolSize, nameFormat) -> new WrappingScheduledExecutorService(nameFormat, removedServerTasks, false)
        {
          @Override
          public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit)
          {
            removedServerDelaysMillis.add(unit.toMillis(delay));
            return super.schedule(command, delay, unit);
          }
        }
    );
  }

  private void setupViews() throws InterruptedException
  {
    setupViews(null, null, true);
  }

  private void setupViews(TierSelectorStrategy historicalStrategy, TierSelectorStrategy realtimeStrategy) throws InterruptedException
  {
    setupViews(historicalStrategy, realtimeStrategy, new BrokerSegmentWatcherConfig());
  }

  private void setupViews(Set<String> watchedTiers, Set<String> ignoredTiers, boolean watchRealtimeTasks) throws InterruptedException
  {
    setupViews(
        new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
        new HighestPriorityTierSelectorStrategy(new RandomServerSelectorStrategy()),
        new BrokerSegmentWatcherConfig()
        {
          @Override
          public Set<String> getWatchedTiers()
          {
            return watchedTiers;
          }

          @Override
          public boolean isWatchRealtimeTasks()
          {
            return watchRealtimeTasks;
          }

          @Override
          public Set<String> getIgnoredTiers()
          {
            return ignoredTiers;
          }
        }
    );
  }

  private void setupViews(TierSelectorStrategy historicalStrategy, TierSelectorStrategy realtimeStrategy, BrokerSegmentWatcherConfig brokerSegmentWatcherConfig)
      throws InterruptedException
  {
    setupViews(
        historicalStrategy,
        realtimeStrategy,
        brokerSegmentWatcherConfig,
        new DirectDruidClientFactory(
            new NoopServiceEmitter(),
            EasyMock.createMock(QueryRunnerFactoryConglomerate.class),
            EasyMock.createMock(QueryWatcher.class),
            getSmileMapper(),
            EasyMock.createMock(HttpClient.class),
            new RuntimeInfo()
        ),
        ScheduledExecutors::fixed
    );
  }

  private void setupViews(
      TierSelectorStrategy historicalStrategy,
      TierSelectorStrategy realtimeStrategy,
      BrokerSegmentWatcherConfig brokerSegmentWatcherConfig,
      QueryableDruidServer.Maker druidClientMaker,
      ScheduledExecutorFactory removedServerExecutorFactory
  )
      throws InterruptedException
  {
    baseView = new TestServerInventoryView()
    {
      @Override
      public void registerServerCallback(Executor exec, ServerCallback callback)
      {
        super.registerServerCallback(
            exec,
            new ServerCallback() {
              @Override
              public CallbackAction serverAdded(DruidServer server)
              {
                final CallbackAction res = callback.serverAdded(server);
                if (serverAddedLatch != null) {
                  serverAddedLatch.countDown();
                }
                return res;
              }

              @Override
              public CallbackAction serverRemoved(DruidServer server)
              {
                final CallbackAction res = callback.serverRemoved(server);
                if (serverRemovedLatch != null) {
                  serverRemovedLatch.countDown();
                }
                return res;
              }
            }
        );
      }

      @Override
      public void registerSegmentCallback(Executor exec, final SegmentCallback callback)
      {
        super.registerSegmentCallback(
            exec,
            new SegmentCallback()
            {
              @Override
              public CallbackAction segmentAdded(DruidServerMetadata server, DataSegment segment)
              {
                CallbackAction res = callback.segmentAdded(server, segment);
                segmentAddedLatch.countDown();
                return res;
              }

              @Override
              public CallbackAction segmentRemoved(DruidServerMetadata server, DataSegment segment)
              {
                CallbackAction res = callback.segmentRemoved(server, segment);
                segmentRemovedLatch.countDown();
                return res;
              }

              @Override
              public CallbackAction segmentViewInitialized()
              {
                CallbackAction res = callback.segmentViewInitialized();
                segmentViewInitLatch.countDown();
                return res;
              }

              @Override
              public CallbackAction segmentSchemasAnnounced(SegmentSchemas segmentSchemas)
              {
                return CallbackAction.CONTINUE;
              }
            }
        );
      }
    };

    brokerServerView = new BrokerServerView(
        druidClientMaker,
        baseView,
        historicalStrategy,
        realtimeStrategy,
        new NoopServiceEmitter(),
        brokerSegmentWatcherConfig,
        brokerViewOfCoordinatorConfig,
        removedServerExecutorFactory
    );

    baseView.start();
    baseView.markInventoryInitialized();
    brokerServerView.start();
  }

  private DataSegment dataSegmentWithIntervalAndVersion(String intervalStr, String version)
  {
    return DataSegment.builder(SegmentId.of("test_broker_server_view", Intervals.of(intervalStr), version, 0))
                      .loadSpec(
                          ImmutableMap.of(
                              "type",
                              "local",
                              "path",
                              "somewhere"
                          )
                      )
                      .dimensions(ImmutableList.of())
                      .metrics(ImmutableList.of())
                      .shardSpec(NoneShardSpec.instance())
                      .binaryVersion(9)
                      .size(0)
                      .build();
  }

  public ObjectMapper getSmileMapper()
  {
    final SmileFactory smileFactory = new SmileFactory();
    smileFactory.configure(SmileGenerator.Feature.ENCODE_BINARY_AS_7BIT, false);
    smileFactory.delegateToTextual(true);
    final ObjectMapper retVal = new DefaultObjectMapper(smileFactory, "broker");
    retVal.getFactory().setCodec(retVal);
    return retVal;
  }

  private static class RecordingDirectDruidClient extends DirectDruidClient<Object>
  {
    private int failCount;
    private boolean openRequests;

    RecordingDirectDruidClient(DruidServer server, ObjectMapper smileMapper)
    {
      super(null, null, smileMapper, null, server.getScheme(), server.getHost(), new NoopServiceEmitter(), null);
    }

    int getFailCount()
    {
      return failCount;
    }

    void setOpenRequests(boolean openRequests)
    {
      this.openRequests = openRequests;
    }

    @Override
    public boolean hasOpenRequests()
    {
      return openRequests;
    }

    @Override
    public int failOpenRequests(String reason)
    {
      failCount++;
      return 1;
    }
  }

  @AfterEach
  public void tearDown()
  {
    if (baseView != null) {
      baseView.stop();
    }
  }
}
