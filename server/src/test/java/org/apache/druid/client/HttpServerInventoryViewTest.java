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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import org.apache.druid.discovery.DataNodeService;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.LookupNodeService;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.AlertEvent;
import org.apache.druid.java.util.http.client.AbstractHttpClient;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.realtime.appenderator.SegmentSchemas;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.coordination.ChangeRequestHistory;
import org.apache.druid.server.coordination.ChangeRequestsSnapshot;
import org.apache.druid.server.coordination.DataSegmentChangeRequest;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.SegmentChangeRequestDrop;
import org.apache.druid.server.coordination.SegmentChangeRequestLoad;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.server.coordinator.simulate.BlockingExecutorService;
import org.apache.druid.server.coordinator.simulate.WrappingScheduledExecutorService;
import org.apache.druid.server.http.SegmentListerResource;
import org.apache.druid.server.http.SegmentListerResource.BloomFilterRequest;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.easymock.EasyMock;
import org.joda.time.Duration;
import org.joda.time.Period;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public class HttpServerInventoryViewTest
{
  private static final ObjectMapper MAPPER = TestHelper.makeJsonMapper();
  private static final TypeReference<ChangeRequestsSnapshot<DataSegmentChangeRequest>>
      TYPE_REF = HttpServerInventoryView.SEGMENT_LIST_RESP_TYPE_REF;

  private static final String EXEC_NAME_PREFIX = "InventoryViewTest";

  private static final String METRIC_SUCCESS = "serverview/sync/healthy";
  private static final String METRIC_UNSTABLE_TIME = "serverview/sync/unstableTime";

  private StubServiceEmitter serviceEmitter;

  private HttpServerInventoryView httpServerInventoryView;
  private TestChangeRequestHttpClient<ChangeRequestsSnapshot<DataSegmentChangeRequest>> httpClient;
  private TestExecutorFactory execHelper;

  private TestDruidNodeDiscovery druidNodeDiscovery;
  private DruidNodeDiscoveryProvider druidNodeDiscoveryProvider;

  private Map<DruidServerMetadata, Set<DataSegment>> segmentsAddedToView;
  private Map<DruidServerMetadata, Set<DataSegment>> segmentsRemovedFromView;
  private Set<DruidServerMetadata> addedServers;
  private Set<DruidServerMetadata> removedServers;

  private AtomicBoolean inventoryInitialized;

  @BeforeEach
  public void setup()
  {
    serviceEmitter = new StubServiceEmitter("test", "localhost");
    EmittingLogger.registerEmitter(serviceEmitter);

    druidNodeDiscovery = new TestDruidNodeDiscovery();
    druidNodeDiscoveryProvider = EasyMock.createMock(DruidNodeDiscoveryProvider.class);
    EasyMock.expect(druidNodeDiscoveryProvider.getForService(DataNodeService.DISCOVERY_SERVICE_KEY))
            .andReturn(druidNodeDiscovery);
    EasyMock.replay(druidNodeDiscoveryProvider);

    httpClient = new TestChangeRequestHttpClient<>(TYPE_REF, MAPPER);
    execHelper = new TestExecutorFactory();
    inventoryInitialized = new AtomicBoolean(false);

    segmentsAddedToView = new HashMap<>();
    segmentsRemovedFromView = new HashMap<>();
    addedServers = new HashSet<>();
    removedServers = new HashSet<>();

    createInventoryView(
        new HttpServerInventoryViewConfig(null, null, null, null)
    );
  }

  @AfterEach
  public void tearDown()
  {
    EasyMock.verify(druidNodeDiscoveryProvider);
    if (httpServerInventoryView != null && httpServerInventoryView.isStarted()) {
      httpServerInventoryView.stop();
    }
  }

  @Test
  public void testInitHappensAfterNodeViewInit()
  {
    httpServerInventoryView.start();
    Assertions.assertTrue(httpServerInventoryView.isStarted());
    Assertions.assertFalse(inventoryInitialized.get());

    druidNodeDiscovery.markNodeViewInitialized();
    Assertions.assertFalse(inventoryInitialized.get());

    execHelper.finishInventoryInitialization();
    Assertions.assertTrue(inventoryInitialized.get());

    httpServerInventoryView.stop();
  }

  @Test
  public void testStopShutsDownExecutors()
  {
    httpServerInventoryView.start();
    Assertions.assertFalse(execHelper.syncExecutor.isShutdown());

    httpServerInventoryView.stop();
    Assertions.assertTrue(execHelper.syncExecutor.isShutdown());
  }

  @Test
  public void testAddNodeStartsSync()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode druidNode = druidNodeDiscovery
        .addNodeAndNotifyListeners("localhost");
    final DruidServer server = druidNode.toDruidServer();

    Collection<DruidServer> inventory = httpServerInventoryView.getInventory();
    Assertions.assertEquals(1, inventory.size());
    Assertions.assertTrue(inventory.contains(server));
    Assertions.assertTrue(addedServers.contains(server.getMetadata()));

    execHelper.emitMetrics();
    serviceEmitter.verifyValue(METRIC_SUCCESS, 1);
    serviceEmitter.verifyNotEmitted(METRIC_UNSTABLE_TIME);

    DataSegment segment = CreateDataSegments.ofDatasource("wiki").eachOfSizeInMb(500).get(0);
    httpClient.completeNextRequestWith(
        snapshotOf(new SegmentChangeRequestLoad(segment))
    );
    execHelper.sendSyncRequestAndHandleResponse();

    DruidServer inventoryValue = httpServerInventoryView.getInventoryValue(server.getName());
    Assertions.assertNotNull(inventoryValue);
    Assertions.assertEquals(1, inventoryValue.getTotalSegments());
    Assertions.assertNotNull(inventoryValue.getSegment(segment.getId()));

    httpServerInventoryView.stop();
  }

  @Test
  public void testRemoveNodeStopsSync()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode druidNode = druidNodeDiscovery
        .addNodeAndNotifyListeners("localhost");
    final DruidServer server = druidNode.toDruidServer();

    druidNodeDiscovery.removeNodesAndNotifyListeners(druidNode);

    Assertions.assertNull(httpServerInventoryView.getInventoryValue(server.getName()));

    execHelper.emitMetrics();
    serviceEmitter.verifyNotEmitted(METRIC_SUCCESS);
    serviceEmitter.verifyNotEmitted(METRIC_UNSTABLE_TIME);

    httpServerInventoryView.stop();
  }

  @Test
  public void testAddNodeTriggersServerAddedCallback()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode druidNode = druidNodeDiscovery
        .addNodeAndNotifyListeners("localhost");
    final DruidServer server = druidNode.toDruidServer();

    Assertions.assertTrue(addedServers.contains(server.getMetadata()));

    httpServerInventoryView.stop();
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testSyncSegmentLoadAndDrop()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode druidNode = druidNodeDiscovery
        .addNodeAndNotifyListeners("localhost");
    final DruidServer server = druidNode.toDruidServer();

    Assertions.assertTrue(addedServers.contains(server.getMetadata()));

    final DataSegment[] segments =
        CreateDataSegments.ofDatasource("wiki")
                          .forIntervals(4, Granularities.DAY)
                          .eachOfSizeInMb(500)
                          .toArray(new DataSegment[0]);

    // Request 1: Load S1
    httpClient.completeNextRequestWith(
        snapshotOf(new SegmentChangeRequestLoad(segments[0]))
    );
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertTrue(isAddedToView(server, segments[0]));

    // Request 2: Drop S1, Load S2, S3
    resetForNextSyncRequest();
    httpClient.completeNextRequestWith(
        snapshotOf(
            new SegmentChangeRequestDrop(segments[0]),
            new SegmentChangeRequestLoad(segments[1]),
            new SegmentChangeRequestLoad(segments[2])
        )
    );
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertTrue(isRemovedFromView(server, segments[0]));
    Assertions.assertTrue(isAddedToView(server, segments[1]));
    Assertions.assertTrue(isAddedToView(server, segments[2]));

    // Request 3: reset the counter
    resetForNextSyncRequest();
    httpClient.completeNextRequestWith(
        new ChangeRequestsSnapshot<>(
            true,
            "Server requested reset",
            ChangeRequestHistory.Counter.ZERO,
            Collections.emptyList()
        )
    );
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertTrue(segmentsAddedToView.isEmpty());
    Assertions.assertTrue(segmentsRemovedFromView.isEmpty());

    // Request 4: Load S3, S4
    resetForNextSyncRequest();
    httpClient.completeNextRequestWith(
        snapshotOf(
            new SegmentChangeRequestLoad(segments[2]),
            new SegmentChangeRequestLoad(segments[3])
        )
    );
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertTrue(isRemovedFromView(server, segments[1]));
    Assertions.assertTrue(isAddedToView(server, segments[3]));

    DruidServer inventoryValue = httpServerInventoryView.getInventoryValue(server.getName());
    Assertions.assertNotNull(inventoryValue);
    Assertions.assertEquals(2, inventoryValue.getTotalSegments());
    Assertions.assertNotNull(inventoryValue.getSegment(segments[2].getId()));
    Assertions.assertNotNull(inventoryValue.getSegment(segments[3].getId()));

    // Verify node removal
    druidNodeDiscovery.removeNodesAndNotifyListeners(druidNode);

    // test removal event with empty services
    druidNodeDiscovery.removeNodesAndNotifyListeners(
        new DiscoveryDruidNode(
            new DruidNode("service", "host", false, 8080, null, true, false),
            NodeRole.INDEXER,
            Collections.emptyMap()
        )
    );

    // test removal rogue node (announced a service as a DataNodeService but wasn't a DataNodeService at the key)
    druidNodeDiscovery.removeNodesAndNotifyListeners(
        new DiscoveryDruidNode(
            new DruidNode("service", "host", false, 8080, null, true, false),
            NodeRole.INDEXER,
            ImmutableMap.of(
                DataNodeService.DISCOVERY_SERVICE_KEY,
                new LookupNodeService("lookyloo")
            )
        )
    );

    Assertions.assertTrue(removedServers.contains(server.getMetadata()));
    Assertions.assertNull(httpServerInventoryView.getInventoryValue(server.getName()));

    httpServerInventoryView.stop();
  }

  @Test
  @Timeout(value = 30, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testBloomFetchIsBoundedAndBacksOffAfterEviction() throws Exception
  {
    final List<SettableFuture<BytesFullResponseHolder>> fetches = new ArrayList<>();
    final HttpClient bloomHttpClient = new AbstractHttpClient()
    {
      @Override
      @SuppressWarnings("unchecked")
      public <Intermediate, Final> ListenableFuture<Final> go(
          Request request,
          HttpResponseHandler<Intermediate, Final> handler,
          Duration timeout
      )
      {
        Assertions.assertEquals(HttpMethod.POST, request.getMethod());
        Assertions.assertEquals("/druid-internal/v1/segments/bloomFilters", request.getUrl().getPath());
        try {
          final List<BloomFilterRequest> requests =
              MAPPER.readValue(ByteBufUtil.getBytes(request.getContent()), new TypeReference<>() {});
          Assertions.assertEquals(1, requests.size());
        }
        catch (IOException e) {
          throw new AssertionError(e);
        }
        if (fetches.isEmpty()) {
          final var response = handler.handleResponse(
              new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK),
              null
          );
          final int summarySize = SegmentBloomFilter.MAX_SERIALIZED_BYTES;
          final int batchSize = SegmentListerResource.MAX_BLOOM_REQUEST_SEGMENTS;
          final var chunk = new DefaultHttpContent(Unpooled.buffer(summarySize).writeZero(summarySize));
          try {
            for (int i = 1; i <= batchSize; i++) {
              chunk.content().readerIndex(0);
              handler.handleChunk(response, chunk, i);
            }
            chunk.content().clear().writeZero(4096);
            Assertions.assertThrows(ISE.class, () -> handler.handleChunk(response, chunk, batchSize + 1));
            Assertions.assertEquals(0, chunk.content().readerIndex(), "oversized chunk must not be copied");
          }
          finally {
            chunk.release();
          }
        }
        final SettableFuture<BytesFullResponseHolder> fetch = SettableFuture.create();
        fetches.add(fetch);
        return (ListenableFuture<Final>) fetch;
      }
    };
    createInventoryView(new HttpServerInventoryViewConfig(null, null, null, 600L), bloomHttpClient);
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode node = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    final DruidServer server = httpServerInventoryView.getInventoryValue(node.toDruidServer().getName());
    final List<DataSegment> segments = CreateDataSegments.ofDatasource("wiki")
                                                        .forIntervals(3, Granularities.DAY)
                                                        .eachOfSizeInMb(500);
    final Map<String, SegmentBloomFilter> firstFilters =
        Map.of("deal_id", SegmentBloomFilter.fromValues("deal_id", List.of("deal-01"), 256));
    final Map<String, SegmentBloomFilter> secondFilters =
        Map.of("deal_id", SegmentBloomFilter.fromValues("deal_id", List.of("deal-02"), 256));
    final DataSegment first = segments.get(0).toBuilder()
                                      .bloomFilterFingerprint(SegmentBloomFilter.fingerprint(firstFilters))
                                      .build();
    final DataSegment second = segments.get(1).toBuilder()
                                       .bloomFilterFingerprint(SegmentBloomFilter.fingerprint(secondFilters))
                                       .build();
    final DataSegment sameSummary = segments.get(2).toBuilder()
                                            .bloomFilterFingerprint(first.getBloomFilterFingerprint())
                                            .build();

    httpClient.completeNextRequestWith(snapshotOf(new SegmentChangeRequestLoad(first), new SegmentChangeRequestLoad(second)));
    execHelper.sendSyncRequestAndHandleResponse();
    final DataSegment firstReplica = server.getSegment(first.getId());
    final DataSegment secondReplica = server.getSegment(second.getId());

    server.addDataSegment(sameSummary);
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(server, firstReplica));
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(server, sameSummary));
    execHelper.bloomExecutor.finishNextPendingTask();
    // Inventory can continue while the separate client is still waiting for the Bloom response.
    httpClient.completeNextRequestWith(snapshotOf());
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertEquals(1, fetches.size());

    final DiscoveryDruidNode backupNode = druidNodeDiscovery.addNodeAndNotifyListeners("backup");
    final DruidServer backup = httpServerInventoryView.getInventoryValue(backupNode.toDruidServer().getName());
    backup.addDataSegment(firstReplica);
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(backup, firstReplica));
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(server, secondReplica));

    fetches.get(0).set(bloomResponse(firstReplica, firstFilters));
    execHelper.bloomExecutor.finishNextPendingTasks(2);
    Assertions.assertEquals(2, fetches.size());
    Assertions.assertEquals(firstFilters, httpServerInventoryView.getSegmentBloomFilters(server, firstReplica));
    Assertions.assertEquals(firstFilters, httpServerInventoryView.getSegmentBloomFilters(backup, firstReplica));

    fetches.get(1).set(bloomResponse(secondReplica, secondFilters));
    execHelper.bloomExecutor.finishNextPendingTask();
    Assertions.assertEquals(secondFilters, httpServerInventoryView.getSegmentBloomFilters(server, secondReplica));
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(server, firstReplica));
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(backup, firstReplica));

    Assertions.assertEquals(0, execHelper.bloomExecutor.finishAllPendingTasks());
    Assertions.assertEquals(2, fetches.size());
  }

  @Test
  public void testWideQueryFetchesPastThePendingQueueLimit()
  {
    final Map<String, SegmentBloomFilter.Summaries> summaries = new HashMap<>();
    final Set<String> fetched = new HashSet<>();
    final HttpClient bloomHttpClient = new AbstractHttpClient()
    {
      @Override
      @SuppressWarnings("unchecked")
      public <Intermediate, Final> ListenableFuture<Final> go(
          Request request,
          HttpResponseHandler<Intermediate, Final> handler,
          Duration timeout
      )
      {
        if (fetched.isEmpty()) {
          Assertions.assertEquals("narrow", request.getUrl().getHost());
        }
        try {
          final List<BloomFilterRequest> requests =
              MAPPER.readValue(ByteBufUtil.getBytes(request.getContent()), new TypeReference<>() {});
          final Map<String, SegmentBloomFilter.Summaries> response = new HashMap<>();
          for (BloomFilterRequest item : requests) {
            Assertions.assertTrue(fetched.add(item.fingerprint()), "recent summaries should not be fetched twice");
            response.put(item.fingerprint(), summaries.get(item.fingerprint()));
          }
          return Futures.immediateFuture((Final) new BytesFullResponseHolder(
              new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK)
          ).addChunk(MAPPER.writeValueAsBytes(response)));
        }
        catch (IOException e) {
          throw new AssertionError(e);
        }
      }
    };
    createInventoryView(new HttpServerInventoryViewConfig(null, null, null, 600L), bloomHttpClient);
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode node = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    final DruidServer server = httpServerInventoryView.getInventoryValue(node.toDruidServer().getName());
    final DiscoveryDruidNode narrowNode = druidNodeDiscovery.addNodeAndNotifyListeners("narrow");
    final DruidServer narrowServer = httpServerInventoryView.getInventoryValue(narrowNode.toDruidServer().getName());
    final List<DataSegment> replicas = new ArrayList<>();
    for (DataSegment segment : CreateDataSegments.ofDatasource("wiki").forIntervals(1100, Granularities.DAY).eachOfSizeInMb(1)) {
      final String id = segment.getId().toString();
      final Map<String, SegmentBloomFilter> filters = Map.of(
          "deal_id",
          SegmentBloomFilter.fromValues("deal_id", List.of("first-" + id, "second-" + id), 256)
      );
      final String fingerprint = SegmentBloomFilter.fingerprint(filters);
      summaries.put(fingerprint, new SegmentBloomFilter.Summaries(filters));
      final DataSegment replica = segment.toBuilder().bloomFilterFingerprint(fingerprint).build();
      replicas.add(replica);
      server.addDataSegment(replica);
    }

    Assertions.assertEquals(replicas.size(), summaries.size(), "the fixture requires distinct fingerprints");
    final DataSegment narrowReplica = replicas.removeFirst();
    narrowServer.addDataSegment(narrowReplica);
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(narrowServer, narrowReplica));
    for (int pass = 0; pass < 2; pass++) {
      replicas.forEach(replica -> httpServerInventoryView.getSegmentBloomFilters(server, replica));
      execHelper.bloomExecutor.finishAllPendingTasks();
    }
    Assertions.assertEquals(summaries.keySet(), fetched);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testBloomFetchBacksOffFailedHistorical(boolean replaceHistorical) throws Exception
  {
    final List<String> hosts = new ArrayList<>();
    final List<SettableFuture<BytesFullResponseHolder>> fetches = new ArrayList<>();
    final HttpClient bloomHttpClient = new AbstractHttpClient()
    {
      @Override
      @SuppressWarnings("unchecked")
      public <Intermediate, Final> ListenableFuture<Final> go(
          Request request,
          HttpResponseHandler<Intermediate, Final> handler,
          Duration timeout
      )
      {
        hosts.add(request.getUrl().getHost());
        final SettableFuture<BytesFullResponseHolder> fetch = SettableFuture.create();
        fetches.add(fetch);
        return (ListenableFuture<Final>) fetch;
      }
    };
    createInventoryView(new HttpServerInventoryViewConfig(null, null, null, 1024L), bloomHttpClient);
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode slowNode = druidNodeDiscovery.addNodeAndNotifyListeners("slow");
    final DiscoveryDruidNode healthyNode = druidNodeDiscovery.addNodeAndNotifyListeners("healthy");
    final DruidServer slow = httpServerInventoryView.getInventoryValue(slowNode.toDruidServer().getName());
    final DruidServer healthy = httpServerInventoryView.getInventoryValue(healthyNode.toDruidServer().getName());
    final int batchSize = SegmentListerResource.MAX_BLOOM_REQUEST_SEGMENTS;
    final List<DataSegment> segments = CreateDataSegments.ofDatasource("wiki")
                                                        .forIntervals(batchSize + 3, Granularities.DAY)
                                                        .eachOfSizeInMb(1);
    final Map<String, SegmentBloomFilter> filters =
        Map.of("deal_id", SegmentBloomFilter.fromValues("deal_id", List.of("deal-01"), 256));
    final DataSegment healthyReplica = segments.get(batchSize + 2).toBuilder()
                                              .bloomFilterFingerprint(SegmentBloomFilter.fingerprint(filters))
                                              .build();
    healthy.addDataSegment(healthyReplica);
    for (int i = 0; i <= batchSize; i++) {
      final DataSegment replica = segments.get(i).toBuilder().bloomFilterFingerprint("summary-" + i).build();
      slow.addDataSegment(replica);
      Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(slow, replica));
    }
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(healthy, healthyReplica));

    execHelper.bloomExecutor.finishNextPendingTask();
    Assertions.assertEquals(List.of("slow"), hosts);
    if (replaceHistorical) {
      druidNodeDiscovery.removeNodesAndNotifyListeners(slowNode);
      final DiscoveryDruidNode replacementNode = druidNodeDiscovery.addNodeAndNotifyListeners("slow");
      final DruidServer replacement = httpServerInventoryView.getInventoryValue(replacementNode.toDruidServer().getName());
      // The replacement can request the exact summary that the old server was fetching.
      final DataSegment replica = segments.get(0).toBuilder().bloomFilterFingerprint("summary-0").build();
      replacement.addDataSegment(replica);
      Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(replacement, replica));
    }
    fetches.get(0).setException(new TimeoutException("Simulated read timeout"));
    execHelper.bloomExecutor.finishNextPendingTasks(2);
    Assertions.assertEquals(List.of("slow", "healthy"), hosts);

    final DataSegment anotherSlowReplica = segments.get(batchSize + 1).toBuilder()
                                                  .bloomFilterFingerprint("another-summary")
                                                  .build();
    slow.addDataSegment(anotherSlowReplica);
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(slow, anotherSlowReplica));
    fetches.get(1).set(bloomResponse(healthyReplica, filters));
    execHelper.bloomExecutor.finishAllPendingTasks();
    Assertions.assertEquals(filters, httpServerInventoryView.getSegmentBloomFilters(healthy, healthyReplica));
    Assertions.assertEquals(
        replaceHistorical ? List.of("slow", "healthy", "slow") : List.of("slow", "healthy"),
        hosts
    );
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testBloomFetchRetriesAlternateWhenSummaryIsMissing(boolean timeout) throws Exception
  {
    final List<String> hosts = new ArrayList<>();
    final SettableFuture<BytesFullResponseHolder> primaryResponse = SettableFuture.create();
    final SettableFuture<BytesFullResponseHolder> alternateResponse = SettableFuture.create();
    final HttpClient bloomHttpClient = new AbstractHttpClient()
    {
      @Override
      @SuppressWarnings("unchecked")
      public <Intermediate, Final> ListenableFuture<Final> go(
          Request request,
          HttpResponseHandler<Intermediate, Final> handler,
          Duration timeout
      )
      {
        final String host = request.getUrl().getHost();
        hosts.add(host);
        return (ListenableFuture<Final>) ("primary".equals(host) ? primaryResponse : alternateResponse);
      }
    };
    createInventoryView(new HttpServerInventoryViewConfig(null, null, null, 600L), bloomHttpClient);
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode primaryNode = druidNodeDiscovery.addNodeAndNotifyListeners("primary");
    final DiscoveryDruidNode alternateNode = druidNodeDiscovery.addNodeAndNotifyListeners("alternate");
    final DruidServer primary = httpServerInventoryView.getInventoryValue(primaryNode.toDruidServer().getName());
    final DruidServer alternate = httpServerInventoryView.getInventoryValue(alternateNode.toDruidServer().getName());
    final Map<String, SegmentBloomFilter> filters =
        Map.of("deal_id", SegmentBloomFilter.fromValues("deal_id", List.of("deal-01"), 256));
    final String fingerprint = SegmentBloomFilter.fingerprint(filters);
    final List<DataSegment> segments = CreateDataSegments.ofDatasource("wiki")
                                                        .forIntervals(2, Granularities.DAY)
                                                        .eachOfSizeInMb(1);
    final DataSegment first = segments.get(0).toBuilder().bloomFilterFingerprint(fingerprint).build();
    final DataSegment second = segments.get(1).toBuilder().bloomFilterFingerprint(fingerprint).build();
    primary.addDataSegment(first);
    alternate.addDataSegment(second);
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(primary, first));
    Assertions.assertNull(httpServerInventoryView.getSegmentBloomFilters(alternate, second));
    execHelper.bloomExecutor.finishAllPendingTasks();
    Assertions.assertEquals(List.of("primary"), hosts);

    if (timeout) {
      primaryResponse.setException(new TimeoutException("Simulated read timeout"));
    } else {
      primaryResponse.set(new BytesFullResponseHolder(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK))
                              .addChunk(MAPPER.writeValueAsBytes(Map.of())));
    }
    execHelper.bloomExecutor.finishAllPendingTasks();
    Assertions.assertEquals(List.of("primary", "alternate"), hosts);

    alternateResponse.set(bloomResponse(second, filters));
    execHelper.bloomExecutor.finishAllPendingTasks();
    Assertions.assertEquals(filters, httpServerInventoryView.getSegmentBloomFilters(alternate, second));
  }

  @Test
  public void testBloomReplicaDescriptorSharingOnRefresh() throws Exception
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode node = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    final DruidServer server = httpServerInventoryView.getInventoryValue(node.toDruidServer().getName());
    final DataSegment original = CreateDataSegments.ofDatasource("wiki").eachOfSizeInMb(1).getFirst();
    final DataSegment withBloom = original.toBuilder()
                                          .bloomFilterFingerprint("summary")
                                          .bloomFilterMaxInValues(Map.of("deal_id", 3))
                                          .build();
    final var announcement = SegmentChangeRequestLoad.forAnnouncement(withBloom);
    final DataSegment replica = MAPPER.readValue(
        MAPPER.writeValueAsBytes(announcement),
        SegmentChangeRequestLoad.class
    ).getSegment();
    final DataSegment shared = DataSegmentInterner.intern(replica);

    httpClient.completeNextRequestWith(snapshotOf(new SegmentChangeRequestLoad(original)));
    execHelper.sendSyncRequestAndHandleResponse();
    httpClient.completeNextRequestWith(snapshotOf(announcement));
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertSame(shared, server.getSegment(original.getId()));

    final DataSegment moved = withBloom.toBuilder()
                                       .loadSpec(Map.of("type", "local", "path", "/other"))
                                       .bloomFilterFingerprint("summary")
                                       .bloomFilterMaxInValues(withBloom.getBloomFilterMaxInValues())
                                       .build();
    httpClient.completeNextRequestWith(snapshotOf(SegmentChangeRequestLoad.forAnnouncement(moved)));
    execHelper.sendSyncRequestAndHandleResponse();
    Assertions.assertEquals(moved.getLoadSpec(), server.getSegment(original.getId()).getLoadSpec());
    Assertions.assertNotSame(
        shared,
        DataSegmentInterner.intern(withBloom.toBuilder().bloomFilterFingerprint("different-summary").build())
    );
    Assertions.assertNotSame(
        shared,
        DataSegmentInterner.intern(withBloom.toBuilder().bloomFilterMaxInValues(Map.of("deal_id", 2)).build())
    );
  }

  private static BytesFullResponseHolder bloomResponse(DataSegment segment, Map<String, SegmentBloomFilter> filters)
      throws Exception
  {
    return new BytesFullResponseHolder(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK))
        .addChunk(MAPPER.writeValueAsBytes(Map.of(
            segment.getBloomFilterFingerprint(),
            new SegmentBloomFilter.Summaries(filters)
        )));
  }

  @Test
  public void testSyncWhenRequestFailedToSend()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode druidNode = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    Assertions.assertTrue(addedServers.contains(druidNode.toDruidServer().getMetadata()));

    httpClient.failToSendNextRequestWith(new ISE("Could not send request to server"));
    execHelper.sendSyncRequest();

    serviceEmitter.flush();
    execHelper.emitMetrics();
    serviceEmitter.verifyValue(METRIC_SUCCESS, 0);

    httpServerInventoryView.stop();
  }

  @Test
  public void testSyncWhenErrorResponse()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    druidNodeDiscovery.addNodeAndNotifyListeners("localhost");

    httpClient.completeNextRequestWith(InvalidInput.exception("failure on server"));
    execHelper.sendSyncRequestAndHandleResponse();

    serviceEmitter.flush();
    execHelper.emitMetrics();
    serviceEmitter.verifyValue(METRIC_SUCCESS, 0);

    httpServerInventoryView.stop();
  }

  @Test
  public void testUnstableServerAlertsAfterTimeout()
  {
    // Create inventory with alert timeout as 0 ms
    createInventoryView(
        new HttpServerInventoryViewConfig(null, Period.millis(0), null, null)
    );

    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    final DiscoveryDruidNode druidNode = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    Assertions.assertTrue(addedServers.contains(druidNode.toDruidServer().getMetadata()));

    serviceEmitter.flush();
    httpClient.completeNextRequestWith(InvalidInput.exception("failure on server"));
    execHelper.sendSyncRequestAndHandleResponse();

    List<AlertEvent> alerts = serviceEmitter.getAlerts();
    Assertions.assertEquals(1, alerts.size());
    AlertEvent alert = alerts.get(0);
    Assertions.assertTrue(alert.getDescription().contains("Sync failed for server"));

    serviceEmitter.flush();
    execHelper.emitMetrics();
    serviceEmitter.verifyValue(METRIC_SUCCESS, 0);

    httpServerInventoryView.stop();
  }

  @Test
  @Timeout(value = 60_000, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testInitWaitsForServerToSync()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    final DiscoveryDruidNode druidNode = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    final DruidServer server = druidNode.toDruidServer();

    Assertions.assertTrue(addedServers.contains(server.getMetadata()));

    ExecutorService initExecutor = Execs.singleThreaded(EXEC_NAME_PREFIX + "-init");

    try {
      initExecutor.submit(() -> execHelper.finishInventoryInitialization());

      // Wait to ensure that init thread is in progress and waiting
      Thread.sleep(1000);
      Assertions.assertFalse(inventoryInitialized.get());

      // Finish sync of server
      httpClient.completeNextRequestWith(snapshotOf());
      execHelper.sendSyncRequestAndHandleResponse();

      // Wait for 10 seconds to ensure that init thread knows about server sync
      Thread.sleep(10_000);
      Assertions.assertTrue(inventoryInitialized.get());
    }
    catch (InterruptedException e) {
      throw new ISE(e, "Interrupted");
    }
    finally {
      initExecutor.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 60_000, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testInitDoesNotWaitForRemovedServerToSync()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    DiscoveryDruidNode node = druidNodeDiscovery.addNodeAndNotifyListeners("localhost");
    Assertions.assertTrue(addedServers.contains(node.toDruidServer().getMetadata()));

    ExecutorService initExecutor = Execs.singleThreaded(EXEC_NAME_PREFIX + "-init");

    try {
      initExecutor.submit(() -> execHelper.finishInventoryInitialization());

      // Wait to ensure that init thread is in progress and waiting
      Thread.sleep(1000);
      Assertions.assertFalse(inventoryInitialized.get());

      // Remove the node from discovery
      druidNodeDiscovery.removeNodesAndNotifyListeners(node);

      // Wait for 10 seconds to ensure that init thread knows about server removal
      Thread.sleep(10_000);
      Assertions.assertTrue(inventoryInitialized.get());
    }
    catch (InterruptedException e) {
      throw new ISE(e, "Interrupted");
    }
    finally {
      initExecutor.shutdownNow();
    }
  }

  @Test
  public void testStopStopsAllTrackedServersBeforeShuttingDownExecutor()
  {
    httpServerInventoryView.start();
    druidNodeDiscovery.markNodeViewInitialized();
    execHelper.finishInventoryInitialization();

    druidNodeDiscovery.addNodeAndNotifyListeners("localhost1");
    druidNodeDiscovery.addNodeAndNotifyListeners("localhost2");

    Assertions.assertEquals(2, httpServerInventoryView.getInventory().size());

    // Should not throw even though multiple server syncers are stopped individually
    // before the shared sync/monitoring executors are shut down.
    Assertions.assertDoesNotThrow(() -> httpServerInventoryView.stop());

    Assertions.assertTrue(execHelper.syncExecutor.isShutdown());
    Assertions.assertTrue(httpServerInventoryView.getInventory().isEmpty());
    // A server discovered after shutdown began must not start a new holder.
    druidNodeDiscovery.addNodeAndNotifyListeners("localhost3");
    Assertions.assertTrue(httpServerInventoryView.getInventory().isEmpty());
  }

  private void createInventoryView(HttpServerInventoryViewConfig config)
  {
    createInventoryView(config, null);
  }

  private void createInventoryView(HttpServerInventoryViewConfig config, @Nullable HttpClient bloomHttpClient)
  {
    httpServerInventoryView = new HttpServerInventoryView(
        MAPPER,
        httpClient,
        druidNodeDiscoveryProvider,
        pair -> !pair.rhs.getDataSource().equals("non-loading-datasource"),
        config,
        serviceEmitter,
        execHelper,
        EXEC_NAME_PREFIX,
        bloomHttpClient
    );

    httpServerInventoryView.registerSegmentCallback(
        Execs.directExecutor(),
        new ServerView.SegmentCallback()
        {
          @Override
          public ServerView.CallbackAction segmentAdded(DruidServerMetadata server, DataSegment segment)
          {
            segmentsAddedToView.computeIfAbsent(server, s -> new HashSet<>()).add(segment);
            return ServerView.CallbackAction.CONTINUE;
          }

          @Override
          public ServerView.CallbackAction segmentRemoved(DruidServerMetadata server, DataSegment segment)
          {
            segmentsRemovedFromView.computeIfAbsent(server, s -> new HashSet<>()).add(segment);
            return ServerView.CallbackAction.CONTINUE;
          }

          @Override
          public ServerView.CallbackAction segmentViewInitialized()
          {
            inventoryInitialized.set(true);
            return ServerView.CallbackAction.CONTINUE;
          }

          @Override
          public ServerView.CallbackAction segmentSchemasAnnounced(SegmentSchemas segmentSchemas)
          {
            return ServerView.CallbackAction.CONTINUE;
          }
        }
    );

    httpServerInventoryView.registerServerCallback(
        Execs.directExecutor(),
        new ServerView.ServerCallback() {
          @Override
          public ServerView.CallbackAction serverAdded(DruidServer server)
          {
            addedServers.add(server.getMetadata());
            return ServerView.CallbackAction.CONTINUE;
          }

          @Override
          public ServerView.CallbackAction serverRemoved(DruidServer server)
          {
            removedServers.add(server.getMetadata());
            return ServerView.CallbackAction.CONTINUE;
          }
        }
    );
  }

  private boolean isAddedToView(DruidServer server, DataSegment segment)
  {
    return segmentsAddedToView.getOrDefault(server.getMetadata(), Collections.emptySet())
                              .contains(segment);
  }

  private boolean isRemovedFromView(DruidServer server, DataSegment segment)
  {
    return segmentsRemovedFromView.getOrDefault(server.getMetadata(), Collections.emptySet())
                                  .contains(segment);
  }

  private void resetForNextSyncRequest()
  {
    segmentsAddedToView.clear();
    segmentsRemovedFromView.clear();
  }

  private static ChangeRequestsSnapshot<DataSegmentChangeRequest> snapshotOf(
      DataSegmentChangeRequest... requests
  )
  {
    return ChangeRequestsSnapshot.success(
        ChangeRequestHistory.Counter.ZERO,
        Arrays.asList(requests)
    );
  }

  private static class TestDruidNodeDiscovery implements DruidNodeDiscovery
  {
    Listener listener;

    @Override
    public Collection<DiscoveryDruidNode> getAllNodes()
    {
      throw new UnsupportedOperationException("Not Implemented.");
    }

    @Override
    public void registerListener(Listener listener)
    {
      this.listener = listener;
    }

    /**
     * Marks the node view as initialized and notifies the listeners.
     */
    void markNodeViewInitialized()
    {
      listener.nodeViewInitialized();
    }

    /**
     * Creates and adds a new node and notifies the listeners.
     */
    DiscoveryDruidNode addNodeAndNotifyListeners(String host)
    {
      final DruidNode druidNode = new DruidNode("druid/historical", host, false, 8080, null, true, false);
      DataNodeService dataNodeService = new DataNodeService("tier", 10L << 30, null, ServerType.HISTORICAL, 0);
      final DiscoveryDruidNode discoveryDruidNode = new DiscoveryDruidNode(
          druidNode,
          NodeRole.HISTORICAL,
          ImmutableMap.of(DataNodeService.DISCOVERY_SERVICE_KEY, dataNodeService)
      );
      listener.nodesAdded(ImmutableList.of(discoveryDruidNode));

      return discoveryDruidNode;
    }

    void removeNodesAndNotifyListeners(DiscoveryDruidNode... nodesToRemove)
    {
      listener.nodesRemoved(Arrays.asList(nodesToRemove));
    }
  }

  /**
   * Creates and retains a handle on the executors used by the inventory view.
   * <p>
   * The sync and monitoring tasks schedule follow-up work on their respective executors.
   * Bloom fetch tasks and their callbacks run on a separate executor.
   * <p>
   * Tasks running on sync executor:
   * <ol>
   *   <li>send request to server (adds "handle response" to queue)</li>
   *   <li>handle response and execute callbacks (adds "send request" to queue)</li>
   * </ol>
   * <p>
   * Tasks running on monitoring executor.
   * <ol>
   * <li>check and reset unhealthy servers (adds self to queue)</li>
   * <li>emit metrics (adds self to queue)</li>
   * </ol>
   */
  private static class TestExecutorFactory implements ScheduledExecutorFactory
  {
    private BlockingExecutorService syncExecutor;
    private BlockingExecutorService monitorExecutor;
    private BlockingExecutorService bloomExecutor;

    @Override
    public ScheduledExecutorService create(int corePoolSize, String nameFormat)
    {
      BlockingExecutorService executorService = new BlockingExecutorService(nameFormat);
      final String syncExecutorPrefix = EXEC_NAME_PREFIX + "-%s";
      final String monitorExecutorPrefix = EXEC_NAME_PREFIX + "-monitor-%s";
      if (syncExecutorPrefix.equals(nameFormat)) {
        syncExecutor = executorService;
      } else if (monitorExecutorPrefix.equals(nameFormat)) {
        monitorExecutor = executorService;
      } else if ((EXEC_NAME_PREFIX + "-bloom-%s").equals(nameFormat)) {
        bloomExecutor = executorService;
      }

      return new WrappingScheduledExecutorService(nameFormat, executorService, false);
    }

    void sendSyncRequestAndHandleResponse()
    {
      syncExecutor.finishNextPendingTasks(2);
    }

    void sendSyncRequest()
    {
      syncExecutor.finishNextPendingTask();
    }

    void finishInventoryInitialization()
    {
      syncExecutor.finishNextPendingTask();
    }

    void emitMetrics()
    {
      // Finish 1 task for check and reset, 1 for metric emission
      monitorExecutor.finishNextPendingTasks(2);
    }
  }
}
