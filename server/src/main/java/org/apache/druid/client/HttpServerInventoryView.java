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
import com.fasterxml.jackson.jaxrs.smile.SmileMediaTypes;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicate;
import com.google.common.base.Predicates;
import com.google.common.base.Stopwatch;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Collections2;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.net.HostAndPort;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.concurrent.LifecycleLock;
import org.apache.druid.discovery.DataNodeService;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.java.util.common.lifecycle.LifecycleStart;
import org.apache.druid.java.util.common.lifecycle.LifecycleStop;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.segment.loading.PartialLoadSpec;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.coordination.ChangeRequestHttpSyncer;
import org.apache.druid.server.coordination.ChangeRequestsSnapshot;
import org.apache.druid.server.coordination.DataSegmentChangeRequest;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.SegmentChangeRequestDrop;
import org.apache.druid.server.coordination.SegmentChangeRequestLoad;
import org.apache.druid.server.coordination.SegmentSchemasChangeRequest;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.server.coordinator.loading.PartialLoadProfile;
import org.apache.druid.server.http.SegmentListerResource;
import org.apache.druid.server.http.SegmentListerResource.BloomFilterRequest;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Duration;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This class uses internal-discovery i.e. {@link DruidNodeDiscoveryProvider} to discover various queryable nodes in the
 * cluster such as historicals and realtime peon processes.
 *
 * For each queryable server, it uses HTTP GET /druid-internal/v1/segments (see docs for {@link
 * org.apache.druid.server.http.SegmentListerResource#getSegments}), to keep sync'd state of segments served by those
 * servers.
 */
public class HttpServerInventoryView implements ServerInventoryView, FilteredServerInventoryView
{
  public static final TypeReference<ChangeRequestsSnapshot<DataSegmentChangeRequest>> SEGMENT_LIST_RESP_TYPE_REF =
      new TypeReference<>() {};
  private static final TypeReference<Map<String, SegmentBloomFilter.Summaries>> BLOOM_RESPONSE_TYPE =
      new TypeReference<>() {};
  private static final String SEGMENTS_PATH = "/druid-internal/v1/segments";
  private static final int MAX_PENDING_BLOOM_FETCHES = 1024;
  private static final int MAX_OVERFLOW_BLOOM_FETCHES = SegmentListerResource.MAX_BLOOM_REQUEST_SEGMENTS;
  private static final int MAX_ALTERNATE_BLOOM_FETCHES = SegmentListerResource.MAX_BLOOM_REQUEST_SEGMENTS;
  private static final int BLOOM_FETCH_QUEUE_CAPACITY =
      MAX_PENDING_BLOOM_FETCHES - MAX_OVERFLOW_BLOOM_FETCHES - MAX_ALTERNATE_BLOOM_FETCHES;
  private static final Duration BLOOM_RESPONSE_TIMEOUT = Duration.standardSeconds(5);
  // Allow for the fingerprint keys and framing around the serialized summaries.
  private static final int MAX_BLOOM_RESPONSE_BYTES = SegmentListerResource.MAX_BLOOM_REQUEST_SEGMENTS
                                                      * (SegmentBloomFilter.MAX_SERIALIZED_BYTES + 128);

  private final EmittingLogger log = new EmittingLogger(HttpServerInventoryView.class);
  private final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider;

  private final LifecycleLock lifecycleLock = new LifecycleLock();

  // Guarded by the `servers` monitor, together with serverAdded()/stop(), so that no new
  // DruidServerHolder can be started once shutdown has begun: either serverAdded() runs
  // first and the holder is included in stop()'s snapshot, or it runs after and observes
  // shuttingDown=true and skips starting a new holder.
  private boolean shuttingDown = false;

  private final ConcurrentMap<ServerCallback, Executor> serverCallbacks = new ConcurrentHashMap<>();
  private final ConcurrentMap<SegmentCallback, Executor> segmentCallbacks = new ConcurrentHashMap<>();

  private final ConcurrentMap<SegmentCallback, Predicate<Pair<DruidServerMetadata, DataSegment>>> segmentPredicates =
      new ConcurrentHashMap<>();

  /**
   * Users of this instance can register filters for what segments should be stored and reported to registered
   * listeners. For example, A Broker node can be configured to keep state for segments of specific DataSource
   * by using this feature. In that way, Different Broker nodes can be used for dealing with Queries of Different
   * DataSources and not maintaining any segment information of other DataSources in memory.
   */
  private final Predicate<Pair<DruidServerMetadata, DataSegment>> defaultFilter;
  private volatile Predicate<Pair<DruidServerMetadata, DataSegment>> finalPredicate;

  // For each queryable server, a name -> DruidServerHolder entry is kept
  private final ConcurrentHashMap<String, DruidServerHolder> servers = new ConcurrentHashMap<>();

  private final String execNamePrefix;
  private final ScheduledExecutorFactory executorFactory;
  private volatile ScheduledExecutorService inventorySyncExecutor;
  private volatile ScheduledExecutorService monitoringExecutor;
  private volatile ScheduledExecutorService bloomFetchExecutor;

  private final HttpClient httpClient;
  @Nullable
  private final HttpClient bloomHttpClient;
  private final ObjectMapper smileMapper;
  private final Cache<String, Map<String, SegmentBloomFilter>> segmentBloomFilters;
  private final HttpServerInventoryViewConfig config;
  private final long bloomFilterCacheBytes;
  // The FIFO includes the outstanding batch. Overflow is sampled without replacing queued requests.
  private final LinkedHashMap<String, BloomFetch> pendingBloomFetches = new LinkedHashMap<>();
  private final List<BloomFetch> overflowBloomFetches = new ArrayList<>();
  // Keep at most one alternate per fingerprint, within the same overall fetch budget.
  private final Map<String, BloomFetch> alternateBloomFetches = new HashMap<>();
  private long overflowBloomCandidates;
  private boolean bloomFetchScheduled;
  private final Cache<String, Boolean> recentSuccessfulBloomFetches = CacheBuilder.newBuilder()
      .maximumSize(MAX_PENDING_BLOOM_FETCHES * 4L)
      .expireAfterWrite(java.time.Duration.ofMinutes(1))
      .build();
  private final Cache<BloomFetch, Boolean> recentBloomFetchAttempts = CacheBuilder.newBuilder()
      .maximumSize(MAX_PENDING_BLOOM_FETCHES * 4L)
      .expireAfterWrite(java.time.Duration.ofMinutes(1))
      .build();
  private final ServiceEmitter serviceEmitter;

  public HttpServerInventoryView(
      final ObjectMapper smileMapper,
      final HttpClient httpClient,
      final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider,
      final Predicate<Pair<DruidServerMetadata, DataSegment>> defaultFilter,
      final HttpServerInventoryViewConfig config,
      final ServiceEmitter serviceEmitter,
      final ScheduledExecutorFactory executorFactory,
      final String execNamePrefix,
      @Nullable final HttpClient bloomHttpClient
  )
  {
    this.httpClient = httpClient;
    this.bloomHttpClient = bloomHttpClient;
    this.smileMapper = smileMapper;
    this.druidNodeDiscoveryProvider = druidNodeDiscoveryProvider;
    this.defaultFilter = defaultFilter;
    this.finalPredicate = defaultFilter;
    this.config = config;
    this.bloomFilterCacheBytes = bloomHttpClient == null ? 0 : config.getSegmentBloomFilterCacheBytes();
    this.segmentBloomFilters = CacheBuilder.newBuilder()
        // Apply the byte budget across the cache. Guava otherwise divides it among internal partitions.
        .concurrencyLevel(1)
        .maximumWeight(bloomFilterCacheBytes)
        .weigher((String fingerprint, Map<String, SegmentBloomFilter> filters) -> SegmentBloomFilter.estimatedSizeBytes(filters))
        .build();
    this.serviceEmitter = serviceEmitter;
    this.executorFactory = executorFactory;
    this.execNamePrefix = execNamePrefix;
  }


  @Nullable
  @Override
  public Map<String, SegmentBloomFilter> getSegmentBloomFilters(DruidServer server, DataSegment replica)
  {
    final String fingerprint = replica.getBloomFilterFingerprint();
    if (bloomFilterCacheBytes == 0 || fingerprint == null || server.getType() != ServerType.HISTORICAL) {
      return null;
    }

    final Map<String, SegmentBloomFilter> filters = segmentBloomFilters.getIfPresent(fingerprint);
    if (filters == null) {
      final DruidServerHolder holder = servers.get(server.getName());
      if (holder != null && holder.druidServer == server) {
        final BloomFetch fetch = new BloomFetch(
            server.getName(),
            holder.bloomFetchIdentity,
            new BloomFilterRequest(replica.getDataSource(), replica.toDescriptor(), fingerprint)
        );
        synchronized (pendingBloomFetches) {
          if (bloomFetchExecutor != null
              && !bloomFetchExecutor.isShutdown()
              && getBloomFetchHolder(fetch) != null
              && recentBloomFetchAttempts.getIfPresent(fetch) == null
              && recentSuccessfulBloomFetches.getIfPresent(fingerprint) == null) {
            enqueueBloomFetch(fetch);
          }
        }
      }
    }
    return filters;
  }

  /** Called under the pending queue lock. */
  private void enqueueBloomFetch(BloomFetch fetch)
  {
    final String fingerprint = fetch.request().fingerprint();
    final BloomFetch queued = pendingBloomFetches.get(fingerprint);
    if (queued != null) {
      if (getBloomFetchHolder(queued) == null) {
        // The replacement joins behind requests that are already waiting.
        pendingBloomFetches.putLast(fingerprint, fetch);
        forgetAlternateOnSameServer(fetch);
      } else {
        rememberBloomAlternate(queued, fetch);
      }
      return;
    }
    for (int i = 0; i < overflowBloomFetches.size(); i++) {
      final BloomFetch sampled = overflowBloomFetches.get(i);
      if (fingerprint.equals(sampled.request().fingerprint())) {
        if (getBloomFetchHolder(sampled) == null) {
          overflowBloomFetches.set(i, fetch);
          forgetAlternateOnSameServer(fetch);
        } else {
          rememberBloomAlternate(sampled, fetch);
        }
        return;
      }
    }

    if (pendingBloomFetches.size() < BLOOM_FETCH_QUEUE_CAPACITY) {
      pendingBloomFetches.put(fingerprint, fetch);
      scheduleBloomFetch();
    } else if (overflowBloomFetches.size() < MAX_OVERFLOW_BLOOM_FETCHES) {
      overflowBloomFetches.add(fetch);
      overflowBloomCandidates = overflowBloomFetches.size();
    } else {
      final long index = ThreadLocalRandom.current().nextLong(++overflowBloomCandidates);
      if (index < MAX_OVERFLOW_BLOOM_FETCHES) {
        final BloomFetch replaced = overflowBloomFetches.set((int) index, fetch);
        alternateBloomFetches.remove(replaced.request().fingerprint());
      }
    }
  }

  /** Called under the pending queue lock when replacing a primary. */
  private void forgetAlternateOnSameServer(BloomFetch primary)
  {
    alternateBloomFetches.computeIfPresent(
        primary.request().fingerprint(),
        (fingerprint, alternate) -> alternate.serverIdentity() == primary.serverIdentity() ? null : alternate
    );
  }

  /** Called under the pending queue lock. */
  private void rememberBloomAlternate(BloomFetch primary, BloomFetch candidate)
  {
    if (primary.serverIdentity() != candidate.serverIdentity()) {
      final String fingerprint = candidate.request().fingerprint();
      final BloomFetch alternate = alternateBloomFetches.get(fingerprint);
      if (alternate == null
          ? alternateBloomFetches.size() < MAX_ALTERNATE_BLOOM_FETCHES
          : getBloomFetchHolder(alternate) == null) {
        alternateBloomFetches.put(fingerprint, candidate);
      }
    }
  }

  /** Called under the pending queue lock. */
  @Nullable
  private DruidServerHolder getBloomFetchHolder(BloomFetch fetch)
  {
    final DruidServerHolder holder = servers.get(fetch.serverName());
    return holder != null
           && holder.bloomFetchIdentity == fetch.serverIdentity()
           && !holder.isStopped()
           && (holder.bloomFetchBackoff == null || holder.bloomFetchBackoff.elapsed(TimeUnit.MINUTES) >= 1)
           ? holder
           : null;
  }

  /** Called under the pending queue lock. */
  private void scheduleBloomFetch()
  {
    if (!bloomFetchScheduled && !pendingBloomFetches.isEmpty()) {
      bloomFetchScheduled = true;
      try {
        bloomFetchExecutor.schedule(this::fetchBloomFilters, 100, TimeUnit.MILLISECONDS);
      }
      catch (RejectedExecutionException e) {
        // The fetch executor can stop between the shutdown check and scheduling.
        pendingBloomFetches.clear();
        overflowBloomFetches.clear();
        alternateBloomFetches.clear();
        bloomFetchScheduled = false;
      }
    }
  }

  private void fetchBloomFilters()
  {
    final DruidServerHolder holder;
    final List<BloomFetch> batch = new ArrayList<>();
    synchronized (pendingBloomFetches) {
      if (pendingBloomFetches.isEmpty()) {
        bloomFetchScheduled = false;
        return;
      }
      final BloomFetch first = pendingBloomFetches.firstEntry().getValue();
      holder = getBloomFetchHolder(first);
      final var iterator = pendingBloomFetches.values().iterator();
      while (iterator.hasNext() && batch.size() < SegmentListerResource.MAX_BLOOM_REQUEST_SEGMENTS) {
        final BloomFetch fetch = iterator.next();
        if (fetch.serverIdentity() == first.serverIdentity()) {
          final String fingerprint = fetch.request().fingerprint();
          if (holder == null || segmentBloomFilters.getIfPresent(fingerprint) != null
              || recentSuccessfulBloomFetches.getIfPresent(fingerprint) != null) {
            iterator.remove();
          } else {
            recentBloomFetchAttempts.put(fetch, true);
            batch.add(fetch);
          }
        }
      }
    }

    if (batch.isEmpty() || holder == null || holder.isStopped()) {
      finishBloomFetch(batch, null);
      return;
    }

    final List<BloomFilterRequest> requests = batch.stream().map(BloomFetch::request).toList();
    try {
      final String smile = SmileMediaTypes.APPLICATION_JACKSON_SMILE;
      final URL url = holder.baseUrl.toURI().resolve(SEGMENTS_PATH + SegmentListerResource.BLOOM_FILTERS_PATH).toURL();
      Futures.addCallback(
          bloomHttpClient.go(
              new Request(HttpMethod.POST, url)
                  .addHeader("Accept", smile)
                  .setContent(smile, smileMapper.writeValueAsBytes(requests))
                  .setResponseTimeout(BLOOM_RESPONSE_TIMEOUT),
              new BytesFullResponseHandler(MAX_BLOOM_RESPONSE_BYTES),
              BLOOM_RESPONSE_TIMEOUT
          ),
          new FutureCallback<>()
          {
            @Override
            public void onSuccess(BytesFullResponseHolder response)
            {
              boolean failed = false;
              try {
                if (!response.getStatus().equals(HttpResponseStatus.OK)) {
                  failed = true;
                } else if (!holder.isStopped()) {
                  final Map<String, SegmentBloomFilter.Summaries> summaries =
                      smileMapper.readValue(response.getContent(), BLOOM_RESPONSE_TYPE);
                  for (BloomFilterRequest request : requests) {
                    final SegmentBloomFilter.Summaries summary = summaries.get(request.fingerprint());
                    if (summary != null && summary.filters() != null
                        && request.fingerprint().equals(SegmentBloomFilter.fingerprint(summary.filters()))) {
                      segmentBloomFilters.asMap().putIfAbsent(request.fingerprint(), Map.copyOf(summary.filters()));
                      recentSuccessfulBloomFetches.put(request.fingerprint(), true);
                    }
                  }
                }
              }
              catch (IOException | RuntimeException e) {
                failed = true;
                log.debug(e, "Could not read segment Bloom summaries from server[%s]", holder.druidServer.getName());
              }
              finally {
                finishBloomFetch(batch, failed ? holder : null);
              }
            }

            @Override
            public void onFailure(Throwable t)
            {
              log.debug(t, "Could not fetch segment Bloom summaries from server[%s]", holder.druidServer.getName());
              finishBloomFetch(batch, holder);
            }
          },
          bloomFetchExecutor
      );
    }
    catch (IOException | URISyntaxException | RuntimeException e) {
      log.debug(e, "Could not request segment Bloom summaries from server[%s]", holder.druidServer.getName());
      finishBloomFetch(batch, holder);
    }
  }

  private void finishBloomFetch(List<BloomFetch> batch, @Nullable DruidServerHolder failedServer)
  {
    synchronized (pendingBloomFetches) {
      for (BloomFetch fetch : batch) {
        pendingBloomFetches.remove(fetch.request().fingerprint(), fetch);
      }
      if (failedServer != null) {
        // One unhealthy Historical can otherwise consume every batch until its queue is empty.
        failedServer.bloomFetchBackoff = Stopwatch.createStarted();
        pendingBloomFetches.values().removeIf(fetch -> fetch.serverIdentity() == failedServer.bloomFetchIdentity);
        overflowBloomFetches.removeIf(fetch -> fetch.serverIdentity() == failedServer.bloomFetchIdentity);
      }
      promoteAlternateBloomFetches();
      final int toPromote = Math.min(overflowBloomFetches.size(), BLOOM_FETCH_QUEUE_CAPACITY - pendingBloomFetches.size());
      for (int i = 0; i < toPromote; i++) {
        final BloomFetch fetch = overflowBloomFetches.get(i);
        pendingBloomFetches.put(fetch.request().fingerprint(), fetch);
      }
      overflowBloomFetches.subList(0, toPromote).clear();
      bloomFetchScheduled = false;
      scheduleBloomFetch();
    }
  }

  /** Tries an alternate only after its primary is gone and no verified summary was received. */
  private void promoteAlternateBloomFetches()
  {
    final var iterator = alternateBloomFetches.values().iterator();
    while (iterator.hasNext()) {
      final BloomFetch fetch = iterator.next();
      final String fingerprint = fetch.request().fingerprint();
      if (recentSuccessfulBloomFetches.getIfPresent(fingerprint) != null || getBloomFetchHolder(fetch) == null) {
        iterator.remove();
      } else if (!pendingBloomFetches.containsKey(fingerprint)
                 && overflowBloomFetches.stream().noneMatch(queued -> fingerprint.equals(queued.request().fingerprint()))) {
        iterator.remove();
        if (pendingBloomFetches.size() < BLOOM_FETCH_QUEUE_CAPACITY) {
          pendingBloomFetches.put(fingerprint, fetch);
        } else {
          overflowBloomFetches.add(fetch);
        }
      }
    }
  }

  private record BloomFetch(String serverName, Object serverIdentity, BloomFilterRequest request)
  {
  }

  @LifecycleStart
  public void start()
  {
    synchronized (lifecycleLock) {
      if (!lifecycleLock.canStart()) {
        throw new ISE("Could not start lifecycle");
      }

      log.info("Starting executor[%s].", execNamePrefix);

      try {
        inventorySyncExecutor = executorFactory.create(
            config.getNumThreads(),
            execNamePrefix + "-%s"
        );
        monitoringExecutor = executorFactory.create(1, execNamePrefix + "-monitor-%s");
        if (bloomFilterCacheBytes > 0) {
          bloomFetchExecutor = executorFactory.create(1, execNamePrefix + "-bloom-%s");
        }

        DruidNodeDiscovery druidNodeDiscovery = druidNodeDiscoveryProvider.getForService(DataNodeService.DISCOVERY_SERVICE_KEY);
        druidNodeDiscovery.registerListener(
            new DruidNodeDiscovery.Listener()
            {
              private final AtomicBoolean initialized = new AtomicBoolean(false);

              @Override
              public void nodesAdded(Collection<DiscoveryDruidNode> nodes)
              {
                nodes.forEach(node -> serverAdded(toDruidServer(node)));
              }

              @Override
              public void nodesRemoved(Collection<DiscoveryDruidNode> nodes)
              {
                nodes.forEach(node -> serverRemoved(toDruidServer(node)));
              }

              @Override
              public void nodeViewInitialized()
              {
                if (!initialized.getAndSet(true)) {
                  inventorySyncExecutor.execute(HttpServerInventoryView.this::serverInventoryInitialized);
                }
              }

              @Override
              public void nodeViewInitializedTimedOut()
              {
                nodeViewInitialized();
              }

              private DruidServer toDruidServer(DiscoveryDruidNode node)
              {
                final DruidNode druidNode = node.getDruidNode();
                final DataNodeService dataNodeService = node.getService(DataNodeService.DISCOVERY_SERVICE_KEY, DataNodeService.class);
                if (dataNodeService == null) {
                  // this shouldn't typically happen, but just in case it does, make a dummy server to allow the
                  // callbacks to continue since serverAdded/serverRemoved only need node.getName()
                  return new DruidServer(
                      druidNode.getHostAndPortToUse(),
                      druidNode.getHostAndPort(),
                      druidNode.getHostAndTlsPort(),
                      0L,
                      0L,
                      ServerType.fromNodeRole(node.getNodeRole()),
                      DruidServer.DEFAULT_TIER,
                      DruidServer.DEFAULT_PRIORITY
                  );
                }
                return new DruidServer(
                    druidNode.getHostAndPortToUse(),
                    druidNode.getHostAndPort(),
                    druidNode.getHostAndTlsPort(),
                    dataNodeService.getMaxSize(),
                    dataNodeService.getStorageSize(),
                    dataNodeService.getServerType(),
                    dataNodeService.getTier(),
                    dataNodeService.getPriority()
                );
              }
            }
        );

        ScheduledExecutors.scheduleWithFixedDelay(
            monitoringExecutor,
            Duration.standardSeconds(60),
            Duration.standardMinutes(5),
            this::checkAndResetUnhealthyServers
        );
        ScheduledExecutors.scheduleAtFixedRate(
            monitoringExecutor,
            Duration.standardSeconds(30),
            Duration.standardMinutes(1),
            this::emitServerStatusMetrics
        );

        lifecycleLock.started();
      }
      finally {
        lifecycleLock.exitStart();
      }

      log.info("Started executor[%s].", execNamePrefix);
    }
  }

  @LifecycleStop
  public void stop()
  {
    synchronized (lifecycleLock) {
      if (!lifecycleLock.canStop()) {
        throw new ISE("can't stop.");
      }

      log.info("Stopping executor[%s].", execNamePrefix);

      // Flip shuttingDown and snapshot the current holders under the same `servers` monitor
      // that serverAdded() uses, so no new holder can be started after this point.
      final Collection<DruidServerHolder> serverHoldersSnapshot;
      synchronized (servers) {
        shuttingDown = true;
        serverHoldersSnapshot = ImmutableSet.copyOf(servers.values());
        servers.clear();
      }

      // Stop each per-server syncer before shutting down the executor below, so that no new
      // sync requests are issued into the shutdown window. Any syncer already in-flight may
      // still have a pending HTTP callback land on the executor after this; that case is
      // handled defensively inside ChangeRequestHttpSyncer itself.
      for (DruidServerHolder serverHolder : serverHoldersSnapshot) {
        try {
          serverHolder.stop();
        }
        catch (Exception e) {
          log.warn(e, "Failed to cleanly stop server[%s] during shutdown.", serverHolder.druidServer.getName());
        }
      }

      if (inventorySyncExecutor != null) {
        inventorySyncExecutor.shutdownNow();
      }
      if (bloomFetchExecutor != null) {
        bloomFetchExecutor.shutdownNow();
        synchronized (pendingBloomFetches) {
          pendingBloomFetches.clear();
          overflowBloomFetches.clear();
          alternateBloomFetches.clear();
        }
      }
      if (monitoringExecutor != null) {
        monitoringExecutor.shutdownNow();
      }

      log.info("Stopped executor[%s].", execNamePrefix);
    }
  }

  @Override
  public void registerSegmentCallback(
      Executor exec,
      SegmentCallback callback,
      Predicate<Pair<DruidServerMetadata, DataSegment>> filter
  )
  {
    if (lifecycleLock.isStarted()) {
      throw new ISE("Lifecycle has already started.");
    }

    SegmentCallback filteringSegmentCallback = new FilteringSegmentCallback(callback, filter);
    segmentCallbacks.put(filteringSegmentCallback, exec);
    segmentPredicates.put(filteringSegmentCallback, filter);

    updateFinalPredicate();
  }

  @Override
  public void registerServerCallback(Executor exec, ServerCallback callback)
  {
    if (lifecycleLock.isStarted()) {
      throw new ISE("Lifecycle has already started.");
    }

    serverCallbacks.put(callback, exec);
  }

  @Override
  public void registerSegmentCallback(Executor exec, SegmentCallback callback)
  {
    if (lifecycleLock.isStarted()) {
      throw new ISE("Lifecycle has already started.");
    }

    segmentCallbacks.put(callback, exec);
  }

  @Override
  public DruidServer getInventoryValue(String containerKey)
  {
    DruidServerHolder holder = servers.get(containerKey);
    if (holder != null) {
      return holder.druidServer;
    }
    return null;
  }

  @Override
  public Collection<DruidServer> getInventory()
  {
    // Returning a lazy collection, because currently getInventory() is always used for one-time iteration. It's OK for
    // storing in a field and repetitive iteration as well, because the lambda is very cheap - just a final field
    // access.
    return Collections2.transform(servers.values(), serverHolder -> serverHolder.druidServer);
  }

  private void runSegmentCallbacks(
      final Function<SegmentCallback, CallbackAction> fn
  )
  {
    for (final Map.Entry<SegmentCallback, Executor> entry : segmentCallbacks.entrySet()) {
      entry.getValue().execute(
          new Runnable()
          {
            @Override
            public void run()
            {
              if (CallbackAction.UNREGISTER == fn.apply(entry.getKey())) {
                segmentCallbacks.remove(entry.getKey());
                if (segmentPredicates.remove(entry.getKey()) != null) {
                  updateFinalPredicate();
                }
              }
            }
          }
      );
    }
  }

  private void runServerCallbacks(final Function<ServerCallback, CallbackAction> fn)
  {
    for (final Map.Entry<ServerCallback, Executor> entry : serverCallbacks.entrySet()) {
      entry.getValue().execute(
          () -> {
            if (CallbackAction.UNREGISTER == fn.apply(entry.getKey())) {
              serverCallbacks.remove(entry.getKey());
            }
          }
      );
    }
  }

  /**
   * Waits until the sync wait timeout for all servers to be synced at least once.
   * Finally calls {@link SegmentCallback#segmentViewInitialized()} regardless of
   * whether all servers synced successfully or not.
   */
  private void serverInventoryInitialized()
  {
    long start = System.currentTimeMillis();
    long serverSyncWaitTimeout = config.getServerTimeout() + 2 * ChangeRequestHttpSyncer.HTTP_TIMEOUT_EXTRA_MS;

    List<DruidServerHolder> uninitializedServers = new ArrayList<>();
    for (DruidServerHolder server : servers.values()) {
      if (!server.isSyncedSuccessfullyAtleastOnce()) {
        uninitializedServers.add(server);
      }
    }

    while (!uninitializedServers.isEmpty() && ((System.currentTimeMillis() - start) < serverSyncWaitTimeout)) {
      try {
        Thread.sleep(5000);
      }
      catch (InterruptedException ex) {
        throw new RE(ex, "Interrupted while waiting for queryable server initial successful sync.");
      }

      log.info("Waiting for [%d] servers to sync successfully.", uninitializedServers.size());
      uninitializedServers.removeIf(
          serverHolder -> serverHolder.isSyncedSuccessfullyAtleastOnce()
                          || serverHolder.isStopped()
      );
    }

    if (uninitializedServers.isEmpty()) {
      log.info("All servers have been synced successfully at least once.");
    } else {
      for (DruidServerHolder server : uninitializedServers) {
        log.warn(
            "Server[%s] might not yet be synced successfully. We will continue to retry that in the background.",
            server.druidServer.getName()
        );
      }
    }

    log.info("Invoking segment view initialized callbacks.");
    runSegmentCallbacks(SegmentCallback::segmentViewInitialized);
  }

  private void updateFinalPredicate()
  {
    finalPredicate = Predicates.or(defaultFilter, Predicates.or(segmentPredicates.values()));
  }

  @VisibleForTesting
  void serverAdded(DruidServer server)
  {
    synchronized (servers) {
      if (shuttingDown) {
        log.info("Ignoring server[%s] added during shutdown.", server.getName());
        return;
      }
      DruidServerHolder existing = servers.get(server.getName());
      if (existing == null) {
        log.info("Server[%s] appeared.", server.getName());
        final DruidServerHolder newHolder = new DruidServerHolder(server);
        servers.put(server.getName(), newHolder);
        runServerCallbacks(callback -> callback.serverAdded(newHolder.druidServer));
        newHolder.start();
      } else {
        log.info("Server[%s] already exists.", server.getName());
      }
    }
  }

  private void serverRemoved(DruidServer server)
  {
    synchronized (servers) {
      DruidServerHolder holder = servers.remove(server.getName());
      if (holder != null) {
        log.info("Server[%s] disappeared.", server.getName());
        holder.stop();
        runServerCallbacks(callback -> callback.serverRemoved(holder.druidServer));
      } else {
        log.info("Ignoring remove notification for unknown server[%s].", server.getName());
      }
    }
  }

  /**
   * This method returns the debugging information exposed by {@link HttpServerInventoryViewResource} and meant
   * for that use only. It must not be used for any other purpose.
   */
  public Map<String, Object> getDebugInfo()
  {
    Preconditions.checkArgument(lifecycleLock.awaitStarted(1, TimeUnit.MILLISECONDS));

    Map<String, Object> result = Maps.newHashMapWithExpectedSize(servers.size());
    for (Map.Entry<String, DruidServerHolder> e : servers.entrySet()) {
      DruidServerHolder serverHolder = e.getValue();
      result.put(
          e.getKey(),
          serverHolder.syncer.getDebugInfo()
      );
    }
    return result;
  }

  @VisibleForTesting
  void checkAndResetUnhealthyServers()
  {
    // Ensure that the collection is not being modified during iteration. Iterate over a copy
    final Set<Map.Entry<String, DruidServerHolder>> serverEntrySet = ImmutableSet.copyOf(servers.entrySet());
    for (Map.Entry<String, DruidServerHolder> e : serverEntrySet) {
      DruidServerHolder serverHolder = e.getValue();
      if (serverHolder.syncer.needsReset()) {
        synchronized (servers) {
          // Reset only if the server is still present in the map
          if (servers.containsKey(e.getKey())) {
            log.warn(
                "Resetting server[%s] with state[%s] as it is not syncing properly.",
                serverHolder.druidServer.getName(),
                serverHolder.syncer.getDebugInfo()
            );
            serverRemoved(serverHolder.druidServer);
            serverAdded(serverHolder.druidServer.copyWithoutSegments());
          }
        }
      }
    }
  }

  private void emitServerStatusMetrics()
  {
    final ServiceMetricEvent.Builder eventBuilder = ServiceMetricEvent.builder();
    try {
      final Map<String, DruidServerHolder> serversCopy = ImmutableMap.copyOf(servers);
      serversCopy.forEach((serverName, serverHolder) -> {
        final DruidServer server = serverHolder.druidServer;
        eventBuilder.setDimension("tier", server.getTier());
        eventBuilder.setDimension("server", serverName);

        final boolean isSynced = serverHolder.syncer.isSyncedSuccessfully();
        serviceEmitter.emit(
            eventBuilder.setMetric("serverview/sync/healthy", isSynced ? 1 : 0)
        );
        final long unstableTimeMillis = serverHolder.syncer.getUnstableTimeMillis();
        if (unstableTimeMillis > 0) {
          serviceEmitter.emit(
              eventBuilder.setMetric("serverview/sync/unstableTime", unstableTimeMillis)
          );
        }
      });
    }
    catch (Exception e) {
      log.error(e, "Error while emitting server status metrics");
    }
  }

  @Override
  public boolean isStarted()
  {
    return lifecycleLock.awaitStarted(1, TimeUnit.MILLISECONDS);
  }

  @Override
  public boolean isSegmentLoadedByServer(String serverKey, DataSegment segment)
  {
    DruidServerHolder holder = servers.get(serverKey);
    return holder != null && holder.druidServer.getSegment(segment.getId()) != null;
  }

  private class DruidServerHolder
  {
    private final DruidServer druidServer;
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final Object bloomFetchIdentity = new Object();
    // Guarded by pendingBloomFetches.
    @Nullable
    private Stopwatch bloomFetchBackoff;

    private final ChangeRequestHttpSyncer<DataSegmentChangeRequest> syncer;
    private final URL baseUrl;

    DruidServerHolder(DruidServer druidServer)
    {
      this.druidServer = druidServer;

      try {
        HostAndPort hostAndPort = HostAndPort.fromString(druidServer.getHost());
        this.baseUrl = new URI(
            druidServer.getScheme(), null, hostAndPort.getHost(), hostAndPort.getPort(), "/", null, null
        ).toURL();
        this.syncer = new ChangeRequestHttpSyncer<>(
            smileMapper,
            httpClient,
            inventorySyncExecutor,
            baseUrl,
            SEGMENTS_PATH,
            SEGMENT_LIST_RESP_TYPE_REF,
            config.getServerTimeout(),
            config.getServerUnstabilityTimeout(),
            createSyncListener()
        );
      }
      catch (MalformedURLException | URISyntaxException ex) {
        throw new IAE(ex, "Failed to construct server URL.");
      }
    }

    void start()
    {
      syncer.start();
    }

    void stop()
    {
      if (stopped.compareAndSet(false, true)) {
        syncer.stop();
      }
    }

    boolean isStopped()
    {
      return stopped.get();
    }

    boolean isSyncedSuccessfullyAtleastOnce()
    {
      return syncer.isInitialized();
    }

    private ChangeRequestHttpSyncer.Listener<DataSegmentChangeRequest> createSyncListener()
    {
      return new ChangeRequestHttpSyncer.Listener<>()
      {
        @Override
        public void fullSync(List<DataSegmentChangeRequest> changes)
        {
          Map<SegmentId, DataSegment> toRemove = Maps.newHashMapWithExpectedSize(druidServer.getTotalSegments());
          druidServer.iterateAllSegments().forEach(segment -> toRemove.put(segment.getId(), segment));

          for (DataSegmentChangeRequest request : changes) {
            if (request instanceof SegmentChangeRequestLoad loadRequest) {
              DataSegment segment = loadRequest.getSegment();
              toRemove.remove(segment.getId());
              addSegment(segment, partialLoadProfileFor(loadRequest), true);
            } else if (request instanceof SegmentSchemasChangeRequest changeRequest) {
              runSegmentCallbacks(input -> input.segmentSchemasAnnounced((changeRequest).getSegmentSchemas()));
            } else {
              log.error(
                  "Server[%s] gave a non-load dataSegmentChangeRequest[%s]., Ignored.",
                  druidServer.getName(),
                  request
              );
            }
          }

          for (DataSegment segmentToRemove : toRemove.values()) {
            removeSegment(segmentToRemove, true);
          }
        }

        @Override
        public void deltaSync(List<DataSegmentChangeRequest> changes)
        {
          for (DataSegmentChangeRequest request : changes) {
            if (request instanceof SegmentChangeRequestLoad) {
              SegmentChangeRequestLoad loadRequest = (SegmentChangeRequestLoad) request;
              addSegment(loadRequest.getSegment(), partialLoadProfileFor(loadRequest), false);
            } else if (request instanceof SegmentChangeRequestDrop) {
              removeSegment(((SegmentChangeRequestDrop) request).getSegment(), false);
            } else if (request instanceof SegmentSchemasChangeRequest) {
              runSegmentCallbacks(input -> input.segmentSchemasAnnounced(((SegmentSchemasChangeRequest) request).getSegmentSchemas()));
            } else {
              log.error(
                  "Server[%s] gave a non load/drop dataSegmentChangeRequest[%s], Ignored.",
                  druidServer.getName(),
                  request
              );
            }
          }
        }
      };
    }

    private void addSegment(DataSegment segment, @Nullable PartialLoadProfile profile, boolean fullSync)
    {
      if (finalPredicate.apply(Pair.of(druidServer.getMetadata(), segment))) {
        final DataSegment previous = druidServer.getSegment(segment.getId());
        if (previous == null) {
          DataSegment theSegment = DataSegmentInterner.intern(segment);
          druidServer.addDataSegment(theSegment, profile);
          runSegmentCallbacks(
              new Function<>()
              {
                @Override
                public CallbackAction apply(SegmentCallback input)
                {
                  return input.segmentAdded(druidServer.getMetadata(), theSegment);
                }
              }
          );
        } else if (!Objects.equals(druidServer.getPartialLoadProfile(segment.getId()), profile)
                   || !Objects.equals(previous.getBloomFilterFingerprint(), segment.getBloomFilterFingerprint())
                   || !previous.getBloomFilterMaxInValues().equals(segment.getBloomFilterMaxInValues())
                   || (segment.getBloomFilterFingerprint() != null
                       && !Objects.equals(previous.getLoadSpec(), segment.getLoadSpec()))) {
          // A reload can change the partial-load profile or invalidate the announced Bloom summary.
          // Refresh the per-server metadata without firing segmentAdded/segmentRemoved callbacks.
          final DataSegment refreshed = segment.getBloomFilterFingerprint() == null
                                        ? segment
                                        : DataSegmentInterner.intern(segment);
          druidServer.updateDataSegmentProfile(refreshed, profile);
        } else if (!fullSync) {
          // duplicates can happen when doing a full sync from a 'reset', so only warn for dupes on delta changes
          log.warn(
              "Not adding or running callbacks for existing segment[%s] on server[%s]",
              segment.getId(),
              druidServer.getName()
          );
        }
      }
    }

    /**
     * Builds a {@link PartialLoadProfile} from a load announcement when the historical populated the partial-load
     * wire fields ({@code fingerprint} + {@code loadedBytes}). Returns {@code null} for plain full-load
     * announcements, or defensively when a fingerprint/loadedBytes pair arrives without a partial-load wrapper on
     * the segment's load spec (a wire-form contract violation from the historical).
     */
    @Nullable
    private static PartialLoadProfile partialLoadProfileFor(SegmentChangeRequestLoad loadRequest)
    {
      final String fingerprint = loadRequest.getFingerprint();
      final Long loadedBytes = loadRequest.getLoadedBytes();
      if (fingerprint == null || loadedBytes == null) {
        return null;
      }
      final DataSegment segment = loadRequest.getSegment();
      final Map<String, Object> loadSpec = segment.getLoadSpec();
      if (!PartialLoadSpec.detectPartialLoadSpec(loadSpec)) {
        // fingerprint/loadedBytes on the wire without a partial-load wrapper on the segment; shouldn't happen
        // (SegmentChangeRequestLoad.forAnnouncement only stamps them when the loadSpec is partial or a
        // DataSegmentAndLoadProfile carries the profile). Fall back to null so the inventory treats this as a
        // plain load rather than materializing a nonsense profile.
        return null;
      }
      return PartialLoadProfile.forLoaded(loadSpec, fingerprint, loadedBytes);
    }

    private void removeSegment(final DataSegment segment, boolean fullSync)
    {
      if (druidServer.removeDataSegment(segment.getId()) != null) {
        runSegmentCallbacks(
            new Function<>()
            {
              @Override
              public CallbackAction apply(SegmentCallback input)
              {
                return input.segmentRemoved(druidServer.getMetadata(), segment);
              }
            }
        );
      } else if (!fullSync) {
        // duplicates can happen when doing a full sync from a 'reset', so only warn for dupes on delta changes
        log.warn(
            "Not running cleanup or callbacks for non-existing segment[%s] on server[%s]",
            segment.getId(),
            druidServer.getName()
        );
      }
    }
  }
}
