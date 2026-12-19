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

package org.apache.druid.testing.embedded;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.client.broker.Broker;
import org.apache.druid.client.broker.BrokerClient;
import org.apache.druid.client.broker.BrokerClientImpl;
import org.apache.druid.client.coordinator.Coordinator;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.coordinator.CoordinatorClientConfig;
import org.apache.druid.client.indexing.IndexingService;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.annotations.EscalatedGlobal;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.query.http.ClientSqlQuery;
import org.apache.druid.rpc.FixedServiceLocator;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.ServiceClient;
import org.apache.druid.rpc.ServiceClientFactory;
import org.apache.druid.rpc.ServiceClientFactoryImpl;
import org.apache.druid.rpc.ServiceLocation;
import org.apache.druid.rpc.ServiceLocator;
import org.apache.druid.rpc.StandardRetryPolicy;
import org.apache.druid.rpc.guice.ServiceClientModule;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.server.security.Escalator;
import org.apache.druid.sql.http.ResultFormat;

import javax.annotation.Nullable;
import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Client to make requests to various services in an embedded test cluster.
 *
 * @see #onLeaderOverlord(Function)
 * @see #onLeaderCoordinator(Function)
 * @see #onAnyBroker(Function)
 */
public class EmbeddedServiceClient
{
  private final EmbeddedDruidCluster cluster;
  private final ServiceClientModule module;

  private final ServiceClientFactory clientFactory;
  private final ServiceClient coordinatorServiceClient;
  private final ServiceClient overlordServiceClient;
  private final ServiceClient brokerServiceClient;

  private final ScheduledExecutorService clientConnectExec;
  private final StatusResponseHandler responseHandler;

  private EmbeddedServiceClient(EmbeddedDruidCluster cluster, Escalator escalator)
  {
    // Use a ServiceClientModule to create the various clients
    this.module = new ServiceClientModule();
    this.cluster = cluster;
    this.clientConnectExec = ScheduledExecutors.fixed(4, "ServiceClientFactory-%d");
    this.responseHandler = StatusResponseHandler.getInstance();

    // If this server is stopped, the client becomes invalid
    final EmbeddedDruidServer<?> anyServer = cluster.anyServer();

    final HttpClient escalatedHttpClient =
        escalator == null
        ? anyServer.bindings().escalatedHttpClient()
        : escalator.createEscalatedClient(anyServer.bindings().globalHttpClient());

    // Create service clients
    this.clientFactory = new ServiceClientFactoryImpl(escalatedHttpClient, clientConnectExec);
    this.overlordServiceClient = module.makeServiceClientForOverlord(
        clientFactory,
        anyServer.bindings().getInstance(ServiceLocator.class, IndexingService.class)
    );

    this.brokerServiceClient = module.makeServiceClientForBroker(
        clientFactory,
        anyServer.bindings().getInstance(ServiceLocator.class, Broker.class)
    );
    this.coordinatorServiceClient = module.makeServiceClientForCoordinator(
        clientFactory,
        anyServer.bindings().getInstance(ServiceLocator.class, Coordinator.class),
        new CoordinatorClientConfig()
    );
  }

  /**
   * Creates a client that uses the {@link Escalator} bound to the embedded servers.
   */
  public static EmbeddedServiceClient create(EmbeddedDruidCluster cluster)
  {
    return new EmbeddedServiceClient(cluster, null);
  }

  /**
   * Creates a client using the specified {@link Escalator}. All requests made by this
   * client will use the given escalator.
   */
  public static EmbeddedServiceClient create(EmbeddedDruidCluster cluster, Escalator escalator)
  {
    return new EmbeddedServiceClient(cluster, escalator);
  }

  /**
   * Stops the executor service used by this client.
   */
  public void stop() throws InterruptedException
  {
    clientConnectExec.shutdownNow();
    clientConnectExec.awaitTermination(1, TimeUnit.MINUTES);
  }

  @Nullable
  public <T> T onLeaderCoordinator(
      Function<ObjectMapper, RequestBuilder> request,
      TypeReference<T> resultType
  )
  {
    return makeRequest(request, resultType, coordinatorServiceClient, getMapper(EmbeddedCoordinator.class));
  }

  public <T> T onLeaderCoordinator(Function<CoordinatorClient, ListenableFuture<T>> coordinatorApi)
  {
    return getResult(coordinatorApi.apply(createCoordinatorClient()));
  }

  public <T> T onLeaderCoordinatorSync(Function<CoordinatorClient, T> coordinatorApi)
  {
    return coordinatorApi.apply(createCoordinatorClient());
  }

  public <T> T onLeaderOverlord(Function<OverlordClient, ListenableFuture<T>> overlordApi)
  {
    return getResult(overlordApi.apply(createOverlordClient()));
  }

  @Nullable
  public <T> T onLeaderOverlord(
      Function<ObjectMapper, RequestBuilder> request,
      TypeReference<T> resultType
  )
  {
    return makeRequest(request, resultType, overlordServiceClient, getMapper(EmbeddedOverlord.class));
  }

  public <T> T onAnyBroker(Function<BrokerClient, ListenableFuture<T>> brokerApi)
  {
    return getResult(brokerApi.apply(createBrokerClient()));
  }

  public <T> T onAnyBroker(
      Function<ObjectMapper, RequestBuilder> request,
      TypeReference<T> resultType
  )
  {
    return makeRequest(request, resultType, brokerServiceClient, getMapper(EmbeddedBroker.class));
  }

  /**
   * Executes an API call on a specific broker. Unlike {@link #onAnyBroker(Function)},
   * this method allows targeting a specific broker instance.
   *
   * @param targetBroker the specific broker to target
   * @param brokerApi    function that receives a {@link BrokerClient} and returns a future
   */
  public <T> T onTargetBroker(EmbeddedBroker targetBroker, Function<BrokerClient, ListenableFuture<T>> brokerApi)
  {
    return getResult(brokerApi.apply(createBrokerClientForBroker(targetBroker)));
  }

  /**
   * Executes an API call on a specific broker asynchronously, returning the future directly.
   *
   * @param targetBroker the specific broker to target
   * @param brokerApi    function that receives a {@link BrokerClient} and returns a future
   */
  public <T> ListenableFuture<T> onTargetBrokerAsync(
      EmbeddedBroker targetBroker,
      Function<BrokerClient, ListenableFuture<T>> brokerApi
  )
  {
    return brokerApi.apply(createBrokerClientForBroker(targetBroker));
  }

  /**
   * Creates a {@link BrokerClient} that targets a specific broker using a {@link FixedServiceLocator}.
   */
  private BrokerClient createBrokerClientForBroker(EmbeddedBroker targetBroker)
  {
    final ServerReferencesProvider bindings = targetBroker.bindings();
    return createBrokerClient(
        bindings.getInstance(ServiceClientFactory.class, EscalatedGlobal.class),
        bindings.jsonMapper(),
        ServiceLocation.fromDruidNode(bindings.selfNode())
    );
  }

  private static BrokerClient createBrokerClient(
      final ServiceClientFactory clientFactory,
      final ObjectMapper mapper,
      final ServiceLocation location
  )
  {
    return new BrokerClientImpl(fixedClient(clientFactory, NodeRole.BROKER.getJsonName(), location), mapper);
  }

  private static ServiceClient fixedClient(
      final ServiceClientFactory factory,
      final String serviceName,
      final ServiceLocation location
  )
  {
    return factory.makeClient(serviceName, new FixedServiceLocator(location), StandardRetryPolicy.noRetries());
  }

  /**
   * Submits the given SQL query to any of the brokers (using {@code BrokerClient})
   * of the cluster.
   *
   * @return The result of the SQL as a single CSV string.
   */
  public String runSql(String sql, Object... args)
  {
    return runSql(sql, null, args);
  }

  public String runSql(
      final String sql,
      @Nullable final Map<String, Object> context,
      final Object... args
  )
  {
    try {
      return onAnyBroker(b -> submitSql(b, StringUtils.format(sql, args), ResultFormat.CSV, context)).trim();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Runs SQL once through a specific Broker or Router and returns the rows as JSON arrays.
   * The endpoint must be reachable from the test JVM.
   */
  public JsonNode runSqlAt(final URI endpoint, final String sql)
      throws IOException, InterruptedException
  {
    final ObjectMapper mapper = cluster.anyServer().bindings().jsonMapper();
    final BrokerClient client = createBrokerClient(clientFactory, mapper, ServiceLocation.fromUri(endpoint));
    return mapper.readTree(awaitResponse(endpoint, submitSql(client, sql, ResultFormat.ARRAY, null)));
  }

  /** Creates a client for an Overlord at a test-JVM-reachable address. */
  public OverlordClient overlordClientAt(final URI endpoint, final ObjectMapper mapper)
  {
    final ServiceClient client = fixedClient(clientFactory, NodeRole.OVERLORD.getJsonName(), ServiceLocation.fromUri(endpoint));
    return module.makeOverlordClient(mapper, client);
  }

  private static <T> T awaitResponse(final URI endpoint, final ListenableFuture<T> response)
      throws IOException, InterruptedException
  {
    try {
      return FutureUtils.get(response, true);
    }
    catch (ExecutionException e) {
      throw new IOException("Request to " + endpoint + " failed: " + e.getCause(), e.getCause());
    }
  }

  private static ListenableFuture<String> submitSql(
      final BrokerClient client,
      final String sql,
      final ResultFormat resultFormat,
      @Nullable final Map<String, Object> context
  )
  {
    return client.submitSqlQuery(new ClientSqlQuery(sql, resultFormat.name(), false, false, false, context, null));
  }

  @Nullable
  private <T> T makeRequest(
      Function<ObjectMapper, RequestBuilder> request,
      TypeReference<T> resultType,
      ServiceClient serviceClient,
      ObjectMapper mapper
  )
  {
    final RequestBuilder requestBuilder = request.apply(mapper);

    try {
      StatusResponseHolder response = serviceClient.request(requestBuilder, responseHandler);

      // Handle all success status codes
      final int statusCode = response.getStatus().code();
      if (statusCode < 200 || statusCode >= 300) {
        throw new ISE(
            "Request[%s] failed with status[%s] content[%s].",
            requestBuilder.toString(),
            response.getStatus(),
            response.getContent()
        );
      }

      if (resultType == null) {
        return null;
      } else {
        return mapper.readValue(response.getContent(), resultType);
      }
    }
    catch (Exception e) {
      Throwables.throwIfUnchecked(e);
      throw new RuntimeException(e);
    }
  }

  private CoordinatorClient createCoordinatorClient()
  {
    return module.makeCoordinatorClient(getMapper(EmbeddedCoordinator.class), coordinatorServiceClient);
  }

  OverlordClient createOverlordClient()
  {
    return module.makeOverlordClient(getMapper(EmbeddedOverlord.class), overlordServiceClient);
  }

  private BrokerClient createBrokerClient()
  {
    return module.makeBrokerClient(getMapper(EmbeddedBroker.class), brokerServiceClient);
  }

  private <S extends EmbeddedDruidServer<S>> ObjectMapper getMapper(Class<S> serverType)
  {
    return cluster.findServerOfType(serverType).bindings().jsonMapper();
  }

  private static <T> T getResult(ListenableFuture<T> future)
  {
    return FutureUtils.getUnchecked(future, true);
  }
}
