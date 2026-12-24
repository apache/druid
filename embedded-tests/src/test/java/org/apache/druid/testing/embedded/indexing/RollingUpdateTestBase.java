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

package org.apache.druid.testing.embedded.indexing;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.google.common.net.HostAndPort;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.guice.IndexingServiceTuningConfigModule;
import org.apache.druid.guice.annotations.EscalatedGlobal;
import org.apache.druid.indexer.report.IngestionStatsAndErrorsTaskReport;
import org.apache.druid.indexer.report.TaskReport;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.http.ClientSqlQuery;
import org.apache.druid.rpc.FixedServiceLocator;
import org.apache.druid.rpc.IgnoreHttpResponseHandler;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.ServiceClient;
import org.apache.druid.rpc.ServiceClientFactory;
import org.apache.druid.rpc.ServiceLocation;
import org.apache.druid.rpc.StandardRetryPolicy;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.rpc.indexing.OverlordClientImpl;
import org.apache.druid.server.router.TieredBrokerConfig;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.testing.DruidCommand.Server;
import org.apache.druid.testing.DruidContainer;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.docker.DruidContainerResource;
import org.apache.druid.testing.embedded.emitter.LatchableEmitterModule;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.testing.embedded.psql.PostgreSQLMetadataResource;
import org.apache.druid.testing.embedded.s3.S3StorageResource;
import org.apache.druid.testing.embedded.server.EmbeddedEventCollector;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.URI;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.regex.Pattern;

/** Runs both image versions on a shared Docker network and embedded cluster. */
abstract class RollingUpdateTestBase extends EmbeddedClusterTestBase
{
  private static final Pattern RELEASE_TAG_PATTERN = Pattern.compile("\\d+\\.\\d+\\.\\d+");

  private final String targetImage;
  private String targetVersion;
  private final Closer replacements = Closer.create();
  @AutoClose
  private final Network network = Network.newNetwork();
  final EmbeddedEventCollector eventCollector = new EmbeddedEventCollector()
      .addProperty("druid.emitter", "latching");
  final ServiceContainer coordinator;
  final ServiceContainer overlord;
  final ServiceContainer worker;
  final ServiceContainer historical;
  final ServiceContainer broker;
  final ServiceContainer router;
  private ObjectMapper mapper;

  RollingUpdateTestBase(final String sourceImage, final String targetImage)
  {
    this.targetImage = targetImage;
    final String tag = DockerImageName.parse(targetImage).getVersionPart();
    final boolean candidate = targetImage.equals(DruidContainerResource.getTestDruidImageName());
    targetVersion = System.getProperty(
        candidate ? "druid.test.upgrade.candidateVersion" : "druid.test.upgrade.fromVersion",
        RELEASE_TAG_PATTERN.matcher(tag).matches() ? tag : null
    );
    coordinator = createService(Server.COORDINATOR, sourceImage, "source");
    overlord = createService(Server.OVERLORD, sourceImage, "source");
    worker = createService(Server.MIDDLE_MANAGER, sourceImage, "source");
    historical = createService(Server.HISTORICAL, sourceImage, "source");
    broker = createService(Server.BROKER, sourceImage, "source");
    router = createService(Server.ROUTER, sourceImage, "source");
  }

  static String previousVersionImage()
  {
    return System.getProperty(
        "druid.test.upgrade.fromImage",
        DruidContainerResource.COMPATIBILITY_IMAGE.asCanonicalNameString()
    );
  }

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    // Retain separate container logs and bind mounts for repeated image combinations.
    eventCollector.addBeforeStartHook((fixture, server) -> fixture.setTestClassName(
        getClass().getSimpleName() + "/" + IdUtils.getRandomId()
    ));
    return EmbeddedDruidCluster.withZookeeper()
        .useContainerFriendlyHostname()
        .addResource(new PostgreSQLMetadataResource())
        .addResource(new S3StorageResource())
        .addExtension(LatchableEmitterModule.class)
        .useDefaultTimeoutForLatchableEmitter(60)
        .addCommonProperty("druid.emitter", "http")
        .addCommonProperty("druid.emitter.http.recipientBaseUrl", eventCollector.getMetricsUrl())
        .addCommonProperty("druid.emitter.http.flushMillis", "500")
        .addServer(eventCollector)
        .addCommonProperty("druid.extensions.loadList", "[\"postgresql-metadata-storage\",\"druid-s3-extensions\"]")
        .addResource(coordinator)
        .addResource(overlord)
        .addResource(worker)
        .addResource(historical)
        .addResource(broker)
        .addResource(router);
  }

  @BeforeEach
  void configureTaskMapper()
  {
    mapper = eventCollector.bindings().jsonMapper().copy()
                           .registerModules(new IndexingServiceTuningConfigModule().getJacksonModules());
  }

  ServiceContainer startReplacement(final Server command) throws InterruptedException, ExecutionException, IOException
  {
    final ServiceContainer node = createService(command, targetImage, "target");
    replacements.register(node::stop);
    node.beforeStart(cluster);
    node.start();
    node.onStarted(cluster);
    // For a custom image with no expected version, use the first replacement's advertised version as the baseline.
    if (targetVersion == null) {
      final JsonNode status = node.get("/status", new TypeReference<>() {});
      final JsonNode version = status.required("version");
      Assertions.assertTrue(
          version.isTextual() && !version.asText().isBlank() && !"unknown".equals(version.asText()),
          node::address
      );
      targetVersion = version.textValue();
    }
    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("service/heartbeat")
                      .hasHost(node.address())
                      .hasDimension(DruidMetrics.VERSION, targetVersion)
    );
    return node;
  }

  @AfterAll
  void stopReplacementContainers() throws IOException
  {
    replacements.close();
  }

  private ServiceContainer createService(final Server command, final String image, final String generation)
  {
    final ServiceContainer service = new ServiceContainer(command, generation + "-" + StringUtils.toLowerCase(command.getName()));
    service.usingImage(DockerImageName.parse(image));
    if (command == Server.MIDDLE_MANAGER || command == Server.OVERLORD || command == Server.COORDINATOR) {
      service.addProperty(
          "druid.monitoring.monitors",
          "[\"org.apache.druid.server.metrics.ServiceStatusMonitor\",\"org.apache.druid.server.metrics.TaskSlotCountStatsMonitor\"]"
      );
      service.addProperty("druid.monitoring.emissionPeriod", "PT1S");
    } else if ("target".equals(generation)) {
      service.addProperty("druid.monitoring.emissionPeriod", "PT1S");
      service.addProperty("druid.monitoring.monitors", "[\"org.apache.druid.server.metrics.ServiceStatusMonitor\"]");
    }
    if (command == Server.MIDDLE_MANAGER) {
      service.addProperty("druid.worker.category", generation);
    }
    service.addProperty("druid.processing.numThreads", "1");
    service.addProperty("druid.processing.numMergeBuffers", "2");
    service.addProperty("druid.processing.buffer.sizeBytes", "8MiB");
    service.addProperty("druid.coordinator.startDelay", "PT0S");
    service.addProperty("druid.coordinator.period", "PT1S");
    service.addProperty("druid.manager.segments.pollDuration", "PT1S");
    service.addProperty("druid.server.http.unannouncePropagationDelay", "PT2S");
    service.addProperty("druid.worker.capacity", "1");
    service.addProperty("druid.indexer.runner.javaOptsArray", "[\"-Xmx256m\",\"-XX:ActiveProcessorCount=2\"]");
    service.addProperty("druid.segment.handoff.pollDuration", "PT0.25S");
    service.addProperty("druid.sql.planner.metadataRefreshPeriod", "PT1S");
    service.addProperty("druid.router.pollPeriod", "PT1S");
    service.addProperty("druid.broker.cache.useCache", "false");
    service.addProperty("druid.broker.cache.populateCache", "false");
    return service;
  }

  JsonNode runSql(final ServiceContainer server, final String query)
      throws IOException, InterruptedException, ExecutionException
  {
    final RequestBuilder request = new RequestBuilder(HttpMethod.POST, "/druid/v2/sql/").jsonContent(
        mapper,
        new ClientSqlQuery(query, ResultFormat.ARRAY.name(), false, false, false, null, null)
    );
    final BytesFullResponseHolder response = server.client.request(request, new BytesFullResponseHandler());
    return mapper.readTree(response.getContent());
  }

  OverlordClient overlordClient(final ServiceContainer server)
  {
    return new OverlordClientImpl(server.client, mapper);
  }

  void disableWorker() throws InterruptedException, ExecutionException
  {
    worker.client.request(
        new RequestBuilder(HttpMethod.POST, "/druid/worker/v1/disable"),
        IgnoreHttpResponseHandler.INSTANCE
    );
  }

  static void retire(final DruidContainerResource resource)
  {
    // Let Druid unannounce and finish in-flight queries before removing the container.
    final DruidContainer container = resource.getContainer();
    container.getDockerClient().stopContainerCmd(container.getContainerId()).withTimeout(30).exec();
    resource.stop();
  }

  /** Gives each service a discoverable Docker alias and a separate endpoint for the test JVM. */
  final class ServiceContainer extends DruidContainerResource
  {
    private final HostAndPort advertisedAddress;
    private ServiceClient client;

    private ServiceContainer(final Server command, final String alias)
    {
      super(command);
      advertisedAddress = HostAndPort.fromParts(alias, command.getExposedPorts()[0]);
      addProperty("druid.host", alias);
    }

    <T> T get(final String path, final TypeReference<T> responseType)
        throws InterruptedException, ExecutionException, IOException
    {
      final BytesFullResponseHolder response = client.request(
          new RequestBuilder(HttpMethod.GET, path),
          new BytesFullResponseHandler()
      );
      return mapper.readValue(response.getContent(), responseType);
    }

    String address()
    {
      return advertisedAddress.toString();
    }

    @Override
    protected DruidContainer createContainer()
    {
      final DruidContainer container = super.createContainer()
          .withNetwork(network)
          .withNetworkAliases(advertisedAddress.getHost())
          .withEnv("JAVA_OPTS", "-Xms128m -Xmx384m -XX:MaxDirectMemorySize=160m -XX:ActiveProcessorCount=2");
      // Allow both generations of this role to expose the same container port.
      container.setPortBindings(Collections.emptyList());
      return container;
    }

    @Override
    public void start()
    {
      super.start();
      final int mappedPort = getMappedPort(advertisedAddress.getPort());
      final URI endpoint = URI.create("http://" + HostAndPort.fromParts(getHost(), mappedPort));
      final ServiceClientFactory factory = eventCollector.bindings().getInstance(ServiceClientFactory.class, EscalatedGlobal.class);
      client = factory.makeClient(
          address(),
          new FixedServiceLocator(ServiceLocation.fromUri(endpoint)),
          StandardRetryPolicy.noRetries()
      );
    }
  }

  void awaitRouterDiscovery(final ServiceContainer router, final ServiceContainer broker)
  {
    final TypeReference<Map<String, List<String>>> brokerMap = new TypeReference<>() {};
    cluster.callApi().waitForResult(
        () -> router.get("/druid/router/v1/brokers", brokerMap),
        services -> List.of(broker.address()).equals(services.get(TieredBrokerConfig.DEFAULT_BROKER_SERVICE_NAME))
    ).go();
  }

  void awaitLeader(final ServiceContainer router, final ServiceContainer server) throws Exception
  {
    final String sql = "SELECT server FROM sys.servers WHERE is_leader = 1 AND server = '" + server.address() + "'";
    eventCollector.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("service/heartbeat").hasHost(server.address()).hasDimension("leader", 1)
    );
    final ArrayNode expected = JsonNodeFactory.instance.arrayNode();
    expected.addArray().add(server.address());
    cluster.callApi().waitForResult(() -> runSql(router, sql), expected::equals).go();
  }

  void awaitSegments(final ServiceContainer endpoint, final ServiceContainer historical, final JsonNode expected)
      throws Exception
  {
    eventCollector.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/loadQueue/success")
                      .hasDimension("server", historical.address())
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        aggregate -> aggregate.hasSumAtLeast(expected.size())
    );
    cluster.callApi().waitForResult(() -> runSql(endpoint, segmentQuery(historical)), expected::equals).go();
  }

  static String segmentQuery(final ServiceContainer historical)
  {
    return "SELECT segment_id FROM sys.server_segments WHERE server = '"
           + historical.address() + "' ORDER BY segment_id";
  }

  JsonNode awaitQueryableSegments(final ServiceContainer broker, final ServiceContainer historical, final int segments)
  {
    eventCollector.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/schemaCache/refresh/count")
                      .hasHost(broker.address())
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        aggregate -> aggregate.hasSumAtLeast(segments)
    );
    // A refresh can precede the table rebuild. Later segments can also keep the same row signature.
    final String columnQuery = "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'druid'"
                               + " AND TABLE_NAME = '" + StringUtils.escapeSql(dataSource) + "' AND COLUMN_NAME = 'item'";
    cluster.callApi().waitForResult(() -> runSql(broker, columnQuery), columns -> columns.size() == 1).go();
    return cluster.callApi().waitForResult(
        () -> runSql(broker, segmentQuery(historical)),
        rows -> rows.size() == segments
    ).go();
  }

  void verifyItems(final ServiceContainer service, final String... items) throws Exception
  {
    final ArrayNode expected = JsonNodeFactory.instance.arrayNode();
    for (final String item : items) {
      expected.addArray().add(item);
    }
    final String sql = "SELECT item FROM " + dataSource + " ORDER BY __time";
    Assertions.assertEquals(expected, runSql(service, sql), service::address);
  }

  String ingest(
      final OverlordClient overlord,
      final String day,
      final String item
  ) throws Exception
  {
    final String id = EmbeddedClusterApis.newTaskId(dataSource);
    final IndexTask task =
        MoreResources.Task.BASIC_INDEX.get()
                                      .dataSource(dataSource)
                                      .inlineInputSourceWithData("2025-01-" + day + "," + item + ",1")
                                      .tuningConfig(c -> c.withAwaitSegmentAvailabilityTimeoutMillis(60_000L))
                                      .withId(id);
    FutureUtils.get(overlord.runTask(id, task), true);
    EmbeddedClusterApis.waitForTaskToSucceed(id, eventCollector.latchableEmitter(), overlord);
    final TaskReport.ReportMap reports = FutureUtils.get(overlord.taskReportAsMap(id), true);
    final IngestionStatsAndErrorsTaskReport ingestionReport = reports
        .<IngestionStatsAndErrorsTaskReport>findReport(IngestionStatsAndErrorsTaskReport.REPORT_KEY)
        .orElseThrow(() -> new AssertionError("Missing ingestion report for task " + id));
    Assertions.assertTrue(
        ingestionReport.getPayload().isSegmentAvailabilityConfirmed(),
        () -> "Worker did not confirm segment handoff with the Coordinator for task " + id + " (" + item + ")"
    );
    return id;
  }
}
