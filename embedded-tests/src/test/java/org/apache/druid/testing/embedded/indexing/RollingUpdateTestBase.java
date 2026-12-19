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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.google.common.net.HostAndPort;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.guice.IndexingServiceTuningConfigModule;
import org.apache.druid.indexer.report.IngestionStatsAndErrorsTaskReport;
import org.apache.druid.indexer.report.TaskReport;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.testing.DruidCommand.Server;
import org.apache.druid.testing.DruidContainer;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.auth.HttpUtil;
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
import java.util.Locale;

/** Runs both image versions on a shared Docker network and embedded cluster. */
abstract class RollingUpdateTestBase extends EmbeddedClusterTestBase
{
  enum Image
  {
    RELEASE,
    CANDIDATE
  }

  static final long ROLLOUT_TIMEOUT_MILLIS = 90_000;

  private final Image replacementImage;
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

  RollingUpdateTestBase(final Image initialImage)
  {
    replacementImage = initialImage == Image.RELEASE ? Image.CANDIDATE : Image.RELEASE;
    coordinator = createService(Server.COORDINATOR, initialImage);
    overlord = createService(Server.OVERLORD, initialImage);
    worker = createService(Server.MIDDLE_MANAGER, initialImage);
    historical = createService(Server.HISTORICAL, initialImage);
    broker = createService(Server.BROKER, initialImage);
    router = createService(Server.ROUTER, initialImage);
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
        .useDefaultTimeoutForLatchableEmitter(90)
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

  ServiceContainer startReplacement(final Server command)
  {
    final ServiceContainer node = createService(command, replacementImage);
    replacements.register(node::stop);
    node.beforeStart(cluster);
    node.start();
    node.onStarted(cluster);
    return node;
  }

  @AfterAll
  void stopReplacementContainers() throws IOException
  {
    replacements.close();
  }

  private ServiceContainer createService(final Server command, final Image image)
  {
    final String alias = (image.name() + "-" + command.getName()).toLowerCase(Locale.ROOT);
    final ServiceContainer service = new ServiceContainer(command, alias);
    if (image == Image.CANDIDATE) {
      service.usingTestImage();
    } else {
      final String releaseImage = System.getProperty("druid.test.upgrade.fromImage", "apache/druid:36.0.0");
      service.usingImage(DockerImageName.parse(releaseImage));
    }
    if (command == Server.MIDDLE_MANAGER || command == Server.OVERLORD || command == Server.COORDINATOR) {
      service.addProperty("druid.monitoring.monitors", "[\"org.apache.druid.server.metrics.ServiceStatusMonitor\"]");
      service.addProperty("druid.monitoring.emissionPeriod", "PT1S");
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

  JsonNode runSql(final ServiceContainer server, final String query) throws IOException, InterruptedException
  {
    return cluster.callApi().runSqlAt(server.httpEndpoint, query);
  }

  OverlordClient overlordClient(final ServiceContainer server)
  {
    return cluster.callApi().serviceClient().overlordClientAt(server.httpEndpoint, mapper);
  }

  void disableWorker()
  {
    HttpUtil.makeRequest(
        eventCollector.bindings().escalatedHttpClient(),
        HttpMethod.POST,
        worker.httpEndpoint.resolve("/druid/worker/v1/disable").toString(),
        mapper.createObjectNode(),
        HttpResponseStatus.OK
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
    private URI httpEndpoint;

    private ServiceContainer(final Server command, final String alias)
    {
      super(command);
      advertisedAddress = HostAndPort.fromParts(alias, command.getExposedPorts()[0]);
      addProperty("druid.host", alias);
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
      httpEndpoint = URI.create("http://" + HostAndPort.fromParts(getHost(), mappedPort));
    }
  }

  void awaitLeader(final ServiceContainer router, final ServiceContainer server)
  {
    final String sql = "SELECT server FROM sys.servers WHERE is_leader = 1 AND server = '" + server.address() + "'";
    eventCollector.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("service/heartbeat").hasHost(server.address()).hasDimension("leader", 1)
    );
    final ArrayNode expected = JsonNodeFactory.instance.arrayNode();
    expected.addArray().add(server.address());
    awaitSqlRows(router, sql, expected);
  }

  void awaitSegments(final ServiceContainer endpoint, final ServiceContainer historical, final JsonNode expected)
  {
    cluster.callApi().waitForResult(
        () -> runSql(endpoint, segmentQuery(historical)),
        expected::equals
    ).withTimeoutMillis(ROLLOUT_TIMEOUT_MILLIS).go();
  }

  static String segmentQuery(final ServiceContainer historical)
  {
    return "SELECT segment_id FROM sys.server_segments WHERE server = '"
           + historical.address() + "' ORDER BY segment_id";
  }

  void awaitItems(final ServiceContainer service, final String... items)
  {
    final ArrayNode expected = JsonNodeFactory.instance.arrayNode();
    for (final String item : items) {
      expected.addArray().add(item);
    }
    final String sql = "SELECT item FROM " + dataSource + " ORDER BY __time";
    awaitSqlRows(service, sql, expected);
  }

  void awaitSqlRows(final ServiceContainer service, final String sql, final ArrayNode expected)
  {
    cluster.callApi().waitForResult(
        () -> {
          try {
            return runSql(service, sql);
          }
          catch (IOException e) {
            // A new Broker or Router can still be initializing. Preserve the last request error for the timeout.
            return e;
          }
        },
        expected::equals
    ).withTimeoutMillis(ROLLOUT_TIMEOUT_MILLIS).go();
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
