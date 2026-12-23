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
import org.apache.druid.indexing.overlord.ImmutableWorkerInfo;
import org.apache.druid.indexing.overlord.config.WorkerTaskRunnerConfig;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.testing.DruidCommand.Server;
import org.apache.druid.testing.embedded.docker.DruidContainerResource;
import org.apache.druid.testing.embedded.docker.LatestImageDockerTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/** Set druid.test.upgrade.fromImage to the candidate image to run a same-version rolling restart. */
public class RollingUpgradeDockerTest extends RollingUpdateTestBase implements LatestImageDockerTest
{
  private static final Logger log = new Logger(RollingUpgradeDockerTest.class);

  RollingUpgradeDockerTest()
  {
    super(previousVersionImage(), DruidContainerResource.getTestDruidImageName());
  }

  @Test
  void testRollingUpgrade() throws Exception
  {
    final OverlordClient oldOverlordClient = overlordClient(overlord);
    final String originalTask = ingest(oldOverlordClient, "01", "before");
    final JsonNode original = awaitQueryableSegments(broker, historical, 1);
    awaitRouterDiscovery(router, broker);
    verifyItems(router, "before");

    final ServiceContainer newHistorical = startReplacement(Server.HISTORICAL);
    awaitSegments(router, newHistorical, original);
    final String oldVersion = serverVersion(router, historical);
    final String newVersion = serverVersion(router, newHistorical);
    log.info("Rolling cluster from version [%s] to [%s].", oldVersion, newVersion);
    retire(historical);

    final ServiceContainer newWorker = startReplacement(Server.MIDDLE_MANAGER);
    // The Overlord reports capacity by worker category once the worker registers.
    eventCollector.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("taskSlot/total/count")
                      .hasHost(overlord.address())
                      .hasDimension("category", "target")
    );
    disableWorker();
    eventCollector.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("service/heartbeat")
                      .hasHost(worker.address())
                      .hasDimension(DruidMetrics.STATUS, "Disabled")
    );
    awaitWorkerHandoff(newWorker);
    retire(worker);
    final String mixedTask = ingest(oldOverlordClient, "02", "mixed");
    awaitQueryableSegments(broker, newHistorical, 2);
    verifyItems(router, "before", "mixed");

    final ServiceContainer newBroker = startReplacement(Server.BROKER);
    awaitQueryableSegments(newBroker, newHistorical, 2);
    verifyItems(newBroker, "before", "mixed");
    retire(broker);

    final ServiceContainer newRouter = startReplacement(Server.ROUTER);
    awaitRouterDiscovery(newRouter, newBroker);
    verifyItems(newRouter, "before", "mixed");
    retire(router);

    final ServiceContainer newOverlord = startReplacement(Server.OVERLORD);
    retire(overlord);
    awaitLeader(newRouter, newOverlord);
    final ServiceContainer newCoordinator = startReplacement(Server.COORDINATOR);
    retire(coordinator);
    awaitLeader(newRouter, newCoordinator);

    for (final ServiceContainer node : List.of(newWorker, newBroker, newRouter, newOverlord, newCoordinator)) {
      Assertions.assertEquals(newVersion, serverVersion(newRouter, node), node::address);
    }
    for (final String id : List.of(originalTask, mixedTask)) {
      final JsonNode rows = runSql(newRouter, "SELECT \"status\" FROM sys.tasks WHERE task_id = '" + id + "'");
      Assertions.assertEquals(1, rows.size(), id);
      Assertions.assertEquals("SUCCESS", rows.required(0).required(0).asText(), id);
    }

    ingest(overlordClient(newOverlord), "03", "after");
    final JsonNode finalSegments = awaitQueryableSegments(newBroker, newHistorical, 3);
    verifyItems(newRouter, "before", "mixed", "after");
    // Sorted IDs place the original (earliest) interval first.
    Assertions.assertEquals(original.get(0), finalSegments.get(0));
  }

  private void awaitWorkerHandoff(final ServiceContainer newWorker)
  {
    final TypeReference<List<ImmutableWorkerInfo>> workerList = new TypeReference<>() {};
    final String minVersion = new WorkerTaskRunnerConfig().getMinWorkerVersion();
    // Older Overlords report an empty worker version when disabled. Newer Overlords return an explicit disabled flag.
    cluster.callApi().waitForResult(
        () -> overlord.get("/druid/indexer/v1/workers", workerList),
        workers -> workers.stream().anyMatch(info -> worker.address().equals(info.getWorker().getHost())
                                                     && !info.isValidVersion(minVersion)
                                                     && info.getRunningTasks().isEmpty())
                   && workers.stream().anyMatch(info -> newWorker.address().equals(info.getWorker().getHost())
                                                        && info.isValidVersion(minVersion))
    ).go();
  }

  private String serverVersion(final ServiceContainer router, final ServiceContainer server) throws Exception
  {
    final String sql = "SELECT \"version\" FROM sys.servers WHERE server = '" + server.address() + "'";
    final JsonNode rows = runSql(router, sql);
    Assertions.assertEquals(1, rows.size(), server::address);
    final JsonNode version = rows.required(0).required(0);
    Assertions.assertTrue(version.isTextual() && !version.asText().isBlank(), server::address);
    return version.asText();
  }
}
