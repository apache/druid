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

package org.apache.druid.testing.embedded.docker;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.client.coordinator.Coordinator;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.ServiceClient;
import org.apache.druid.rpc.indexing.SegmentUpdateResponse;
import org.apache.druid.testing.DruidCommand;
import org.apache.druid.testing.DruidContainer;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.indexing.IngestionSmokeTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;

import java.util.Map;

/**
 * Runs some basic ingestion tests using Coordinator and Overlord at version
 * {@link DruidContainer.Image#APACHE_31} and other services at current version
 * to test backward compatibility.
 * <p>
 * This test does not implement {@link LatestImageDockerTest} and runs in the
 * {@code mvn test} phase.
 */
public class IngestionBackwardCompatibilityDockerTest extends IngestionSmokeTest
{
  @Override
  protected EmbeddedDruidCluster addServers(EmbeddedDruidCluster cluster)
  {
    DruidContainerResource containerOverlord = new DruidContainerResource(DruidCommand.Server.OVERLORD)
        .usingImage(DruidContainer.Image.APACHE_31);
    DruidContainerResource containerCoordinator = new DruidContainerResource(DruidCommand.Server.COORDINATOR)
        .usingImage(DruidContainer.Image.APACHE_31);

    // Add an EmbeddedOverlord to the cluster to use its client and mapper bindings.
    // but ensure that it is not the leader.
    overlord.addProperty("druid.plaintextPort", "7090");

    return cluster
        .useContainerFriendlyHostname()
        .useDefaultTimeoutForLatchableEmitter(60)
        .addServer(eventCollector)
        .addResource(containerOverlord)
        .addResource(containerCoordinator)
        .addServer(overlord)
        .addServer(indexer)
        .addServer(broker)
        .addServer(new EmbeddedHistorical())
        .addServer(new EmbeddedRouter())
        .addCommonProperty(
            "druid.extensions.loadList",
            "[\"druid-s3-extensions\", \"druid-kafka-indexing-service\","
            + "\"druid-multi-stage-query\", \"postgresql-metadata-storage\"]"
        );
  }

  @BeforeEach
  public void verifyOverlordLeader()
  {
    // Verify that the EmbeddedOverlord is not leader i.e. the container Overlord is leader
    Assertions.assertFalse(
        overlord.bindings().overlordLeaderSelector().isLeader()
    );
  }

  @Override
  protected int markSegmentsAsUnused(String dataSource)
  {
    // For old Druid versions, use Coordinator to mark segments as unused
    final ServiceClient coordinatorClient =
        overlord.bindings().getInstance(ServiceClient.class, Coordinator.class);

    try {
      RequestBuilder req = new RequestBuilder(
          HttpMethod.DELETE,
          StringUtils.format("/druid/coordinator/v1/datasources/%s", dataSource)
      );
      BytesFullResponseHolder responseHolder = coordinatorClient.request(
          req,
          new BytesFullResponseHandler()
      );

      final ObjectMapper mapper = overlord.bindings().jsonMapper();
      return mapper.readValue(responseHolder.getContent(), SegmentUpdateResponse.class).getNumChangedSegments();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  protected void validateSupervisorUpdateResponse(Map<String, String> startSupervisorResult, String supervisorId)
  {
    // Older Overlord versions did not include "restarted" in the API response.
    Assertions.assertEquals(Map.of("id", supervisorId), startSupervisorResult);
  }

  @Override
  @Disabled("modified/restarted response semantics and skipRestartIfUnmodified are not supported by the old Overlord")
  public void test_kafkaSupervisor_modifiedAndRestartedCombinations()
  {
    // No-op: the older Overlord returns only {id} and always restarts on submission.
  }

  @Override
  @Disabled("The old Overlord does not report the last lock failure for WAITING tasks")
  public void test_waitingTask_showsConflictingLockInErrorMessage()
  {
    // No-op
  }

  @Override
  protected void waitForNextCoordinatorCacheSync()
  {
    // Wait for full Coordinator cache sync (Druid 31 does not support incremental cache)
    eventCollector.latchableEmitter().waitForNextEvent(
        event -> event.hasMetricName("segment/poll/time")
                      .hasService("druid/coordinator")
    );
  }
}
