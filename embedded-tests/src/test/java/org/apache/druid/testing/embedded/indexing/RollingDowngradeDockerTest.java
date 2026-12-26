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
import org.apache.druid.testing.DruidCommand.Server;
import org.apache.druid.testing.embedded.docker.DruidContainerResource;
import org.apache.druid.testing.embedded.docker.LatestImageDockerTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Verifies that the release query services can read a segment published by the candidate. */
public class RollingDowngradeDockerTest extends RollingUpdateTestBase implements LatestImageDockerTest
{
  RollingDowngradeDockerTest()
  {
    super(DruidContainerResource.getTestDruidImageName(), previousVersionImage());
  }

  @Test
  void testReleaseReadsCandidateSegment() throws Exception
  {
    ingest(overlordClient(overlord), "01", "candidate");
    final JsonNode published = awaitQueryableSegments(broker, historical, 1);
    verifyItems(broker, "candidate");

    // The release Coordinator must be leading before it can assign the segment to the release Historical.
    final ServiceContainer releaseCoordinator = startReplacement(Server.COORDINATOR);
    retire(coordinator);
    awaitRouterDiscovery(router, broker);
    awaitLeader(router, releaseCoordinator);

    final ServiceContainer releaseBroker = startReplacement(Server.BROKER);
    Assertions.assertEquals(published, awaitQueryableSegments(releaseBroker, historical, 1));
    verifyItems(releaseBroker, "candidate");
    retire(broker);

    final ServiceContainer releaseHistorical = startReplacement(Server.HISTORICAL);
    awaitSegments(releaseBroker, releaseHistorical, published);
    retire(historical);
    verifyItems(releaseBroker, "candidate");
  }
}
