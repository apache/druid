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

package org.apache.druid.server.http;

import com.google.common.collect.ImmutableMap;
import it.unimi.dsi.fastutil.objects.Object2LongMap;
import it.unimi.dsi.fastutil.objects.Object2LongOpenHashMap;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.server.coordinator.DruidCoordinator;
import org.apache.druid.server.coordinator.HistoricalReplicationStatus;
import org.apache.druid.server.coordinator.duty.DutyGroupStatus;
import org.apache.druid.server.coordinator.loading.TestLoadQueuePeon;
import org.easymock.EasyMock;
import org.joda.time.DateTime;
import org.joda.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.ws.rs.core.Response;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class CoordinatorResourceTest
{
  private DruidCoordinator mock;

  @BeforeEach
  public void setUp()
  {
    mock = EasyMock.createStrictMock(DruidCoordinator.class);
  }

  @AfterEach
  public void tearDown()
  {
    EasyMock.verify(mock);
  }

  @Test
  public void testLeader()
  {
    EasyMock.expect(mock.getCurrentLeader()).andReturn("boz").once();
    EasyMock.replay(mock);

    final Response response = new CoordinatorResource(mock).getLeader();
    Assertions.assertEquals("boz", response.getEntity());
    Assertions.assertEquals(200, response.getStatus());
  }

  @Test
  public void testGetHistoricalReplicationStatus()
  {
    final HistoricalReplicationStatus replicated = new HistoricalReplicationStatus(true, 100, 0);
    final HistoricalReplicationStatus underReplicated = new HistoricalReplicationStatus(false, 100, 1);
    EasyMock.expect(mock.getHistoricalReplicationStatus("historical1:8083", 1)).andReturn(replicated).once();
    EasyMock.expect(mock.getHistoricalReplicationStatus("historical2:8083", 1)).andReturn(underReplicated).once();
    EasyMock.replay(mock);

    final CoordinatorResource resource = new CoordinatorResource(mock);
    final Response response1 = resource.getHistoricalReplicationStatus("historical1:8083", 1);
    Assertions.assertEquals(replicated, response1.getEntity());
    Assertions.assertEquals(200, response1.getStatus());

    final Response response2 = resource.getHistoricalReplicationStatus("historical2:8083", 1);
    Assertions.assertEquals(underReplicated, response2.getEntity());
    Assertions.assertEquals(200, response2.getStatus());
  }

  @Test
  public void testGetHistoricalReplicationStatus_withMinReplicas()
  {
    final HistoricalReplicationStatus status = new HistoricalReplicationStatus(false, 100, 5);
    EasyMock.expect(mock.getHistoricalReplicationStatus("historical1:8083", 3)).andReturn(status).once();
    EasyMock.replay(mock);

    final Response response = new CoordinatorResource(mock).getHistoricalReplicationStatus("historical1:8083", 3);
    Assertions.assertEquals(status, response.getEntity());
    Assertions.assertEquals(200, response.getStatus());
  }

  @Test
  public void testGetHistoricalReplicationStatus_unknownHistorical_returns404()
  {
    EasyMock.expect(mock.getHistoricalReplicationStatus("unknown:8083", 1)).andReturn(null).once();
    EasyMock.replay(mock);

    final Response response = new CoordinatorResource(mock).getHistoricalReplicationStatus("unknown:8083", 1);
    Assertions.assertEquals(404, response.getStatus());
  }

  @Test
  public void testGetHistoricalReplicationStatus_noHistorical_returns400()
  {
    EasyMock.replay(mock);

    final CoordinatorResource resource = new CoordinatorResource(mock);
    Assertions.assertEquals(400, resource.getHistoricalReplicationStatus(null, 1).getStatus());
    Assertions.assertEquals(400, resource.getHistoricalReplicationStatus("", 2).getStatus());
  }

  @Test
  public void testGetHistoricalReplicationStatus_invalidMinReplicas_returns400()
  {
    EasyMock.replay(mock);

    final CoordinatorResource resource = new CoordinatorResource(mock);
    Assertions.assertEquals(400, resource.getHistoricalReplicationStatus("historical1:8083", 0).getStatus());
    Assertions.assertEquals(400, resource.getHistoricalReplicationStatus("historical1:8083", -1).getStatus());
  }

  @Test
  public void testIsLeader()
  {
    EasyMock.expect(mock.isLeader()).andReturn(true).once();
    EasyMock.expect(mock.isLeader()).andReturn(false).once();
    EasyMock.replay(mock);

    // true
    final Response response1 = new CoordinatorResource(mock).isLeader();
    Assertions.assertEquals(ImmutableMap.of("leader", true), response1.getEntity());
    Assertions.assertEquals(200, response1.getStatus());

    // false
    final Response response2 = new CoordinatorResource(mock).isLeader();
    Assertions.assertEquals(ImmutableMap.of("leader", false), response2.getEntity());
    Assertions.assertEquals(404, response2.getStatus());
  }

  @Test
  public void testGetLoadStatusSimple()
  {
    EasyMock.expect(mock.getLoadManagementPeons())
            .andReturn(ImmutableMap.of("hist1", new TestLoadQueuePeon()))
            .once();
    EasyMock.replay(mock);

    final Response response = new CoordinatorResource(mock).getLoadQueue("true", null);
    Assertions.assertEquals(
        ImmutableMap.of(
            "hist1",
            ImmutableMap.of(
                "segmentsToDrop", 0,
                "segmentsToLoad", 0,
                "segmentsToLoadSize", 0L,
                "segmentsToDropSize", 0L,
                "expectedLoadTimeMillis", 0L
            )
        ),
        response.getEntity()
    );
    Assertions.assertEquals(200, response.getStatus());
  }

  @Test
  public void testGetLoadStatus_full_queryableSegmentsOnly()
  {
    final Map<String, Object2LongMap<String>> underReplicated = Map.of("tier1", new Object2LongOpenHashMap<>());
    EasyMock.expect(mock.getTierToDatasourceToUnderReplicatedCount(false, true)).andReturn(underReplicated).once();
    EasyMock.expect(mock.getTierToDatasourceToUnderReplicatedCount(true, false)).andReturn(underReplicated).once();
    EasyMock.replay(mock);

    final CoordinatorResource resource = new CoordinatorResource(mock);
    Assertions.assertEquals(underReplicated, resource.getLoadStatus(null, "", null, "").getEntity());
    Assertions.assertEquals(underReplicated, resource.getLoadStatus(null, "", "", null).getEntity());
  }

  @Test
  public void testGetStatusOfDuties()
  {
    final DateTime now = DateTimes.nowUtc();
    final DutyGroupStatus dutyGroupStatus = new DutyGroupStatus(
        "HistoricalManagementDuties",
        Duration.standardMinutes(1),
        Collections.singletonList("org.apache.druid.duty.RunRules"),
        now.minusMinutes(5),
        now,
        100L,
        500L
    );

    EasyMock.expect(mock.getStatusOfDuties()).andReturn(
        Collections.singletonList(dutyGroupStatus)
    ).once();
    EasyMock.replay(mock);

    final Response response = new CoordinatorResource(mock).getStatusOfDuties();
    Assertions.assertEquals(200, response.getStatus());

    final Object payload = response.getEntity();
    Assertions.assertTrue(payload instanceof CoordinatorDutyStatus);

    final List<DutyGroupStatus> observedDutyGroups = ((CoordinatorDutyStatus) payload).getDutyGroups();
    Assertions.assertEquals(1, observedDutyGroups.size());

    final DutyGroupStatus observedStatus = observedDutyGroups.get(0);
    Assertions.assertEquals("HistoricalManagementDuties", observedStatus.getName());
    Assertions.assertEquals(Duration.standardMinutes(1), observedStatus.getPeriod());
    Assertions.assertEquals(
        Collections.singletonList("org.apache.druid.duty.RunRules"),
        observedStatus.getDutyNames()
    );
    Assertions.assertEquals(now.minusMinutes(5), observedStatus.getLastRunStart());
    Assertions.assertEquals(now, observedStatus.getLastRunEnd());
    Assertions.assertEquals(100L, observedStatus.getAvgRuntimeMillis());
    Assertions.assertEquals(500L, observedStatus.getAvgRunGapMillis());
  }
}
