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
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.client.indexing.IndexingWorkerInfo;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.overlord.http.WorkerHandoffResponse;
import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.StreamIngestResource;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public abstract class StreamIndexFaultToleranceTest extends StreamIndexTestBase
{
  private SupervisorSpec supervisorSpec = null;
  private String topic = null;
  private int totalRecords = 0;

  private StreamIngestResource<?> streamResource;

  /**
   * Publishing all ingested rows can exceed the 60s {@link StreamIndexTestBase}
   * default when the CI runner is busy, so match the longer timeout the Kinesis
   * sibling already uses.
   */
  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return super.createCluster().useDefaultTimeoutForLatchableEmitter(240);
  }

  @BeforeEach
  public void setupTopicAndSupervisor()
  {
    totalRecords = 0;
    topic = "topic_" + dataSource;
    streamResource = getStreamIngestResource();
    streamResource.createTopicWithPartitions(topic, 2);

    supervisorSpec = createSupervisorSpec(dataSource, topic);
    cluster.callApi().postSupervisor(supervisorSpec);
  }

  protected abstract SupervisorSpec createSupervisorSpec(String dataSource, String topic);

  @AfterEach
  public void verifyAndTearDown()
  {
    waitUntilPublishedRecordsAreIngested(totalRecords);
    verifySupervisorIsRunningHealthy(supervisorSpec.getId());
    cluster.callApi().postSupervisor(supervisorSpec.createSuspendedSpec());
    streamResource.deleteTopic(topic);
    verifyRowCount(totalRecords);
  }

  protected void publishRecords_whileOverlordRestarts(boolean useTransactions) throws Exception
  {
    totalRecords = publish1kRecords(topic, useTransactions);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    overlord.stop();
    totalRecords += publish1kRecords(topic, useTransactions);

    overlord.start();
    totalRecords += publish1kRecords(topic, useTransactions);
  }

  protected void publishRecords_whileCoordinatorRestarts() throws Exception
  {
    final boolean useTransactions = true;
    totalRecords = publish1kRecords(topic, useTransactions);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    coordinator.stop();
    totalRecords += publish1kRecords(topic, useTransactions);

    coordinator.start();
    totalRecords += publish1kRecords(topic, useTransactions);
  }

  protected void publishRecords_whileHistoricalRestarts() throws Exception
  {
    final boolean useTransactions = false;
    totalRecords = publish1kRecords(topic, useTransactions);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    historical.stop();
    totalRecords += publish1kRecords(topic, useTransactions);

    historical.start();
    totalRecords += publish1kRecords(topic, useTransactions);
  }

  protected void publishRecords_andSuspendResumeSupervisor(boolean useTransactions)
  {
    totalRecords = publish1kRecords(topic, useTransactions);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    cluster.callApi().postSupervisor(supervisorSpec.createSuspendedSpec());
    totalRecords += publish1kRecords(topic, useTransactions);

    cluster.callApi().postSupervisor(supervisorSpec.createRunningSpec());
    totalRecords += publish1kRecords(topic, useTransactions);
  }

  public void publishRecords_andIncreaseTopicPartitions(boolean useTransactions)
  {
    totalRecords = publish1kRecords(topic, useTransactions);

    streamResource.increasePartitionsInTopic(topic, 4);
    totalRecords += publish1kRecords(topic, useTransactions);
  }

  @Test
  public void test_supervisorLaunchesNewTask_ifEarlyHandoff()
  {
    final boolean useTransactions = true;
    totalRecords = publish1kRecords(topic, useTransactions);

    waitUntilPublishedRecordsAreIngested(totalRecords);

    final Set<String> taskIdsBeforeHandoff = getRunningTaskIds(dataSource);
    Assertions.assertFalse(taskIdsBeforeHandoff.isEmpty());

    final String path = StringUtils.format(
        "/druid/indexer/v1/supervisor/%s/taskGroups/handoff",
        supervisorSpec.getId()
    );
    cluster.callApi().serviceClient().onLeaderOverlord(
        mapper -> new RequestBuilder(HttpMethod.POST, path)
            .jsonContent(mapper, Map.of("taskGroupIds", List.of(0, 1))),
        null
    );

    // Wait for the handoff notice to be processed
    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("ingest/notices/time")
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisorSpec.getId())
                      .hasDimension("noticeType", "handoff_task_group_notice")
    );

    // Wait for the pre-handoff tasks to actually shut down, since otherwise getRunningTaskIds() below can
    // still observe them as running.
    final Set<Object> shutDownTaskIds = new HashSet<>(taskIdsBeforeHandoff);
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("task/run/time")
                      .hasDimensionMatching(DruidMetrics.TASK_ID, Matchers.in(shutDownTaskIds)),
        agg -> agg.hasCountAtLeast(taskIdsBeforeHandoff.size())
    );

    totalRecords += publish1kRecords(topic, useTransactions);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    // Verify that the running task IDs have changed
    final Set<String> taskIdsAfterHandoff = getRunningTaskIds(dataSource);
    Assertions.assertFalse(taskIdsAfterHandoff.isEmpty());
    Assertions.assertFalse(taskIdsBeforeHandoff.stream().anyMatch(taskIdsAfterHandoff::contains));
  }

  @Test
  public void test_supervisorLaunchesNewTask_ifWorkerHandoff()
  {
    final boolean useTransactions = true;
    totalRecords = publish1kRecords(topic, useTransactions);

    waitUntilPublishedRecordsAreIngested(totalRecords);

    final Set<String> taskIdsBeforeHandoff = getRunningTaskIds(dataSource);
    Assertions.assertFalse(taskIdsBeforeHandoff.isEmpty());

    final List<IndexingWorkerInfo> workers = cluster.callApi().onLeaderOverlord(OverlordClient::getWorkers);
    Assertions.assertEquals(1, workers.size());
    final String workerHost = workers.get(0).getWorker().getHost();

    final String path = StringUtils.format(
        "/druid/indexer/v1/worker/%s/handoff",
        StringUtils.urlEncode(workerHost)
    );
    final WorkerHandoffResponse response = cluster.callApi().serviceClient().onLeaderOverlord(
        mapper -> new RequestBuilder(HttpMethod.POST, path),
        new TypeReference<>() {}
    );

    Assertions.assertEquals(workerHost, response.host());
    Assertions.assertFalse(response.taskGroups().isEmpty());
    Assertions.assertTrue(response.taskGroups().containsKey(supervisorSpec.getId()));
    Assertions.assertTrue(response.skipped().isEmpty());

    overlord.latchableEmitter().waitForEvent(
        event -> event.hasMetricName("ingest/notices/time")
                      .hasDimension(DruidMetrics.SUPERVISOR_ID, supervisorSpec.getId())
                      .hasDimension("noticeType", "handoff_task_group_notice")
    );

    final Set<Object> shutDownTaskIds = new HashSet<>(taskIdsBeforeHandoff);
    overlord.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("task/run/time")
                      .hasDimensionMatching(DruidMetrics.TASK_ID, Matchers.in(shutDownTaskIds)),
        agg -> agg.hasCountAtLeast(taskIdsBeforeHandoff.size())
    );

    totalRecords += publish1kRecords(topic, useTransactions);
    waitUntilPublishedRecordsAreIngested(totalRecords);

    final Set<String> taskIdsAfterHandoff = getRunningTaskIds(dataSource);
    Assertions.assertFalse(taskIdsAfterHandoff.isEmpty());
    Assertions.assertFalse(taskIdsBeforeHandoff.stream().anyMatch(taskIdsAfterHandoff::contains));
  }

  private Set<String> getRunningTaskIds(String dataSource)
  {
    return cluster.callApi()
                  .getTasks(dataSource, "running")
                  .stream()
                  .map(TaskStatusPlus::getId)
                  .collect(Collectors.toSet());
  }
}
