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

package org.apache.druid.testing.embedded.msq;

import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.indexing.MoreResources;
import org.apache.druid.testing.embedded.indexing.Resources;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;

/**
 * End-to-end wiring test for overriding {@code druid.indexer.task.buildV10} per task. The cluster leaves the property
 * unset, so tasks write V9 segments unless the {@link Tasks#BUILD_V10_KEY} task context flag says otherwise. MSQ
 * forwards the {@link QueryContextParameters#BUILD_V10} query context parameter, here set with a SET statement, to its
 * worker tasks, which write the segments.
 */
class EmbeddedMSQBuildV10Test extends EmbeddedClusterTestBase
{
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer()
      .setServerMemory(300_000_000L)
      .addProperty("druid.worker.capacity", "2");
  // Reject unknown query context parameters, so the Broker accepts buildV10 only if it is declared.
  private final EmbeddedBroker broker = new EmbeddedBroker()
      .setServerMemory(200_000_000L)
      .addProperty("druid.query.context.rejectUnknownParameters", "true");

  private EmbeddedMSQApis msqApis;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withEmbeddedDerbyAndZookeeper()
        .useLatchableEmitter()
        .addServer(overlord)
        .addServer(new EmbeddedCoordinator())
        .addServer(indexer)
        .addServer(broker);
  }

  @BeforeAll
  void initTestClient()
  {
    msqApis = new EmbeddedMSQApis(cluster, overlord);
  }

  @Test
  void testMsqInsertWritesV9SegmentsByDefault()
  {
    runMsqInsert("");
    assertSegmentsHaveBinaryVersion(IndexIO.V9_VERSION);
  }

  @Test
  void testMsqInsertWritesV10SegmentsWhenSetStatementSetsBuildV10()
  {
    runMsqInsert(StringUtils.format("SET %s = TRUE;\n", QueryContextParameters.BUILD_V10.getName()));
    assertSegmentsHaveBinaryVersion(IndexIO.V10_VERSION);
  }

  @Test
  void testNativeIndexTaskWritesV10SegmentsWhenTaskContextSetsBuildV10()
  {
    cluster.callApi().runTask(
        MoreResources.Task.BASIC_INDEX.get()
                                      .dataSource(dataSource)
                                      .context(Tasks.BUILD_V10_KEY, true)
                                      .withId(EmbeddedClusterApis.newTaskId(dataSource)),
        overlord
    );
    assertSegmentsHaveBinaryVersion(IndexIO.V10_VERSION);
  }

  /**
   * Runs {@link MoreResources.MSQ#INSERT_TINY_WIKI_JSON} into {@link #dataSource}, preceded by the given SET statements.
   */
  private void runMsqInsert(String setStatements)
  {
    final SqlTaskStatus taskStatus = msqApis.submitTaskSql(
        setStatements + MoreResources.MSQ.INSERT_TINY_WIKI_JSON,
        dataSource,
        Resources.DataFile.tinyWiki1Json().getAbsolutePath()
    );
    cluster.callApi().waitForTaskToSucceed(taskStatus.getTaskId(), overlord);
  }

  private void assertSegmentsHaveBinaryVersion(int expectedBinaryVersion)
  {
    final Set<DataSegment> segments = cluster.callApi().getVisibleUsedSegments(dataSource, overlord);
    Assertions.assertFalse(segments.isEmpty(), "expected the task to publish segments");
    for (DataSegment segment : segments) {
      Assertions.assertEquals(
          expectedBinaryVersion,
          segment.getBinaryVersion(),
          StringUtils.format("binary version of segment[%s]", segment.getId())
      );
    }
  }
}
