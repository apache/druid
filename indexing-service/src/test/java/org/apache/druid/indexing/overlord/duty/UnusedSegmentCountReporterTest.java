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

package org.apache.druid.indexing.overlord.duty;

import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.query.DruidMetrics;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;
import java.util.Set;

public class UnusedSegmentCountReporterTest
{
  @Test
  public void test_run_emitsUnusedSegmentCountForEachDatasource()
  {
    final IndexerMetadataStorageCoordinator storageCoordinator = Mockito.mock(IndexerMetadataStorageCoordinator.class);
    Mockito.when(storageCoordinator.retrieveAllDatasourceNames()).thenReturn(Set.of("wiki", "koala", "noUnused"));
    Mockito.when(storageCoordinator.retrieveUnusedSegmentCount("wiki")).thenReturn(10L);
    Mockito.when(storageCoordinator.retrieveUnusedSegmentCount("koala")).thenReturn(3L);
    Mockito.when(storageCoordinator.retrieveUnusedSegmentCount("noUnused")).thenReturn(0L);

    final StubServiceEmitter emitter = new StubServiceEmitter();
    new UnusedSegmentCountReporter(storageCoordinator, emitter).run();

    final String metric = UnusedSegmentCountReporter.UNUSED_SEGMENT_COUNT_METRIC;
    emitter.verifyValue(metric, Map.of(DruidMetrics.DATASOURCE, "wiki"), 10L);
    emitter.verifyValue(metric, Map.of(DruidMetrics.DATASOURCE, "koala"), 3L);
    emitter.verifyEmitted(metric, 2);
    emitter.verifyEmitted(UnusedSegmentCountReporter.RUN_TIME_METRIC, 1);
  }
}
