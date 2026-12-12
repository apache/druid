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

import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.impl.LocalInputSource;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.report.TaskReport;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.msq.indexing.report.MSQTaskReport;
import org.apache.druid.msq.indexing.report.MSQTaskReportPayload;
import org.apache.druid.query.DruidProcessingConfigTest;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.server.metrics.LatchableEmitter;
import org.apache.druid.server.metrics.StorageMonitor;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.EmbeddedRouter;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * End-to-end test of load-ahead prefetching on MSQ worker tasks (see
 * {@link QueryContextParameters#SEGMENT_LOAD_AHEAD_PREFETCH}): while a segment is loaded ahead of being needed, the
 * worker also loads the columns the query reads from it, so that processing finds them resident.
 * <p>
 * The input is split into many small segments (one per hour) with fewer processing threads than segments, so most
 * segments are loaded ahead rather than on demand. The same query runs with and without prefetching, and the indexer's
 * {@link StorageMonitor} metrics tell them apart: processing a prefetched segment takes its holds on columns that are
 * already resident, which counts as {@link StorageMonitor#VSF_HIT_COUNT} hits that an on-demand load does not produce,
 * while prefetching loads no more bytes ({@link StorageMonitor#VSF_LOAD_BYTES}) than processing would on its own, since
 * it loads exactly what the query reads. Partial downloads default to enabled for tasks, so both runs read by range
 * ({@link StorageMonitor#VSF_READ_COUNT}).
 */
class EmbeddedMSQLoadAheadPrefetchTest extends EmbeddedClusterTestBase
{
  // A few times the storage monitor's PT1s emission period, so a single missed tick doesn't falsely read as "idle".
  private static final long MONITOR_QUIESCE_TIMEOUT_MILLIS = 3_000L;

  private static final String SELECT_SQL =
      "SELECT channel, COUNT(*) AS c, SUM(added) AS a FROM \"%s\" GROUP BY channel ORDER BY channel";

  private final EmbeddedBroker broker = new EmbeddedBroker();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedHistorical historical = new EmbeddedHistorical();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedRouter router = new EmbeddedRouter();

  private EmbeddedMSQApis msqApis;

  @Override
  public EmbeddedDruidCluster createCluster()
  {
    // Two processing threads: the first two segments are acquired on demand, the rest are loaded ahead (twice the
    // number of threads at a time) and so prefetched.
    indexer.setServerMemory(400_000_000)
           .addProperty("druid.worker.capacity", "4")
           .addProperty("druid.processing.numThreads", "2");

    broker.setServerMemory(200_000_000);

    coordinator.addProperty("druid.manager.segments.useIncrementalCache", "always");
    overlord.addProperty("druid.manager.segments.useIncrementalCache", "always")
            .addProperty("druid.manager.segments.pollDuration", "PT0.1s");

    return EmbeddedDruidCluster
        .withEmbeddedDerbyAndZookeeper()
        .useLatchableEmitter()
        .useDefaultTimeoutForLatchableEmitter(20)
        // Partial downloads require unzipped, V10 segments (range-readable via LocalLoadSpec's directory reader).
        .addCommonProperty("druid.storage.zip", "false")
        .addCommonProperty("druid.indexer.task.buildV10", "true")
        .addCommonProperty("druid.monitoring.emissionPeriod", "PT1s")
        .addServer(coordinator)
        .addServer(overlord)
        .addServer(indexer)
        .addServer(historical)
        .addServer(broker)
        .addServer(router);
  }

  @BeforeAll
  void loadData() throws IOException
  {
    msqApis = new EmbeddedMSQApis(cluster, overlord);
    dataSource = "wiki-" + IdUtils.getRandomId();
    loadWikiData();
  }

  @Override
  protected void refreshDatasourceName()
  {
    // Keep the datasource stable: it is ingested once in loadData() before all tests.
  }

  @Test
  void testLoadAheadPrefetchesWhatProcessingReads()
  {
    final LatchableEmitter emitter = indexer.latchableEmitter();

    final Run withPrefetch = runMsqSelect(emitter, Collections.emptyMap());
    final Run withoutPrefetch = runMsqSelect(
        emitter,
        QueryContext.ofMap(QueryContextParameters.SEGMENT_LOAD_AHEAD_PREFETCH, false)
    );

    Assertions.assertEquals(withoutPrefetch.results(), withPrefetch.results());
    Assertions.assertFalse(withPrefetch.results().isEmpty());
    Assertions.assertTrue(withPrefetch.readCount() > 0, "expected on-demand range reads with prefetching");
    Assertions.assertTrue(withoutPrefetch.readCount() > 0, "expected on-demand range reads without prefetching");
    Assertions.assertTrue(
        withPrefetch.loadBytes() <= withoutPrefetch.loadBytes(),
        StringUtils.format(
            "prefetching must load no more bytes[%,d] than processing loads on its own[%,d]",
            withPrefetch.loadBytes(),
            withoutPrefetch.loadBytes()
        )
    );
    Assertions.assertTrue(
        withPrefetch.hitCount() > withoutPrefetch.hitCount(),
        StringUtils.format(
            "processing must find what was prefetched resident: hits with prefetching[%,d], without[%,d]",
            withPrefetch.hitCount(),
            withoutPrefetch.hitCount()
        )
    );
  }

  /**
   * What a run of {@link #SELECT_SQL} returned and what the worker's {@link StorageMonitor} reported for it.
   */
  private record Run(List<List<Object>> results, long loadBytes, long readCount, long hitCount)
  {
  }

  /**
   * Runs {@link #SELECT_SQL} with the given context. Each worker task has its own ephemeral cache, so every run starts
   * cold, and the worker's StorageMonitor only emits while the task is alive, so its metrics are complete once they
   * go quiet after the task finishes.
   */
  private Run runMsqSelect(final LatchableEmitter emitter, final Map<String, Object> queryContext)
  {
    emitter.awaitMetricQuiescent(StorageMonitor.VSF_LOAD_BYTES, MONITOR_QUIESCE_TIMEOUT_MILLIS);
    emitter.flush();

    final SqlTaskStatus status = msqApis.submitTaskSql(queryContext, SELECT_SQL, dataSource);
    cluster.callApi().waitForTaskToSucceed(status.getTaskId(), overlord);
    final TaskReport.ReportMap taskReport =
        cluster.callApi().onLeaderOverlord(o -> o.taskReportAsMap(status.getTaskId()));
    final Optional<MSQTaskReport> report = taskReport.findReport(MSQTaskReport.REPORT_KEY);
    final MSQTaskReportPayload payload = report.map(MSQTaskReport::getPayload).orElse(null);
    if (payload == null) {
      throw DruidException.defensive("No report of type[%s] for task[%s]", MSQTaskReport.REPORT_KEY, status.getTaskId());
    }
    final List<List<Object>> results = new ArrayList<>();
    for (final Object[] row : payload.getResults().getResults()) {
      results.add(Arrays.asList(row));
    }

    emitter.awaitMetricQuiescent(StorageMonitor.VSF_LOAD_BYTES, MONITOR_QUIESCE_TIMEOUT_MILLIS);
    return new Run(
        results,
        emitter.getMetricEventLongSum(StorageMonitor.VSF_LOAD_BYTES),
        emitter.getMetricEventLongSum(StorageMonitor.VSF_READ_COUNT),
        emitter.getMetricEventLongSum(StorageMonitor.VSF_HIT_COUNT)
    );
  }

  private void loadWikiData() throws IOException
  {
    final File tmpDir = cluster.getTestFolder().newFolder();
    final File wikiFile = new File(tmpDir, "wiki.gz");
    try (var in = DruidProcessingConfigTest.class.getResourceAsStream("/wikipedia/wikiticker-2015-09-12-sampled.json.gz")) {
      Files.copy(
          Objects.requireNonNull(in, "wikiticker sample resource not found on the test classpath"),
          wikiFile.toPath()
      );
    }

    // One segment per hour of the sample, so the query reads many more segments than there are processing threads.
    final String sql = StringUtils.format(
        "SET waitUntilSegmentsLoad = TRUE;\n"
        + "REPLACE INTO \"%s\" OVERWRITE ALL\n"
        + "SELECT\n"
        + "  TIME_PARSE(\"time\") AS __time,\n"
        + "  channel,\n"
        + "  countryName,\n"
        + "  page,\n"
        + "  \"user\",\n"
        + "  added,\n"
        + "  deleted,\n"
        + "  delta\n"
        + "FROM TABLE(\n"
        + "    EXTERN(\n"
        + "      %s,\n"
        + "      '{\"type\":\"json\"}',\n"
        + "      '[{\"name\":\"channel\",\"type\":\"string\"},{\"name\":\"time\",\"type\":\"string\"},{\"name\":\"page\",\"type\":\"string\"},{\"name\":\"added\",\"type\":\"long\"},{\"name\":\"user\",\"type\":\"string\"},{\"name\":\"delta\",\"type\":\"long\"},{\"name\":\"deleted\",\"type\":\"long\"},{\"name\":\"countryName\",\"type\":\"string\"}]'\n"
        + "    )\n"
        + "  )\n"
        + "PARTITIONED BY HOUR\n"
        + "CLUSTERED BY channel",
        dataSource,
        Calcites.escapeStringLiteral(
            broker.bindings()
                  .jsonMapper()
                  .writeValueAsString(new LocalInputSource(null, null, Collections.singletonList(wikiFile), null))
        )
    );

    final MSQTaskReportPayload payload = msqApis.runTaskSqlAndGetReport(sql);
    Assertions.assertEquals(TaskState.SUCCESS, payload.getStatus().getStatus());
    Assertions.assertNull(payload.getStatus().getErrorReport());
  }
}
