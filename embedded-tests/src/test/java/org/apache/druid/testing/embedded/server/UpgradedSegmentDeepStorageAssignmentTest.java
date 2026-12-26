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

package org.apache.druid.testing.embedded.server;

import com.sun.net.httpserver.HttpServer;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.data.input.impl.HttpInputSource;
import org.apache.druid.data.input.impl.HttpInputSourceConfig;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.rules.ForeverLoadRule;
import org.apache.druid.server.metrics.StorageMonitor;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.timeline.DataSegment;
import org.joda.time.Interval;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Verifies that the Coordinator assigns an upgraded segment to the Historical already serving its predecessor,
 * and that the Historical serves it out of the existing files rather than downloading them again.
 */
public class UpgradedSegmentDeepStorageAssignmentTest extends EmbeddedClusterTestBase
{
  private static final Interval DAY = Intervals.of("2013-01-01/2013-01-02");
  private static final String APPENDED_ROW = "2013-01-01T00:00:00.000Z,shirt,100";
  private static final String REPLACED_ROW = "2013-01-01T01:00:00.000Z,hat,200";
  private static final String REPLACE_INPUT_PATH = "/replace.csv";

  private static final long TIMEOUT_MILLIS = 60_000L;

  private final EmbeddedHistorical historical1 = new EmbeddedHistorical();
  private final EmbeddedHistorical historical2 = new EmbeddedHistorical()
      .addProperty("druid.plaintextPort", "7083");
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();

  private final CountDownLatch replaceInputRequested = new CountDownLatch(1);
  private final CountDownLatch replaceInputReleased = new CountDownLatch(1);
  private HttpServer replaceInputServer;
  private File cacheDirectory1;
  private File cacheDirectory2;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    configureDeepStoragePathCacheEntries(historical1);
    configureDeepStoragePathCacheEntries(historical2);

    // No Broker: in this shared JVM, its PruneLoadSpec=true leaks into the Coordinator's view of served segments,
    // stripping loadSpec and defeating preferAssignmentBySegmentLoadSpec's matching. Production isn't affected.
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .useLatchableEmitter()
                               .addCommonProperty("druid.monitoring.emissionPeriod", "PT1s")
                               .addServer(overlord)
                               .addServer(coordinator)
                               .addServer(new EmbeddedIndexer().addProperty("druid.worker.capacity", "2"))
                               .addServer(historical1)
                               .addServer(historical2);
  }

  private void configureDeepStoragePathCacheEntries(EmbeddedHistorical historical)
  {
    historical.addProperty("druid.segmentCache.deepStoragePathCacheEntries", "true")
              .addProperty("druid.segmentCache.dropSegmentDelayMillis", "100")
              .addBeforeStartHook(
                  (cluster, self) -> {
                    final File cacheDirectory = cluster.getTestFolder().newFolder();
                    if (self == historical1) {
                      cacheDirectory1 = cacheDirectory;
                    } else {
                      cacheDirectory2 = cacheDirectory;
                    }
                    self.addProperty(
                        "druid.segmentCache.locations",
                        StringUtils.format(
                            "[{\"path\":\"%s\",\"maxSize\":\"100MiB\"}]",
                            cacheDirectory.getAbsolutePath()
                        )
                    );
                  }
              );
  }

  @BeforeAll
  public void startReplaceInputServer() throws IOException
  {
    replaceInputServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    replaceInputServer.createContext(
        REPLACE_INPUT_PATH,
        exchange -> {
          replaceInputRequested.countDown();
          try {
            replaceInputReleased.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          final byte[] input = StringUtils.toUtf8(REPLACED_ROW);
          exchange.sendResponseHeaders(200, input.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(input);
          }
        }
    );
    replaceInputServer.start();
  }

  @AfterAll
  public void stopReplaceInputServer()
  {
    replaceInputReleased.countDown();
    if (replaceInputServer != null) {
      replaceInputServer.stop(0);
    }
  }

  @Test
  public void test_upgradedSegment_isAssignedToHistoricalAlreadyServingItAndReusesItsFiles() throws Exception
  {
    // A single replica makes the Coordinator's placement choice meaningful; the default 2-replica rule would put
    // every segment on both Historicals regardless of any preference.
    cluster.callApi().onLeaderCoordinator(
        c -> c.updateRulesForDatasource(dataSource, List.of(new ForeverLoadRule(Map.of("_default_tier", 1), null)))
    );
    final CoordinatorDynamicConfig dynamicConfig = CoordinatorDynamicConfig
        .builder()
        // Disable smart segment loading so the ForeverLoadRule's replica count of 1 is honored exactly.
        .withSmartSegmentLoading(false)
        // Disable balancing, so a move doesn't invalidate this test's observed placement of the predecessor.
        .withMaxSegmentsToMove(0)
        .withPreferAssignmentBySegmentLoadSpec(true)
        .build(cluster.callApi().onLeaderCoordinator(CoordinatorClient::getCoordinatorDynamicConfig));
    cluster.callApi().onLeaderCoordinator(c -> c.updateCoordinatorDynamicConfig(dynamicConfig));

    // Start a REPLACE task, which locks the interval and then waits for its input
    final String replaceTaskId = EmbeddedClusterApis.newTaskId(dataSource);
    cluster.callApi().submitTask(
        newIndexTask()
            .inputSource(
                new HttpInputSource(
                    List.of(
                        URI.create(
                            StringUtils.format(
                                "http://localhost:%d%s",
                                replaceInputServer.getAddress().getPort(),
                                REPLACE_INPUT_PATH
                            )
                        )
                    ),
                    null,
                    null,
                    null,
                    null,
                    new HttpInputSourceConfig(null, null)
                )
            )
            .appendToExisting(false)
            .withId(replaceTaskId)
    );
    Assertions.assertTrue(
        replaceInputRequested.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS),
        "REPLACE task should have asked for its input"
    );

    // Append a segment to the interval while the REPLACE task is still blocked
    cluster.callApi().runTask(
        newIndexTask().inlineInputSourceWithData(APPENDED_ROW)
                      .appendToExisting(true)
                      .withId(EmbeddedClusterApis.newTaskId(dataSource)),
        overlord
    );
    final Set<DataSegment> usedBeforeUpgrade = cluster.callApi().getVisibleUsedSegments(dataSource, overlord);
    Assertions.assertEquals(1, usedBeforeUpgrade.size());
    final DataSegment appended = usedBeforeUpgrade.iterator().next();

    // appended has no REPLACE lock of its own, so it publishes under the interval's default version.
    Assertions.assertEquals("1970-01-01T00:00:00.000Z", appended.getVersion());

    // Wait for exclusive ownership: appended can transiently land on both Historicals before converging to 1.
    final File servingHistoricalCache = cluster.callApi()
                                                .waitForResult(
                                                    () -> cacheDirectoryExclusivelyServing(appended.getId().toString()),
                                                    Objects::nonNull
                                                )
                                                .withTimeoutMillis(TIMEOUT_MILLIS)
                                                .go();
    final File otherHistoricalCache = servingHistoricalCache == cacheDirectory1 ? cacheDirectory2 : cacheDirectory1;
    final String servingHistoricalName = servingHistoricalCache == cacheDirectory1 ? "historical1" : "historical2";
    final EmbeddedHistorical servingHistorical = servingHistoricalCache == cacheDirectory1 ? historical1 : historical2;

    // Only the current version's segments are served, so at publish time the REPLACE task also republishes
    // appended under its own newer version (upgraded) - same files, new id - instead of letting it vanish.
    replaceInputReleased.countDown();
    cluster.callApi().waitForTaskToSucceed(replaceTaskId, overlord);

    // The commit produces two segments: appended carried forward as upgraded, and the task's own new data, replaceOutput.
    final Set<DataSegment> usedAfterUpgrade = cluster.callApi().getVisibleUsedSegments(dataSource, overlord);
    Assertions.assertEquals(2, usedAfterUpgrade.size());
    final DataSegment upgraded = usedAfterUpgrade
        .stream()
        .filter(segment -> segment.getLoadSpec().equals(appended.getLoadSpec()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("No segment has the load spec of the appended segment"));
    final DataSegment replaceOutput = usedAfterUpgrade
        .stream()
        .filter(segment -> segment != upgraded)
        .findFirst()
        .orElseThrow();

    // Both came from the same commit, so they share one new version, distinct from appended's old one.
    Assertions.assertEquals(upgraded.getVersion(), replaceOutput.getVersion());

    // upgraded is a genuine version upgrade of appended, not merely a different partition of the same version
    Assertions.assertTrue(
        upgraded.getVersion().compareTo(appended.getVersion()) > 0,
        "upgraded's version (" + upgraded.getVersion() + ") should be newer than appended's (" + appended.getVersion() + ")"
    );

    // Wait for exclusive ownership: upgraded can transiently land on both/neither Historical first.
    final File upgradedServingCache = cluster.callApi()
                                              .waitForResult(
                                                  () -> cacheDirectoryExclusivelyServing(upgraded.getId().toString()),
                                                  Objects::nonNull
                                              )
                                              .withTimeoutMillis(TIMEOUT_MILLIS)
                                              .go();

    // It was assigned to the Historical already serving its predecessor, not the empty one
    Assertions.assertEquals(
        servingHistoricalCache,
        upgradedServingCache,
        servingHistoricalName + " (already serving the predecessor) should have been assigned the upgraded segment"
    );

    // And it shares the same cache directory as the predecessor: no second download for the upgraded segment's files
    final Set<String> directoriesOfServingHistorical = cacheEntryDirectories(servingHistoricalCache);
    Assertions.assertEquals(
        1,
        directoriesOfServingHistorical.size(),
        "the predecessor and the upgraded segment should share one cache directory: " + directoriesOfServingHistorical
    );

    // otherHistoricalCache never gets this entry: replaceOutput lands there via ordinary assignment instead.
    Assertions.assertTrue(
        Collections.disjoint(directoriesOfServingHistorical, cacheEntryDirectories(otherHistoricalCache)),
        "the other Historical should not share a cache directory with the predecessor/upgrade: "
        + cacheEntryDirectories(otherHistoricalCache)
    );

    // servingHistorical downloaded once, for appended; upgraded reuses it. otherHistorical downloaded once, for replaceOutput.
    servingHistorical.latchableEmitter().awaitMetricQuiescent(StorageMonitor.LOAD_COUNT, 3_000L);
    Assertions.assertEquals(1, servingHistorical.latchableEmitter().getMetricEventLongSum(StorageMonitor.LOAD_COUNT));

    final EmbeddedHistorical otherHistorical = servingHistorical == historical1 ? historical2 : historical1;
    otherHistorical.latchableEmitter().awaitMetricQuiescent(StorageMonitor.LOAD_COUNT, 3_000L);
    Assertions.assertEquals(1, otherHistorical.latchableEmitter().getMetricEventLongSum(StorageMonitor.LOAD_COUNT));
  }

  /**
   * The Historical's cache directory that exclusively has an info file for {@code segmentId}, or null if neither or
   * both currently do, so a caller waiting on this can poll through a replica count still converging to 1.
   */
  private File cacheDirectoryExclusivelyServing(String segmentId)
  {
    final boolean servedBy1 = infoFiles(cacheDirectory1).contains(segmentId);
    final boolean servedBy2 = infoFiles(cacheDirectory2).contains(segmentId);
    if (servedBy1 == servedBy2) {
      return null;
    }
    return servedBy1 ? cacheDirectory1 : cacheDirectory2;
  }

  /**
   * Ids of the segments that a Historical's cache directory has a record of having files for.
   */
  private static Set<String> infoFiles(File cacheDirectory)
  {
    final String[] names = new File(cacheDirectory, "info_dir").list();
    return names == null ? Set.of() : Set.of(names);
  }

  /**
   * Names of the cache entry directories under a Historical's cache directory, excluding the info and drop
   * directories.
   */
  private static Set<String> cacheEntryDirectories(File cacheDirectory)
  {
    final File[] directories = cacheDirectory.listFiles(
        file -> file.isDirectory() && !"info_dir".equals(file.getName()) && !"__drop".equals(file.getName())
    );
    if (directories == null) {
      return Set.of();
    }
    final Set<String> names = new HashSet<>();
    for (File directory : directories) {
      names.add(directory.getName());
    }
    return names;
  }

  /**
   * An index task for {@link #DAY} that takes part in concurrent append and replace, still in need of an input
   * source and of being told whether to append.
   */
  private TaskBuilder.Index newIndexTask()
  {
    return TaskBuilder.ofTypeIndex()
                      .dataSource(dataSource)
                      .csvInputFormatWithColumns("time", "item", "value")
                      .isoTimestampColumn("time")
                      .granularitySpec(
                          new UniformGranularitySpec(Granularities.DAY, Granularities.NONE, false, List.of(DAY))
                      )
                      .context("useConcurrentLocks", true)
                      .dimensions();
  }
}
