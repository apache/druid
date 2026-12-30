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

import com.fasterxml.jackson.core.type.TypeReference;
import com.sun.net.httpserver.HttpServer;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.data.input.impl.HttpInputSource;
import org.apache.druid.data.input.impl.HttpInputSourceConfig;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.spec.MultipleSpecificSegmentSpec;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.metrics.LatchableEmitter;
import org.apache.druid.server.metrics.StorageMonitor;
import org.apache.druid.testing.embedded.EmbeddedBroker;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Has the Overlord upgrade a segment that a Historical with {@code druid.segmentCache.deepStoragePathCacheEntries} is
 * serving, and verifies that the Historical serves the upgraded segment out of the files it already has for the
 * original.
 * <p>
 * The upgrade comes from a concurrent append and replace: an APPEND task commits a segment to an interval that a
 * REPLACE task has locked, and when the REPLACE task commits, the Overlord gives the appended segment a new id under
 * the version of the REPLACE task, with the load spec it already had. The REPLACE task is kept from finishing by the
 * HTTP server that it reads its input from, until the appended segment is being served.
 * <p>
 * This class covers a Historical that loads every segment when it is assigned.
 */
public class UpgradedSegmentCacheSharingTest extends EmbeddedClusterTestBase
{
  private static final Interval DAY = Intervals.of("2013-01-01/2013-01-02");
  private static final String APPENDED_ROW = "2013-01-01T00:00:00.000Z,shirt,100";
  private static final String REPLACED_ROW = "2013-01-01T01:00:00.000Z,hat,200";
  private static final String REPLACE_INPUT_PATH = "/replace.csv";

  private static final long TIMEOUT_MILLIS = 60_000L;
  // a few times the emission period of the storage monitor, so that one missed tick does not read as idle
  private static final long MONITOR_QUIESCE_TIMEOUT_MILLIS = 3_000L;

  protected final EmbeddedHistorical historical = new EmbeddedHistorical();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();

  private final CountDownLatch replaceInputRequested = new CountDownLatch(1);
  private final CountDownLatch replaceInputReleased = new CountDownLatch(1);
  private HttpServer replaceInputServer;
  private File cacheDirectory;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    historical.addProperty("druid.segmentCache.deepStoragePathCacheEntries", "true")
              // drop an overshadowed segment when the Coordinator asks, rather than half a minute later
              .addProperty("druid.segmentCache.dropSegmentDelayMillis", "100")
              .addBeforeStartHook(
                  (cluster, self) -> {
                    cacheDirectory = cluster.getTestFolder().newFolder();
                    self.addProperty(
                        "druid.segmentCache.locations",
                        StringUtils.format(
                            "[{\"path\":\"%s\",\"maxSize\":\"100MiB\"}]",
                            cacheDirectory.getAbsolutePath()
                        )
                    );
                  }
              );

    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .useLatchableEmitter()
                               .addCommonProperty("druid.monitoring.emissionPeriod", "PT1s")
                               .addServer(overlord)
                               .addServer(coordinator)
                               // room for the REPLACE task and the APPEND task to run at the same time
                               .addServer(new EmbeddedIndexer().addProperty("druid.worker.capacity", "2"))
                               .addServer(new EmbeddedBroker())
                               .addServer(historical);
  }

  @BeforeAll
  public void markOvershadowedSegmentsAsUnusedWithoutDelay()
  {
    // By default, a Coordinator leaves overshadowed segments alone for its first 15 minutes as the leader
    final CoordinatorDynamicConfig dynamicConfig = CoordinatorDynamicConfig
        .builder()
        .withMarkSegmentAsUnusedDelayMillis(0L)
        .build(cluster.callApi().onLeaderCoordinator(CoordinatorClient::getCoordinatorDynamicConfig));
    cluster.callApi().onLeaderCoordinator(c -> c.updateCoordinatorDynamicConfig(dynamicConfig));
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
  public void test_historical_announcesThatSegmentsWithSameLoadSpecShareCacheEntry()
  {
    final Collection<DiscoveryDruidNode> historicals = cluster
        .callApi()
        .waitForResult(
            () -> coordinator.bindings().nodeDiscovery().getForNodeRole(NodeRole.HISTORICAL).getAllNodes(),
            nodes -> nodes.size() == 1
        )
        .withTimeoutMillis(TIMEOUT_MILLIS)
        .go();
    Assertions.assertEquals(1, historicals.size());
    Assertions.assertTrue(
        historicals.iterator().next().toDruidServer().getMetadata().isDeepStoragePathCacheEntries()
    );
  }

  @Test
  public void test_upgradedSegment_isServedOutOfFilesOfTheSegmentItWasMadeFrom() throws Exception
  {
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

    // Append a segment to the interval in the meantime, and have the Historical serve it
    cluster.callApi().runTask(
        newIndexTask().inlineInputSourceWithData(APPENDED_ROW)
                      .appendToExisting(true)
                      .withId(EmbeddedClusterApis.newTaskId(dataSource)),
        overlord
    );
    final Set<DataSegment> usedBeforeUpgrade = cluster.callApi().getVisibleUsedSegments(dataSource, overlord);
    Assertions.assertEquals(1, usedBeforeUpgrade.size());
    final DataSegment appended = usedBeforeUpgrade.iterator().next();

    final QuerySegmentSpec everything = new MultipleIntervalSegmentSpec(List.of(DAY));
    final Map<String, List<String>> expectedBeforeUpgrade = Map.of(appended.getId().toString(), List.of("[shirt, 100]"));
    Assertions.assertEquals(expectedBeforeUpgrade, waitForScanResult(everything, expectedBeforeUpgrade));

    // Its files are in a directory that is named after where they are in deep storage, not after the segment
    final Set<String> directoriesBeforeUpgrade = cacheEntryDirectories();
    Assertions.assertEquals(1, directoriesBeforeUpgrade.size());
    Assertions.assertEquals(Set.of(appended.getId().toString()), infoFiles());
    final File sharedDirectory = new File(cacheDirectory, directoriesBeforeUpgrade.iterator().next());
    verifyFilesOfServedSegment(sharedDirectory);
    final Map<String, String> filesBeforeUpgrade = describeFiles(sharedDirectory);
    verifyStorageMetricsBeforeUpgrade();

    // Let the REPLACE task finish. Its commit upgrades the appended segment: a new id, for the same files
    replaceInputReleased.countDown();
    cluster.callApi().waitForTaskToSucceed(replaceTaskId, overlord);

    final Set<DataSegment> usedAfterUpgrade = cluster.callApi().getVisibleUsedSegments(dataSource, overlord);
    Assertions.assertEquals(2, usedAfterUpgrade.size());
    final DataSegment upgraded = usedAfterUpgrade
        .stream()
        .filter(segment -> segment.getLoadSpec().equals(appended.getLoadSpec()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("No segment has the load spec of the appended segment"));
    final DataSegment replaced = usedAfterUpgrade
        .stream()
        .filter(segment -> !segment.equals(upgraded))
        .findFirst()
        .orElseThrow();
    Assertions.assertEquals(
        Map.of(upgraded.getId().toString(), appended.getId().toString()),
        overlord.bindings().segmentsMetadataStorage().retrieveUpgradedFromSegmentIds(
            dataSource,
            Set.of(upgraded.getId().toString(), replaced.getId().toString())
        )
    );
    Assertions.assertEquals(replaced.getVersion(), upgraded.getVersion());
    Assertions.assertNotEquals(appended.getLoadSpec(), replaced.getLoadSpec());

    // The upgraded segment is served under its own id, with the rows of the segment it was made from
    final Map<String, List<String>> expectedForUpgraded = Map.of(upgraded.getId().toString(), List.of("[shirt, 100]"));
    Assertions.assertEquals(
        expectedForUpgraded,
        waitForScanResult(new MultipleSpecificSegmentSpec(List.of(upgraded.toDescriptor())), expectedForUpgraded)
    );
    verifyStorageMetricsAfterUpgradedSegmentIsQueried();
    Assertions.assertEquals(filesBeforeUpgrade, describeFiles(sharedDirectory));

    // And so is the segment that the REPLACE task wrote
    final Map<String, List<String>> expectedAfterUpgrade = Map.of(
        upgraded.getId().toString(), List.of("[shirt, 100]"),
        replaced.getId().toString(), List.of("[hat, 200]")
    );
    Assertions.assertEquals(expectedAfterUpgrade, waitForScanResult(everything, expectedAfterUpgrade));

    // The appended segment is overshadowed now, and gets dropped. Its files stay, for the upgraded segment
    final Set<String> expectedInfoFiles = Set.of(upgraded.getId().toString(), replaced.getId().toString());
    Assertions.assertEquals(
        expectedInfoFiles,
        cluster.callApi()
               .waitForResult(this::infoFiles, expectedInfoFiles::equals)
               .withTimeoutMillis(TIMEOUT_MILLIS)
               .go()
    );
    Assertions.assertEquals(expectedAfterUpgrade, waitForScanResult(everything, expectedAfterUpgrade));

    final Set<String> directoriesAfterUpgrade = cacheEntryDirectories();
    Assertions.assertEquals(2, directoriesAfterUpgrade.size(), directoriesAfterUpgrade.toString());
    Assertions.assertTrue(directoriesAfterUpgrade.containsAll(directoriesBeforeUpgrade));
    Assertions.assertEquals(filesBeforeUpgrade, describeFiles(sharedDirectory));
    verifyStorageMetricsAfterAppendedSegmentIsDropped();
  }

  /**
   * Verifies the files in the cache directory of a segment that is being served.
   */
  protected void verifyFilesOfServedSegment(File directory)
  {
    final String[] files = directory.list();
    Assertions.assertTrue(files != null && files.length > 0, directory + " should have the files of a segment");
  }

  /**
   * Verifies what the storage monitor of the Historical has reported by the time that the appended segment is the
   * only segment it serves, and has been queried.
   */
  protected void verifyStorageMetricsBeforeUpgrade()
  {
    Assertions.assertEquals(1, countQuiescent(StorageMonitor.LOAD_COUNT));
  }

  /**
   * Verifies what the storage monitor of the Historical has reported by the time that a query for the upgraded
   * segment alone has been answered.
   */
  protected void verifyStorageMetricsAfterUpgradedSegmentIsQueried()
  {
    // Nothing to tell apart yet: this Historical fetches the segment that the REPLACE task wrote when that is
    // assigned, which may or may not have happened
  }

  /**
   * Verifies what the storage monitor of the Historical has reported by the time that the appended segment has been
   * dropped, and the other two segments have been queried.
   */
  protected void verifyStorageMetricsAfterAppendedSegmentIsDropped()
  {
    // one more load, for the segment that the REPLACE task wrote, and none for the upgraded segment
    Assertions.assertEquals(2, countQuiescent(StorageMonitor.LOAD_COUNT));
    // dropping the appended segment did not take away the files that the upgraded segment is served out of
    Assertions.assertEquals(0, countQuiescent(StorageMonitor.DROP_COUNT));
  }

  /**
   * Waits for the storage monitor of the Historical to stop reporting changes to {@code metricName}, then returns
   * the total of what it has reported.
   */
  protected long countQuiescent(String metricName)
  {
    final LatchableEmitter emitter = historical.latchableEmitter();
    emitter.awaitMetricQuiescent(metricName, MONITOR_QUIESCE_TIMEOUT_MILLIS);
    return emitter.getMetricEventLongSum(metricName);
  }

  /**
   * An index task for {@link #DAY} that takes part in concurrent append and replace, still in need of an input source
   * and of being told whether to append.
   */
  private TaskBuilder.Index newIndexTask()
  {
    return TaskBuilder.ofTypeIndex()
                      .dataSource(dataSource)
                      .csvInputFormatWithColumns("time", "item", "value")
                      .isoTimestampColumn("time")
                      // with its interval spelled out, a task locks the interval before it reads any input
                      .granularitySpec(
                          new UniformGranularitySpec(Granularities.DAY, Granularities.NONE, false, List.of(DAY))
                      )
                      .context("useConcurrentLocks", true)
                      .dimensions();
  }

  /**
   * Runs a scan query for {@code segments} until it returns {@code expected}, and returns what the last attempt got.
   *
   * @see #scan(QuerySegmentSpec)
   */
  private Map<String, List<String>> waitForScanResult(QuerySegmentSpec segments, Map<String, List<String>> expected)
      throws IOException
  {
    try {
      return cluster.callApi()
                    .waitForResult(() -> scan(segments), expected::equals)
                    .withTimeoutMillis(TIMEOUT_MILLIS)
                    .go();
    }
    catch (ISE timedOut) {
      // have the caller report what the query returns in place of the timeout
      return scan(segments);
    }
  }

  /**
   * Runs a scan query for {@code segments} on the Broker.
   *
   * @return the rows that each segment returned, by segment id
   */
  private Map<String, List<String>> scan(QuerySegmentSpec segments) throws IOException
  {
    final ScanQuery query = Druids.newScanQueryBuilder()
                                  .dataSource(dataSource)
                                  .intervals(segments)
                                  .columns("item", "value")
                                  .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
                                  .build();
    final String result = cluster.callApi().onAnyBroker(b -> b.submitNativeQuery(query));
    final List<Map<String, Object>> batches = DefaultObjectMapper.INSTANCE.readValue(result, new TypeReference<>() {});
    final Map<String, List<String>> rowsBySegmentId = new TreeMap<>();
    for (Map<String, Object> batch : batches) {
      final List<String> rows =
          rowsBySegmentId.computeIfAbsent((String) batch.get("segmentId"), segmentId -> new ArrayList<>());
      for (Object row : (List<?>) batch.get("events")) {
        rows.add(String.valueOf(row));
      }
    }
    return rowsBySegmentId;
  }

  /**
   * Names of the directories that the Historical keeps the files of segments in. Fails if one of them is not named
   * after the datasource and a hash, as they all are with {@code druid.segmentCache.deepStoragePathCacheEntries}.
   */
  private Set<String> cacheEntryDirectories()
  {
    final File[] directories = cacheDirectory.listFiles(
        file -> file.isDirectory() && !"info_dir".equals(file.getName()) && !"__drop".equals(file.getName())
    );
    final Set<String> names = directories == null
                              ? Set.of()
                              : Arrays.stream(directories).map(File::getName).collect(Collectors.toSet());
    final Pattern namedAfterLoadSpec = Pattern.compile(Pattern.quote(dataSource) + "_[0-9a-f]{64}");
    for (String name : names) {
      Assertions.assertTrue(namedAfterLoadSpec.matcher(name).matches(), name);
    }
    return names;
  }

  /**
   * Describes each file under {@code directory} by which file on disk it is, its size, and when it was last modified.
   * A file that the Historical writes again differs in at least one of these. A file that it links to deep storage
   * again does not, which is how local deep storage hands over a segment that is not zipped, so for those segments
   * this only tells that the same files are still there.
   */
  private static Map<String, String> describeFiles(File directory) throws IOException
  {
    final Path root = directory.toPath();
    final Map<String, String> descriptions = new TreeMap<>();
    try (Stream<Path> paths = Files.walk(root)) {
      for (Path path : paths.filter(Files::isRegularFile).collect(Collectors.toList())) {
        final BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class);
        descriptions.put(
            root.relativize(path).toString(),
            StringUtils.format(
                "%s, %d bytes, modified %s",
                attributes.fileKey(),
                attributes.size(),
                attributes.lastModifiedTime()
            )
        );
      }
    }
    return descriptions;
  }

  /**
   * Ids of the segments that the Historical has a record of having files for.
   */
  private Set<String> infoFiles()
  {
    final String[] names = new File(cacheDirectory, "info_dir").list();
    return names == null ? Set.of() : Set.of(names);
  }
}
