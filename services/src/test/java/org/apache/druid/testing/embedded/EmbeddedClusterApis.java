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

package org.apache.druid.testing.embedded;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.client.broker.BrokerClient;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.client.indexing.TaskStatusResponse;
import org.apache.druid.client.selector.Server;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.common.task.TaskMetrics;
import org.apache.druid.indexing.overlord.Segments;
import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStatus;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Stopwatch;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.java.util.common.guava.Comparators;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.metadata.Metric;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.metrics.LatchableEmitter;
import org.apache.druid.server.router.TieredBrokerHostSelector;
import org.apache.druid.timeline.DataSegment;
import org.joda.time.Interval;
import org.joda.time.chrono.ISOChronology;
import org.junit.jupiter.api.Assertions;

import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Contains various utility methods to interact with an {@link EmbeddedDruidCluster}.
 *
 * @see #onLeaderCoordinator(Function)
 * @see #onLeaderOverlord(Function)
 * @see #runSql(String, Object...)
 */
public class EmbeddedClusterApis implements EmbeddedResource
{
  private final EmbeddedDruidCluster cluster;
  private EmbeddedServiceClient client;

  EmbeddedClusterApis(EmbeddedDruidCluster cluster)
  {
    this.cluster = cluster;
  }

  @Override
  public void start() throws Exception
  {
    this.client = EmbeddedServiceClient.create(cluster, null);
  }

  @Override
  public void stop() throws Exception
  {
    if (client != null) {
      client.stop();
      client = null;
    }
  }

  /**
   * Client used for all the API calls made by this {@link EmbeddedClusterApis}.
   */
  public EmbeddedServiceClient serviceClient()
  {
    return Objects.requireNonNull(
        client,
        "Service clients are not initialized. Ensure that the cluster has started properly."
    );
  }

  public <T> T onLeaderCoordinator(Function<CoordinatorClient, ListenableFuture<T>> coordinatorApi)
  {
    return client.onLeaderCoordinator(coordinatorApi);
  }

  public <T> T onLeaderCoordinatorSync(Function<CoordinatorClient, T> coordinatorApi)
  {
    return client.onLeaderCoordinatorSync(coordinatorApi);
  }

  public <T> T onLeaderOverlord(Function<OverlordClient, ListenableFuture<T>> overlordApi)
  {
    return client.onLeaderOverlord(overlordApi);
  }

  public <T> T onAnyBroker(Function<BrokerClient, ListenableFuture<T>> brokerApi)
  {
    return client.onAnyBroker(brokerApi);
  }

  public <T> T onTargetBroker(EmbeddedBroker targetBroker, Function<BrokerClient, ListenableFuture<T>> brokerApi)
  {
    return client.onTargetBroker(targetBroker, brokerApi);
  }

  public <T> ListenableFuture<T> onTargetBrokerAsync(
      EmbeddedBroker targetBroker,
      Function<BrokerClient, ListenableFuture<T>> brokerApi
  )
  {
    return client.onTargetBrokerAsync(targetBroker, brokerApi);
  }

  /**
   * Submits the given SQL query to any of the brokers (using {@code BrokerClient})
   * of the cluster.
   *
   * @return The result of the SQL as a single CSV string.
   */
  public String runSql(String sql, Object... args)
  {
    return client.runSql(sql, args);
  }

  public String runSql(
      final String sql,
      final Map<String, Object> context,
      final Object... args
  )
  {
    return client.runSql(sql, context, args);
  }

  /** @see EmbeddedServiceClient#runSqlAt(URI, String) */
  public JsonNode runSqlAt(final URI endpoint, final String sql)
      throws IOException, InterruptedException
  {
    return client.runSqlAt(endpoint, sql);
  }

  /**
   * Runs the given SQL query for a datasource and verifies the result.
   *
   * @param query             Must contain a {@code %s} placeholder for the datasource.
   * @param dataSource        Datasource for which the query should be run.
   * @param expectedResultCsv Expected result as a CSV String.
   */
  public void verifySqlQuery(String query, String dataSource, String expectedResultCsv)
  {
    Assertions.assertEquals(
        expectedResultCsv,
        cluster.runSql(query, dataSource),
        StringUtils.format("Query[%s] failed", query)
    );
  }

  /**
   * Runs a {@link Task} on this cluster and waits until it has completed successfully.
   * The given {@link EmbeddedOverlord} must be the leader with a {@code LatchableEmitter}
   * bound so that the task completion metric can be waited upon.
   */
  public void runTask(Task task, EmbeddedOverlord leaderOverlord)
  {
    final String taskId = task.getId();
    submitTask(task);
    waitForTaskToSucceed(taskId, leaderOverlord);
  }

  /**
   * Submits a {@link Task} to the leader Overlord but does not wait for it to finish.
   * Shorthand for {@code onLeaderOverlord(o -> o.runTask(task.getId(), task))}.
   */
  public void submitTask(Task task)
  {
    onLeaderOverlord(o -> o.runTask(task.getId(), task));
  }

  /**
   * Waits for the given task to finish successfully. If the given
   * {@link EmbeddedOverlord} is not the leader, this method can only return by
   * throwing an exception upon timeout.
   */
  public void waitForTaskToSucceed(String taskId, EmbeddedOverlord overlord)
  {
    TaskStatus taskStatus = waitForTaskToFinish(taskId, overlord.latchableEmitter());
    Assertions.assertEquals(
        TaskState.SUCCESS,
        taskStatus.getStatusCode(),
        StringUtils.format("Task[%s] failed with error[%s]", taskId, taskStatus.getErrorMsg())
    );
  }

  /**
   * Waits for the given task to finish successfully.
   * If the given {@link LatchableEmitter} does not receive the task completion
   * event, this method can only return by throwing an exception upon timeout.
   */
  public void waitForTaskToSucceed(String taskId, LatchableEmitter emitter)
  {
    waitForTaskToSucceed(taskId, emitter, client.createOverlordClient());
  }

  /** Waits for the completion metric and verifies the persisted status through the specified Overlord. */
  public static void waitForTaskToSucceed(
      final String taskId,
      final LatchableEmitter emitter,
      final OverlordClient overlord
  )
  {
    final TaskStatus status = waitForTaskToFinish(taskId, emitter, overlord);
    Assertions.assertEquals(TaskState.SUCCESS, status.getStatusCode(), status::getErrorMsg);
  }

  /**
   * Waits for the given task to finish (either successfully or unsuccessfully).
   * If the given {@link LatchableEmitter} does not receive the task completion
   * event, this method can only return by throwing an exception upon timeout.
   */
  public TaskStatus waitForTaskToFinish(String taskId, LatchableEmitter emitter)
  {
    return waitForTaskToFinish(taskId, emitter, client.createOverlordClient());
  }

  private static TaskStatus waitForTaskToFinish(
      final String taskId,
      final LatchableEmitter emitter,
      final OverlordClient overlord
  )
  {
    emitter.waitForEvent(
        event -> event.hasMetricName(TaskMetrics.RUN_DURATION)
                      .hasDimension(DruidMetrics.TASK_ID, taskId)
    );
    return getTaskStatus(taskId, overlord);
  }

  /**
   * Gets the count of tasks with the given status for the specified datasource.
   */
  public int getTaskCount(String status, String dataSource)
  {
    return getTasks(dataSource, status).size();
  }

  /**
   * Gets the details of tasks with the given state for the specified datasource.
   * Valid task states are "pending", "waiting", "running", "complete".
   */
  public List<TaskStatusPlus> getTasks(String dataSource, String taskState)
  {
    return ImmutableList.copyOf(
        (Iterator<? extends TaskStatusPlus>)
            onLeaderOverlord(o -> o.taskStatuses(taskState, dataSource, 100))
    );
  }

  /**
   * Retrieves all used segments from the metadata store (or cache if applicable).
   */
  public Set<DataSegment> getVisibleUsedSegments(String dataSource, EmbeddedOverlord overlord)
  {
    return overlord
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.ONLY_VISIBLE);
  }

  /**
   * Returns intervals of all visible used segments sorted using the
   * {@link Comparators#intervalsByStartThenEnd()}.
   */
  public List<Interval> getSortedSegmentIntervals(String dataSource, EmbeddedOverlord overlord)
  {
    final Comparator<Interval> comparator = Comparators.intervalsByStartThenEnd().reversed();
    final TreeSet<Interval> sortedIntervals = new TreeSet<>(comparator);

    final Set<DataSegment> allUsedSegments = getVisibleUsedSegments(dataSource, overlord);
    for (DataSegment segment : allUsedSegments) {
      sortedIntervals.add(segment.getInterval());
    }

    return new ArrayList<>(sortedIntervals);
  }

  /**
   * Verifies that the number of visible used segments is the same as expected.
   */
  public void verifyNumVisibleSegmentsIs(int numExpectedSegments, String dataSource, EmbeddedOverlord overlord)
  {
    final Set<DataSegment> visibleSegments = getVisibleUsedSegments(dataSource, overlord);
    final int segmentCount = visibleSegments.size();
    Assertions.assertEquals(
        numExpectedSegments,
        segmentCount,
        "Segment count mismatch"
    );

    // The Broker learns about segment changes asynchronously from the Coordinator, so the
    // sys.segments table may briefly lag behind the metadata store. Match the segment IDs as well
    // as the count because compaction can replace segments without changing their number.
    final String expectedCount = String.valueOf(segmentCount);
    final String expectedSegmentIds = visibleSegments
        .stream()
        .map(segment -> StringUtils.format("'%s'", StringUtils.escapeSql(segment.getId().toString())))
        .collect(Collectors.joining(", "));
    final String segmentIdFilter = expectedSegmentIds.isEmpty()
                                   ? ""
                                   : " AND segment_id IN (" + expectedSegmentIds + ")";
    final String sql = "SELECT COUNT(*) FROM sys.segments WHERE datasource='%s'"
                       + " AND is_overshadowed = 0 AND is_available = 1%s";
    try {
      waitForResult(() -> runSql(sql, StringUtils.escapeSql(dataSource), segmentIdFilter), expectedCount::equals)
          .withTimeoutMillis(60_000)
          .go();
    }
    catch (ISE e) {
      throw new AssertionError(
          StringUtils.format(
              "Segment count mismatch in sys.segments table: expected[%s] segments for datasource[%s]. %s",
              expectedCount,
              dataSource,
              e.getMessage()
          ),
          e
      );
    }
  }

  /**
   * Waits for all used segments (including overshadowed) of the given datasource
   * to be queryable by Brokers.
   */
  public void waitForAllSegmentsToBeAvailable(String dataSource, EmbeddedCoordinator coordinator, EmbeddedBroker broker)
  {
    final Set<DataSegment> segments = coordinator
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED);

    final int numTombstones = (int) segments.stream().filter(DataSegment::isTombstone).count();
    final int numSegments = segments.size() - numTombstones;

    if (numSegments > 0) {
      broker.latchableEmitter().waitForEventAggregate(
          event -> event.hasMetricName("segment/schemaCache/refresh/count")
                        .hasDimension(DruidMetrics.DATASOURCE, dataSource),
          agg -> agg.hasSumAtLeast(numSegments)
      );
    }
    if (numTombstones > 0) {
      broker.latchableEmitter().waitForEventAggregate(
          event -> event.hasMetricName("segment/schemaCache/refresh/tombstone/count")
                        .hasDimension(DruidMetrics.DATASOURCE, dataSource),
          agg -> agg.hasSumAtLeast(numTombstones)
      );
    }
    broker.latchableEmitter().waitForEvent(
        event -> event.hasMetricName(Metric.SCHEMA_ROW_SIGNATURE_COLUMN_COUNT)
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource)
    );
  }

  /**
   * Waits for all non-tombstone used segments of the given datasource to be
   * reported as available in {@code sys.segments} and for the datasource to be
   * present in the Broker SQL schema, by polling the Broker.
   * <p>
   * Unlike {@link #waitForAllSegmentsToBeAvailable}, this method does not depend
   * on schema refresh metrics being emitted by the Broker and verifies the state
   * that SQL queries actually observe.
   *
   * @param timeoutMillis maximum time to wait
   */
  public void waitForAllSegmentsToBeQueryable(
      String dataSource,
      EmbeddedCoordinator coordinator,
      long timeoutMillis
  )
  {
    final int numSegments = (int) coordinator
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED)
        .stream()
        .filter(segment -> !segment.isTombstone())
        .count();

    waitForSegmentsToBeQueryable(dataSource, numSegments, timeoutMillis);
  }

  /**
   * Like {@link #waitForAllSegmentsToBeQueryable}, but waits for a given number of segments, which may include
   * unpublished realtime segments that are not in the metadata store yet.
   */
  public void waitForSegmentsToBeQueryable(String dataSource, int numSegments, long timeoutMillis)
  {
    final String escapedDataSource = StringUtils.escapeSql(dataSource);

    waitForResult(
        () -> runSql(
            "SELECT COUNT(*) FROM sys.segments WHERE datasource='%s' AND is_available = 1",
            escapedDataSource
        ),
        result -> parseCountOrZero(result) >= numSegments
    ).withTimeoutMillis(timeoutMillis).go();

    waitForDataSourceInSqlSchema(escapedDataSource, timeoutMillis);
  }

  /**
   * Waits for all non-tombstone used segments of the given datasource to be
   * served by a Historical, as seen by the Broker, and for the datasource to be
   * present in the Broker SQL schema, by polling the Broker.
   * <p>
   * Unlike {@link #waitForAllSegmentsToBeQueryable}, a segment that is served
   * only by a realtime task does not count. Use this when the tasks that
   * published the segments may stop serving them, for example when a task is
   * killed before it finishes handoff. Until a Historical loads such a segment,
   * its rows are missing from query results.
   * <p>
   * This counts the segments that {@code sys.segments} reports as available
   * and not realtime.
   *
   * @param timeoutMillis maximum time to wait
   */
  public void waitForAllSegmentsToBeHandedOff(
      String dataSource,
      EmbeddedCoordinator coordinator,
      long timeoutMillis
  )
  {
    final int numSegments = (int) coordinator
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED)
        .stream()
        .filter(segment -> !segment.isTombstone())
        .count();

    final String escapedDataSource = StringUtils.escapeSql(dataSource);

    waitForResult(
        () -> runSql(
            "SELECT COUNT(*) FROM sys.segments WHERE datasource='%s' AND is_available = 1 AND is_realtime = 0",
            escapedDataSource
        ),
        result -> parseCountOrZero(result) >= numSegments
    ).withTimeoutMillis(timeoutMillis).go();

    waitForDataSourceInSqlSchema(escapedDataSource, timeoutMillis);
  }

  private void waitForDataSourceInSqlSchema(String escapedDataSource, long timeoutMillis)
  {
    waitForResult(
        () -> runSql(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'druid' AND TABLE_NAME = '%s'",
            escapedDataSource
        ),
        result -> "1".equals(result.trim())
    ).withTimeoutMillis(timeoutMillis).go();
  }

  /**
   * Parses a {@code COUNT(*)} result, treating an empty or non-numeric result
   * (e.g. while the Broker is still initializing) as zero so that polling continues.
   */
  private static long parseCountOrZero(String result)
  {
    try {
      return Long.parseLong(result.trim());
    }
    catch (NumberFormatException e) {
      return 0L;
    }
  }

  /**
   * Waits for all used segments (including overshadowed) of the given datasource
   * to be queryable by Brokers when centralized schema is enabled.
   */
  public void waitForAllSegmentsToBeAvailableWithCentralizedSchema(
      String dataSource,
      EmbeddedCoordinator coordinator,
      EmbeddedBroker broker
  )
  {
    final int numSegments = coordinator
        .bindings()
        .segmentsMetadataStorage()
        .retrieveAllUsedSegments(dataSource, Segments.INCLUDING_OVERSHADOWED)
        .size();

    broker.latchableEmitter().waitForEventAggregate(
        event -> event.hasMetricName("segment/schemaCache/refreshSkipped/count")
                      .hasDimension(DruidMetrics.DATASOURCE, dataSource),
        agg -> agg.hasSumAtLeast(numSegments)
    );
  }

  /**
   * Waits until every {@link EmbeddedRouter} in the cluster can route queries to every {@link EmbeddedBroker}
   * whose service name it routes to.
   * All of them must have been started.
   * Routers discover Brokers asynchronously, so a query sent through a Router right after it or a Broker starts may
   * otherwise fail with "no available brokers".
   * A Router tracks only the Broker service names in its tier-to-Broker map, so it never discovers a Broker with any
   * other {@code druid.service}, and there is nothing to wait for.
   */
  public void waitForRoutersToDiscoverBrokers()
  {
    for (EmbeddedRouter router : cluster.findServersOfType(EmbeddedRouter.class)) {
      final TieredBrokerHostSelector hostSelector = router.bindings().getInstance(TieredBrokerHostSelector.class);
      for (EmbeddedBroker broker : cluster.findServersOfType(EmbeddedBroker.class)) {
        final DruidNode brokerNode = broker.bindings().selfNode();
        if (!hostSelector.getAllBrokers().containsKey(brokerNode.getServiceName())) {
          continue;
        }
        waitForResult(
            () -> hostSelector.getAllBrokers()
                              .get(brokerNode.getServiceName())
                              .stream()
                              .map(Server::getHost)
                              .collect(Collectors.toList()),
            hosts -> hosts.contains(brokerNode.getHostAndPortToUse())
        ).withRetryMillis(10).go();
      }
    }
  }

  /**
   * Creates a waiter that can wait for a result to match a matcher. Make sure to call {@link ResultWaiter#go()}
   * or else the waiter will not do anything.
   *
   * In general, you should prefer using {@link LatchableEmitter} rather than this method, because it doesn't need
   * retry loops and is therefore both more responsive, and better at catching race conditions. Use this method
   * when there is no metric to wait on, and you believe that adding one would be overkill.
   */
  public <T> ResultWaiter<T> waitForResult(
      final ExceptionalSupplier<T> resultSupplier,
      final Predicate<T> resultMatcher
  )
  {
    return new ResultWaiter<>(resultSupplier, resultMatcher);
  }

  /**
   * Returns a {@link Closeable} that deletes all the data for the given datasource
   * on {@link Closeable#close()}.
   */
  public Closeable createUnloader(String dataSource)
  {
    return () -> onLeaderOverlord(o -> o.markSegmentsAsUnused(dataSource));
  }

  /**
   * Fetches the status of the given task from the cluster and verifies that it
   * matches the expected status.
   */
  public void verifyTaskHasStatus(String taskId, TaskStatus expectedStatus)
  {
    final TaskStatusResponse currentStatus = onLeaderOverlord(
        o -> o.taskStatus(taskId)
    );
    Assertions.assertNotNull(currentStatus.getStatus());
    Assertions.assertEquals(
        expectedStatus.getStatusCode(),
        currentStatus.getStatus().getStatusCode(),
        StringUtils.format("Task[%s] has unexpected status", taskId)
    );
    Assertions.assertEquals(
        expectedStatus.getErrorMsg(),
        currentStatus.getStatus().getErrorMsg(),
        StringUtils.format("Task[%s] has unexpected error message", taskId)
    );
  }

  /**
   * Gets the current status of the given task.
   */
  public TaskStatus getTaskStatus(String taskId)
  {
    return getTaskStatus(taskId, client.createOverlordClient());
  }

  private static TaskStatus getTaskStatus(final String taskId, final OverlordClient overlord)
  {
    final TaskStatusPlus statusPlus = FutureUtils.getUnchecked(overlord.taskStatus(taskId), true).getStatus();
    Assertions.assertNotNull(statusPlus);

    return new TaskStatus(
        statusPlus.getId(),
        Objects.requireNonNull(statusPlus.getStatusCode()),
        Objects.requireNonNull(statusPlus.getDuration()),
        statusPlus.getErrorMsg(),
        statusPlus.getLocation()
    );
  }

  /**
   * Posts the given supervisor to the leader Overlord of this cluster.
   * Shorhand for {@code onLeaderOverlord(o -> o.postSupervisor(supervisor)).get("id")}.
   *
   * @return ID of the submitted supervisor
   */
  public String postSupervisor(SupervisorSpec supervisor)
  {
    return onLeaderOverlord(o -> o.postSupervisor(supervisor)).get("id");
  }

  /**
   * Resets a supervisor to the latest stream offsets and starts a bounded backfill supervisor.
   *
   * @return Map containing "id" and "backfillSupervisorId"
   */
  public Map<String, Object> resetToLatestAndBackfill(String supervisorId)
  {
    return onLeaderOverlord(o -> o.resetToLatestAndBackfill(supervisorId));
  }

  /**
   * Fetches the current status of the given supervisor ID.
   */
  public SupervisorStatus getSupervisorStatus(String supervisorId)
  {
    final List<SupervisorStatus> supervisors = ImmutableList.copyOf(
        onLeaderOverlord(OverlordClient::supervisorStatuses)
    );
    for (SupervisorStatus supervisor : supervisors) {
      if (supervisor.getId().equals(supervisorId)) {
        return supervisor;
      }
    }

    throw new ISE("Could not find supervisor[%s]", supervisorId);
  }

  // STATIC UTILITY METHODS

  /**
   * Creates a random datasource name prefixed with {@code datasource_}.
   */
  public static String createTestDatasourceName()
  {
    return "datasource_" + IdUtils.getRandomId();
  }

  /**
   * Creates a random task ID prefixed with the {@code dataSource}.
   */
  public static String newTaskId(String dataSource)
  {
    return dataSource + "_" + IdUtils.getRandomId();
  }

  /**
   * Deserializes the given JSON string into a generic map that can be used to
   * post JSON payloads to a Druid API. Using a generic map allows the client
   * to make requests even if required types are not loaded.
   */
  public static Map<String, Object> deserializeJsonToMap(String payload)
  {
    try {
      return TestHelper.JSON_MAPPER.readValue(payload, new TypeReference<>() {});
    }
    catch (Exception e) {
      throw new ISE(e, "Could not deserialize payload[%s]", payload);
    }
  }

  /**
   * Creates a list of intervals that align with the given target granularity
   * and overlap the original list of given intervals. If the original list is
   * sorted, the returned list would be sorted too.
   */
  public static List<Interval> createAlignedIntervals(
      List<Interval> original,
      Granularity targetGranularity
  )
  {
    final List<Interval> alignedIntervals = new ArrayList<>();
    for (Interval interval : original) {
      for (Interval alignedInterval :
          targetGranularity.getIterable(new Interval(interval, ISOChronology.getInstanceUTC()))) {
        alignedIntervals.add(alignedInterval);
      }
    }

    return alignedIntervals;
  }

  /**
   * Waiter returned by {@link #waitForResult}.
   */
  public static class ResultWaiter<T>
  {
    private final ExceptionalSupplier<T> resultSupplier;
    private final Predicate<T> resultMatcher;
    private long timeoutMillis = 10_000;
    private long retryMillis = 250;

    private ResultWaiter(ExceptionalSupplier<T> resultSupplier, Predicate<T> resultMatcher)
    {
      this.resultSupplier = resultSupplier;
      this.resultMatcher = resultMatcher;
    }

    public ResultWaiter<T> withTimeoutMillis(final long timeoutMillis)
    {
      this.timeoutMillis = timeoutMillis;
      return this;
    }

    public ResultWaiter<T> withRetryMillis(final long retryMillis)
    {
      this.retryMillis = retryMillis;
      return this;
    }

    /**
     * Start checking for the result and return it when it's available.
     */
    public T go()
    {
      final Stopwatch stopwatch = Stopwatch.createStarted();

      try {
        T t = resultSupplier.get();
        boolean matches;
        while (!(matches = resultMatcher.test(t)) && stopwatch.millisElapsed() < timeoutMillis) {
          Thread.sleep(retryMillis);
          t = resultSupplier.get();
        }

        if (matches) {
          return t;
        } else {
          throw new ISE("Condition not met after [%,d] ms. Final object was [%s].", stopwatch.millisElapsed(), t);
        }
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
      catch (Throwable e) {
        Throwables.throwIfUnchecked(e);
        throw new RuntimeException(e);
      }
    }
  }

  @FunctionalInterface
  public interface TaskBuilder
  {
    Object build(String dataSource, String taskId);
  }

  @FunctionalInterface
  public interface ExceptionalSupplier<T>
  {
    T get() throws Throwable;
  }
}
