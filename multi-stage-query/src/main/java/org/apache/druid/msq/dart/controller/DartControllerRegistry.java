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

package org.apache.druid.msq.dart.controller;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.ManageLifecycle;
import org.apache.druid.indexer.report.TaskReport;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.lifecycle.LifecycleStart;
import org.apache.druid.java.util.common.lifecycle.LifecycleStop;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.dart.controller.http.DartQueryInfo;
import org.apache.druid.msq.dart.guice.DartControllerConfig;
import org.apache.druid.msq.exec.Controller;
import org.apache.druid.msq.exec.ControllerHolder;
import org.apache.druid.msq.exec.ControllerRegistry;
import org.apache.druid.msq.indexing.error.CancellationReason;
import org.apache.druid.msq.indexing.report.MSQStatusReport;
import org.apache.druid.msq.indexing.report.MSQTaskReport;
import org.apache.druid.msq.indexing.report.MSQTaskReportPayload;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Registry for actively-running {@link Controller} and recently-completed {@link TaskReport}.
 */
@ManageLifecycle
public class DartControllerRegistry implements ControllerRegistry
{
  private static final Logger log = new Logger(DartControllerRegistry.class);

  /**
   * Minimum frequency for checking if {@link #cleanupExpiredReports()} needs to be run.
   */
  private static final long MIN_CLEANUP_CHECK_MILLIS = 10_000;

  /**
   * How long {@link #stop()} waits for canceled controllers to exit.
   */
  private static final long STOP_TIMEOUT_MILLIS = 10_000;

  private final DartControllerConfig config;

  /**
   * Map of Dart query ID -> controller for currently-running queries.
   */
  private final ConcurrentHashMap<String, ControllerHolder> controllerMap = new ConcurrentHashMap<>();

  /**
   * Map of Dart query ID -> timestamped report for completed queries.
   */
  @GuardedBy("completeReports")
  private final LinkedHashMap<String, QueryInfoAndReport> completeReports = new LinkedHashMap<>();

  /**
   * Map of SQL query ID -> Dart query ID. Used by {@link #getQueryDetailsBySqlQueryId(String)}. Contains an
   * entry for every query in either {@link #controllerMap} or {@link #completeReports}.
   *
   * It is possible for the same SQL query ID to map to multiple Dart query IDs, because SQL query IDs can be set
   * by the user, and uniqueness is not a required. If this occurs case, we go with the first one encountered
   * and ignore the others.
   */
  private final ConcurrentHashMap<String, String> sqlQueryIdToDartQueryId = new ConcurrentHashMap<>();

  /**
   * Executor for cleaning up reports older than {@link DartControllerConfig#getMaxRetainedReportDuration()}.
   */
  private ScheduledExecutorService cleanupExec;

  @Inject
  public DartControllerRegistry(final DartControllerConfig config)
  {
    this.config = config;
  }

  @LifecycleStart
  public void start()
  {
    // Schedule periodic cleanup of expired reports.
    if (!config.getMaxRetainedReportDuration().equals(Period.ZERO)) {
      final String threadNameFormat = StringUtils.format("%s-ReportCleanupExec-%%s", getClass().getSimpleName());
      final long cleanupPeriodMs = Math.max(
          MIN_CLEANUP_CHECK_MILLIS,
          config.getMaxRetainedReportDuration().toStandardDuration().getMillis() / 10
      );
      cleanupExec = Execs.scheduledSingleThreaded(threadNameFormat);
      cleanupExec.scheduleAtFixedRate(
          this::cleanupExpiredReports,
          cleanupPeriodMs,
          cleanupPeriodMs,
          TimeUnit.MILLISECONDS
      );
    }
  }

  @LifecycleStop
  public void stop()
  {
    if (cleanupExec != null) {
      cleanupExec.shutdown();
    }

    // Cancel any queries that are still running. This registry is stopped in the NORMAL stage, after
    // ANNOUNCEMENTS and SERVER, so by this point the Broker has been removed from discovery and the
    // druid.server.http.gracefulShutdownTimeout has already elapsed.
    final List<ControllerHolder> holders = new ArrayList<>(controllerMap.values());
    if (!holders.isEmpty()) {
      log.info("Canceling [%d] queries that are still running.", holders.size());

      // Cancel all controllers in sequence. It would be nicer to do this in parallel, since it involves sending
      // stopWorker calls to active workers. This would require some restructuring of the code to return Futures,
      // or an executor here used only for cancellation.
      for (final ControllerHolder holder : holders) {
        holder.cancel(CancellationReason.CONTROLLER_SHUTDOWN, null);
      }

      // Wait for the controllers to exit, so they tell their workers to stop before this server shuts down.
      awaitControllerCompletion(holders);
    }
  }

  /**
   * Add a controller. Throws {@link DruidException} if a controller with the same {@link Controller#queryId()} is
   * already registered.
   */
  @Override
  public void register(ControllerHolder holder)
  {
    final String dartQueryId = holder.getController().queryId();
    if (controllerMap.putIfAbsent(dartQueryId, holder) != null) {
      throw DruidException.defensive("Controller[%s] already registered", dartQueryId);
    }
    sqlQueryIdToDartQueryId.putIfAbsent(holder.getSqlQueryId(), dartQueryId);
  }

  /**
   * Remove a controller from the registry. Optionally registers a report that will be available for some
   * time afterwards, based on {@link DartControllerConfig#getMaxRetainedReportCount()} and
   * {@link DartControllerConfig#getMaxRetainedReportDuration()}.
   */
  @Override
  public void deregister(ControllerHolder holder, @Nullable TaskReport.ReportMap completeReport)
  {
    final String dartQueryId = holder.getController().queryId();

    final boolean retainReport = completeReport != null && config.getMaxRetainedReportCount() > 0;

    // Add completeReport to completeReports before removing the controller, so getQueryDetails always finds
    // one or the other.
    if (retainReport) {
      synchronized (completeReports) {
        // Remove reports if size is greater than maxRetainedReportCount - 1.
        int reportsToRemove = completeReports.size() - config.getMaxRetainedReportCount() + 1;
        if (reportsToRemove > 0) {
          for (Iterator<Map.Entry<String, QueryInfoAndReport>> it = completeReports.entrySet().iterator();
               it.hasNext() && reportsToRemove > 0;
               reportsToRemove--) {
            final QueryInfoAndReport evictedReport = it.next().getValue();
            it.remove();
            sqlQueryIdToDartQueryId.remove(
                evictedReport.getQueryInfo().getSqlQueryId(),
                evictedReport.getQueryInfo().getDartQueryId()
            );
          }
        }

        completeReports.put(
            dartQueryId,
            new QueryInfoAndReport(
                createQueryInfo(holder).withDurationMs(getDurationMs(completeReport)),
                completeReport,
                DateTimes.nowUtc()
            )
        );
      }
    }

    final boolean didRemove;
    synchronized (this) {
      // Remove only if the current mapping for the queryId is this specific controller.
      didRemove = controllerMap.remove(dartQueryId, holder);

      if (didRemove) {
        // Wake up awaitControllerCompletion.
        notifyAll();
      }
    }

    if (didRemove && !retainReport) {
      // Report not retained, but controller was removed; clean up the SQL query ID mapping.
      sqlQueryIdToDartQueryId.remove(holder.getSqlQueryId(), dartQueryId);
    }
  }

  /**
   * Return a specific controller holder by Dart query ID, or null if it doesn't exist.
   */
  @Nullable
  public ControllerHolder getController(final String queryId)
  {
    return controllerMap.get(queryId);
  }

  /**
   * Returns all actively-running {@link Controller}.
   */
  public Collection<ControllerHolder> getAllControllers()
  {
    return controllerMap.values();
  }

  /**
   * Gets execution details and report for a query.
   */
  @Nullable
  public QueryInfoAndReport getQueryDetails(final String queryId)
  {
    final ControllerHolder runningController = getController(queryId);

    if (runningController != null) {
      return getQueryDetails(runningController);
    } else {
      synchronized (completeReports) {
        return completeReports.get(queryId);
      }
    }
  }

  /**
   * Gets execution details and report for a query by SQL query ID.
   */
  @Nullable
  public QueryInfoAndReport getQueryDetailsBySqlQueryId(final String sqlQueryId)
  {
    final String dartQueryId = sqlQueryIdToDartQueryId.get(sqlQueryId);
    if (dartQueryId == null) {
      return null;
    }
    return getQueryDetails(dartQueryId);
  }

  /**
   * Gets execution details and reports for all completed queries.
   */
  public List<QueryInfoAndReport> getAllQueryDetails(final boolean includeComplete)
  {
    final Set<String> queryIds = new HashSet<>();
    final List<QueryInfoAndReport> retVal = new ArrayList<>();

    for (final ControllerHolder controllerHolder : getAllControllers()) {
      if (queryIds.add(controllerHolder.getController().queryId())) {
        retVal.add(getQueryDetails(controllerHolder));
      }
    }

    if (includeComplete) {
      synchronized (completeReports) {
        for (Map.Entry<String, QueryInfoAndReport> entry : completeReports.entrySet()) {
          if (queryIds.add(entry.getKey())) {
            retVal.add(entry.getValue());
          }
        }
      }
    }

    return retVal;
  }

  /**
   * Create {@link DartQueryInfo} from a {@link ControllerHolder}.
   */
  protected DartQueryInfo createQueryInfo(final ControllerHolder controllerHolder)
  {
    return DartQueryInfo.fromControllerHolder(controllerHolder);
  }

  /**
   * Removes reports that have exceeded {@link DartControllerConfig#getMaxRetainedReportDuration()}.
   */
  private void cleanupExpiredReports()
  {
    final long thresholdTimestamp = DateTimes.nowUtc().minus(config.getMaxRetainedReportDuration()).getMillis();

    synchronized (completeReports) {
      final Iterator<Map.Entry<String, QueryInfoAndReport>> it = completeReports.entrySet().iterator();
      while (it.hasNext()) {
        final QueryInfoAndReport report = it.next().getValue();
        if (report.getTimestamp().getMillis() < thresholdTimestamp) {
          it.remove();
          sqlQueryIdToDartQueryId.remove(report.getQueryInfo().getSqlQueryId(), report.getQueryInfo().getDartQueryId());
        } else {
          // Entries are added in order of increasing timestamp, so we can stop looking once we
          // find a non-expired entry.
          break;
        }
      }
    }
  }

  private QueryInfoAndReport getQueryDetails(final ControllerHolder controllerHolder)
  {
    return new QueryInfoAndReport(
        createQueryInfo(controllerHolder),
        controllerHolder.getReports(),
        DateTimes.nowUtc()
    );
  }

  /**
   * Extracts durationMs from the {@link MSQStatusReport} within a {@link TaskReport.ReportMap}, if present.
   */
  @Nullable
  private static Long getDurationMs(final TaskReport.ReportMap reportMap)
  {
    final TaskReport msqReport = reportMap.get(MSQTaskReport.REPORT_KEY);
    if (msqReport instanceof MSQTaskReport) {
      final MSQTaskReportPayload payload = ((MSQTaskReport) msqReport).getPayload();
      if (payload != null && payload.getStatus() != null) {
        return payload.getStatus().getDurationMs();
      }
    }
    return null;
  }

  /**
   * Waits up to {@link #STOP_TIMEOUT_MILLIS} for the given controllers to be deregistered.
   */
  private void awaitControllerCompletion(final List<ControllerHolder> holders)
  {
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(STOP_TIMEOUT_MILLIS);

    synchronized (this) {
      //noinspection ObjectEquality
      while (holders.stream().anyMatch(holder -> controllerMap.get(holder.getController().queryId()) == holder)) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
          log.warn("Canceled queries did not exit within [%,d] ms.", STOP_TIMEOUT_MILLIS);
          return;
        }

        try {
          TimeUnit.NANOSECONDS.timedWait(this, remainingNanos);
        }
        catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }
}
