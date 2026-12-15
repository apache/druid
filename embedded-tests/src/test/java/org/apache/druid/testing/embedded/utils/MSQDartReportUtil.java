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

package org.apache.druid.testing.embedded.utils;

import org.apache.druid.msq.counters.ChannelCounters;
import org.apache.druid.msq.counters.CounterNames;
import org.apache.druid.msq.dart.controller.http.DartQueryInfo;
import org.apache.druid.msq.indexing.report.MSQTaskReportPayload;
import org.apache.druid.sql.http.GetQueryReportResponse;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;

import javax.annotation.Nullable;

/**
 * Helpers for reading Dart query reports from embedded-cluster tests.
 *
 * <p>A live report has no stage-0 counters because Dart workers do not post live counters by default. The complete
 * report is stored on controller deregistration, and there is a short window where the report API returns null. Callers
 * must therefore wait for a terminal report with the counters they intend to assert on.
 */
public final class MSQDartReportUtil
{
  private MSQDartReportUtil()
  {
    // no instantiation
  }

  /**
   * Polls the report supplier until it returns a terminal Dart report with stage-0 {@code input0} counters.
   */
  public static GetQueryReportResponse waitForCompleteReport(
      final EmbeddedClusterApis clusterApis,
      final EmbeddedClusterApis.ExceptionalSupplier<GetQueryReportResponse> reportSupplier
  )
  {
    return clusterApis.waitForResult(
                          reportSupplier,
                          MSQDartReportUtil::isCompleteReportWithStage0Counters
                      )
                      .withTimeoutMillis(30_000)
                      .withRetryMillis(100)
                      .go();
  }

  /**
   * Returns the stage-0 {@code input0} snapshot, or null when the report is absent or incomplete.
   */
  @Nullable
  public static ChannelCounters.Snapshot getStage0Input0Counters(@Nullable final GetQueryReportResponse report)
  {
    if (report == null || report.getReportMap() == null) {
      return null;
    }

    return report.getReportMap()
                 .findReport("multiStageQuery")
                 .map(r -> r.getPayload() instanceof MSQTaskReportPayload
                           ? (MSQTaskReportPayload) r.getPayload()
                           : null)
                 .map(MSQTaskReportPayload::getCounters)
                 .map(counters -> counters.snapshotForStage(0))
                 .map(stage0 -> stage0.get(0))
                 .map(worker0 -> worker0.getMap().get(CounterNames.inputChannel(0)))
                 .map(counters -> counters instanceof ChannelCounters.Snapshot
                                  ? (ChannelCounters.Snapshot) counters
                                  : null)
                 .orElse(null);
  }

  private static boolean isCompleteReportWithStage0Counters(@Nullable final GetQueryReportResponse report)
  {
    return report != null
           && report.getQueryInfo() instanceof DartQueryInfo queryInfo
           && queryInfo.getDurationMs() != null
           && getStage0Input0Counters(report) != null;
  }
}
