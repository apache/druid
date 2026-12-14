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

package org.apache.druid.server.coordinator.duty;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import org.apache.druid.client.ImmutableDruidDataSource;
import org.apache.druid.client.ImmutableDruidServer;
import org.apache.druid.java.util.common.Stopwatch;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.server.coordinator.CoordinatorDynamicConfig;
import org.apache.druid.server.coordinator.DruidCluster;
import org.apache.druid.server.coordinator.DruidCoordinatorRuntimeParams;
import org.apache.druid.server.coordinator.ServerHolder;
import org.apache.druid.server.coordinator.stats.CoordinatorRunStats;
import org.apache.druid.server.coordinator.stats.Dimension;
import org.apache.druid.server.coordinator.stats.RowKey;
import org.apache.druid.server.coordinator.stats.Stats;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentTimeline;
import org.joda.time.Duration;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Marks a segment as unused if it is overshadowed by:
 * <ul>
 * <li>a segment served by a historical or broker</li>
 * <li>a segment that has zero required replicas and thus will never be loaded on a server</li>
 * </ul>
 * <p>
 * This duty runs only if the Coordinator has been running long enough to have a
 * refreshed metadata view. This duration is controlled by the dynamic config
 * {@link CoordinatorDynamicConfig#markSegmentAsUnusedDelayMillis}.
 * <p>
 * Each run submits at most {@link CoordinatorDynamicConfig#getMaxOvershadowedSegmentsToMarkUnusedPerRun()}
 * segments to be marked as unused, in requests of at most {@link #MARK_UNUSED_BATCH_SIZE} segments each.
 * Remaining segments are marked in later runs. If a request marks no segments, the duty stops marking for the
 * rest of that run.
 */
public class MarkOvershadowedSegmentsAsUnused implements CoordinatorDuty
{
  private static final Logger log = new Logger(MarkOvershadowedSegmentsAsUnused.class);

  /**
   * Maximum number of segments in a single request to the Overlord, which bounds the size of each
   * metadata store transaction.
   */
  static final int MARK_UNUSED_BATCH_SIZE = 5_000;

  private final MetadataAction.DeleteSegments deleteHandler;
  private final int batchSize;
  private final Stopwatch sinceCoordinatorStarted = Stopwatch.createStarted();

  public MarkOvershadowedSegmentsAsUnused(MetadataAction.DeleteSegments deleteHandler)
  {
    this(deleteHandler, MARK_UNUSED_BATCH_SIZE);
  }

  @VisibleForTesting
  MarkOvershadowedSegmentsAsUnused(MetadataAction.DeleteSegments deleteHandler, int batchSize)
  {
    this.deleteHandler = deleteHandler;
    this.batchSize = batchSize;
  }

  @Override
  public DruidCoordinatorRuntimeParams run(DruidCoordinatorRuntimeParams params)
  {
    // Mark overshadowed segments as unused only if the coordinator has been running
    // long enough to have refreshed its metadata view
    final Duration requiredDelay = Duration.millis(
        params.getCoordinatorDynamicConfig().getMarkSegmentAsUnusedDelayMillis()
    );
    if (sinceCoordinatorStarted.hasNotElapsed(requiredDelay)) {
      return params;
    }

    final Set<DataSegment> allOvershadowedSegments = params.getDataSourcesSnapshot().getOvershadowedSegments();
    if (allOvershadowedSegments.isEmpty()) {
      return params;
    }

    // Identify the datasources that actually have overshadowed segments to check.
    // Timelines only need to be built for these datasources.
    final Set<String> eligibleDatasources = allOvershadowedSegments
        .stream()
        .map(DataSegment::getDataSource)
        .collect(Collectors.toSet());

    final DruidCluster cluster = params.getDruidCluster();
    final Map<String, SegmentTimeline> timelines = new HashMap<>();

    cluster.getManagedHistoricals().values().forEach(
        historicals -> historicals.forEach(
            historical -> addSegmentsFromServer(historical, timelines, eligibleDatasources)
        )
    );
    cluster.getBrokers().forEach(
        broker -> addSegmentsFromServer(broker, timelines, eligibleDatasources)
    );

    // Include all segments that require zero replicas to be loaded
    params.getSegmentAssigner().getSegmentsWithZeroRequiredReplicas().forEach(
        (datasource, segments) -> {
          if (eligibleDatasources.contains(datasource)) {
            timelines.computeIfAbsent(datasource, ds -> new SegmentTimeline())
                     .addSegments(segments.iterator());
          }
        }
    );

    // Do not include segments served by ingestion services such as tasks or indexers,
    // to prevent unpublished segments from prematurely overshadowing segments.

    // Mark all segments overshadowed by served segments as unused
    final Map<String, Set<SegmentId>> datasourceToUnusedSegments = new HashMap<>();
    final Set<DataSegment> overshadowedButServed = new HashSet<>();
    for (DataSegment dataSegment : allOvershadowedSegments) {
      SegmentTimeline timeline = timelines.get(dataSegment.getDataSource());
      if (timeline != null && timeline.isOvershadowed(dataSegment)) {
        datasourceToUnusedSegments.computeIfAbsent(dataSegment.getDataSource(), ds -> new HashSet<>())
                                  .add(dataSegment.getId());
      } else if (timeline != null && isServed(dataSegment, timeline)) {
        overshadowedButServed.add(dataSegment);
      }
    }

    markSegmentsAsUnused(datasourceToUnusedSegments, params);

    return params.buildFromExisting()
                 .withOvershadowedButServedSegments(overshadowedButServed)
                 .build();
  }

  /**
   * Submits the given segments to be marked as unused, up to the per-run limit from the
   * {@link CoordinatorDynamicConfig}.
   */
  private void markSegmentsAsUnused(
      Map<String, Set<SegmentId>> datasourceToUnusedSegments,
      DruidCoordinatorRuntimeParams params
  )
  {
    final CoordinatorRunStats stats = params.getCoordinatorStats();
    datasourceToUnusedSegments.forEach(
        (datasource, unusedSegments) ->
            stats.add(Stats.Segments.OVERSHADOWED, RowKey.of(Dimension.DATASOURCE, datasource), unusedSegments.size())
    );

    int remaining = params.getCoordinatorDynamicConfig().getMaxOvershadowedSegmentsToMarkUnusedPerRun();
    for (Map.Entry<String, Set<SegmentId>> entry : datasourceToUnusedSegments.entrySet()) {
      final String datasource = entry.getKey();
      final List<SegmentId> segmentsToMark = entry.getValue()
                                                  .stream()
                                                  .limit(remaining)
                                                  .collect(Collectors.toList());
      for (List<SegmentId> batch : Lists.partition(segmentsToMark, batchSize)) {
        final Stopwatch updateTime = Stopwatch.createStarted();
        final int updatedCount = deleteHandler.markSegmentsAsUnused(datasource, new HashSet<>(batch));
        log.info(
            "Marked [%d] of [%d] segments of datasource[%s] as unused in [%,d]ms.",
            updatedCount, batch.size(), datasource, updateTime.millisElapsed()
        );

        if (updatedCount == 0) {
          log.warn(
              "No segments of datasource[%s] were marked as unused. Not marking any more segments in this run.",
              datasource
          );
          return;
        }
        remaining -= batch.size();
      }

      if (remaining <= 0) {
        return;
      }
    }
  }

  private static boolean isServed(DataSegment segment, SegmentTimeline timeline)
  {
    return timeline.findChunk(segment.getInterval(), segment.getVersion(), segment.getShardSpec().getPartitionNum())
           != null;
  }

  private void addSegmentsFromServer(
      ServerHolder serverHolder,
      Map<String, SegmentTimeline> timelines,
      Set<String> eligibleDatasources
  )
  {
    final ImmutableDruidServer server = serverHolder.getServer();

    for (final ImmutableDruidDataSource dataSource : server.getDataSources()) {
      if (!eligibleDatasources.contains(dataSource.getName())) {
        continue;
      }

      timelines
          .computeIfAbsent(dataSource.getName(), dsName -> new SegmentTimeline())
          .addSegments(dataSource.getSegments().iterator());
    }
  }
}
