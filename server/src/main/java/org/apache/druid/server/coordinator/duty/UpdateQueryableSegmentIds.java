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

import org.apache.druid.client.DataSourcesSnapshot;
import org.apache.druid.client.ImmutableDruidDataSource;
import org.apache.druid.server.coordinator.DruidCoordinatorRuntimeParams;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Interval;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Updates the IDs of the used segments that overshadow a segment which is
 * still being served. The load status API skips these segments when the
 * {@code queryableSegmentsOnly} parameter is set. This duty must run after
 * {@link MarkOvershadowedSegmentsAsUnused} so that the overshadowed segments
 * which are still being served have been determined.
 */
public class UpdateQueryableSegmentIds implements CoordinatorDuty
{
  private final Consumer<Set<SegmentId>> segmentIdsOvershadowingServedSegmentsHandler;

  public UpdateQueryableSegmentIds(Consumer<Set<SegmentId>> segmentIdsOvershadowingServedSegmentsHandler)
  {
    this.segmentIdsOvershadowingServedSegmentsHandler = segmentIdsOvershadowingServedSegmentsHandler;
  }

  @Override
  public DruidCoordinatorRuntimeParams run(DruidCoordinatorRuntimeParams params)
  {
    // Skip this duty if the MarkOvershadowedSegmentsAsUnused duty has not run yet.
    if (params.getOvershadowedButServedSegments() == null || params.getOvershadowedButServedSegments().isEmpty()) {
      segmentIdsOvershadowingServedSegmentsHandler.accept(Set.of());
      return params;
    }

    segmentIdsOvershadowingServedSegmentsHandler.accept(
        findIdsOfSegmentsOvershadowing(params.getDataSourcesSnapshot(), params.getOvershadowedButServedSegments())
    );
    return params;
  }

  /**
   * Returns the IDs of the used segments in the given snapshot
   * that overshadow at least one of the given segments.
   */
  private static Set<SegmentId> findIdsOfSegmentsOvershadowing(
      DataSourcesSnapshot snapshot,
      Set<DataSegment> segments
  )
  {
    // Datasource -> interval -> version -> given segments
    final Map<String, Map<Interval, Map<String, List<DataSegment>>>> dataSourceToSegments = segments
        .stream()
        .collect(
            Collectors.groupingBy(
                DataSegment::getDataSource,
                Collectors.groupingBy(DataSegment::getInterval, Collectors.groupingBy(DataSegment::getVersion))
            )
        );

    final Set<SegmentId> overshadowingSegmentIds = new HashSet<>();
    dataSourceToSegments.forEach((dataSource, intervalToVersionToSegments) -> {
      final ImmutableDruidDataSource usedSegments = snapshot.getDataSource(dataSource);
      if (usedSegments == null) {
        return;
      }

      final List<SegmentsWithSameVersion> segmentGroups = new ArrayList<>();
      intervalToVersionToSegments.forEach(
          (interval, versionToSegments) -> versionToSegments.forEach(
              (version, sameVersionSegments) -> segmentGroups.add(
                  new SegmentsWithSameVersion(interval, version, sameVersionSegments)
              )
          )
      );

      // Find the groups that overlap each interval only once
      final Map<Interval, List<SegmentsWithSameVersion>> intervalToOverlappingGroups = new HashMap<>();
      for (DataSegment candidate : usedSegments.getSegments()) {
        final List<SegmentsWithSameVersion> overlappingGroups = intervalToOverlappingGroups.computeIfAbsent(
            candidate.getInterval(),
            interval -> segmentGroups.stream()
                                     .filter(group -> group.interval.overlaps(interval))
                                     .collect(Collectors.toList())
        );
        if (overlappingGroups.stream().anyMatch(group -> group.isAnyOvershadowedBy(candidate))) {
          overshadowingSegmentIds.add(candidate.getId());
        }
      }
    });
    return overshadowingSegmentIds;
  }

  private static class SegmentsWithSameVersion
  {
    private final Interval interval;
    private final String version;
    private final List<DataSegment> segments;
    private final int minMinorVersion;

    SegmentsWithSameVersion(Interval interval, String version, List<DataSegment> segments)
    {
      this.interval = interval;
      this.version = version;
      this.segments = segments;
      this.minMinorVersion = segments.stream().mapToInt(DataSegment::getMinorVersion).min().orElseThrow();
    }

    boolean isAnyOvershadowedBy(DataSegment candidate)
    {
      final int versionCompare = candidate.getVersion().compareTo(version);
      if (versionCompare != 0) {
        // A higher major version overshadows all the segments. A lower major version overshadows none of them.
        return versionCompare > 0;
      }

      // With the same major version, the candidate can overshadow only a segment with a lower minor version
      return candidate.getMinorVersion() > minMinorVersion && segments.stream().anyMatch(candidate::overshadows);
    }
  }
}
