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

package org.apache.druid.client;

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.metadata.SegmentsMetadataManager;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.Partitions;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentTimeline;
import org.apache.druid.timeline.VersionedIntervalTimeline;
import org.apache.druid.utils.CollectionUtils;
import org.joda.time.DateTime;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An immutable snapshot of metadata information about used segments and overshadowed segments, coming from
 * {@link SegmentsMetadataManager}.
 */
public class DataSourcesSnapshot
{
  public static DataSourcesSnapshot fromUsedSegments(Iterable<DataSegment> segments)
  {
    return fromUsedSegments(segments, DateTimes.nowUtc());
  }

  /**
   * Creates a snapshot of all "used" segments that existed in the database at
   * the {@code snapshotTime}.
   */
  public static DataSourcesSnapshot fromUsedSegments(
      Map<String, Set<DataSegment>> datasourceToUsedSegments,
      DateTime snapshotTime
  )
  {
    final Map<String, String> properties = Map.of("created", snapshotTime.toString());

    final Map<String, ImmutableDruidDataSource> dataSources = new HashMap<>();
    datasourceToUsedSegments.forEach(
        (dataSource, segments) -> dataSources.put(
            dataSource,
            new ImmutableDruidDataSource(dataSource, properties, segments)
        )
    );

    return new DataSourcesSnapshot(snapshotTime, dataSources);
  }

  /**
   * Creates a snapshot of all "used" segments that existed in the database at
   * the {@code snapshotTime}.
   */
  public static DataSourcesSnapshot fromUsedSegments(Iterable<DataSegment> segments, DateTime snapshotTime)
  {
    final Map<String, String> dataSourceProperties = ImmutableMap.of("created", DateTimes.nowUtc().toString());
    Map<String, DruidDataSource> dataSources = new HashMap<>();
    segments.forEach(
        segment -> dataSources
            .computeIfAbsent(segment.getDataSource(), dsName -> new DruidDataSource(dsName, dataSourceProperties))
            .addSegmentIfAbsent(segment)
    );
    return new DataSourcesSnapshot(
        snapshotTime,
        CollectionUtils.mapValues(dataSources, DruidDataSource::toImmutableDruidDataSource)
    );
  }

  /**
   * Builds a new snapshot from this one by recomputing only the datasources that
   * changed, reusing this snapshot's {@link ImmutableDruidDataSource}, timeline,
   * and overshadowed-segment computation for every unchanged datasource.
   * <p>
   * Note that a changed datasource has its entire timeline rebuilt even if only a
   * single one of its segments changed; the saving is that untouched datasources
   * are reused as is. Overshadowing is computed per-datasource, so reusing the
   * prior overshadowed segments for unchanged datasources is correct. The result
   * is identical to a full {@link #fromUsedSegments} rebuild of the same final
   * state, at a cost proportional to the changed datasources rather than all of them.
   *
   * @param datasourcesToRefresh Datasource → its complete current set of used
   *                             segments, for each datasource that changed. Sets
   *                             must be non-empty; removals are conveyed via
   *                             {@code removedDataSources}.
   * @param removedDataSources   Datasources whose caches are now empty/gone.
   * @param snapshotTime         Time of this snapshot (poll start time).
   */
  public DataSourcesSnapshot updateSnapshotForDataSources(
      Map<String, Set<DataSegment>> datasourcesToRefresh,
      Set<String> removedDataSources,
      DateTime snapshotTime
  )
  {
    final Map<String, String> properties = Map.of("created", snapshotTime.toString());
    final Map<String, ImmutableDruidDataSource> dataSources = new HashMap<>(dataSourcesWithAllUsedSegments);
    final Map<String, SegmentTimeline> timelines = new HashMap<>(usedSegmentsTimelinesPerDataSource);

    final Set<String> changedDataSources = new HashSet<>(removedDataSources);
    changedDataSources.addAll(datasourcesToRefresh.keySet());

    removedDataSources.forEach(ds -> {
      dataSources.remove(ds);
      timelines.remove(ds);
    });
    datasourcesToRefresh.forEach((ds, segments) -> {
      dataSources.put(ds, new ImmutableDruidDataSource(ds, properties, segments));
      timelines.put(ds, SegmentTimeline.forSegments(segments));
    });

    // Reuse prior overshadowed segments for unchanged datasources; recompute only the changed ones.
    final List<DataSegment> overshadowed = new ArrayList<>();
    for (DataSegment segment : overshadowedSegments) {
      if (!changedDataSources.contains(segment.getDataSource())) {
        overshadowed.add(segment);
      }
    }
    for (String ds : datasourcesToRefresh.keySet()) {
      final ImmutableDruidDataSource dataSource = dataSources.get(ds);
      final SegmentTimeline timeline = timelines.get(ds);
      for (DataSegment segment : dataSource.getSegments()) {
        if (timeline.isOvershadowed(segment)) {
          overshadowed.add(segment);
        }
      }
    }

    return new DataSourcesSnapshot(snapshotTime, dataSources, timelines, overshadowed);
  }

  private final DateTime snapshotTime;
  private final Map<String, ImmutableDruidDataSource> dataSourcesWithAllUsedSegments;
  private final Map<String, SegmentTimeline> usedSegmentsTimelinesPerDataSource;
  private final ImmutableSet<DataSegment> overshadowedSegments;
  private final Supplier<Set<SegmentId>> overshadowingSegmentIds =
      Suppliers.memoize(this::determineOvershadowingSegmentIds);

  private DataSourcesSnapshot(
      DateTime snapshotTime,
      Map<String, ImmutableDruidDataSource> dataSourcesWithAllUsedSegments
  )
  {
    this.snapshotTime = snapshotTime;
    this.dataSourcesWithAllUsedSegments = dataSourcesWithAllUsedSegments;
    this.usedSegmentsTimelinesPerDataSource = CollectionUtils.mapValues(
        dataSourcesWithAllUsedSegments,
        dataSource -> SegmentTimeline.forSegments(dataSource.getSegments())
    );
    this.overshadowedSegments = ImmutableSet.copyOf(determineOvershadowedSegments());
  }

  /**
   * Constructor used by {@link #updateSnapshotForDataSources} where timelines and
   * overshadowed segments have already been computed incrementally.
   */
  private DataSourcesSnapshot(
      DateTime snapshotTime,
      Map<String, ImmutableDruidDataSource> dataSourcesWithAllUsedSegments,
      Map<String, SegmentTimeline> usedSegmentsTimelinesPerDataSource,
      Collection<DataSegment> overshadowedSegments
  )
  {
    this.snapshotTime = snapshotTime;
    this.dataSourcesWithAllUsedSegments = dataSourcesWithAllUsedSegments;
    this.usedSegmentsTimelinesPerDataSource = usedSegmentsTimelinesPerDataSource;
    this.overshadowedSegments = ImmutableSet.copyOf(overshadowedSegments);
  }

  /**
   * Time when this snapshot was taken. Since polling segments from the database
   * may be a slow operation, this represents the poll start time.
   */
  public DateTime getSnapshotTime()
  {
    return snapshotTime;
  }

  public Collection<ImmutableDruidDataSource> getDataSourcesWithAllUsedSegments()
  {
    return dataSourcesWithAllUsedSegments.values();
  }

  public Map<String, ImmutableDruidDataSource> getDataSourcesMap()
  {
    return dataSourcesWithAllUsedSegments;
  }

  @Nullable
  public ImmutableDruidDataSource getDataSource(String dataSourceName)
  {
    return dataSourcesWithAllUsedSegments.get(dataSourceName);
  }

  public Map<String, SegmentTimeline> getUsedSegmentsTimelinesPerDataSource()
  {
    return usedSegmentsTimelinesPerDataSource;
  }

  /**
   * Returns the overshadowed used segments, for example the compaction inputs.
   */
  public ImmutableSet<DataSegment> getOvershadowedSegments()
  {
    return overshadowedSegments;
  }

  /**
   * Returns the IDs of the used segments that overshadow a used segment, for example the compaction outputs.
   * For v1 -> v2 -> v3, this returns v2 and v3, and {@link #getOvershadowedSegments()} returns v1 and v2.
   * The result is cached.
   */
  public Set<SegmentId> getOvershadowingSegmentIds()
  {
    return overshadowingSegmentIds.get();
  }

  /**
   * Gets all the used segments for the datasource that overlap with the given
   * interval and are not completely overshadowed.
   */
  public Set<DataSegment> getAllUsedNonOvershadowedSegments(
      String dataSource,
      Interval interval
  )
  {
    final SegmentTimeline timeline = usedSegmentsTimelinesPerDataSource.get(dataSource);
    if (timeline == null) {
      return Set.of();
    }

    return timeline.findNonOvershadowedObjectsInInterval(interval, Partitions.ONLY_COMPLETE);
  }

  /**
   * Returns an iterable to go over all used segments in all data sources. The order in which segments are iterated
   * is unspecified.
   *
   * Note: the iteration may not be as trivially cheap as, for example, iteration over an ArrayList. Try (to some
   * reasonable extent) to organize the code so that it iterates the returned iterable only once rather than several
   * times.
   *
   * This method's name starts with "iterate" because the result is expected to be consumed immediately in a for-each
   * statement or a stream pipeline, like
   * for (DataSegment segment : snapshot.iterateAllUsedSegmentsInSnapshot()) {...}
   */
  public Iterable<DataSegment> iterateAllUsedSegmentsInSnapshot()
  {
    return () -> dataSourcesWithAllUsedSegments
        .values()
        .stream()
        .flatMap(dataSource -> dataSource.getSegments().stream())
        .iterator();
  }

  /**
   * This method builds timelines from all data sources and finds the overshadowed segments list
   * <p>
   * This method should be deduplicated with {@link VersionedIntervalTimeline#findFullyOvershadowed()}: see
   * https://github.com/apache/druid/issues/8070.
   *
   * @return List of overshadowed segments
   */
  private List<DataSegment> determineOvershadowedSegments()
  {
    // It's fine to add all overshadowed segments to a single collection because only
    // a small fraction of the segments in the cluster are expected to be overshadowed,
    // so building this collection shouldn't generate a lot of garbage.
    final List<DataSegment> overshadowedSegments = new ArrayList<>();
    for (ImmutableDruidDataSource dataSource : dataSourcesWithAllUsedSegments.values()) {
      SegmentTimeline usedSegmentsTimeline =
          usedSegmentsTimelinesPerDataSource.get(dataSource.getName());
      for (DataSegment segment : dataSource.getSegments()) {
        if (usedSegmentsTimeline.isOvershadowed(segment)) {
          overshadowedSegments.add(segment);
        }
      }
    }
    return overshadowedSegments;
  }

  /**
   * Finds the IDs of the compaction outputs. It starts from the inputs in {@link #overshadowedSegments}.
   * Do not confuse with {@link #getOvershadowedSegments()}, which returns the compaction inputs, not the outputs.
   */
  private Set<SegmentId> determineOvershadowingSegmentIds()
  {
    // Group the overshadowed segments by datasource and interval, to examine each interval only once.
    final Map<String, Map<Interval, List<DataSegment>>> dataSourceToIntervalToOvershadowed = new HashMap<>();
    for (DataSegment segment : overshadowedSegments) {
      dataSourceToIntervalToOvershadowed.computeIfAbsent(segment.getDataSource(), ds -> new HashMap<>())
                                        .computeIfAbsent(segment.getInterval(), i -> new ArrayList<>())
                                        .add(segment);
    }

    final Set<SegmentId> overshadowingSegmentIds = new HashSet<>();
    for (Map.Entry<String, Map<Interval, List<DataSegment>>> entry : dataSourceToIntervalToOvershadowed.entrySet()) {
      final String dataSource = entry.getKey();
      final Map<Interval, List<DataSegment>> intervalToOvershadowed = entry.getValue();

      intervalToOvershadowed.forEach((interval, dsList) -> {
        final String minVersion = Collections.min(dsList, Comparator.comparing(DataSegment::getVersion)).getVersion();
        final Set<DataSegment> candidates = new HashSet<>(getAllUsedNonOvershadowedSegments(dataSource, interval));

        // Also add the overshadowed segments that overlap the interval (e.g, intermediate compaction outputs).
        intervalToOvershadowed.forEach((otherInterval, otherOvershadowed) -> {
          if (otherInterval.overlaps(interval)) {
            candidates.addAll(otherOvershadowed);
          }
        });

        for (DataSegment candidate : candidates) {
          final SegmentId id = candidate.getId();
          if (overshadowingSegmentIds.contains(id)) {
            continue;
          }
          if (overshadowsAny(candidate, minVersion, dsList)) {
            overshadowingSegmentIds.add(id);
          }
        }
      });
    }
    return Collections.unmodifiableSet(overshadowingSegmentIds);
  }

  /**
   * Returns true if the candidate overshadows one of the overlapping segments.
   * {@code minVersion} is the lowest version of the segments.
   */
  private static boolean overshadowsAny(DataSegment dataSegment, String minVersion, List<DataSegment> segments)
  {
    final int versionCompare = dataSegment.getVersion().compareTo(minVersion);
    if (versionCompare > 0) {
      return true;
    } else if (versionCompare == 0 && dataSegment.getMinorVersion() > 0) {
      // With the same version, only a higher minor version can overshadow (segment locking).
      return segments.stream().anyMatch(dataSegment::overshadows);
    } else {
      return false;
    }
  }
}
