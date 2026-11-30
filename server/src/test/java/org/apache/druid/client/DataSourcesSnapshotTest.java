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

import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedOverwriteShardSpec;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.PartitionIds;
import org.apache.druid.timeline.partition.ShardSpec;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class DataSourcesSnapshotTest
{
  private static final String DS1 = "ds1";
  private static final String DS2 = "ds2";
  private static final DateTime SNAPSHOT_TIME = DateTimes.of("2024-01-01");

  private static Set<DataSegment> segmentsOf(String dataSource, String start, int numIntervals)
  {
    return new HashSet<>(CreateDataSegments.ofDatasource(dataSource)
                                           .forIntervals(numIntervals, Granularities.DAY)
                                           .startingAt(start)
                                           .withNumPartitions(1)
                                           .eachOfSizeInMb(500));
  }

  private static Set<String> idsOf(DataSourcesSnapshot snapshot, String dataSource)
  {
    return snapshot.getDataSource(dataSource).getSegments().stream()
                   .map(s -> s.getId().toString())
                   .collect(Collectors.toSet());
  }

  private static DataSourcesSnapshot baseSnapshot()
  {
    final Map<String, Set<DataSegment>> base = new HashMap<>();
    base.put(DS1, segmentsOf(DS1, "2024-01-01", 2));
    base.put(DS2, segmentsOf(DS2, "2024-01-01", 2));
    return DataSourcesSnapshot.fromUsedSegments(base, SNAPSHOT_TIME);
  }

  @Test
  public void testUpdateSnapshot_reusesUnchangedDatasourceByReference()
  {
    final DataSourcesSnapshot previous = baseSnapshot();

    final Set<DataSegment> newDs1 = segmentsOf(DS1, "2024-02-01", 3);
    final DataSourcesSnapshot updated = previous.updateSnapshotForDataSources(
        Map.of(DS1, newDs1),
        Set.of(),
        SNAPSHOT_TIME
    );

    Assertions.assertSame(previous.getDataSource(DS2), updated.getDataSource(DS2));
    Assertions.assertNotSame(previous.getDataSource(DS1), updated.getDataSource(DS1));
    Assertions.assertEquals(
        newDs1.stream().map(s -> s.getId().toString()).collect(Collectors.toSet()),
        idsOf(updated, DS1)
    );
  }

  @Test
  public void testUpdateSnapshot_equalsFullRebuild()
  {
    final DataSourcesSnapshot previous = baseSnapshot();
    final Set<DataSegment> baseDs2 = previous.getDataSource(DS2).getSegments()
                                             .stream().collect(Collectors.toSet());

    final Set<DataSegment> newDs1 = segmentsOf(DS1, "2024-02-01", 3);
    final DataSourcesSnapshot incremental = previous.updateSnapshotForDataSources(
        Map.of(DS1, newDs1),
        Set.of(),
        SNAPSHOT_TIME
    );

    final Map<String, Set<DataSegment>> finalState = new HashMap<>();
    finalState.put(DS1, newDs1);
    finalState.put(DS2, baseDs2);
    final DataSourcesSnapshot fullRebuild = DataSourcesSnapshot.fromUsedSegments(finalState, SNAPSHOT_TIME);

    Assertions.assertEquals(idsOf(fullRebuild, DS1), idsOf(incremental, DS1));
    Assertions.assertEquals(idsOf(fullRebuild, DS2), idsOf(incremental, DS2));
    Assertions.assertEquals(fullRebuild.getOvershadowedSegments(), incremental.getOvershadowedSegments());
  }

  @Test
  public void testUpdateSnapshot_removesDatasource()
  {
    final DataSourcesSnapshot previous = baseSnapshot();

    final DataSourcesSnapshot updated = previous.updateSnapshotForDataSources(
        Map.of(),
        Set.of(DS2),
        SNAPSHOT_TIME
    );

    Assertions.assertNull(updated.getDataSource(DS2));
    Assertions.assertNotNull(updated.getDataSource(DS1));
  }

  @Test
  public void testGetOvershadowingSegmentIds()
  {
    // Two days of version v1. A compaction replaced only the first day with version v2.
    final List<DataSegment> oldSegments = segmentsOf(DS1, "2024-01-01", 2, Granularities.DAY, "v1");
    final DataSegment newSegment = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v2").get(0);

    final DataSourcesSnapshot snapshot = snapshotOf(oldSegments, List.of(newSegment));

    Assertions.assertEquals(Set.of(newSegment.getId()), snapshot.getOvershadowingSegmentIds());
    Assertions.assertEquals(Set.of(), baseSnapshot().getOvershadowingSegmentIds());
  }

  @Test
  public void testGetOvershadowingSegmentIds_includesIntermediateCompactionOutput()
  {
    // Compaction created v2 over v1 and then v3 over v2. The Coordinator did not mark v1 and v2 as unused yet.
    final DataSegment v1 = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v1").get(0);
    final DataSegment v2 = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v2").get(0);
    final DataSegment v3 = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v3").get(0);

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(v1, v2, v3));

    Assertions.assertEquals(Set.of(v2.getId(), v3.getId()), snapshot.getOvershadowingSegmentIds());
  }

  @Test
  public void testGetOvershadowingSegmentIds_withCoarserPartiallyOvershadowedSegment()
  {
    // v2 covers the month and overshadows v1 on the first day. v3 overshadows v2 on the first day only,
    // so v2 is visible on the other days of the month. The result does not contain v2, because v2 is
    // not visible in the interval of v1. The Coordinator loads v2 because v2 is visible on the other days.
    final DataSegment v1 = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v1").get(0);
    final DataSegment v2 = segmentsOf(DS1, "2024-01-01", 1, Granularities.MONTH, "v2").get(0);
    final DataSegment v3 = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v3").get(0);

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(v1, v2, v3));

    Assertions.assertEquals(Set.of(v3.getId()), snapshot.getOvershadowingSegmentIds());
  }

  @Test
  public void testGetOvershadowingSegmentIds_withSameMajorVersion()
  {
    // Segment locking: the overwrite segment has the same major version and overshadows only root partition 0.
    final Interval interval = Intervals.of("2024-01-01/2024-01-02");
    final DataSegment partition0 = segmentOf(interval, new NumberedShardSpec(0, 2));
    final DataSegment partition1 = segmentOf(interval, new NumberedShardSpec(1, 2));
    final DataSegment overwrite = segmentOf(
        interval,
        new NumberedOverwriteShardSpec(PartitionIds.NON_ROOT_GEN_START_PARTITION_ID, 0, 1, (short) 1, (short) 1)
    );

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(partition0, partition1, overwrite));

    Assertions.assertEquals(Set.of(partition0), snapshot.getOvershadowedSegments());
    Assertions.assertEquals(Set.of(overwrite.getId()), snapshot.getOvershadowingSegmentIds());
  }

  @Test
  public void testGetOvershadowingSegmentIds_returnsCachedResult()
  {
    final DataSourcesSnapshot snapshot = snapshotOf(
        segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v1"),
        segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v2")
    );

    Assertions.assertSame(snapshot.getOvershadowingSegmentIds(), snapshot.getOvershadowingSegmentIds());
  }

  @Test
  public void testGetOvershadowingSegmentIds_afterUpdateSnapshot()
  {
    final List<DataSegment> oldSegments = segmentsOf(DS1, "2024-01-01", 2, Granularities.DAY, "v1");
    final DataSegment newSegment = segmentsOf(DS1, "2024-01-01", 1, Granularities.DAY, "v2").get(0);
    final Set<DataSegment> ds1Segments = new HashSet<>(oldSegments);
    ds1Segments.add(newSegment);

    final DataSourcesSnapshot updated = baseSnapshot().updateSnapshotForDataSources(
        Map.of(DS1, ds1Segments),
        Set.of(),
        SNAPSHOT_TIME
    );

    Assertions.assertEquals(Set.of(newSegment.getId()), updated.getOvershadowingSegmentIds());
  }

  private static List<DataSegment> segmentsOf(
      String dataSource,
      String start,
      int numIntervals,
      Granularity granularity,
      String version
  )
  {
    return CreateDataSegments.ofDatasource(dataSource)
                             .forIntervals(numIntervals, granularity)
                             .startingAt(start)
                             .withNumPartitions(1)
                             .withVersion(version)
                             .eachOfSizeInMb(500);
  }

  private static DataSegment segmentOf(Interval interval, ShardSpec shardSpec)
  {
    return DataSegment.builder(SegmentId.of(DS1, interval, "v1", shardSpec))
                      .shardSpec(shardSpec)
                      .size(500)
                      .build();
  }

  @SafeVarargs
  private static DataSourcesSnapshot snapshotOf(List<DataSegment>... segmentLists)
  {
    final Set<DataSegment> usedSegments = new HashSet<>();
    for (List<DataSegment> segments : segmentLists) {
      usedSegments.addAll(segments);
    }
    return DataSourcesSnapshot.fromUsedSegments(Map.of(DS1, usedSegments), SNAPSHOT_TIME);
  }
}
