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

package org.apache.druid.server.coordinator;

import org.apache.druid.client.DataSourcesSnapshot;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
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

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class UpdateQueryableSegmentIdsTest
{
  private static final String DS1 = "ds1";
  private static final String DS2 = "ds2";
  private static final DateTime SNAPSHOT_TIME = DateTimes.of("2024-01-01");

  @Test
  public void testFindIdsOfSegmentsOvershadowing()
  {
    // v1 is served. v2 overshadows v1 but is not loaded yet.
    final DataSegment v1 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v1");
    final DataSegment v2 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v2");
    final DataSegment otherDay = segmentOf(DS1, "2024-01-02", Granularities.DAY, "v1");

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(v1, v2, otherDay));

    Assertions.assertEquals(Set.of(v2.getId()), findIdsOfSegmentsOvershadowing(snapshot, Set.of(v1)));
  }

  @Test
  public void testFindIdsOfSegmentsOvershadowing_withMultipleNewerVersions()
  {
    final DataSegment v1 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v1");
    final DataSegment v2 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v2");
    final DataSegment v3 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v3");

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(v1, v2, v3));

    Assertions.assertEquals(Set.of(v2.getId(), v3.getId()), findIdsOfSegmentsOvershadowing(snapshot, Set.of(v1)));
    Assertions.assertEquals(Set.of(v3.getId()), findIdsOfSegmentsOvershadowing(snapshot, Set.of(v2)));
  }

  @Test
  public void testFindIdsOfSegmentsOvershadowing_withCoarserSegment()
  {
    // The month segment v2 contains the interval of the day segment v1
    final DataSegment v1 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v1");
    final DataSegment v2 = segmentOf(DS1, "2024-01-01", Granularities.MONTH, "v2");

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(v1, v2));

    Assertions.assertEquals(Set.of(v2.getId()), findIdsOfSegmentsOvershadowing(snapshot, Set.of(v1)));
  }

  @Test
  public void testFindIdsOfSegmentsOvershadowing_withSameMajorVersion()
  {
    // Segment locking: the overwrite segment has the same major version and overshadows only root partition 0
    final Interval interval = Intervals.of("2024-01-01/2024-01-02");
    final DataSegment partition0 = segmentOf(interval, new NumberedShardSpec(0, 2));
    final DataSegment partition1 = segmentOf(interval, new NumberedShardSpec(1, 2));
    final DataSegment overwrite = segmentOf(
        interval,
        new NumberedOverwriteShardSpec(PartitionIds.NON_ROOT_GEN_START_PARTITION_ID, 0, 1, (short) 1, (short) 1)
    );

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(partition0, partition1, overwrite));

    Assertions.assertEquals(Set.of(overwrite.getId()), findIdsOfSegmentsOvershadowing(snapshot, Set.of(partition0)));
    Assertions.assertEquals(Set.of(), findIdsOfSegmentsOvershadowing(snapshot, Set.of(partition1)));
  }

  @Test
  public void testFindIdsOfSegmentsOvershadowing_returnsEmptySet()
  {
    final DataSegment v1 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v1");
    final DataSegment v2 = segmentOf(DS1, "2024-01-01", Granularities.DAY, "v2");
    final DataSegment unknownDataSource = segmentOf(DS2, "2024-01-01", Granularities.DAY, "v1");

    final DataSourcesSnapshot snapshot = snapshotOf(List.of(v1, v2));

    Assertions.assertEquals(Set.of(), findIdsOfSegmentsOvershadowing(snapshot, Set.of()));
    Assertions.assertEquals(Set.of(), findIdsOfSegmentsOvershadowing(snapshot, Set.of(v2)));
    Assertions.assertEquals(Set.of(), findIdsOfSegmentsOvershadowing(snapshot, Set.of(unknownDataSource)));
  }

  private static Set<SegmentId> findIdsOfSegmentsOvershadowing(
      DataSourcesSnapshot snapshot,
      Set<DataSegment> segments
  )
  {
    return DruidCoordinator.UpdateQueryableSegmentIds.findIdsOfSegmentsOvershadowing(snapshot, segments);
  }

  private static DataSegment segmentOf(
      String dataSource,
      String start,
      Granularity granularity,
      String version
  )
  {
    return CreateDataSegments.ofDatasource(dataSource)
                             .forIntervals(1, granularity)
                             .startingAt(start)
                             .withNumPartitions(1)
                             .withVersion(version)
                             .eachOfSizeInMb(500)
                             .get(0);
  }

  private static DataSegment segmentOf(Interval interval, ShardSpec shardSpec)
  {
    return DataSegment.builder(SegmentId.of(DS1, interval, "v1", shardSpec))
                      .shardSpec(shardSpec)
                      .size(500)
                      .build();
  }

  private static DataSourcesSnapshot snapshotOf(List<DataSegment> segments)
  {
    return DataSourcesSnapshot.fromUsedSegments(Map.of(DS1, new HashSet<>(segments)), SNAPSHOT_TIME);
  }
}
