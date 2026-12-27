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
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.server.coordinator.DruidCoordinatorRuntimeParams;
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
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class UpdateQueryableSegmentIdsTest
{
  private static final String WIKI = "wiki";
  private static final String KOALA = "koala";
  private static final DateTime START = DateTimes.of("2024-01-01");

  @Test
  public void testEachRunReplacesTheResult()
  {
    final DataSegment v1 = createSegment(WIKI, "2024-01-01/P1D", "v1", 0);
    final DataSegment v2 = createSegment(WIKI, "2024-01-01/P1D", "v2", 0);
    final DataSegment v3 = createSegment(WIKI, "2024-01-01/P1D", "v3", 0);
    final AtomicReference<Set<SegmentId>> result = new AtomicReference<>();
    final UpdateQueryableSegmentIds duty = new UpdateQueryableSegmentIds(result::set);

    duty.run(createParams(Set.of(v1, v2), Set.of(v1)));
    Assertions.assertEquals(Set.of(v2.getId()), result.get());

    // v1 is unused now. v3 overshadows v2, which is still served.
    duty.run(createParams(Set.of(v2, v3), Set.of(v2)));
    Assertions.assertEquals(Set.of(v3.getId()), result.get());
  }

  @Test
  public void testResultIsClearedWhenNoOvershadowedSegmentsAreServed()
  {
    final DataSegment v1 = createSegment(WIKI, "2024-01-01/P1D", "v1", 0);
    final DataSegment v2 = createSegment(WIKI, "2024-01-01/P1D", "v2", 0);
    final AtomicReference<Set<SegmentId>> result = new AtomicReference<>();
    final UpdateQueryableSegmentIds duty = new UpdateQueryableSegmentIds(result::set);

    // The overshadowed segments have not been determined yet
    duty.run(
        DruidCoordinatorRuntimeParams.builder()
                                     .withDataSourcesSnapshot(DataSourcesSnapshot.fromUsedSegments(Set.of(v1, v2)))
                                     .build()
    );
    Assertions.assertEquals(Set.of(), result.get());

    // No overshadowed segment is served, so the handler clears the previous result
    duty.run(createParams(Set.of(v1, v2), Set.of(v1)));
    Assertions.assertEquals(Set.of(v2.getId()), result.get());
    duty.run(createParams(Set.of(v1, v2), Set.of()));
    Assertions.assertEquals(Set.of(), result.get());

    // Null overshadowed-but-served set also clears the previous result
    duty.run(createParams(Set.of(v1, v2), Set.of(v1)));
    Assertions.assertEquals(Set.of(v2.getId()), result.get());
    duty.run(createParams(Set.of(v1, v2), null));
    Assertions.assertEquals(Set.of(), result.get());
  }

  @Test
  public void testNewerVersionsInSameInterval()
  {
    final DataSegment v1 = createSegment(WIKI, "2024-01-01/P1D", "v1", 0);
    final DataSegment v2 = createSegment(WIKI, "2024-01-01/P1D", "v2", 0);
    final DataSegment v3 = createSegment(WIKI, "2024-01-01/P1D", "v3", 0);
    final DataSegment otherDay = createSegment(WIKI, "2024-01-02/P1D", "v2", 0);

    Assertions.assertEquals(
        Set.of(v2.getId(), v3.getId()),
        findIdsOfSegmentsOvershadowing(Set.of(v1, v2, v3, otherDay), Set.of(v1))
    );
  }

  @Test
  public void testSiblingPartitionsDoNotOvershadow()
  {
    final DataSegment v1p0 = createSegment(WIKI, "2024-01-01/P1D", "v1", 0);
    final DataSegment v1p1 = createSegment(WIKI, "2024-01-01/P1D", "v1", 1);
    final DataSegment v2p0 = createSegment(WIKI, "2024-01-01/P1D", "v2", 0);

    Assertions.assertEquals(
        Set.of(v2p0.getId()),
        findIdsOfSegmentsOvershadowing(Set.of(v1p0, v1p1, v2p0), Set.of(v1p0, v1p1))
    );
  }

  @Test
  public void testOverlappingIntervals()
  {
    final DataSegment day = createSegment(WIKI, "2024-01-10/P1D", "v1", 0);
    final DataSegment month = createSegment(WIKI, "2024-01-01/P1M", "v2", 0);
    final DataSegment hourInDay = createSegment(WIKI, "2024-01-10T05/PT1H", "v3", 0);
    final DataSegment adjacentDay = createSegment(WIKI, "2024-01-11/P1D", "v3", 0);
    final DataSegment nextMonth = createSegment(WIKI, "2024-02-01/P1M", "v3", 0);

    Assertions.assertEquals(
        Set.of(month.getId(), hourInDay.getId()),
        findIdsOfSegmentsOvershadowing(Set.of(day, month, hourInDay, adjacentDay, nextMonth), Set.of(day))
    );
  }

  @Test
  public void testOverwriteSegmentWithSameMajorVersion()
  {
    final Interval interval = Intervals.of("2024-01-01/P1D");
    final DataSegment partition0 = createSegment(WIKI, interval, "v1", new NumberedShardSpec(0, 2));
    final DataSegment partition1 = createSegment(WIKI, interval, "v1", new NumberedShardSpec(1, 2));
    final DataSegment overwrite = createSegment(WIKI, interval, "v1", createOverwriteShardSpec(0, 0, 1, 1));
    final Set<DataSegment> usedSegments = Set.of(partition0, partition1, overwrite);

    Assertions.assertEquals(
        Set.of(overwrite.getId()),
        findIdsOfSegmentsOvershadowing(usedSegments, Set.of(partition0, partition1))
    );
    // The overwrite segment does not include the root partition 1
    Assertions.assertEquals(Set.of(), findIdsOfSegmentsOvershadowing(usedSegments, Set.of(partition1)));
  }

  @Test
  public void testOtherDatasourceIsIgnored()
  {
    final DataSegment wikiV1 = createSegment(WIKI, "2024-01-01/P1D", "v1", 0);
    final DataSegment koalaV2 = createSegment(KOALA, "2024-01-01/P1D", "v2", 0);

    Assertions.assertEquals(Set.of(), findIdsOfSegmentsOvershadowing(Set.of(wikiV1, koalaV2), Set.of(wikiV1)));
  }

  @Test
  public void testRandomSegmentsGiveSameResultAsOvershadows()
  {
    for (int seed = 0; seed < 50; seed++) {
      final Random random = new Random(seed);
      final Set<DataSegment> usedSegments = new HashSet<>();
      usedSegments.addAll(createRandomSegments(random, WIKI, 500));
      usedSegments.addAll(createRandomSegments(random, KOALA, 200));
      final Set<DataSegment> givenSegments = usedSegments.stream()
                                                         .filter(segment -> random.nextInt(4) == 0)
                                                         .collect(Collectors.toSet());

      final Set<SegmentId> expected = usedSegments.stream()
                                                  .filter(candidate -> givenSegments.stream()
                                                                                    .anyMatch(candidate::overshadows))
                                                  .map(DataSegment::getId)
                                                  .collect(Collectors.toSet());
      Assertions.assertEquals(
          expected,
          findIdsOfSegmentsOvershadowing(usedSegments, givenSegments),
          "seed[" + seed + "]"
      );
    }
  }

  private static Set<SegmentId> findIdsOfSegmentsOvershadowing(
      Set<DataSegment> usedSegments,
      Set<DataSegment> overshadowedButServedSegments
  )
  {
    final AtomicReference<Set<SegmentId>> result = new AtomicReference<>();
    new UpdateQueryableSegmentIds(result::set).run(createParams(usedSegments, overshadowedButServedSegments));
    return result.get();
  }

  private static DruidCoordinatorRuntimeParams createParams(
      Set<DataSegment> usedSegments,
      Set<DataSegment> overshadowedButServedSegments
  )
  {
    return DruidCoordinatorRuntimeParams.builder()
                                        .withDataSourcesSnapshot(DataSourcesSnapshot.fromUsedSegments(usedSegments))
                                        .withOvershadowedButServedSegments(overshadowedButServedSegments)
                                        .build();
  }

  private static Set<DataSegment> createRandomSegments(Random random, String dataSource, int count)
  {
    final Map<SegmentId, DataSegment> idToSegment = new HashMap<>();
    final Set<String> usedMinorVersions = new HashSet<>();
    for (int i = 0; i < count; i++) {
      final String granularity;
      final DateTime start;
      final DateTime end;
      switch (random.nextInt(4)) {
        case 0:
          granularity = "MONTH";
          start = START.plusMonths(random.nextInt(3));
          end = start.plusMonths(1);
          break;
        case 1:
          granularity = "DAY";
          start = START.plusDays(random.nextInt(90));
          end = start.plusDays(1);
          break;
        default:
          granularity = "HOUR";
          start = START.plusHours(random.nextInt(90 * 24));
          end = start.plusHours(1);
      }
      // A timeline cannot hold overlapping segments with the same version
      final String version = granularity + "_v" + random.nextInt(4);

      final Interval interval = new Interval(start, end);
      final ShardSpec shardSpec;
      // A timeline accepts only one overwrite segment for each interval, version and minor version
      final int minorVersion = 1 + random.nextInt(2);
      if (random.nextInt(5) == 0 && usedMinorVersions.add(interval + "_" + version + "_" + minorVersion)) {
        final int startRootPartitionId = random.nextInt(3);
        shardSpec = createOverwriteShardSpec(
            i,
            startRootPartitionId,
            startRootPartitionId + 1 + random.nextInt(2),
            minorVersion
        );
      } else {
        shardSpec = new NumberedShardSpec(random.nextInt(4), 0);
      }
      final DataSegment segment = createSegment(dataSource, interval, version, shardSpec);
      idToSegment.putIfAbsent(segment.getId(), segment);
    }
    return Set.copyOf(idToSegment.values());
  }

  private static ShardSpec createOverwriteShardSpec(
      int partitionOffset,
      int startRootPartitionId,
      int endRootPartitionId,
      int minorVersion
  )
  {
    return new NumberedOverwriteShardSpec(
        PartitionIds.NON_ROOT_GEN_START_PARTITION_ID + partitionOffset,
        startRootPartitionId,
        endRootPartitionId,
        (short) minorVersion,
        (short) 1
    );
  }

  private static DataSegment createSegment(String dataSource, String interval, String version, int partitionNum)
  {
    return createSegment(dataSource, Intervals.of(interval), version, new NumberedShardSpec(partitionNum, 0));
  }

  private static DataSegment createSegment(String dataSource, Interval interval, String version, ShardSpec shardSpec)
  {
    return DataSegment.builder(SegmentId.of(dataSource, interval, version, shardSpec))
                      .shardSpec(shardSpec)
                      .size(0)
                      .build();
  }
}
