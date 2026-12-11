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
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.server.coordinator.duty.UpdateQueryableSegmentIds;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks the {@link UpdateQueryableSegmentIds} coordinator duty, which runs in each coordinator run.
 * <p>
 * The datasource has hourly segments of version v1, and historicals serve all of them.
 * Compaction replaced the segments of the most recent days with segments of version v2,
 * but the historicals did not load the v2 segments yet. Thus, the v1 segments of these
 * days are overshadowed but served, and the duty must find the v2 segments.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class UpdateQueryableSegmentIdsBenchmark
{
  private static final String DATASOURCE = "wiki";
  private static final DateTime START = DateTimes.of("2024-01-01");

  /** Days of hourly v1 segments. */
  @Param({"365"})
  private int numDays;

  /** Segments in each interval, for v1 and v2. */
  @Param({"1", "10", "100"})
  private int partitionsPerInterval;

  /** Most recent days that compaction replaced with v2 segments. 365 is a replace of the full datasource. */
  @Param({"365"})
  private int compactedDays;

  /** Granularity of the v2 segments. */
  @Param({"HOUR", "DAY"})
  private String compactedGranularity;

  private UpdateQueryableSegmentIds duty;
  private DruidCoordinatorRuntimeParams params;
  private Set<SegmentId> result;

  @Setup(Level.Trial)
  public void setup()
  {
    final List<DataSegment> usedSegments = new ArrayList<>();
    final Set<DataSegment> overshadowedButServedSegments = new HashSet<>();

    final int firstCompactedHour = (numDays - compactedDays) * 24;
    for (int hour = 0; hour < numDays * 24; hour++) {
      final Interval interval = new Interval(START.plusHours(hour), START.plusHours(hour + 1));
      for (int partition = 0; partition < partitionsPerInterval; partition++) {
        final DataSegment segment = createSegment(interval, "v1", partition);
        usedSegments.add(segment);
        if (hour >= firstCompactedHour) {
          overshadowedButServedSegments.add(segment);
        }
      }
    }

    final int hoursPerCompactedSegment = "DAY".equals(compactedGranularity) ? 24 : 1;
    int numCompactedSegments = 0;
    for (int hour = firstCompactedHour; hour < numDays * 24; hour += hoursPerCompactedSegment) {
      final Interval interval = new Interval(START.plusHours(hour), START.plusHours(hour + hoursPerCompactedSegment));
      for (int partition = 0; partition < partitionsPerInterval; partition++) {
        usedSegments.add(createSegment(interval, "v2", partition));
        numCompactedSegments++;
      }
    }

    params = DruidCoordinatorRuntimeParams
        .builder()
        .withDataSourcesSnapshot(DataSourcesSnapshot.fromUsedSegments(usedSegments))
        .withOvershadowedButServedSegments(overshadowedButServedSegments)
        .build();
    duty = new UpdateQueryableSegmentIds(segmentIds -> result = segmentIds);

    // Make sure that the benchmark measures the intended work
    final int numFound = run().size();
    if (numFound != numCompactedSegments) {
      throw new ISE("Found [%d] overshadowing segments, expected [%d]", numFound, numCompactedSegments);
    }
  }

  @Benchmark
  public Set<SegmentId> run()
  {
    duty.run(params);
    return result;
  }

  private static DataSegment createSegment(Interval interval, String version, int partitionNum)
  {
    final NumberedShardSpec shardSpec = new NumberedShardSpec(partitionNum, 0);
    return DataSegment.builder(SegmentId.of(DATASOURCE, interval, version, shardSpec))
                      .shardSpec(shardSpec)
                      .size(1)
                      .build();
  }
}
