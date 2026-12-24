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

package org.apache.druid.indexing.compact;

import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.compaction.CompactionCandidate;
import org.apache.druid.server.compaction.CompactionStatus;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class CompactionConfigBasedJobTemplateTest
{
  private static final String DATASOURCE = "wiki";
  private static final String MAX_NUM_TASKS = QueryContextParameters.MAX_NUM_TASKS.getName();
  private static final String MAX_INPUT_BYTES_PER_WORKER = QueryContextParameters.MAX_INPUT_BYTES_PER_WORKER.getName();
  private static final String TASK_ASSIGNMENT = QueryContextParameters.TASK_ASSIGNMENT_STRATEGY.getName();

  @Test
  public void testSmallCandidate_ShrinksToMinimum()
  {
    // Total input is far smaller than maxInputBytesPerWorker, so only one worker is needed.
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L);
    CompactionCandidate candidate = candidateWithSegments(10, 10L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals(2, result.get(MAX_NUM_TASKS));
    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testLargeCandidate_ClampsToConfiguredMax()
  {
    // Needs far more workers than maxNumTasks allows, so it clamps. Segments stay small on average (500 bytes),
    // so this is still an AUTO-sizing candidate, not a MAX one.
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L);
    CompactionCandidate candidate = candidateWithSegments(2000, 500L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals(200, result.get(MAX_NUM_TASKS));
    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testMidSizedCandidate_SizesBetweenMinAndMax()
  {
    // 3 workers' worth of bytes should size maxNumTasks to 4 (3 workers + 1 controller).
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L);
    CompactionCandidate candidate = candidateWithSegments(5, 500L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals(4, result.get(MAX_NUM_TASKS));
    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testAlreadySizedAndAuto_ReturnsSameContext()
  {
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 2, MAX_INPUT_BYTES_PER_WORKER, 1000L, TASK_ASSIGNMENT, "auto");
    CompactionCandidate candidate = candidateWithSegments(10, 10L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertSame(context, result);
  }

  @Test
  public void testNoExplicitMaxNumTasks_UsesDefault()
  {
    Map<String, Object> context = Map.of(MAX_INPUT_BYTES_PER_WORKER, 1000L);
    CompactionCandidate candidate = candidateWithSegments(10, 10L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals(2, result.get(MAX_NUM_TASKS));
    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testNullContext_UsesDefaults()
  {
    CompactionCandidate candidate = candidateWithSegments(10, 10L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(null, null, candidate);

    Assertions.assertEquals(2, result.get(MAX_NUM_TASKS));
    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testPreservesUnrelatedContextEntries()
  {
    Map<String, Object> context = Map.of(
        MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L, "someUnrelatedKey", "someUnrelatedValue"
    );
    CompactionCandidate candidate = candidateWithSegments(10, 10L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals("someUnrelatedValue", result.get("someUnrelatedKey"));
  }

  @Test
  public void testLargeAvgSegmentSize_NoRowCount_FallsBackToByteThreshold_UsesMax()
  {
    // A handful of segments, each already far bigger than maxInputBytesPerWorker, with no row count to convert
    // to a row-based target. Falls back to the byte threshold, which the average still exceeds: MAX is used, and
    // maxNumTasks is left as configured since the output partition count can't be predicted from input stats.
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L, TASK_ASSIGNMENT, "auto");
    CompactionCandidate candidate = candidateWithSegments(3, 5000L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals(200, result.get(MAX_NUM_TASKS));
    Assertions.assertEquals("max", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testAvgSegmentSizeEqualsTarget_UsesAuto()
  {
    // avgSegmentSize == maxInputBytesPerWorker exactly (the fallback target, no row count): the comparison is
    // strict '>', so equal should still pick AUTO, not MAX.
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L, TASK_ASSIGNMENT, "max");
    CompactionCandidate candidate = candidateWithSegments(3, 1000L);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testRowBasedTarget_AutoWhenAvgSizeBelowConfiguredRowTarget()
  {
    // Average segment size (5000 bytes) exceeds maxInputBytesPerWorker (1000), which would naively suggest MAX.
    // But the configured partitionsSpec targets 1000 rows/segment, and these segments carry 100 rows each (50
    // bytes/row), implying a target segment size of 50,000 bytes -- well above the 5000-byte average.
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L);
    CompactionCandidate candidate = candidateWithSegments(1, 5000L, 100);

    Map<String, Object> result =
        CompactionConfigBasedJobTemplate.sizeTaskSlots(context, new DynamicPartitionsSpec(1000, null), candidate);

    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testRowBasedTarget_MaxWhenAvgSizeAboveConfiguredRowTarget()
  {
    // Same bytes-per-row ratio (1000 bytes/row) as the AUTO case above, but the configured partitionsSpec only
    // targets 10 rows/segment, implying a target segment size of just 10,000 bytes -- well below the 100,000-byte
    // average.
    Map<String, Object> context = Map.of(
        MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L, TASK_ASSIGNMENT, "auto"
    );
    CompactionCandidate candidate = candidateWithSegments(1, 100_000L, 100);

    Map<String, Object> result =
        CompactionConfigBasedJobTemplate.sizeTaskSlots(context, new DynamicPartitionsSpec(10, null), candidate);

    Assertions.assertEquals("max", result.get(TASK_ASSIGNMENT));
  }

  @Test
  public void testRowCountPresent_NoPartitionsSpec_UsesDefaultRowsPerSegment()
  {
    // No partitionsSpec, so the target falls back to PartitionsSpec.DEFAULT_MAX_ROWS_PER_SEGMENT (5,000,000) rows.
    // At 100 bytes/row (10,000 bytes / 100 rows), that's a 500,000,000-byte target -- comfortably above the
    // 10,000-byte average, so AUTO is still chosen despite exceeding maxInputBytesPerWorker.
    Map<String, Object> context = Map.of(MAX_NUM_TASKS, 200, MAX_INPUT_BYTES_PER_WORKER, 1000L);
    CompactionCandidate candidate = candidateWithSegments(1, 10_000L, 100);

    Map<String, Object> result = CompactionConfigBasedJobTemplate.sizeTaskSlots(context, null, candidate);

    Assertions.assertEquals("auto", result.get(TASK_ASSIGNMENT));
  }

  private static CompactionCandidate candidateWithSegments(int numSegments, long perSegmentBytes)
  {
    return candidateWithSegments(numSegments, perSegmentBytes, null);
  }

  private static CompactionCandidate candidateWithSegments(
      int numSegments,
      long perSegmentBytes,
      Integer perSegmentRows
  )
  {
    List<DataSegment> segments = new ArrayList<>();
    for (int i = 0; i < numSegments; i++) {
      segments.add(
          DataSegment.builder(SegmentId.of(DATASOURCE, Intervals.of("2013-01-01/PT1H"), "v1", i))
                     .size(perSegmentBytes)
                     .totalRows(perSegmentRows)
                     .build()
      );
    }
    return CompactionCandidate.from(segments, null, CompactionStatus.pending("segments need compaction"));
  }
}
