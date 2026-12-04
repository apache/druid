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

package org.apache.druid.segment.realtime;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SegmentGenerationMetricsTest
{
  @Test
  public void testSnapshotBeforeProcessing()
  {
    final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();
    assertMessageGapAggregateMetricsReset(metrics);
    SegmentGenerationMetrics snapshot = metrics.snapshot();
    assertMessageGapAggregateMetricsReset(metrics);
    // invalid value
    Assertions.assertTrue(0 > snapshot.maxSegmentHandoffTime());
  }

  @Test
  public void testSnapshotAfterProcessingOver()
  {
    final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();

    metrics.reportMessageGap(20L);
    metrics.reportMessageMaxTimestamp(20L);
    metrics.reportMaxSegmentHandoffTime(7L);

    SegmentGenerationMetrics snapshot = metrics.snapshot();

    Assertions.assertTrue(snapshot.messageGap() >= 20L);
    final SegmentGenerationMetrics.MessageGapStats messageGapStats = snapshot.getMessageGapStats();
    Assertions.assertEquals(20L, messageGapStats.min());
    Assertions.assertEquals(20L, messageGapStats.max());
    Assertions.assertEquals(messageGapStats.min(), messageGapStats.max());
    Assertions.assertEquals(20L, messageGapStats.avg(), 0);
    Assertions.assertEquals(7, snapshot.maxSegmentHandoffTime());
  }

  @Test
  public void testProcessingOverAfterSnapshot()
  {
    final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();

    metrics.reportMessageMaxTimestamp(10);
    metrics.reportMessageGap(1);
    metrics.reportMaxSegmentHandoffTime(7L);
    // Should reset to invalid value
    metrics.snapshot();
    metrics.markProcessingDone();
    SegmentGenerationMetrics snapshot = metrics.snapshot();

    // Latest message gap must be invalid after processing is done
    Assertions.assertEquals(-1, snapshot.messageGap());

    final SegmentGenerationMetrics.MessageGapStats messageGapStats = snapshot.getMessageGapStats();
    Assertions.assertEquals(0, messageGapStats.count());
    Assertions.assertEquals(Long.MIN_VALUE, messageGapStats.max());
    Assertions.assertEquals(Long.MAX_VALUE, messageGapStats.min());
    Assertions.assertEquals(Double.NaN, messageGapStats.avg(), 0);
    // value must be invalid
    Assertions.assertTrue(0 > snapshot.maxSegmentHandoffTime());
  }

  @Test
  public void testPersistCpuTimeAccumulatesAcrossPersists()
  {
    final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();

    metrics.incrementPersistCpuTime(5L);
    metrics.incrementPersistCpuTime(7L);
    final SegmentGenerationMetrics firstSnapshot = metrics.snapshot();
    Assertions.assertEquals(12L, firstSnapshot.persistCpuTime());

    metrics.incrementPersistCpuTime(3L);
    final SegmentGenerationMetrics secondSnapshot = metrics.snapshot();
    Assertions.assertEquals(15L, secondSnapshot.persistCpuTime());
    Assertions.assertEquals(3L, secondSnapshot.persistCpuTime() - firstSnapshot.persistCpuTime());
  }

  @Test
  public void testReleaseBackPressureCountsPeriodInProgress() throws InterruptedException
  {
    final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();
    Assertions.assertEquals(0, metrics.releaseBackPressureMillis());

    metrics.startReleaseBackPressure();
    Thread.sleep(20);
    final long inProgressMillis = metrics.releaseBackPressureMillis();
    Assertions.assertTrue(inProgressMillis > 0);
    Assertions.assertTrue(metrics.snapshot().releaseBackPressureMillis() >= inProgressMillis);

    final long periodMillis = metrics.stopReleaseBackPressure();
    Assertions.assertTrue(periodMillis >= inProgressMillis);
    Assertions.assertEquals(periodMillis, metrics.releaseBackPressureMillis());

    metrics.startReleaseBackPressure();
    metrics.stopReleaseBackPressure();
    Assertions.assertTrue(metrics.releaseBackPressureMillis() >= periodMillis);
  }

  @Test
  public void testMessageGapAggregateMetrics()
  {
    final SegmentGenerationMetrics metrics = new SegmentGenerationMetrics();

    for (int i = 0; i < 5; ++i) {
      metrics.reportMessageGap(i * 30);
    }
    metrics.reportMessageMaxTimestamp(10L);
    metrics.reportMaxSegmentHandoffTime(7L);
    metrics.markProcessingDone();
    SegmentGenerationMetrics snapshot = metrics.snapshot();
    // Latest message gap must be invalid after processing is done
    Assertions.assertEquals(-1, snapshot.messageGap());

    final SegmentGenerationMetrics.MessageGapStats messageGapStats = snapshot.getMessageGapStats();
    Assertions.assertEquals(5, messageGapStats.count());
    Assertions.assertEquals(0, messageGapStats.min());
    Assertions.assertEquals(120, messageGapStats.max());
    Assertions.assertEquals(60.0, messageGapStats.avg(), 0);

    Assertions.assertEquals(7L, snapshot.maxSegmentHandoffTime());
  }

  private static void assertMessageGapAggregateMetricsReset(final SegmentGenerationMetrics metrics)
  {
    final SegmentGenerationMetrics.MessageGapStats messageGapStats = metrics.getMessageGapStats();
    Assertions.assertEquals(0, messageGapStats.count());
    Assertions.assertEquals(Long.MIN_VALUE, messageGapStats.max());
    Assertions.assertEquals(Long.MAX_VALUE, messageGapStats.min());
    Assertions.assertEquals(Double.NaN, messageGapStats.avg(), 0);
  }
}
