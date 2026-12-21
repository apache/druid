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

package org.apache.druid.indexing.seekablestream.supervisor.autoscaler;

import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.LagStats;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskRunner;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisor;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorIOConfig;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.joda.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.druid.indexing.common.stats.DropwizardRowIngestionMeters.FIFTEEN_MINUTE_NAME;
import static org.apache.druid.indexing.common.stats.DropwizardRowIngestionMeters.FIVE_MINUTE_NAME;
import static org.apache.druid.indexing.common.stats.DropwizardRowIngestionMeters.ONE_MINUTE_NAME;
import static org.apache.druid.indexing.seekablestream.supervisor.autoscaler.CostBasedAutoScaler.computeValidTaskCounts;
import static org.mockito.Mockito.when;

@SuppressWarnings({"SameParameterValue"})
public class CostBasedAutoScalerTest
{
  private CostBasedAutoScaler autoScaler;

  @BeforeEach
  public void setUp()
  {
    SupervisorSpec mockSupervisorSpec = Mockito.mock(SupervisorSpec.class);
    SeekableStreamSupervisor mockSupervisor = Mockito.mock(SeekableStreamSupervisor.class);
    ServiceEmitter mockEmitter = Mockito.mock(ServiceEmitter.class);
    SeekableStreamSupervisorIOConfig mockIoConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(mockSupervisorSpec.getId()).thenReturn("test-supervisor");
    when(mockSupervisorSpec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(mockSupervisor.getIoConfig()).thenReturn(mockIoConfig);
    when(mockIoConfig.getStream()).thenReturn("test-stream");
    when(mockIoConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));

    CostBasedAutoScalerConfig config = CostBasedAutoScalerConfig.builder()
                                                                .taskCountMax(100)
                                                                .taskCountMin(1)
                                                                .enableTaskAutoScaler(true)
                                                                .lagWeight(0.6)
                                                                .idleWeight(0.4)
                                                                .build();

    autoScaler = new CostBasedAutoScaler(mockSupervisor, config, mockSupervisorSpec, mockEmitter);
  }

  @Test
  public void test_computeValidTaskCounts_returnsSortedArray()
  {
    final int partitionCount = 100;
    final int minTaskCount = 1;
    final int maxTaskCount = 100;
    Assertions.assertArrayEquals(
        new int[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 13, 15, 17, 20, 25, 34, 50, 100},
        computeValidTaskCounts(partitionCount, minTaskCount, maxTaskCount)
    );
  }

  @Test
  public void test_computeValidTaskCounts_withSinglePartition()
  {
    final int partitionCount = 1;
    final int minTaskCount = 1;
    final int maxTaskCount = 100;
    Assertions.assertArrayEquals(
        new int[]{1},
        computeValidTaskCounts(partitionCount, minTaskCount, maxTaskCount)
    );
  }

  @Test
  public void test_computeValidTaskCounts_filtersByTaskCountMax()
  {
    final int partitionCount = 30;
    final int taskCountMin = 1;
    final int taskCountMax = 3;
    Assertions.assertArrayEquals(
        new int[]{1, 2, 3},
        computeValidTaskCounts(partitionCount, taskCountMin, taskCountMax)
    );
  }

  @Test
  public void test_computeValidTaskCounts_filtersByTaskCountMaxAndTaskCountMin()
  {
    final int partitionCount = 100;
    final int taskCountMin = 10;
    final int taskCountMax = 30;
    Assertions.assertArrayEquals(
        new int[]{10, 12, 13, 15, 17, 20, 25},
        computeValidTaskCounts(partitionCount, taskCountMin, taskCountMax)
    );
  }

  @Test
  public void testComputeOptimalTaskCount()
  {
    // Invalid inputs return -1
    Assertions.assertEquals(-1, autoScaler.computeOptimalTaskCount(null));
    Assertions.assertEquals(-1, autoScaler.computeOptimalTaskCount(createMetrics(0.0, 10, 0, 0.0)));
    Assertions.assertEquals(-1, autoScaler.computeOptimalTaskCount(createMetrics(100.0, 10, -5, 0.3)));
    Assertions.assertEquals(-1, autoScaler.computeOptimalTaskCount(createMetrics(100.0, -1, 100, 0.3)));

    // Negative pollIdleRatio (metric unavailable) should reject scaling
    Assertions.assertEquals(-1, autoScaler.computeOptimalTaskCount(createMetrics(100.0, 25, 100, -1.0)));

    // High idle (underutilized) - should scale down
    final int scaleDownResult = autoScaler.computeOptimalTaskCount(createMetrics(100.0, 25, 100, 0.8));
    Assertions.assertTrue(scaleDownResult < 25, "Expected scale-down when idle ratio is high (>0.6)");

    // Very high idle with high task count - should scale down
    final int highIdleResult = autoScaler.computeOptimalTaskCount(createMetrics(10.0, 50, 100, 0.9));
    Assertions.assertTrue(highIdleResult <= 50, "High idle should not suggest scale-up");

    // With idle below ideal (0.1 < 0.25), U-shaped cost penalizes under-provisioning,
    // driving a moderate scale-up toward the ideal operating point.
    final int lowIdleResult = autoScaler.computeOptimalTaskCount(createMetrics(1000.0, 25, 100, 0.1));
    Assertions.assertTrue(
        lowIdleResult > 25,
        "Low idle below ideal should drive scale-up toward ideal operating point"
    );
  }

  @Test
  public void testModerateIdleScalesDownOverProvisioned()
  {
    // Over-provisioned: 100 tasks at 40% idle, minimal lag. Sublinear projection reads the
    // consolidation as near-ideal idle (not a false overload), so it scales down; linear stayed at 100.
    final int currentTaskCount = 100;
    final int optimal = autoScaler.computeOptimalTaskCount(createMetrics(0.0, currentTaskCount, 100, 0.4));
    Assertions.assertTrue(
        optimal < currentTaskCount,
        "Moderate idle (0.4) with minimal lag should scale an over-provisioned supervisor down"
    );
  }

  @Test
  public void testComputeOptimalTaskCountLimitsTaskCountJumps()
  {
    final CostBasedAutoScalerConfig boundedScaleUpConfig = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(100)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(1.0)
        .idleWeight(0.0)
        .useTaskCountBoundariesOnScaleUp(
            true)
        .build();
    final CostBasedAutoScaler boundedScaleUpScaler = createAutoScaler(boundedScaleUpConfig);

    Assertions.assertEquals(
        13,
        boundedScaleUpScaler.computeOptimalTaskCount(createMetrics(100_000.0, 10, 100, 0.25)),
        "Scale-up should only evaluate two task-count candidates above the current count"
    );

    final CostBasedAutoScalerConfig unboundedScaleUpConfig = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(100)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(1.0)
        .idleWeight(0.0)
        .useTaskCountBoundariesOnScaleUp(false)
        .build();
    final CostBasedAutoScaler unboundedScaleUpScaler = createAutoScaler(unboundedScaleUpConfig);
    Assertions.assertEquals(
        100,
        unboundedScaleUpScaler.computeOptimalTaskCount(createMetrics(100_000.0, 10, 100, 0.25)),
        "Without scale-up boundaries, lag-only optimization should jump to max task count"
    );

    final CostBasedAutoScalerConfig boundedScaleDownConfig = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(100)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(0.0)
        .idleWeight(1.0)
        .useTaskCountBoundariesOnScaleDown(
            true)
        .build();
    final CostBasedAutoScaler boundedScaleDownScaler = createAutoScaler(boundedScaleDownConfig);

    Assertions.assertEquals(
        34,
        boundedScaleDownScaler.computeOptimalTaskCount(createMetrics(0.0, 100, 100, 0.9)),
        "Scale-down should only evaluate two task-count candidates below the current count"
    );

    final CostBasedAutoScalerConfig unboundedScaleDownConfig = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(25)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(0.0)
        .idleWeight(1.0)
        .build();
    final CostBasedAutoScaler unboundedScaleDownScaler = createAutoScaler(unboundedScaleDownConfig);
    Assertions.assertEquals(
        1,
        unboundedScaleDownScaler.computeOptimalTaskCount(createMetrics(0.0, 100, 100, 0.9)),
        "Without scale-down boundaries, idle-only optimization may select a much lower task count"
    );
  }

  @Test
  public void testHighLagThresholdBypassesScaleUpBoundary()
  {
    // aggregateLag = 100_000 * 100 = 10,000,000. With threshold=12,000,000: tier1=9,000,000 (crossed),
    // critical lag=11,400,000 (not crossed), so this exercises high lag (boundary bypass) without
    // triggering the critical-lag jump-to-max.
    final CostBasedAutoScalerConfig boundedScaleUpConfig = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(100)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(1.0)
        .idleWeight(0.0)
        .useTaskCountBoundariesOnScaleUp(true)
        .criticalLagThreshold(12_000_000L)
        .build();
    final CostBasedAutoScaler scaler = createAutoScaler(boundedScaleUpConfig);

    Assertions.assertEquals(
        100,
        scaler.computeOptimalTaskCount(createMetrics(100_000.0, 10, 100, 0.25)),
        "High lag should bypass the scale-up boundary and jump straight to the argmin"
    );

    // Below the threshold, the boundary still applies as usual.
    Assertions.assertEquals(
        13,
        scaler.computeOptimalTaskCount(createMetrics(10.0, 10, 100, 0.25)),
        "Below criticalLagThreshold, the scale-up boundary still limits candidates"
    );
  }

  @Test
  public void testHighLagThresholdUsesExactAggregateLag()
  {
    final CostBasedAutoScalerConfig boundedScaleUpConfig = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(1_000)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(1.0)
        .idleWeight(0.0)
        .useTaskCountBoundariesOnScaleUp(true)
        .criticalLagThreshold(1_000L)
        .build();
    final CostBasedAutoScaler scaler = createAutoScaler(boundedScaleUpConfig);

    Assertions.assertEquals(
        1_000,
        scaler.computeOptimalTaskCount(createMetrics(0.0, 999.0, 10, 1_000, 0.25)),
        "Exact aggregate lag should engage high lag even when integer average lag is zero"
    );
  }

  @Test
  public void testCriticalLagJumpsStraightToMaxTaskCount()
  {
    // aggregateLag = 100_000 * 500 = 50,000,000. With threshold=10,000,000: tier2=10,000,000 is
    // comfortably crossed, so the argmin search is skipped entirely in favor of the maximum task count.
    final CostBasedAutoScalerConfig config = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(500)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(0.1)
        .idleWeight(0.9)
        .criticalLagThreshold(10_000_000L)
        .build();
    final CostBasedAutoScaler scaler = createAutoScaler(config);

    // Idle-heavy weights would normally argue for scaling down, but critical lag overrides that entirely.
    Assertions.assertEquals(
        500,
        scaler.computeOptimalTaskCount(createMetrics(100_000.0, 10, 500, 0.9)),
        "Critical lag should jump straight to the maximum task count regardless of idle-favoring weights"
    );
  }

  @Test
  public void testCriticalLagJumpsToMaxEvenWhenMaxCostsMore()
  {
    // lagWeight=0 means the max candidate's cost is driven entirely by idle cost, which is higher
    // at 500 tasks than at the current 10 tasks. Critical lag must still jump to the maximum
    // instead of leaving the current (cheaper-looking) task count in place.
    final CostBasedAutoScalerConfig config = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(500)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(0.0)
        .idleWeight(1.0)
        .criticalLagThreshold(10_000_000L)
        .build();
    final CostBasedAutoScaler scaler = createAutoScaler(config);

    Assertions.assertEquals(
        500,
        scaler.computeOptimalTaskCount(createMetrics(100_000.0, 10, 500, 0.9)),
        "Critical lag should jump to the maximum task count even if it costs more than the current count"
    );
  }

  @Test
  public void testCriticalLagRequiresFullThreshold()
  {
    final CostBasedAutoScalerConfig config = CostBasedAutoScalerConfig
        .builder()
        .taskCountMax(500)
        .taskCountMin(1)
        .enableTaskAutoScaler(true)
        .lagWeight(0.0)
        .idleWeight(1.0)
        .useTaskCountBoundariesOnScaleDown(false)
        .criticalLagThreshold(10_000_000L)
        .build();
    final CostBasedAutoScaler scaler = createAutoScaler(config);

    Assertions.assertNotEquals(
        500,
        scaler.computeOptimalTaskCount(createMetrics(20_000.0, 9_999_999.0, 10, 500, 0.9)),
        "Tier 2 should not trigger below the full critical lag threshold"
    );
    Assertions.assertEquals(
        500,
        scaler.computeOptimalTaskCount(createMetrics(20_000.0, 10_000_000.0, 10, 500, 0.9)),
        "Tier 2 should trigger at the full critical lag threshold"
    );
  }

  @Test
  public void testExtractPollIdleRatio()
  {
    // Null and empty return -1 (no data)
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(null),
        0.0001,
        "Null stats should yield -1 idle ratio"
    );
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(Collections.emptyMap()),
        0.0001,
        "Empty stats should yield -1 idle ratio"
    );

    // Missing metrics return -1 (no data)
    Map<String, Map<String, Object>> missingMetrics = new HashMap<>();
    missingMetrics.put("0", Collections.singletonMap("task-0", new HashMap<>()));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(missingMetrics),
        0.0001,
        "Missing autoscaler metrics should yield -1 idle ratio"
    );

    // Valid stats return average
    Map<String, Map<String, Object>> validStats = new HashMap<>();
    Map<String, Object> group = new HashMap<>();
    group.put("task-0", buildTaskStatsWithPollIdle(0.3));
    group.put("task-1", buildTaskStatsWithPollIdle(0.5));
    validStats.put("0", group);
    Assertions.assertEquals(
        0.4,
        CostBasedAutoScaler.extractPollIdleRatio(validStats),
        0.0001,
        "Average poll idle ratio should be computed across tasks"
    );

    // Invalid types: non-map task metric
    Map<String, Map<String, Object>> nonMapTask = new HashMap<>();
    nonMapTask.put("0", Collections.singletonMap("task-0", "not-a-map"));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(nonMapTask),
        0.0001,
        "Non-map task stats should be ignored"
    );

    // Invalid types: empty autoscaler metrics
    Map<String, Map<String, Object>> emptyAutoscaler = new HashMap<>();
    Map<String, Object> taskStats1 = new HashMap<>();
    taskStats1.put(SeekableStreamIndexTaskRunner.AUTOSCALER_METRICS_KEY, new HashMap<>());
    emptyAutoscaler.put("0", Collections.singletonMap("task-0", taskStats1));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(emptyAutoscaler),
        0.0001,
        "Empty autoscaler metrics should yield -1 idle ratio"
    );

    // Invalid types: non-map autoscaler metrics
    Map<String, Map<String, Object>> nonMapAutoscaler = new HashMap<>();
    Map<String, Object> taskStats2 = new HashMap<>();
    taskStats2.put(SeekableStreamIndexTaskRunner.AUTOSCALER_METRICS_KEY, "not-a-map");
    nonMapAutoscaler.put("0", Collections.singletonMap("task-0", taskStats2));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(nonMapAutoscaler),
        0.0001,
        "Non-map autoscaler metrics should be ignored"
    );

    // Invalid types: non-number poll idle ratio
    Map<String, Map<String, Object>> nonNumberRatio = new HashMap<>();
    Map<String, Object> taskStats3 = new HashMap<>();
    Map<String, Object> autoscalerMetrics = new HashMap<>();
    autoscalerMetrics.put(SeekableStreamIndexTaskRunner.POLL_IDLE_RATIO_RUNNING_AVG, "not-a-number");
    taskStats3.put(SeekableStreamIndexTaskRunner.AUTOSCALER_METRICS_KEY, autoscalerMetrics);
    nonNumberRatio.put("0", Collections.singletonMap("task-0", taskStats3));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractPollIdleRatio(nonNumberRatio),
        0.0001,
        "Non-numeric poll idle ratio should be ignored"
    );
  }

  @Test
  public void testExtractMovingAverage()
  {
    // Null and empty return -1
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractMovingAverage(null),
        0.0001,
        "Null stats should yield -1 moving average"
    );
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractMovingAverage(Collections.emptyMap()),
        0.0001,
        "Empty stats should yield -1 moving average"
    );

    // Missing metrics return -1
    Map<String, Map<String, Object>> missingMetrics = new HashMap<>();
    missingMetrics.put("0", Collections.singletonMap("task-0", new HashMap<>()));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractMovingAverage(missingMetrics),
        0.0001,
        "Missing moving averages should yield -1"
    );

    // Valid stats return average (using 5-minute)
    Map<String, Map<String, Object>> validStats = new HashMap<>();
    Map<String, Object> group = new HashMap<>();
    group.put("task-0", buildTaskStatsWithMovingAverage(1000.0));
    group.put("task-1", buildTaskStatsWithMovingAverage(2000.0));
    validStats.put("0", group);
    Assertions.assertEquals(
        1500.0,
        CostBasedAutoScaler.extractAvgProcessingRate(validStats),
        0.0001,
        "Average 5-minute processing rate should be computed across tasks"
    );

    // Interval fallback: 15-minute preferred, then 5-minute, then 1-minute
    Map<String, Map<String, Object>> fifteenMin = new HashMap<>();
    fifteenMin.put(
        "0",
        Collections.singletonMap(
            "task-0",
            buildTaskStatsWithMovingAverageForInterval(FIFTEEN_MINUTE_NAME, 1500.0)
        )
    );
    Assertions.assertEquals(
        1500.0,
        CostBasedAutoScaler.extractMovingAverage(fifteenMin),
        0.0001,
        "15-minute interval should be preferred when available"
    );

    // 1-minute as a final fallback
    Map<String, Map<String, Object>> oneMin = new HashMap<>();
    oneMin.put(
        "0",
        Collections.singletonMap("task-0", buildTaskStatsWithMovingAverageForInterval(ONE_MINUTE_NAME, 500.0))
    );
    Assertions.assertEquals(
        500.0,
        CostBasedAutoScaler.extractMovingAverage(oneMin),
        0.0001,
        "1-minute interval should be used as a final fallback"
    );

    // 15-minute preferred over 5-minute when both available
    Map<String, Map<String, Object>> allIntervals = new HashMap<>();
    allIntervals.put(
        "0",
        Collections.singletonMap("task-0", buildTaskStatsWithMultipleMovingAverages(1500.0, 1000.0, 500.0))
    );
    Assertions.assertEquals(
        1500.0,
        CostBasedAutoScaler.extractMovingAverage(allIntervals),
        0.0001,
        "15-minute interval should win when multiple intervals are present"
    );

    // Falls back to 5-minute when 15-minute is null
    Map<String, Map<String, Object>> nullFifteen = new HashMap<>();
    nullFifteen.put(
        "0",
        Collections.singletonMap(
            "task-0",
            buildTaskStatsWithNullInterval(FIFTEEN_MINUTE_NAME, FIVE_MINUTE_NAME, 750.0)
        )
    );
    Assertions.assertEquals(
        750.0,
        CostBasedAutoScaler.extractMovingAverage(nullFifteen),
        0.0001,
        "Should fall back to 5-minute when 15-minute is null"
    );

    // Falls back to 1-minute when both 15 and 5 are null
    Map<String, Map<String, Object>> bothNull = new HashMap<>();
    bothNull.put("0", Collections.singletonMap("task-0", buildTaskStatsWithTwoNullIntervals(250.0)));
    Assertions.assertEquals(
        250.0,
        CostBasedAutoScaler.extractMovingAverage(bothNull),
        0.0001,
        "Should fall back to 1-minute when 15 and 5 are null"
    );
  }

  @Test
  public void testExtractMovingAverageInvalidTypes()
  {
    // Non-map task metric
    Map<String, Map<String, Object>> nonMapTask = new HashMap<>();
    nonMapTask.put("0", Collections.singletonMap("task-0", "not-a-map"));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractMovingAverage(nonMapTask),
        0.0001,
        "Non-map task stats should be ignored"
    );

    Map<String, Map<String, Object>> missingBuild = new HashMap<>();
    Map<String, Object> taskStats1 = new HashMap<>();
    taskStats1.put("movingAverages", new HashMap<>());
    missingBuild.put("0", Collections.singletonMap("task-0", taskStats1));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractMovingAverage(missingBuild),
        0.0001,
        "Missing buildSegments moving average should yield -1"
    );

    Map<String, Map<String, Object>> nonMapMA = new HashMap<>();
    Map<String, Object> taskStats2 = new HashMap<>();
    taskStats2.put("movingAverages", "not-a-map");
    nonMapMA.put("0", Collections.singletonMap("task-0", taskStats2));
    Assertions.assertEquals(
        -1.,
        CostBasedAutoScaler.extractMovingAverage(nonMapMA),
        0.0001,
        "Non-map movingAverages should be ignored"
    );
  }

  @Test
  public void testComputeTaskCountForRolloverAndConfigProperties()
  {
    SupervisorSpec spec = Mockito.mock(SupervisorSpec.class);
    SeekableStreamSupervisor supervisor = Mockito.mock(SeekableStreamSupervisor.class);
    ServiceEmitter emitter = Mockito.mock(ServiceEmitter.class);
    SeekableStreamSupervisorIOConfig ioConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(spec.getId()).thenReturn("s-up");
    when(spec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(supervisor.getIoConfig()).thenReturn(ioConfig);
    when(ioConfig.getStream()).thenReturn("stream");
    when(ioConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));

    CostBasedAutoScalerConfig cfgWithDefaults = CostBasedAutoScalerConfig.builder()
                                                                         .taskCountMax(10)
                                                                         .taskCountMin(1)
                                                                         .enableTaskAutoScaler(true)
                                                                         .build();
    Assertions.assertEquals(
        CostBasedAutoScalerConfig.DEFAULT_MIN_SCALE_DOWN_DELAY,
        cfgWithDefaults.getMinScaleDownDelay()
    );
    Assertions.assertTrue(cfgWithDefaults.isScaleDownOnTaskRolloverOnly());

    // Test custom config values
    CostBasedAutoScalerConfig cfgWithCustom = CostBasedAutoScalerConfig.builder()
                                                                       .taskCountMax(10)
                                                                       .taskCountMin(1)
                                                                       .enableTaskAutoScaler(true)
                                                                       .minScaleDownDelay(Duration.standardMinutes(10))
                                                                       .scaleDownDuringTaskRolloverOnly(false)
                                                                       .build();
    Assertions.assertEquals(Duration.standardMinutes(10), cfgWithCustom.getMinScaleDownDelay());
    Assertions.assertFalse(cfgWithCustom.isScaleDownOnTaskRolloverOnly());

    // computeTaskCountForRollover returns -1 when scaleDownDuringTaskRolloverOnly=false
    when(spec.isSuspended()).thenReturn(false);
    CostBasedAutoScaler scaler = new CostBasedAutoScaler(supervisor, cfgWithCustom, spec, emitter);
    Assertions.assertEquals(-1, scaler.computeTaskCountForRollover());

    // computeTaskCountForRollover returns -1 when lastKnownMetrics is null (even with scaleDownDuringTaskRolloverOnly=true)
    CostBasedAutoScaler scalerWithRolloverOnly = new CostBasedAutoScaler(supervisor, cfgWithDefaults, spec, emitter);
    Assertions.assertEquals(-1, scalerWithRolloverOnly.computeTaskCountForRollover());
  }

  @Test
  public void testScalingActionSkippedWhenMovingAverageRateUnavailable()
  {
    SupervisorSpec spec = Mockito.mock(SupervisorSpec.class);
    SeekableStreamSupervisor supervisor = Mockito.mock(SeekableStreamSupervisor.class);
    ServiceEmitter emitter = Mockito.mock(ServiceEmitter.class);
    SeekableStreamSupervisorIOConfig ioConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(spec.getId()).thenReturn("test-supervisor");
    when(spec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(spec.isSuspended()).thenReturn(false);
    when(supervisor.getIoConfig()).thenReturn(ioConfig);
    when(ioConfig.getStream()).thenReturn("test-stream");
    when(ioConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));
    when(ioConfig.getTaskCount()).thenReturn(1);
    when(supervisor.computeLagStats()).thenReturn(new LagStats(100, 100, 100));
    // No task stats means the moving average rate is unavailable
    when(supervisor.getStats()).thenReturn(Collections.emptyMap());

    CostBasedAutoScalerConfig config = CostBasedAutoScalerConfig.builder()
                                                                .taskCountMax(10)
                                                                .taskCountMin(1)
                                                                .enableTaskAutoScaler(true)
                                                                .build();
    CostBasedAutoScaler scaler = new CostBasedAutoScaler(supervisor, config, spec, emitter);
    scaler.refreshMetrics();

    Assertions.assertEquals(
        -1,
        scaler.computeTaskCountForScaleAction(),
        "No scaling action should be requested when the moving average rate is unavailable"
    );
  }

  @Test
  public void testScalingActionSkippedWhenPollIdleRatioNotAvailable()
  {
    SupervisorSpec spec = Mockito.mock(SupervisorSpec.class);
    SeekableStreamSupervisor supervisor = Mockito.mock(SeekableStreamSupervisor.class);
    StubServiceEmitter emitter = new StubServiceEmitter();
    SeekableStreamSupervisorIOConfig ioConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(spec.getId()).thenReturn("test-supervisor");
    when(spec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(spec.isSuspended()).thenReturn(false);
    when(supervisor.getIoConfig()).thenReturn(ioConfig);
    when(ioConfig.getStream()).thenReturn("test-stream");
    when(ioConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));
    when(ioConfig.getTaskCount()).thenReturn(1);
    when(supervisor.getPartitionCount()).thenReturn(10);
    when(supervisor.computeLagStats()).thenReturn(new LagStats(100, 100, 100));
    // Task stats report a processing rate but no poll idle ratio
    when(supervisor.getStats()).thenReturn(buildTaskStatsForRate(1000.0));

    // usePollIdleRatio defaults to true, so a missing poll idle ratio must skip scaling
    CostBasedAutoScalerConfig defaultConfig = CostBasedAutoScalerConfig.builder()
                                                                       .taskCountMax(10)
                                                                       .taskCountMin(1)
                                                                       .enableTaskAutoScaler(true)
                                                                       .build();
    CostBasedAutoScaler scaler = new CostBasedAutoScaler(supervisor, defaultConfig, spec, emitter);
    scaler.refreshMetrics();
    Assertions.assertEquals(
        -1,
        scaler.computeTaskCountForScaleAction(),
        "No scaling action should be requested when the poll idle ratio is unavailable"
    );
    final Map<String, Object> pollIdleRatioUnavailable =
        Map.of(DruidMetrics.DESCRIPTION, "Poll idle ratio metric not available");
    emitter.verifyEmitted(CostBasedAutoScaler.INVALID_METRICS_COUNT, pollIdleRatioUnavailable, 1);

    // Poll idle ratio outside [0, 1] is also treated as unavailable
    Assertions.assertEquals(-1, scaler.computeOptimalTaskCount(createMetrics(100.0, 1, 10, 1.5)));
    emitter.verifyEmitted(CostBasedAutoScaler.INVALID_METRICS_COUNT, pollIdleRatioUnavailable, 2);

    // Valid poll idle ratio allows scaling and does not emit the invalid metrics count
    Assertions.assertTrue(scaler.computeOptimalTaskCount(createMetrics(100.0, 1, 10, 0.5)) > 0);
    emitter.verifyEmitted(CostBasedAutoScaler.INVALID_METRICS_COUNT, 2);

    // With usePollIdleRatio disabled, the poll idle ratio is not required for scaling
    CostBasedAutoScalerConfig configWithoutPollIdleRatio = CostBasedAutoScalerConfig.builder()
                                                                                    .taskCountMax(10)
                                                                                    .taskCountMin(1)
                                                                                    .enableTaskAutoScaler(true)
                                                                                    .usePollIdleRatio(false)
                                                                                    .build();
    CostBasedAutoScaler scalerWithoutPollIdleRatio =
        new CostBasedAutoScaler(supervisor, configWithoutPollIdleRatio, spec, emitter);
    scalerWithoutPollIdleRatio.refreshMetrics();
    Assertions.assertTrue(
        scalerWithoutPollIdleRatio.computeTaskCountForScaleAction() > 0,
        "Scaling should not be skipped when usePollIdleRatio is disabled"
    );
    emitter.verifyEmitted(CostBasedAutoScaler.INVALID_METRICS_COUNT, 2);
  }

  @Test
  public void testCollectMetricsPreservesExactAggregateLag()
  {
    final SupervisorSpec spec = Mockito.mock(SupervisorSpec.class);
    final SeekableStreamSupervisor supervisor = Mockito.mock(SeekableStreamSupervisor.class);
    final ServiceEmitter emitter = Mockito.mock(ServiceEmitter.class);
    final SeekableStreamSupervisorIOConfig ioConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(spec.getId()).thenReturn("test-supervisor");
    when(spec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(spec.isSuspended()).thenReturn(false);
    when(supervisor.getIoConfig()).thenReturn(ioConfig);
    when(ioConfig.getStream()).thenReturn("test-stream");
    when(ioConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));
    when(ioConfig.getTaskCount()).thenReturn(10);
    when(supervisor.getPartitionCount()).thenReturn(1_000);
    when(supervisor.computeLagStats()).thenReturn(new LagStats(999, 999, 0));
    when(supervisor.getStats()).thenReturn(Collections.emptyMap());

    final CostBasedAutoScalerConfig config = CostBasedAutoScalerConfig.builder()
                                                                       .taskCountMax(1_000)
                                                                       .taskCountMin(1)
                                                                       .enableTaskAutoScaler(true)
                                                                       .build();
    final CostBasedAutoScaler scaler = new CostBasedAutoScaler(supervisor, config, spec, emitter);

    Assertions.assertEquals(999.0, scaler.collectMetrics().getAggregateLag(), 0.0);
  }

  @Test
  public void testCollectMetricsTracksMaxProcessingRateOnlyWhenPollIdleRatioDisabled()
  {
    SupervisorSpec spec = Mockito.mock(SupervisorSpec.class);
    SeekableStreamSupervisor supervisor = Mockito.mock(SeekableStreamSupervisor.class);
    ServiceEmitter emitter = Mockito.mock(ServiceEmitter.class);
    SeekableStreamSupervisorIOConfig ioConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(spec.getId()).thenReturn("test-supervisor");
    when(spec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(spec.isSuspended()).thenReturn(false);
    when(supervisor.getIoConfig()).thenReturn(ioConfig);
    when(ioConfig.getStream()).thenReturn("test-stream");
    when(ioConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));
    when(supervisor.getPartitionCount()).thenReturn(1);
    when(supervisor.computeLagStats()).thenReturn(new LagStats(1, 1, 0));

    // usePollIdleRatio defaults to true, which disables rate-watermark tracking entirely.
    CostBasedAutoScalerConfig defaultConfig = CostBasedAutoScalerConfig.builder()
                                                                       .taskCountMax(10)
                                                                       .taskCountMin(1)
                                                                       .enableTaskAutoScaler(true)
                                                                       .build();
    when(supervisor.getStats()).thenReturn(buildTaskStatsForRate(500.0));
    CostBasedAutoScaler defaultScaler = new CostBasedAutoScaler(supervisor, defaultConfig, spec, emitter);
    Assertions.assertNull(
        defaultScaler.collectMetrics().getMaxObservedRate(),
        "With usePollIdleRatio=true (the default), samples are never collected"
    );

    // Disabling usePollIdleRatio switches the idle cost to the processing-rate-based estimate,
    // which requires tracking the max observed processing rate.
    CostBasedAutoScalerConfig configWithoutPollIdleRatio = CostBasedAutoScalerConfig.builder()
                                                                           .taskCountMax(10)
                                                                           .taskCountMin(1)
                                                                           .enableTaskAutoScaler(true)
                                                                           .usePollIdleRatio(false)
                                                                           .build();
    when(supervisor.getStats()).thenReturn(
        buildTaskStatsForRate(500.0),
        buildTaskStatsForRate(9000.0),
        buildTaskStatsForRate(300.0)
    );
    CostBasedAutoScaler autoScalerWithoutPollIdleRatio =
        new CostBasedAutoScaler(supervisor, configWithoutPollIdleRatio, spec, emitter);

    when(supervisor.computeLagStats()).thenReturn(
        new LagStats(0, 0, 0),
        new LagStats(1, 1, 0),
        new LagStats(1, 1, 0)
    );

    Assertions.assertNull(
        autoScalerWithoutPollIdleRatio.collectMetrics().getMaxObservedRate(),
        "A rate sample without lag must not establish the watermark"
    );
    Assertions.assertEquals(
        9000.0,
        autoScalerWithoutPollIdleRatio.collectMetrics().getMaxObservedRate(),
        0.0001,
        "First positive-lag sample becomes the watermark"
    );
    Assertions.assertEquals(
        9000.0,
        autoScalerWithoutPollIdleRatio.collectMetrics().getMaxObservedRate(),
        0.0001,
        "Watermark tracks the max across observed samples"
    );
    Assertions.assertEquals(
        9000.0,
        autoScalerWithoutPollIdleRatio.collectMetrics().getMaxObservedRate(),
        0.0001,
        "Watermark does not drop when a lower rate is observed"
    );
  }

  private Map<String, Map<String, Object>> buildTaskStatsForRate(double processedRate)
  {
    Map<String, Map<String, Object>> stats = new HashMap<>();
    stats.put("0", Collections.singletonMap("task-0", buildTaskStatsWithMovingAverage(processedRate)));
    return stats;
  }

  private CostMetrics createMetrics(
      double avgPartitionLag,
      int currentTaskCount,
      int partitionCount,
      double pollIdleRatio
  )
  {
    return new CostMetrics(
        avgPartitionLag,
        avgPartitionLag * partitionCount,
        currentTaskCount,
        partitionCount,
        pollIdleRatio,
        3600,
        1000.0,
        0.
    );
  }

  private CostMetrics createMetrics(
      double avgPartitionLag,
      double aggregateLag,
      int currentTaskCount,
      int partitionCount,
      double pollIdleRatio
  )
  {
    return new CostMetrics(
        avgPartitionLag,
        aggregateLag,
        currentTaskCount,
        partitionCount,
        pollIdleRatio,
        3600,
        1000.0,
        0.
    );
  }

  private CostBasedAutoScaler createAutoScaler(CostBasedAutoScalerConfig config)
  {
    final SupervisorSpec mockSupervisorSpec = Mockito.mock(SupervisorSpec.class);
    final SeekableStreamSupervisor mockSupervisor = Mockito.mock(SeekableStreamSupervisor.class);
    final ServiceEmitter mockEmitter = Mockito.mock(ServiceEmitter.class);
    final SeekableStreamSupervisorIOConfig mockIoConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(mockSupervisorSpec.getId()).thenReturn("test-supervisor");
    when(mockSupervisorSpec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(mockSupervisor.getIoConfig()).thenReturn(mockIoConfig);
    when(mockIoConfig.getStream()).thenReturn("test-stream");
    when(mockIoConfig.getTaskDuration()).thenReturn(Duration.standardHours(1));

    return new CostBasedAutoScaler(mockSupervisor, config, mockSupervisorSpec, mockEmitter);
  }

  private boolean contains(int[] array, int value)
  {
    for (int i : array) {
      if (i == value) {
        return true;
      }
    }
    return false;
  }

  private Map<String, Object> buildTaskStatsWithPollIdle(double pollIdleRatio)
  {
    Map<String, Object> autoscalerMetrics = new HashMap<>();
    autoscalerMetrics.put(SeekableStreamIndexTaskRunner.POLL_IDLE_RATIO_RUNNING_AVG, pollIdleRatio);

    Map<String, Object> taskStats = new HashMap<>();
    taskStats.put(SeekableStreamIndexTaskRunner.AUTOSCALER_METRICS_KEY, autoscalerMetrics);
    return taskStats;
  }

  private Map<String, Object> buildTaskStatsWithMovingAverage(double processedRate)
  {
    return Map.of(
        SeekableStreamIndexTaskRunner.AUTOSCALER_METRICS_KEY,
        Map.of(
            SeekableStreamIndexTaskRunner.PROCESSING_RATE_RUNNING_AVG,
            processedRate
        )
    );
  }

  private Map<String, Object> buildTaskStatsWithMovingAverageForInterval(String intervalName, double processedRate)
  {
    Map<String, Object> buildSegments = new HashMap<>();
    buildSegments.put(intervalName, Map.of(RowIngestionMeters.PROCESSED, processedRate));

    Map<String, Object> movingAverages = new HashMap<>();
    movingAverages.put(RowIngestionMeters.BUILD_SEGMENTS, buildSegments);

    Map<String, Object> taskStats = new HashMap<>();
    taskStats.put("movingAverages", movingAverages);
    return taskStats;
  }

  private Map<String, Object> buildTaskStatsWithMultipleMovingAverages(
      double fifteenMinRate,
      double fiveMinRate,
      double oneMinRate
  )
  {
    Map<String, Object> buildSegments = new HashMap<>();
    buildSegments.put(FIFTEEN_MINUTE_NAME, Map.of(RowIngestionMeters.PROCESSED, fifteenMinRate));
    buildSegments.put(FIVE_MINUTE_NAME, Map.of(RowIngestionMeters.PROCESSED, fiveMinRate));
    buildSegments.put(ONE_MINUTE_NAME, Map.of(RowIngestionMeters.PROCESSED, oneMinRate));

    Map<String, Object> movingAverages = new HashMap<>();
    movingAverages.put(RowIngestionMeters.BUILD_SEGMENTS, buildSegments);

    Map<String, Object> taskStats = new HashMap<>();
    taskStats.put("movingAverages", movingAverages);
    return taskStats;
  }

  private Map<String, Object> buildTaskStatsWithNullInterval(
      String nullInterval,
      String validInterval,
      double processedRate
  )
  {
    Map<String, Object> buildSegments = new HashMap<>();
    buildSegments.put(nullInterval, null);
    buildSegments.put(validInterval, Map.of(RowIngestionMeters.PROCESSED, processedRate));

    Map<String, Object> movingAverages = new HashMap<>();
    movingAverages.put(RowIngestionMeters.BUILD_SEGMENTS, buildSegments);

    Map<String, Object> taskStats = new HashMap<>();
    taskStats.put("movingAverages", movingAverages);
    return taskStats;
  }

  private Map<String, Object> buildTaskStatsWithTwoNullIntervals(double oneMinRate)
  {
    Map<String, Object> buildSegments = new HashMap<>();
    buildSegments.put(FIFTEEN_MINUTE_NAME, null);
    buildSegments.put(FIVE_MINUTE_NAME, null);
    buildSegments.put(ONE_MINUTE_NAME, Map.of(RowIngestionMeters.PROCESSED, oneMinRate));

    Map<String, Object> movingAverages = new HashMap<>();
    movingAverages.put(RowIngestionMeters.BUILD_SEGMENTS, buildSegments);

    Map<String, Object> taskStats = new HashMap<>();
    taskStats.put("movingAverages", movingAverages);
    return taskStats;
  }
}
