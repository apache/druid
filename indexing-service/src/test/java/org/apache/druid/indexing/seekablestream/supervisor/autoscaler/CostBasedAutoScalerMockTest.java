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
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisor;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorIOConfig;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.joda.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.List;
import java.util.concurrent.Callable;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class CostBasedAutoScalerMockTest
{
  private static final String SUPERVISOR_ID = "test-supervisor";
  private static final String STREAM_NAME = "test-stream";
  private static final int PARTITION_COUNT = 100;
  private static final long TASK_DURATION_SECONDS = 3600;
  private static final double AVG_PROCESSING_RATE = 1000.0;

  private SupervisorSpec mockSpec;
  private SeekableStreamSupervisor mockSupervisor;
  private ServiceEmitter mockEmitter;
  private SeekableStreamSupervisorIOConfig mockIoConfig;
  private CostBasedAutoScalerConfig config;

  @BeforeEach
  public void setUp()
  {
    mockSpec = Mockito.mock(SupervisorSpec.class);
    mockSupervisor = Mockito.mock(SeekableStreamSupervisor.class);
    mockEmitter = Mockito.mock(ServiceEmitter.class);
    mockIoConfig = Mockito.mock(SeekableStreamSupervisorIOConfig.class);

    when(mockSpec.getId()).thenReturn(SUPERVISOR_ID);
    when(mockSpec.getDataSources()).thenReturn(List.of("test-datasource"));
    when(mockSpec.isSuspended()).thenReturn(false);
    when(mockSupervisor.getIoConfig()).thenReturn(mockIoConfig);
    when(mockIoConfig.getStream()).thenReturn(STREAM_NAME);
    when(mockIoConfig.getTaskDuration()).thenReturn(Duration.standardSeconds(TASK_DURATION_SECONDS));

    config = CostBasedAutoScalerConfig.builder()
                                      .taskCountMax(100)
                                      .taskCountMin(1)
                                      .enableTaskAutoScaler(true)
                                      .lagWeight(0.6)
                                      .idleWeight(0.4)
                                      .scaleDownDuringTaskRolloverOnly(false)
                                      .build();
  }

  @Test
  public void testScaleUpWhenOptimalGreaterThanCurrent()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 10;
    int scaleUpOptimal = 17;
    doReturn(scaleUpOptimal).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 5000.0, 0.1);

    Assertions.assertEquals(
        scaleUpOptimal,
        autoScaler.computeTaskCountForScaleAction(),
        "Should return optimal count when it's greater than current (scale-up)"
    );
  }

  @Test
  public void testReturnsOptimalWhenOptimalEqualsCurrent()
  {
    // Scaler contract: return the optimal count the scaler wants, regardless of current/bounds.
    // The supervisor handles the "equal to current -> no scale" decision.
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 25;
    int optimalCount = 25; // Same as current

    doReturn(optimalCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 100.0, 0.5);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(optimalCount, result, "Scaler should return its optimal count even when it equals current");
  }

  @Test
  public void testReturnsMinusOneWhenMetricsCollectionFails()
  {
    // When the supervisor is suspended, collectMetrics returns null which causes
    // computeOptimalTaskCount to return -1
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 10;

    // Mock computeOptimalTaskCount to return -1 (simulating null metrics scenario)
    doReturn(-1).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 100.0, 0.5);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        -1,
        result,
        "Should return -1 when computeOptimalTaskCount returns -1 (e.g., due to invalid metrics)"
    );
  }

  @Test
  public void testReturnsMinusOneWhenLagStatsNull()
  {
    // When lag stats are null, computeOptimalTaskCount returns -1
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 10;

    // Mock computeOptimalTaskCount to return -1 (simulating null lag stats scenario)
    doReturn(-1).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 100.0, 0.5);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        -1,
        result,
        "Should return -1 when computeOptimalTaskCount returns -1 (e.g., due to null lag stats)"
    );
  }

  @Test
  public void testScaleUpFromMinimumTasks()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 1;
    int expectedOptimalCount = 5;

    doReturn(expectedOptimalCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 10000.0, 0.0);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        expectedOptimalCount,
        result,
        "Should allow scale-up from the minimum task count"
    );
  }

  @Test
  public void testReturnsUnclampedOptimalBelowMin()
  {
    // Scaler no longer clamps to the autoScalerConfig bounds — the supervisor does.
    // Verify the scaler returns the raw optimal even when it is below taskCountMin.
    CostBasedAutoScalerConfig boundedConfig = CostBasedAutoScalerConfig.builder()
                                                                       .taskCountMax(100)
                                                                       .taskCountMin(50)
                                                                       .enableTaskAutoScaler(true)
                                                                       .build();
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, boundedConfig, mockSpec, mockEmitter));

    final int configuredTaskCount = 1;
    final int belowMinOptimal = 49; // 1 below taskCountMin; expect unchanged through scaler

    doReturn(belowMinOptimal).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, configuredTaskCount, 1000.0, 0.2);

    final int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        belowMinOptimal,
        result,
        "Scaler should return unclamped optimal; clamping is a supervisor concern"
    );
  }

  @Test
  public void testReturnsUnclampedOptimalAboveMax()
  {
    // Scaler no longer clamps to the autoScalerConfig bounds — the supervisor does.
    // Verify the scaler returns the raw optimal even when it is above taskCountMax.
    CostBasedAutoScalerConfig boundedConfig = CostBasedAutoScalerConfig.builder()
                                                                       .taskCountMax(50)
                                                                       .taskCountMin(1)
                                                                       .enableTaskAutoScaler(true)
                                                                       .scaleDownDuringTaskRolloverOnly(false)
                                                                       .build();
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, boundedConfig, mockSpec, mockEmitter));

    final int configuredTaskCount = 100;
    final int aboveMaxOptimal = 51; // 1 above taskCountMax; expect unchanged through scaler

    doReturn(aboveMaxOptimal).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, configuredTaskCount, 10.0, 0.8);

    final int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        aboveMaxOptimal,
        result,
        "Scaler should return unclamped optimal; clamping is a supervisor concern"
    );
  }

  @Test
  public void testScaleUpToMaximumTasks()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 90;
    int expectedOptimalCount = 100; // Maximum allowed

    doReturn(expectedOptimalCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 50000.0, 0.0);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        expectedOptimalCount,
        result,
        "Should allow scale-up to maximum task count"
    );
  }

  @Test
  public void testBoundaryConditionOptimalEqualsCurrentPlusOne()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 25;
    int expectedOptimalCount = 26; // Just one more than current

    doReturn(expectedOptimalCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 1000.0, 0.2);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        expectedOptimalCount,
        result,
        "Should allow scale-up by exactly one task"
    );
  }

  @Test
  public void testBoundaryConditionOptimalEqualsCurrentMinusOne()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));

    int currentTaskCount = 25;
    int optimalCount = 24; // Just one less than current

    doReturn(optimalCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 10.0, 0.8);

    int result = autoScaler.computeTaskCountForScaleAction();

    Assertions.assertEquals(
        optimalCount,
        result,
        "Should allow scale-down by one task when cooldown has elapsed"
    );
  }

  @Test
  public void testScaleDownBlockedWhenScaleDownOnRolloverOnlyEnabled()
  {
    // When scaleDownDuringTaskRolloverOnly is true and the optimal would be a scale-down, the
    // scaler's "preferred" count is to stay put — it signals that by returning the current count.
    // The supervisor interprets equal-to-current as a steady-state no-op and skips silently.
    CostBasedAutoScalerConfig rolloverOnlyConfig = CostBasedAutoScalerConfig.builder()
                                                                            .taskCountMax(100)
                                                                            .taskCountMin(1)
                                                                            .enableTaskAutoScaler(true)
                                                                            .scaleDownDuringTaskRolloverOnly(true)
                                                                            .minScaleDownDelay(Duration.ZERO)
                                                                            .build();

    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(
        mockSupervisor,
        rolloverOnlyConfig,
        mockSpec,
        mockEmitter
    ));

    int currentTaskCount = 50;
    int optimalCount = 30; // Lower than current (scale-down scenario)

    doReturn(optimalCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 10.0, 0.9);

    Assertions.assertEquals(
        currentTaskCount,
        autoScaler.computeTaskCountForScaleAction(),
        "Should return current count (no-op signal) when scaleDownDuringTaskRolloverOnly suppresses the scale-down"
    );
  }

  @Test
  public void testScaleDownAllowedDuringRolloverWhenScaleDownOnRolloverOnlyEnabled()
  {
    CostBasedAutoScalerConfig rolloverOnlyConfig = CostBasedAutoScalerConfig.builder()
                                                                            .taskCountMax(100)
                                                                            .taskCountMin(1)
                                                                            .enableTaskAutoScaler(true)
                                                                            .scaleDownDuringTaskRolloverOnly(true)
                                                                            .minScaleDownDelay(Duration.ZERO)
                                                                            .build();

    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(
        mockSupervisor,
        rolloverOnlyConfig,
        mockSpec,
        mockEmitter
    ));

    int currentTaskCount = 50;
    int optimalCount = 30;

    // Set up lastKnownMetrics without scaling
    doReturn(currentTaskCount).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, currentTaskCount, 10.0, 0.9);

    doReturn(optimalCount).when(autoScaler).computeOptimalTaskCount(any());
    Assertions.assertEquals(
        optimalCount,
        autoScaler.computeTaskCountForRollover(),
        "Should scale-down during rollover when scaleDownDuringTaskRolloverOnly is true"
    );
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testRefreshMetricsAndSubmitScalingNotice() throws Exception
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));
    doReturn(17).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, 10, 5000.0, 0.1);

    autoScaler.refreshMetricsAndSubmitScalingNotice();

    // Metrics are fetched before submitting the notice, not inside the scale action
    verify(autoScaler, times(2)).collectMetrics();
    ArgumentCaptor<Callable<Integer>> scaleAction = ArgumentCaptor.forClass(Callable.class);
    verify(mockSupervisor).submitScalingNotice(scaleAction.capture(), any());

    Assertions.assertEquals(17, scaleAction.getValue().call().intValue());
    verify(autoScaler, times(2)).collectMetrics();
  }

  @Test
  public void testScaleActionSkippedWhenTaskCountChangedAfterMetricsCollection()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));
    doReturn(17).when(autoScaler).computeOptimalTaskCount(any());
    setupMocksForMetricsCollection(autoScaler, 10, 5000.0, 0.1);

    // Task count changes after the metrics have been collected
    final SeekableStreamSupervisorIOConfig ioConfig = mockSupervisor.getIoConfig();
    doReturn(12).when(ioConfig).getTaskCount();

    Assertions.assertEquals(CostBasedAutoScaler.CANNOT_COMPUTE, autoScaler.computeTaskCountForScaleAction());
    verify(autoScaler, never()).computeOptimalTaskCount(any());
  }

  @Test
  public void testRefreshMetricsAndSubmitScalingNoticeDoesNotThrowOnFailure()
  {
    CostBasedAutoScaler autoScaler = spy(new CostBasedAutoScaler(mockSupervisor, config, mockSpec, mockEmitter));
    doThrow(new RuntimeException("Could not fetch stats")).when(autoScaler).collectMetrics();

    Assertions.assertDoesNotThrow(autoScaler::refreshMetricsAndSubmitScalingNotice);
    verify(mockSupervisor, never()).submitScalingNotice(any(), any());
  }

  // Skip-reason emissions ("Already at max/min task count") moved to SeekableStreamSupervisor —
  // see SeekableStreamSupervisorStateTest for those assertions.

  private void setupMocksForMetricsCollection(
      CostBasedAutoScaler autoScaler,
      int taskCount,
      double avgLag,
      double pollIdleRatio
  )
  {
    CostMetrics metrics = new CostMetrics(
        avgLag,
        avgLag * PARTITION_COUNT,
        taskCount,
        PARTITION_COUNT,
        pollIdleRatio,
        TASK_DURATION_SECONDS,
        AVG_PROCESSING_RATE,
        0.
    );
    doReturn(metrics).when(autoScaler).collectMetrics();
    autoScaler.refreshMetrics();

    SeekableStreamSupervisorIOConfig ioConfig = mock(SeekableStreamSupervisorIOConfig.class);
    doReturn(ioConfig).when(mockSupervisor).getIoConfig();
    doReturn(taskCount).when(ioConfig).getTaskCount();
    doReturn(STREAM_NAME).when(ioConfig).getStream();
  }

}
