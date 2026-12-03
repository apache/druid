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

import com.google.common.collect.EvictingQueue;
import it.unimi.dsi.fastutil.ints.IntArraySet;
import it.unimi.dsi.fastutil.ints.IntSet;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexing.common.stats.DropwizardRowIngestionMeters;
import org.apache.druid.indexing.overlord.supervisor.SupervisorSpec;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.LagStats;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.SupervisorTaskAutoScaler;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskRunner;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisor;
import org.apache.druid.java.util.common.Either;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.apache.druid.utils.CollectionUtils;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Cost-based auto-scaler for seekable stream supervisors.
 * Uses a weighted cost function combining lag recovery time and idle-ratio cost
 * to determine optimal task counts.
 * <p>
 * Candidate task counts are derived from possible partitions-per-task ratios, then converted
 * to task counts. When configured, scale-up and scale-down can independently limit the evaluated
 * candidates to a small window around the current task count to avoid large jumps.
 * <p>
 * Scale-up is applied during regular scale-action checks. Scale-down is applied during regular
 * checks unless {@link CostBasedAutoScalerConfig#isScaleDownOnTaskRolloverOnly()} defers it
 * to task rollover.
 */
public class CostBasedAutoScaler implements SupervisorTaskAutoScaler
{
  private static final EmittingLogger log = new EmittingLogger(CostBasedAutoScaler.class);

  public static final String AUTOSCALER_TYPE_NAME = "costBased";
  public static final String LAG_WEIGHT_METRIC = "task/autoScaler/costBased/lagWeight";
  public static final String IDLE_WEIGHT_METRIC = "task/autoScaler/costBased/idleWeight";
  public static final String CURRENT_COST_METRIC = "task/autoScaler/costBased/currentCost";
  public static final String CURRENT_LAG_COST_METRIC = "task/autoScaler/costBased/currentLagCost";
  public static final String CURRENT_IDLE_COST_METRIC = "task/autoScaler/costBased/currentIdleCost";
  public static final String OPTIMAL_COST_METRIC = "task/autoScaler/costBased/optimalCost";
  public static final String OPTIMAL_LAG_COST_METRIC = "task/autoScaler/costBased/optimalLagCost";
  public static final String OPTIMAL_IDLE_COST_METRIC = "task/autoScaler/costBased/optimalIdleCost";
  public static final String OPTIMAL_TASK_COUNT_METRIC = "task/autoScaler/costBased/optimalTaskCount";
  public static final String INVALID_METRICS_COUNT = "task/autoScaler/costBased/invalidMetrics";
  public static final String AVG_PROCESSING_RATE_METRIC = "task/autoScaler/costBased/avgProcessingRate";
  public static final String AVG_POLL_IDLE_RATIO = "task/autoScaler/costBased/avgPollIdleRatio";
  public static final String IDLE_RATIO_ESTIMATED_FROM_RATE = "task/autoScaler/costBased/idleRatioFromRate";

  /**
   * Maximum number of candidate task counts to evaluate above or below the current task count
   * when scale-up or scale-down boundaries are enabled.
   */
  static final int BOUNDARY_LIMIT_IN_PARTITIONS_PER_TASK = 2;

  /**
   * If the average partition lag crosses this value and the processing rate is
   * still zero, scaling actions are skipped and an alert is raised.
   */
  static final int MAX_IDLENESS_PARTITION_LAG = 10_000;

  /**
   * The number of most recent processing rate samples to maintain for auto-scaling decisions
   * in case when {@link CostBasedAutoScalerConfig#usePollIdleRatio} is disabled.
   */
  static final int PROCESSING_RATE_WINDOW_SIZE = 50;

  private final String supervisorId;
  private final SeekableStreamSupervisor supervisor;
  private final ServiceEmitter emitter;
  private final boolean isSimulator;
  private final SupervisorSpec spec;
  private final CostBasedAutoScalerConfig config;
  private final ScheduledExecutorService autoscalerExecutor;
  private final WeightedCostFunction costFunction;

  private final EvictingQueue<Double> processingRateSamples;
  private volatile CostMetrics lastKnownMetrics;

  public CostBasedAutoScaler(
      SeekableStreamSupervisor supervisor,
      CostBasedAutoScalerConfig config,
      SupervisorSpec spec,
      ServiceEmitter emitter
  )
  {
    this.config = config;
    this.spec = spec;
    this.supervisor = supervisor;
    this.supervisorId = spec.getId();
    this.emitter = emitter;

    this.processingRateSamples = EvictingQueue.create(PROCESSING_RATE_WINDOW_SIZE);
    this.costFunction = new WeightedCostFunction();
    this.autoscalerExecutor = Execs.scheduledSingleThreaded("CostBasedAutoScaler-"
                                                            + StringUtils.encodeForFormat(spec.getId()));
    this.isSimulator = false;
  }

  private CostBasedAutoScaler(CostBasedAutoScalerConfig config, String supervisorId)
  {
    this.config = config;
    this.costFunction = new WeightedCostFunction();
    this.isSimulator = true;
    this.supervisorId = "simulator__" + supervisorId;

    this.spec = null;
    this.supervisor = null;
    this.emitter = null;
    this.processingRateSamples = null;
    this.autoscalerExecutor = null;
  }

  public static CostBasedAutoScaler createSimulator(CostBasedAutoScalerConfig config, String supervisorId)
  {
    return new CostBasedAutoScaler(config, supervisorId);
  }

  private ServiceMetricEvent.Builder getMetricBuilder()
  {
    if (isSimulator) {
      return ServiceMetricEvent.builder();
    }

    return
        ServiceMetricEvent.builder()
                          .setDimension(DruidMetrics.SUPERVISOR_ID, supervisorId)
                          .setDimension(
                              DruidMetrics.DATASOURCE,
                              CollectionUtils.getOnlyElement(
                                  spec.getDataSources(),
                                  xs -> DruidException.defensive("Expected one dataSource, got[%s]", xs)
                              )
                          )
                          .setDimension(
                              DruidMetrics.STREAM,
                              this.supervisor.getIoConfig().getStream()
                          );
  }

  @SuppressWarnings("unchecked")
  @Override
  public void start()
  {
    autoscalerExecutor.scheduleAtFixedRate(
        this::refreshMetricsAndSubmitScalingNotice,
        config.getScaleActionPeriodMillis(),
        config.getScaleActionPeriodMillis(),
        TimeUnit.MILLISECONDS
    );

    log.info(
        "CostBasedAutoScaler started for supervisorId[%s]: evaluating scaling every [%d]ms",
        supervisorId,
        config.getScaleActionPeriodMillis()
    );
  }

  @Override
  public void stop()
  {
    autoscalerExecutor.shutdownNow();
    log.info("CostBasedAutoScaler stopped for supervisorId [%s]", supervisorId);
  }

  @Override
  public void reset()
  {
    // No-op.
  }

  @Override
  public int computeTaskCountForRollover()
  {
    // Always allow scaling on task rollover.
    // If a scaling has happened recently, the caller may not invoke this method
    // at all or simply reject the task count returned.
    return computeOptimalTaskCount(lastKnownMetrics);
  }

  /**
   * Fetches metrics on the autoscaler thread so that the supervisor notice thread
   * is not blocked while stats are being fetched from all the tasks. The scaling
   * notice submitted to the supervisor then uses only the recently fetched metrics.
   */
  void refreshMetricsAndSubmitScalingNotice()
  {
    try {
      refreshMetrics();
      supervisor.submitScalingNotice(this::computeTaskCountForScaleAction, () -> {});
    }
    catch (Throwable t) {
      log.warn(t, "Could not submit scale action for supervisor[%s]", supervisorId);
    }
  }

  /**
   * Collects fresh metrics and stores them as {@link #lastKnownMetrics}.
   * This method may block while stats are being fetched from the tasks and
   * must not be called on the supervisor notice thread.
   */
  void refreshMetrics()
  {
    lastKnownMetrics = collectMetrics();
  }

  /**
   * Computes the task count for a scale action using the metrics most recently
   * collected by {@link #refreshMetrics()}. Does not fetch any metrics itself.
   */
  public int computeTaskCountForScaleAction()
  {
    final CostMetrics metrics = lastKnownMetrics;
    final int currentTaskCount = supervisor.getIoConfig().getTaskCount();

    // Metrics are collected on the autoscaler thread, so the task count may have
    // changed (e.g. due to a scale on task rollover) before this scale action ran.
    if (metrics != null && metrics.getCurrentTaskCount() != currentTaskCount) {
      log.info(
          "Skipping scale action for supervisor[%s] as taskCount[%d] in collected metrics"
          + " does not match current taskCount[%d].",
          supervisorId, metrics.getCurrentTaskCount(), currentTaskCount
      );
      return CANNOT_COMPUTE;
    }

    final int optimalTaskCount = computeOptimalTaskCount(metrics);
    if (optimalTaskCount <= 0) {
      return CANNOT_COMPUTE;
    }

    // Rollover-only scale-down mode: don't proactively scale down here.
    if (config.isScaleDownOnTaskRolloverOnly() && optimalTaskCount < currentTaskCount) {
      return currentTaskCount;
    }

    log.info(
        "CostBasedAutoScaler for supervisor[%s] wants taskCount[%d] (current[%d]).",
        supervisorId,
        optimalTaskCount,
        currentTaskCount
    );
    return optimalTaskCount;
  }

  public CostBasedAutoScalerConfig getConfig()
  {
    return config;
  }

  private boolean isHighLag(CostMetrics metrics)
  {
    final Long criticalLagThreshold = config.getCriticalLagThreshold();
    return metrics != null && criticalLagThreshold != null
           && metrics.getAggregateLag() >= criticalLagThreshold * WeightedCostFunction.HIGH_LAG_THRESHOLD_FRACTION;
  }

  /**
   * Whether the last collected metrics crossed {@link CostBasedAutoScalerConfig#getCriticalLagThreshold()},
   * meaning the argmin search should be skipped entirely in favor of jumping to the maximum task count.
   */
  private boolean isCriticalLag(CostMetrics metrics)
  {
    final Long criticalLagThreshold = config.getCriticalLagThreshold();
    return metrics != null && criticalLagThreshold != null
           && metrics.getAggregateLag() >= criticalLagThreshold * WeightedCostFunction.CRITICAL_LAG_THRESHOLD_FRACTION;
  }

  /**
   * Returns the lowest-cost task count given {@code metrics}, or {@link #CANNOT_COMPUTE} when
   * metrics are unusable. Returning the current task count means the current count is already
   * optimal (or no better candidate could be evaluated).
   */
  public int computeOptimalTaskCount(CostMetrics metrics)
  {
    return computeOptimalTaskCountInternal(metrics, false);
  }

  /**
   * Returns the lowest-cost task count given {@code metrics}, or {@link #CANNOT_COMPUTE} when
   * metrics are unusable. Returning the current task count means the current count is already
   * optimal (or no better candidate could be evaluated).
   *
   * @param isSimulation enables or disables task count computation logs and metrics
   */
  public int computeOptimalTaskCountInternal(CostMetrics metrics, boolean isSimulation)
  {
    final Either<String, Boolean> result = validateMetricsForScaling(metrics);
    if (result.isError()) {
      log.debug("Valid metrics are not yet available for scaling supervisor[%s]", supervisorId);
      emitMetric(
          getMetricBuilder()
              .setDimension(DruidMetrics.DESCRIPTION, result.error())
              .setMetric(INVALID_METRICS_COUNT, 1L)
      );
      return CANNOT_COMPUTE;
    }

    final int partitionCount = metrics.getPartitionCount();
    final int currentTaskCount = metrics.getCurrentTaskCount();
    if (partitionCount <= 0 || currentTaskCount <= 0) {
      return CANNOT_COMPUTE;
    }

    final int[] validTaskCounts = CostBasedAutoScaler.computeValidTaskCounts(
        partitionCount,
        config.getTaskCountMin(),
        config.getTaskCountMax()
    );

    if (validTaskCounts.length == 0) {
      // Return current count (not an error) so the supervisor can clamp it back into bounds.
      if (!isSimulation) {
        log.warn("No valid task counts after applying constraints for supervisor[%s]", supervisorId);
      }
      return currentTaskCount;
    }

    final boolean highLag = isHighLag(metrics);
    final boolean criticalLag = isCriticalLag(metrics);
    if (criticalLag) {
      logInfo(
          "Supervisor[%s] aggregateLag[%.0f] crossed [%.0f%%] of criticalLagThreshold[%d]: skipping the argmin"
          + " search and jumping straight to the maximum task count.",
          supervisorId, metrics.getAggregateLag(), WeightedCostFunction.CRITICAL_LAG_THRESHOLD_FRACTION * 100,
          config.getCriticalLagThreshold()
      );
    } else if (highLag) {
      logInfo(
          "Supervisor[%s] aggregateLag[%.0f] crossed [%.0f%%] of criticalLagThreshold[%d]: widening scale-up"
          + " candidates and maxing out the high-lag cost factor.",
          supervisorId, metrics.getAggregateLag(), WeightedCostFunction.HIGH_LAG_THRESHOLD_FRACTION * 100,
          config.getCriticalLagThreshold()
      );
    }

    // Start with the current task count as optimal
    final CostResult currentCost = costFunction.computeCost(metrics, currentTaskCount, config);
    int optimalTaskCount = currentTaskCount;
    CostResult optimalCost = currentCost;
    final double idleRatioEstimatedFromRate = metrics.estimateIdleRatioFromProcessingRate();

    logInfo(
        "Computing optimal taskCount for supervisor[%s] with metrics:"
        + " currentTaskCount[%d], avgPartitionLag[%.1f], avgProcessingRate[%.1f], maxProcessingRate[%.1f]"
        + " idleRatio[%.1f], pollIdleRatio[%.1f], lagWeight[%.2f], idleWeight[%.2f].",
        supervisorId,
        currentTaskCount,
        metrics.getAvgPartitionLag(),
        metrics.getAvgProcessingRate(),
        metrics.getMaxObservedRate(),
        idleRatioEstimatedFromRate,
        metrics.getPollIdleRatio(),
        config.getLagWeight(),
        config.getIdleWeight()
    );

    // Find the evaluated task count with the lowest cost.
    final CostResult[] costResults = new CostResult[validTaskCounts.length];
    Arrays.fill(costResults, CostResult.INFINITE_COST);

    int startIndex = 0;
    int endIndex = validTaskCounts.length - 1;

    if (config.isUseTaskCountBoundariesOnScaleUp() && !highLag) {
      int currentTaskCountIndex = Arrays.binarySearch(validTaskCounts, currentTaskCount);
      endIndex = currentTaskCountIndex >= 0
                 ? Math.min(currentTaskCountIndex + BOUNDARY_LIMIT_IN_PARTITIONS_PER_TASK, endIndex)
                 : endIndex;
    }

    if (config.isUseTaskCountBoundariesOnScaleDown()) {
      int currentTaskCountIndex = Arrays.binarySearch(validTaskCounts, currentTaskCount);
      startIndex = currentTaskCountIndex >= 0
                   ? Math.max(currentTaskCountIndex - BOUNDARY_LIMIT_IN_PARTITIONS_PER_TASK, startIndex)
                   : startIndex;
    }

    // Critical lag skips the argmin search entirely: evaluate only the maximum valid task count.
    if (criticalLag) {
      startIndex = validTaskCounts.length - 1;
      endIndex = validTaskCounts.length - 1;
    }

    for (int i = startIndex; i <= endIndex; ++i) {
      final int taskCount = validTaskCounts[i];
      CostResult costResult = costFunction.computeCost(metrics, taskCount, config);
      double cost = costResult.totalCost();

      costResults[i] = costResult;
      if (criticalLag || cost < optimalCost.totalCost()) {
        optimalTaskCount = taskCount;
        optimalCost = costResult;
      }
    }

    if (!isSimulation) {
      emitMetric(getMetricBuilder().setMetric(OPTIMAL_TASK_COUNT_METRIC, (long) optimalTaskCount));
      emitMetric(getMetricBuilder().setMetric(LAG_WEIGHT_METRIC, config.getLagWeight()));
      emitMetric(getMetricBuilder().setMetric(IDLE_WEIGHT_METRIC, config.getIdleWeight()));
      emitMetric(getMetricBuilder().setMetric(CURRENT_LAG_COST_METRIC, currentCost.lagCost()));
      emitMetric(getMetricBuilder().setMetric(CURRENT_IDLE_COST_METRIC, currentCost.idleCost()));
      emitMetric(getMetricBuilder().setMetric(CURRENT_COST_METRIC, currentCost.totalCost()));
      emitMetric(getMetricBuilder().setMetric(OPTIMAL_COST_METRIC, optimalCost.totalCost()));

      // Emit avg rate and idle metrics only if they are available
      if (metrics.getAvgProcessingRate() >= 0) {
        emitMetric(getMetricBuilder().setMetric(AVG_PROCESSING_RATE_METRIC, metrics.getAvgProcessingRate()));
      }
      if (metrics.getPollIdleRatio() >= 0) {
        emitMetric(getMetricBuilder().setMetric(AVG_POLL_IDLE_RATIO, metrics.getPollIdleRatio()));
      }
      if (idleRatioEstimatedFromRate >= 0) {
        emitMetric(getMetricBuilder().setMetric(IDLE_RATIO_ESTIMATED_FROM_RATE, idleRatioEstimatedFromRate));
      }

      if (optimalTaskCount != currentTaskCount) {
        logInfo(
            "Optimal taskCount[%d] for supervisor[%s] has lowest cost[%.4f] out of the following candidates: %n%s",
            optimalTaskCount, supervisorId, optimalCost.totalCost(), constructCostTable(validTaskCounts, costResults)
        );
        emitMetric(getMetricBuilder().setMetric(OPTIMAL_LAG_COST_METRIC, optimalCost.lagCost()));
        emitMetric(getMetricBuilder().setMetric(OPTIMAL_IDLE_COST_METRIC, optimalCost.idleCost()));
      }
    }

    if (!criticalLag) {
      final double costDropPercent
          = 100.0 * (currentCost.totalCost() - optimalCost.totalCost()) / currentCost.totalCost();
      if (costDropPercent < config.getMinCostDropPercentForScaling()) {
        logInfo(
            "Skipping scaling since cost drop percent[%.2f] is less than required minCostDropPercentForScaling[%d]",
            costDropPercent, config.getMinCostDropPercentForScaling()
        );
        return currentTaskCount;
      }
    }

    // Scale-up is applied eagerly; scale-down may be deferred by computeTaskCountForScaleAction().
    return optimalTaskCount;
  }

  /**
   * Generates valid task counts by converting every possible partitions-per-task ratio
   * into a task count and filtering by configured min/max task count bounds.
   *
   * @return array of valid task counts within bounds
   */
  @SuppressWarnings({"ReassignedVariable"})
  static int[] computeValidTaskCounts(
      int partitionCount,
      int taskCountMin,
      int taskCountMax
  )
  {
    if (partitionCount <= 0) {
      return new int[]{};
    }

    IntSet result = new IntArraySet();

    // Minimum partitions per task correspond to the maximum number of tasks (scale up) and vice versa.
    int minPartitionsPerTask = Math.min(1, partitionCount / taskCountMax);
    int maxPartitionsPerTask = Math.max(partitionCount, partitionCount / taskCountMin);
    for (int partitionsPerTask = maxPartitionsPerTask; partitionsPerTask >= minPartitionsPerTask
                                                       && partitionsPerTask != 0; partitionsPerTask--) {
      final int taskCount = (partitionCount + partitionsPerTask - 1) / partitionsPerTask;
      if (taskCount >= taskCountMin && taskCount <= taskCountMax) {
        result.add(taskCount);
      }
    }
    return result.toIntArray();
  }

  /**
   * Extracts the average processing rate (records per second) from the task stats.
   *
   * @param taskStats the stats map from supervisor.getStats()
   */
  static double extractAvgProcessingRate(Map<String, Map<String, Object>> taskStats)
  {
    if (taskStats == null || taskStats.isEmpty()) {
      return -1.;
    }

    // First try using the running average if any of the tasks has started reporting it
    final double runningAverage = extractAutoscalerMetric(
        taskStats,
        SeekableStreamIndexTaskRunner.PROCESSING_RATE_RUNNING_AVG
    );
    if (runningAverage >= 0) {
      return runningAverage;
    } else {
      // Fall back to the old moving average metric
      return extractMovingAverage(taskStats);
    }
  }

  /**
   * Extracts the average poll-idle-ratio metric from task stats.
   * This metric indicates how much time the consumer spends idle waiting for data.
   *
   * @param taskStats the stats map from supervisor.getStats()
   * @return the average poll-idle-ratio across all tasks, or -1 if no valid metrics are available
   */
  static double extractPollIdleRatio(Map<String, Map<String, Object>> taskStats)
  {
    if (taskStats == null || taskStats.isEmpty()) {
      return -1.;
    }

    // First try using running average metric if any of the task has started reporting it
    final double runningAverage = extractAutoscalerMetric(
        taskStats,
        SeekableStreamIndexTaskRunner.POLL_IDLE_RATIO_RUNNING_AVG
    );
    if (runningAverage >= 0) {
      return runningAverage;
    } else {
      // Fall back to the instantaneous metric
      return extractAutoscalerMetric(
          taskStats,
          SeekableStreamIndexTaskRunner.POLL_IDLE_RATIO_KEY
      );
    }
  }

  /**
   * Gets the value of the given metric averaged across all tasks that have reported the metric.
   */
  private static double extractAutoscalerMetric(
      Map<String, Map<String, Object>> taskStats,
      String metricName
  )
  {
    double sum = 0;
    int count = 0;
    for (Map<String, Object> groupMetrics : taskStats.values()) {
      for (Object taskMetric : groupMetrics.values()) {
        if (taskMetric instanceof Map) {
          Object autoScalerMetricsMap = ((Map<?, ?>) taskMetric).get(SeekableStreamIndexTaskRunner.AUTOSCALER_METRICS_KEY);
          if (autoScalerMetricsMap instanceof Map) {
            Object metricValue = ((Map<?, ?>) autoScalerMetricsMap).get(metricName);
            if (metricValue instanceof Number) {
              double metricDoubleValue = ((Number) metricValue).doubleValue();
              // Do not include negative values
              if (metricDoubleValue >= 0) {
                sum += metricDoubleValue;
                count++;
              }
            }
          }
        }
      }
    }

    return count > 0 ? sum / count : -1.;
  }

  /**
   * Extracts the average 15-minute, 5-minute, or 1-minute moving average processing rate
   * from task stats, depending on which is available, in this order.
   * This rate represents the historical throughput (records per second) for each task,
   * averaged across all tasks.
   *
   * @param taskStats the stats map from supervisor.getStats()
   * @return the average 15-minute processing rate across all tasks in records/second,
   * or -1 if no valid metrics are available
   */
  static double extractMovingAverage(Map<String, Map<String, Object>> taskStats)
  {
    if (taskStats == null || taskStats.isEmpty()) {
      return -1;
    }

    double sum = 0;
    int count = 0;
    for (Map<String, Object> groupMetrics : taskStats.values()) {
      for (Object taskMetric : groupMetrics.values()) {
        if (taskMetric instanceof Map) {
          Object movingAveragesObj = ((Map<?, ?>) taskMetric).get("movingAverages");
          if (movingAveragesObj instanceof Map) {
            Object buildSegmentsObj = ((Map<?, ?>) movingAveragesObj).get(RowIngestionMeters.BUILD_SEGMENTS);
            if (buildSegmentsObj instanceof Map) {
              Object movingAvgObj = ((Map<?, ?>) buildSegmentsObj).get(DropwizardRowIngestionMeters.FIFTEEN_MINUTE_NAME);
              if (movingAvgObj == null) {
                movingAvgObj = ((Map<?, ?>) buildSegmentsObj).get(DropwizardRowIngestionMeters.FIVE_MINUTE_NAME);
                if (movingAvgObj == null) {
                  movingAvgObj = ((Map<?, ?>) buildSegmentsObj).get(DropwizardRowIngestionMeters.ONE_MINUTE_NAME);
                }
              }
              if (movingAvgObj instanceof Map) {
                Object processedRate = ((Map<?, ?>) movingAvgObj).get(RowIngestionMeters.PROCESSED);
                if (processedRate instanceof Number) {
                  // Do not include negative values
                  double taskProcessedRate = ((Number) processedRate).doubleValue();
                  if (taskProcessedRate >= 0) {
                    sum += taskProcessedRate;
                    count++;
                  }
                }
              }
            }
          }
        }
      }
    }

    return count > 0 ? sum / count : -1;
  }

  @Nullable
  CostMetrics collectMetrics()
  {
    if (spec.isSuspended()) {
      log.debug("Supervisor [%s] is suspended, skipping a metrics collection", supervisorId);
      return null;
    }

    final LagStats lagStats = supervisor.computeLagStats();
    final double avgPartitionLag;
    final double aggregateLag;
    if (lagStats == null) {
      log.debug("Lag stats unavailable for supervisorId [%s], skipping collection", supervisorId);
      avgPartitionLag = -1;
      aggregateLag = -1;
    } else {
      avgPartitionLag = lagStats.getAvgLag();
      aggregateLag = lagStats.getTotalLag();
    }

    final int currentTaskCount = supervisor.getIoConfig().getTaskCount();
    final int partitionCount = supervisor.getPartitionCount();

    final Map<String, Map<String, Object>> taskStats = supervisor.getStats();
    final double movingAvgRate = extractAvgProcessingRate(taskStats);
    final double pollIdleRatio = extractPollIdleRatio(taskStats);

    if (!config.isUsePollIdleRatio() && aggregateLag > 0 && movingAvgRate > 0) {
      processingRateSamples.add(movingAvgRate);
    }

    return new CostMetrics(
        avgPartitionLag,
        aggregateLag,
        currentTaskCount,
        partitionCount,
        pollIdleRatio,
        supervisor.getIoConfig().getTaskDuration().getStandardSeconds(),
        movingAvgRate,
        processingRateSamples.isEmpty() ? null : Collections.max(processingRateSamples)
    );
  }

  private static String constructCostTable(int[] taskCounts, CostResult[] results)
  {
    final StringBuilder table = new StringBuilder();
    table.append("Task count ");
    for (int taskCount : taskCounts) {
      table.append(StringUtils.format("| %8d", taskCount));
    }
    table.append("\nLag cost   ");
    for (CostResult result : results) {
      table.append(StringUtils.format("| %8.1f", result.lagCost()));
    }
    table.append("\nIdle cost  ");
    for (CostResult result : results) {
      table.append(StringUtils.format("| %8.1f", result.idleCost()));
    }
    table.append("\nTotal cost ");
    for (CostResult result : results) {
      table.append(StringUtils.format("| %8.1f", result.totalCost()));
    }

    return table.toString();
  }

  /**
   * Checks if the given metrics are valid for auto-scaling. If they are not
   * valid, auto-scaling will be skipped until fresh metrics are available.
   *
   * @return Either an error or a success boolean.
   */
  private Either<String, Boolean> validateMetricsForScaling(CostMetrics metrics)
  {
    if (metrics == null) {
      return Either.error("No metrics collected");
    } else if (metrics.getAvgProcessingRate() < 0) {
      return Either.error("Task metrics not available");
    } else if (metrics.getCurrentTaskCount() <= 0 || metrics.getPartitionCount() <= 0) {
      return Either.error("Supervisor metrics not available");
    } else if (metrics.getAvgPartitionLag() < 0) {
      return Either.error("Lag metrics not available");
    } else if (metrics.getAvgProcessingRate() < 1 && metrics.getAvgPartitionLag() > MAX_IDLENESS_PARTITION_LAG) {
      log.makeAlert(
          "Supervisor[%s] has high partition lag[%.0f] but processing rate is zero. Check if the tasks are stuck.",
          supervisorId, metrics.getAvgPartitionLag()
      ).emit();
      return Either.error("Lag is high but processing rate is zero");
    } else if (config.isUsePollIdleRatio() && (metrics.getPollIdleRatio() < 0 || metrics.getPollIdleRatio() > 1)) {
      return Either.error("Poll idle ratio metric not available");
    } else {
      return Either.value(true);
    }
  }

  /**
   * Emits metric for the given builder if this is not a simulator.
   */
  private void emitMetric(ServiceMetricEvent.Builder eventBuilder)
  {
    if (!isSimulator) {
      emitter.emit(eventBuilder);
    }
  }

  private void logInfo(String msgFormat, Object... args)
  {
    if (!isSimulator) {
      log.info(msgFormat, args);
    }
  }
}
