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

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.client.indexing.ClientCompactionTaskQuery;
import org.apache.druid.common.config.Configs;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexer.CompactionEngine;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.input.DruidInputSource;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.compaction.CompactionCandidate;
import org.apache.druid.server.compaction.CompactionSlotManager;
import org.apache.druid.server.compaction.CompactionStatistics;
import org.apache.druid.server.compaction.DataSourceCompactibleSegmentIterator;
import org.apache.druid.server.compaction.Eligibility;
import org.apache.druid.server.compaction.NewestSegmentFirstPolicy;
import org.apache.druid.server.coordinator.DataSourceCompactionConfig;
import org.apache.druid.server.coordinator.InlineSchemaDataSourceCompactionConfig;
import org.apache.druid.server.coordinator.duty.CompactSegments;
import org.apache.druid.timeline.CompactionState;
import org.apache.druid.timeline.SegmentTimeline;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * This template never needs to be deserialized as a {@code BatchIndexingJobTemplate}.
 * It is just a delegating template that uses a {@link DataSourceCompactionConfig}
 * to create compaction jobs.
 */
public class CompactionConfigBasedJobTemplate implements CompactionJobTemplate
{
  private final DataSourceCompactionConfig config;
  private final ReindexingConfigOptimizer configOptimizer;

  public CompactionConfigBasedJobTemplate(DataSourceCompactionConfig config)
  {
    this(config, ReindexingConfigOptimizer.IDENTITY);
  }

  public CompactionConfigBasedJobTemplate(
      DataSourceCompactionConfig config,
      ReindexingConfigOptimizer configOptimizer
  )
  {
    this.config = config;
    this.configOptimizer = configOptimizer;
  }

  @Nullable
  @Override
  public Granularity getSegmentGranularity()
  {
    return config.getSegmentGranularity();
  }

  @Override
  public List<CompactionJob> createCompactionJobs(
      DruidInputSource source,
      CompactionJobParams params
  )
  {
    final DataSourceCompactibleSegmentIterator segmentIterator = getCompactibleCandidates(source, params);

    final List<CompactionJob> jobs = new ArrayList<>();

    CompactionState compactionState = config.toCompactionState();

    String indexingStateFingerprint = params.getFingerprintMapper().generateFingerprint(
        config.getDataSource(),
        compactionState
    );

    // Create a job for each CompactionCandidate
    while (segmentIterator.hasNext()) {
      final CompactionCandidate candidate = segmentIterator.next();
      final Eligibility eligibility =
          params.getClusterCompactionConfig()
                .getCompactionPolicy()
                .checkEligibilityForCompaction(candidate, params.getLatestTaskStatus(candidate));
      if (!eligibility.isEligible()) {
        continue;
      }
      final CompactionCandidate finalCandidate;
      switch (eligibility.getMode()) {
        case ALL_SEGMENTS:
          finalCandidate = candidate;
          break;
        case UNCOMPACTED_SEGMENTS_ONLY:
          finalCandidate = CompactionCandidate.from(
              candidate.getUncompactedSegments(),
              null,
              candidate.getCurrentStatus()
          );
          break;
        default:
          throw DruidException.defensive("unexpected compaction mode[%s]", eligibility.getMode());
      }

      // Allow template-specific customization of the config per candidate
      DataSourceCompactionConfig finalConfig = configOptimizer.optimizeConfig(config, candidate, params);

      final CompactionEngine engine = Configs.valueOrDefault(
          finalConfig.getEngine(),
          params.getClusterCompactionConfig().getEngine()
      );

      if (engine == CompactionEngine.MSQ) {
        final PartitionsSpec partitionsSpec =
            finalConfig.getTuningConfig() == null ? null : finalConfig.getTuningConfig().getPartitionsSpec();
        finalConfig = ((InlineSchemaDataSourceCompactionConfig) finalConfig)
            .toBuilder()
            .withTaskContext(sizeTaskSlots(finalConfig.getTaskContext(), partitionsSpec, finalCandidate))
            .build();
      }

      ClientCompactionTaskQuery taskPayload = CompactSegments.createCompactionTask(
          finalCandidate,
          eligibility,
          finalConfig,
          engine,
          indexingStateFingerprint,
          params.getClusterCompactionConfig().isStoreCompactionStatePerSegment()
      );
      jobs.add(
          new CompactionJob(
              taskPayload,
              finalCandidate,
              CompactionSlotManager.computeSlotsRequiredForTask(taskPayload),
              indexingStateFingerprint,
              compactionState,
              eligibility
          )
      );
    }

    return jobs;
  }

  // One controller task plus one worker task.
  private static final int MIN_MAX_NUM_TASKS = 2;

  // WorkerAssignmentStrategy enum values, as lowercase strings (owned by multi-stage-query).
  private static final String TASK_ASSIGNMENT_AUTO = "auto";
  private static final String TASK_ASSIGNMENT_MAX = "max";

  /**
   * Sizes {@code maxNumTasks} and picks {@code taskAssignment} for {@code candidate}. Uses {@code auto} with a
   * tight {@code maxNumTasks} when segments are smaller, on average, than the target segment size; otherwise uses
   * {@code max}, since {@code auto} would cap segment generation at stage 0's worker count rather than the real
   * output partition count.
   */
  @VisibleForTesting
  static Map<String, Object> sizeTaskSlots(
      @Nullable Map<String, Object> existingContext,
      @Nullable PartitionsSpec partitionsSpec,
      CompactionCandidate candidate
  )
  {
    final QueryContext queryContext = QueryContext.of(existingContext);

    final int configuredMaxNumTasks = queryContext.getOrDefault(QueryContextParameters.MAX_NUM_TASKS);
    final long maxInputBytesPerWorker = queryContext.getOrDefault(QueryContextParameters.MAX_INPUT_BYTES_PER_WORKER);
    final String configuredTaskAssignment = queryContext.getOrDefault(QueryContextParameters.TASK_ASSIGNMENT_STRATEGY);

    final CompactionStatistics stats = candidate.getStats();
    final long totalBytes = stats.getTotalBytes();
    final long avgSegmentSize = stats.getNumSegments() == 0 ? 0 : totalBytes / stats.getNumSegments();
    final long targetSegmentSize = estimateTargetSegmentSize(partitionsSpec, stats, maxInputBytesPerWorker);

    final String taskAssignment;
    final int maxNumTasks;

    if (avgSegmentSize > targetSegmentSize) {
      taskAssignment = TASK_ASSIGNMENT_MAX;
      maxNumTasks = configuredMaxNumTasks;
    } else {
      taskAssignment = TASK_ASSIGNMENT_AUTO;
      final long estimatedWorkers = Math.max(1, (totalBytes + maxInputBytesPerWorker - 1) / maxInputBytesPerWorker);
      maxNumTasks = (int) Math.max(
          MIN_MAX_NUM_TASKS,
          Math.min(configuredMaxNumTasks, estimatedWorkers + 1)
      );
    }

    if (maxNumTasks == configuredMaxNumTasks && taskAssignment.equals(configuredTaskAssignment)) {
      return existingContext;
    }

    final Map<String, Object> newContext = new HashMap<>(Configs.valueOrDefault(existingContext, Map.of()));
    newContext.put(QueryContextParameters.MAX_NUM_TASKS.getName(), maxNumTasks);
    newContext.put(QueryContextParameters.TASK_ASSIGNMENT_STRATEGY.getName(), taskAssignment);
    return newContext;
  }

  /**
   * Converts {@code maxRowsPerSegment} to bytes using observed bytes-per-row, or {@code maxInputBytesPerWorker} if
   * segments don't carry a row count.
   */
  private static long estimateTargetSegmentSize(
      @Nullable PartitionsSpec partitionsSpec,
      CompactionStatistics stats,
      long maxInputBytesPerWorker
  )
  {
    final Long totalRows = stats.getTotalRows();
    if (totalRows == null || totalRows <= 0) {
      return maxInputBytesPerWorker;
    }

    final Integer configuredMaxRowsPerSegment = partitionsSpec == null ? null : partitionsSpec.getMaxRowsPerSegment();
    final int maxRowsPerSegment = Configs.valueOrDefault(
        configuredMaxRowsPerSegment,
        PartitionsSpec.DEFAULT_MAX_ROWS_PER_SEGMENT
    );

    final double bytesPerRow = (double) stats.getTotalBytes() / totalRows;
    return (long) (maxRowsPerSegment * bytesPerRow);
  }

  @Override
  public String getType()
  {
    throw DruidException.defensive(
        "This template cannot be serialized. It is an adapter used to create jobs"
        + " using a legacy DataSourceCompactionConfig. Do not use this template"
        + " in a supervisor spec directly. Use types [compactCatalog], [compactMsq]"
        + " or [compactInline] instead."
    );
  }

  /**
   * Creates an iterator over the compactible candidate segments for the given
   * params. Adds stats for segments that are already compacted to the
   * {@link CompactionJobParams#getSnapshotBuilder()}.
   */
  DataSourceCompactibleSegmentIterator getCompactibleCandidates(
      DruidInputSource source,
      CompactionJobParams params
  )
  {
    validateInput(source);

    final Interval searchInterval = Objects.requireNonNull(source.getInterval());

    final SegmentTimeline timeline = params.getTimeline(config.getDataSource());
    final DataSourceCompactibleSegmentIterator iterator = new DataSourceCompactibleSegmentIterator(
        config,
        timeline,
        Intervals.complementOf(searchInterval),
        // This policy is used only while creating jobs
        // The actual order of jobs is determined by the policy used in CompactionJobQueue
        new NewestSegmentFirstPolicy(null),
        params.getFingerprintMapper()
    );

    // Collect stats for segments that are already compacted
    iterator.getCompactedSegments().forEach(entry -> params.getSnapshotBuilder().addToComplete(entry));

    return iterator;
  }

  private void validateInput(DruidInputSource druidInputSource)
  {
    if (!druidInputSource.getDataSource().equals(config.getDataSource())) {
      throw InvalidInput.exception(
          "Datasource[%s] in compaction config does not match datasource[%s] in input source",
          config.getDataSource(), druidInputSource.getDataSource()
      );
    }
  }
}
