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

package org.apache.druid.query.groupby;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.utils.RuntimeInfo;

/**
 *
 */
public class GroupByQueryConfig
{
  private static final Logger logger = new Logger(GroupByQueryConfig.class);

  public static final long AUTOMATIC = 0;
  /**
   * @deprecated Use {@link QueryContextParameters#FORCE_LIMIT_PUSH_DOWN} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_FORCE_LIMIT_PUSH_DOWN = "forceLimitPushDown";
  /**
   * @deprecated Use {@link QueryContextParameters#APPLY_LIMIT_PUSH_DOWN} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_APPLY_LIMIT_PUSH_DOWN = "applyLimitPushDown";
  /**
   * @deprecated Use {@link QueryContextParameters#APPLY_LIMIT_PUSH_DOWN_TO_SEGMENT} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_APPLY_LIMIT_PUSH_DOWN_TO_SEGMENT = "applyLimitPushDownToSegment";
  /**
   * @deprecated Use {@link QueryContextParameters#FORCE_PUSH_DOWN_NESTED_QUERY} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_FORCE_PUSH_DOWN_NESTED_QUERY = "forcePushDownNestedQuery";
  /**
   * @deprecated Use {@link QueryContextParameters#EXECUTING_NESTED_QUERY} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_EXECUTING_NESTED_QUERY = "executingNestedQuery";
  /**
   * @deprecated Use {@link QueryContextParameters#RESULT_AS_ARRAY} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_ARRAY_RESULT_ROWS = "resultAsArray";
  /**
   * @deprecated Use {@link QueryContextParameters#GROUP_BY_ENABLE_MULTI_VALUE_UNNESTING} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_ENABLE_MULTI_VALUE_UNNESTING = "groupByEnableMultiValueUnnesting";
  /**
   * @deprecated Use {@link QueryContextParameters#BUFFER_GROUPER_MAX_SIZE} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_BUFFER_GROUPER_MAX_SIZE = "bufferGrouperMaxSize";
  /**
   * @deprecated Use {@link QueryContextParameters#DEFER_EXPRESSION_DIMENSIONS} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_KEY_DEFER_EXPRESSION_DIMENSIONS = "deferExpressionDimensions";

  // Constants for sizing merging and selector dictionaries. Rationale for these constants:
  //  1) In no case do we want total aggregate dictionary size to exceed 40% of max memory.
  //  2) In no case do we want any dictionary to exceed 1GB of memory: if heaps are giant, better to spill at
  //     "reasonable" sizes rather than get giant dictionaries. (There is probably some other reason the user
  //     wanted a giant heap, so we shouldn't monopolize it with dictionaries.)
  //  3) Use somewhat more memory for merging dictionary vs. selector dictionaries, because if a merging
  //     dictionary is full we must spill to disk, whereas if a selector dictionary is full we simply emit
  //     early to the merge buffer. So, a merging dictionary filling up has a more severe impact on
  //     query performance.
  private static final double MERGING_DICTIONARY_HEAP_FRACTION = 0.3;
  private static final double SELECTOR_DICTIONARY_HEAP_FRACTION = 0.1;
  private static final long MIN_AUTOMATIC_DICTIONARY_SIZE = 1;
  private static final long MAX_AUTOMATIC_DICTIONARY_SIZE = 1_000_000_000;

  private final RuntimeInfo runtimeInfo;

  @VisibleForTesting
  public GroupByQueryConfig()
  {
    this(new RuntimeInfo());
  }

  @JsonCreator
  public GroupByQueryConfig(
      @JacksonInject final RuntimeInfo runtimeInfo
  )
  {
    this.runtimeInfo = Preconditions.checkNotNull(runtimeInfo, "runtimeInfo");
  }

  @JsonProperty
  private boolean singleThreaded = false;

  @JsonProperty
  // Not documented, only used for tests to force spilling
  private int bufferGrouperMaxSize = Integer.MAX_VALUE;

  @JsonProperty
  private float bufferGrouperMaxLoadFactor = 0;

  @JsonProperty
  private int bufferGrouperInitialBuckets = 0;

  @JsonProperty
  // Size of on-heap string dictionary for merging, per-processing-thread; when exceeded, partial results will be
  // emitted to the merge buffer early.
  private HumanReadableBytes maxSelectorDictionarySize = HumanReadableBytes.valueOf(AUTOMATIC);

  @JsonProperty
  // Size of on-heap string dictionary for merging, per-query; when exceeded, partial results will be spilled to disk
  private HumanReadableBytes maxMergingDictionarySize = HumanReadableBytes.valueOf(AUTOMATIC);

  @JsonProperty
  // Maximum number of spill files per query; when exceeded, the query fails.
  // This is a safety valve to prevent OOM errors.
  private int maxSpillFileCount = Integer.MAX_VALUE;

  @JsonProperty
  // Max on-disk temporary storage, per-query; when exceeded, the query fails
  private HumanReadableBytes maxOnDiskStorage = HumanReadableBytes.valueOf(0);

  @JsonProperty
  // Minimum number of serialized bytes that must accumulate across pending in-memory spill runs before they are
  // flushed as a single file to disk. Aggregators like ThetaSketch pre-allocate a large fixed buffer per row
  // (e.g. ~131KB for ThetaSketch(K=16384)), causing the in-memory grouper to flush frequently. However, when
  // each key has been seen only a few times, the sketch serializes to just a handful of bytes in compact form.
  // Without batching, this produces thousands of tiny spill files. By accumulating runs in heap memory first
  // and writing to disk only once this threshold is reached, we avoid that explosion in file count without any
  // extra disk I/O for small spills.
  private HumanReadableBytes minSpillFileSize = HumanReadableBytes.valueOf(1024 * 1024L);

  @JsonProperty
  private HumanReadableBytes defaultOnDiskStorage = HumanReadableBytes.valueOf(-1);

  @JsonProperty
  private boolean forcePushDownLimit = false;

  @JsonProperty
  private boolean applyLimitPushDownToSegment = false;

  @JsonProperty
  private boolean forcePushDownNestedQuery = false;

  @JsonProperty
  private boolean forceHashAggregation = false;

  @JsonProperty
  private boolean enableFilterDictionaryCompaction = false;

  @JsonProperty
  private int intermediateCombineDegree = 8;

  @JsonProperty
  private int numParallelCombineThreads = 1;

  @JsonProperty
  private boolean mergeThreadLocal = false;

  @JsonProperty
  private DeferExpressionDimensions deferExpressionDimensions = DeferExpressionDimensions.FIXED_WIDTH_NON_NUMERIC;

  @JsonProperty
  private boolean vectorize = true;

  @JsonProperty
  private boolean intermediateResultAsMapCompat = false;

  @JsonProperty
  private boolean enableMultiValueUnnesting = true;

  public boolean isSingleThreaded()
  {
    return singleThreaded;
  }

  public void setSingleThreaded(boolean singleThreaded)
  {
    this.singleThreaded = singleThreaded;
  }

  public int getBufferGrouperMaxSize()
  {
    return bufferGrouperMaxSize;
  }

  public float getBufferGrouperMaxLoadFactor()
  {
    return bufferGrouperMaxLoadFactor;
  }

  public int getBufferGrouperInitialBuckets()
  {
    return bufferGrouperInitialBuckets;
  }

  /**
   * For unit tests. Production code should use {@link #getActualMaxSelectorDictionarySize}.
   */
  long getConfiguredMaxSelectorDictionarySize()
  {
    return maxSelectorDictionarySize.getBytes();
  }

  /**
   * For unit tests. Production code should use {@link #getActualMaxSelectorDictionarySize}.
   */
  long getActualMaxSelectorDictionarySize(final long maxHeapSize, final int numConcurrentQueries)
  {
    if (getConfiguredMaxSelectorDictionarySize() == AUTOMATIC) {
      final long heapForDictionaries = (long) (maxHeapSize * SELECTOR_DICTIONARY_HEAP_FRACTION);

      return Math.max(
          MIN_AUTOMATIC_DICTIONARY_SIZE,
          Math.min(
              MAX_AUTOMATIC_DICTIONARY_SIZE,
              heapForDictionaries / numConcurrentQueries
          )
      );
    } else {
      return getConfiguredMaxSelectorDictionarySize();
    }
  }

  public long getActualMaxSelectorDictionarySize(final DruidProcessingConfig processingConfig)
  {
    return getActualMaxSelectorDictionarySize(
        runtimeInfo.getMaxHeapSizeBytes(),

        // numMergeBuffers is the number of groupBy queries that can run simultaneously
        processingConfig.getNumMergeBuffers()
    );
  }

  /**
   * For unit tests. Production code should use {@link #getActualMaxMergingDictionarySize}.
   */
  long getConfiguredMaxMergingDictionarySize()
  {
    return maxMergingDictionarySize.getBytes();
  }

  /**
   * For unit tests. Production code should use {@link #getActualMaxMergingDictionarySize}.
   */
  public long getActualMaxMergingDictionarySize(final long maxHeapSize, final int numConcurrentQueries)
  {
    if (maxMergingDictionarySize.getBytes() == AUTOMATIC) {
      final long heapForDictionaries = (long) (maxHeapSize * MERGING_DICTIONARY_HEAP_FRACTION);

      return Math.max(
          MIN_AUTOMATIC_DICTIONARY_SIZE,
          Math.min(
              MAX_AUTOMATIC_DICTIONARY_SIZE,
              heapForDictionaries / numConcurrentQueries
          )
      );
    } else {
      return maxMergingDictionarySize.getBytes();
    }
  }

  public long getActualMaxMergingDictionarySize(final DruidProcessingConfig processingConfig)
  {
    return getActualMaxMergingDictionarySize(
        runtimeInfo.getMaxHeapSizeBytes(),

        // numMergeBuffers is the number of groupBy queries that can run simultaneously
        processingConfig.getNumMergeBuffers()
    );
  }

  public HumanReadableBytes getMaxOnDiskStorage()
  {
    return maxOnDiskStorage;
  }

  public int getMaxSpillFileCount()
  {
    return maxSpillFileCount;
  }

  public long getMinSpillFileSize()
  {
    return minSpillFileSize.getBytes();
  }

  /**
   * Mirror maxOnDiskStorage if defaultOnDiskStorage's default is not overridden by cluster operator.
   *
   * This mirroring is done to maintain continuity in behavior between Druid versions. If an operator wants to use
   * defaultOnDiskStorage, they have to explicitly override it.
   *
   * @return The working value for defaultOnDiskStorage
   */
  public HumanReadableBytes getDefaultOnDiskStorage()
  {
    return defaultOnDiskStorage.getBytes() < 0L ? getMaxOnDiskStorage() : defaultOnDiskStorage;
  }

  public boolean isForcePushDownLimit()
  {
    return forcePushDownLimit;
  }

  public boolean isApplyLimitPushDownToSegment()
  {
    return applyLimitPushDownToSegment;
  }

  public boolean isForceHashAggregation()
  {
    return forceHashAggregation;
  }

  public boolean isEnableFilterDictionaryCompaction()
  {
    return enableFilterDictionaryCompaction;
  }

  public int getIntermediateCombineDegree()
  {
    return intermediateCombineDegree;
  }

  public int getNumParallelCombineThreads()
  {
    return numParallelCombineThreads;
  }

  public boolean isMergeThreadLocal()
  {
    return mergeThreadLocal;
  }

  public DeferExpressionDimensions getDeferExpressionDimensions()
  {
    return deferExpressionDimensions;
  }

  public boolean isVectorize()
  {
    return vectorize;
  }

  public boolean isIntermediateResultAsMapCompat()
  {
    return intermediateResultAsMapCompat;
  }

  public boolean isForcePushDownNestedQuery()
  {
    return forcePushDownNestedQuery;
  }

  public boolean isMultiValueUnnestingEnabled()
  {
    return enableMultiValueUnnesting;
  }

  public GroupByQueryConfig withOverrides(final GroupByQuery query)
  {
    final GroupByQueryConfig newConfig = new GroupByQueryConfig(runtimeInfo);
    final QueryContext queryContext = query.context();
    newConfig.singleThreaded = queryContext.getOrDefault(
        QueryContextParameters.GROUP_BY_IS_SINGLE_THREADED,
        isSingleThreaded()
    );
    newConfig.bufferGrouperMaxSize = Math.min(
        queryContext.getOrDefault(QueryContextParameters.BUFFER_GROUPER_MAX_SIZE, getBufferGrouperMaxSize()),
        getBufferGrouperMaxSize()
    );
    newConfig.bufferGrouperMaxLoadFactor = queryContext.getOrDefault(
        QueryContextParameters.BUFFER_GROUPER_MAX_LOAD_FACTOR,
        getBufferGrouperMaxLoadFactor()
    );
    newConfig.bufferGrouperInitialBuckets = queryContext.getOrDefault(
        QueryContextParameters.BUFFER_GROUPER_INITIAL_BUCKETS,
        getBufferGrouperInitialBuckets()
    );
    // If the client overrides do not provide "maxOnDiskStorage" context key, the server side "defaultOnDiskStorage"
    // value is used in the calculation of the newConfig value of maxOnDiskStorage. This allows the operator to
    // choose a default value lower than the max allowed when the context key is missing in the client query.
    newConfig.maxOnDiskStorage = HumanReadableBytes.valueOf(
        Math.min(
            queryContext.getOrDefault(QueryContextParameters.MAX_ON_DISK_STORAGE, getDefaultOnDiskStorage().getBytes()),
            getMaxOnDiskStorage().getBytes()
        )
    );

    newConfig.maxSelectorDictionarySize = HumanReadableBytes.valueOf(
        queryContext.getOrDefault(
            QueryContextParameters.MAX_SELECTOR_DICTIONARY_SIZE,
            getConfiguredMaxSelectorDictionarySize()
        )
    );

    newConfig.maxMergingDictionarySize = HumanReadableBytes.valueOf(
        queryContext.getOrDefault(
            QueryContextParameters.MAX_MERGING_DICTIONARY_SIZE,
            getConfiguredMaxMergingDictionarySize()
        )
    );

    newConfig.maxSpillFileCount = queryContext.getOrDefault(
        QueryContextParameters.MAX_SPILL_FILE_COUNT,
        getMaxSpillFileCount()
    );

    newConfig.minSpillFileSize = HumanReadableBytes.valueOf(
        queryContext.getOrDefault(QueryContextParameters.MIN_SPILL_FILE_SIZE, getMinSpillFileSize())
    );

    newConfig.forcePushDownLimit = queryContext.getOrDefault(
        QueryContextParameters.FORCE_LIMIT_PUSH_DOWN,
        isForcePushDownLimit()
    );
    newConfig.applyLimitPushDownToSegment = queryContext.getOrDefault(
        QueryContextParameters.APPLY_LIMIT_PUSH_DOWN_TO_SEGMENT,
        isApplyLimitPushDownToSegment()
    );
    newConfig.forceHashAggregation = queryContext.getOrDefault(
        QueryContextParameters.FORCE_HASH_AGGREGATION,
        isForceHashAggregation()
    );
    newConfig.enableFilterDictionaryCompaction = queryContext.getOrDefault(
        QueryContextParameters.ENABLE_FILTER_DICTIONARY_COMPACTION,
        isEnableFilterDictionaryCompaction()
    );
    newConfig.forcePushDownNestedQuery = queryContext.getOrDefault(
        QueryContextParameters.FORCE_PUSH_DOWN_NESTED_QUERY,
        isForcePushDownNestedQuery()
    );
    newConfig.intermediateCombineDegree = queryContext.getOrDefault(
        QueryContextParameters.INTERMEDIATE_COMBINE_DEGREE,
        getIntermediateCombineDegree()
    );
    newConfig.numParallelCombineThreads = queryContext.getOrDefault(
        QueryContextParameters.NUM_PARALLEL_COMBINE_THREADS,
        getNumParallelCombineThreads()
    );
    newConfig.mergeThreadLocal = queryContext.getOrDefault(
        QueryContextParameters.MERGE_THREAD_LOCAL,
        isMergeThreadLocal()
    );
    newConfig.deferExpressionDimensions = queryContext.getOrDefault(
        QueryContextParameters.DEFER_EXPRESSION_DIMENSIONS,
        getDeferExpressionDimensions()
    );
    newConfig.vectorize = queryContext.getOrDefault(
        QueryContextParameters.VECTORIZE,
        isVectorize() ? QueryContexts.Vectorize.TRUE : QueryContexts.Vectorize.FALSE
    ) != QueryContexts.Vectorize.FALSE;
    newConfig.enableMultiValueUnnesting = queryContext.getOrDefault(
        QueryContextParameters.GROUP_BY_ENABLE_MULTI_VALUE_UNNESTING,
        isMultiValueUnnestingEnabled()
    );

    logger.debug("Override config for GroupBy query %s - %s", query.getId(), newConfig);
    return newConfig;
  }

  @Override
  public String toString()
  {
    return "GroupByQueryConfig{" +
           "singleThreaded=" + singleThreaded +
           ", bufferGrouperMaxSize=" + bufferGrouperMaxSize +
           ", bufferGrouperMaxLoadFactor=" + bufferGrouperMaxLoadFactor +
           ", bufferGrouperInitialBuckets=" + bufferGrouperInitialBuckets +
           ", maxMergingDictionarySize=" + maxMergingDictionarySize +
           ", maxOnDiskStorage=" + maxOnDiskStorage.getBytes() +
           ", minSpillFileSize=" + minSpillFileSize.getBytes() +
           ", defaultOnDiskStorage=" + getDefaultOnDiskStorage().getBytes() + // use the getter because of special behavior for mirroring maxOnDiskStorage if defaultOnDiskStorage not explicitly set.
           ", forcePushDownLimit=" + forcePushDownLimit +
           ", forceHashAggregation=" + forceHashAggregation +
           ", enableFilterDictionaryCompaction=" + enableFilterDictionaryCompaction +
           ", intermediateCombineDegree=" + intermediateCombineDegree +
           ", numParallelCombineThreads=" + numParallelCombineThreads +
           ", vectorize=" + vectorize +
           ", forcePushDownNestedQuery=" + forcePushDownNestedQuery +
           ", enableMultiValueUnnesting=" + enableMultiValueUnnesting +
           ", mergeThreadLocal=" + mergeThreadLocal +
           ", deferExpressionDimensions=" + deferExpressionDimensions +
           '}';
  }
}
