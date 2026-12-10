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

package org.apache.druid.msq.indexing;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import org.apache.druid.client.indexing.IndexingService;
import org.apache.druid.frame.FrameType;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.common.actions.TaskActionClient;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.msq.exec.Controller;
import org.apache.druid.msq.exec.ControllerContext;
import org.apache.druid.msq.exec.ControllerMemoryParameters;
import org.apache.druid.msq.exec.MSQMetrics;
import org.apache.druid.msq.exec.MemoryIntrospector;
import org.apache.druid.msq.exec.SegmentSource;
import org.apache.druid.msq.exec.WorkerClient;
import org.apache.druid.msq.exec.WorkerFailureListener;
import org.apache.druid.msq.exec.WorkerManager;
import org.apache.druid.msq.guice.MultiStageQuery;
import org.apache.druid.msq.indexing.MSQWorkerTaskLauncher.MSQWorkerTaskLauncherConfig;
import org.apache.druid.msq.indexing.client.ControllerChatHandler;
import org.apache.druid.msq.indexing.client.IndexerWorkerClient;
import org.apache.druid.msq.indexing.destination.MSQDestination;
import org.apache.druid.msq.indexing.error.MSQException;
import org.apache.druid.msq.indexing.error.UnknownFault;
import org.apache.druid.msq.input.InputSpecSlicerProvider;
import org.apache.druid.msq.kernel.WorkOrder;
import org.apache.druid.msq.kernel.controller.ControllerQueryKernelConfig;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.msq.util.MultiStageQueryContext;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.rpc.ServiceClientFactory;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.realtime.ChatHandler;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.lookup.cache.LookupLoadingSpec;
import org.apache.druid.storage.StorageConnector;
import org.apache.druid.storage.StorageConnectorProvider;

import java.io.File;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Implementation for {@link ControllerContext} required to run multi-stage queries as indexing tasks.
 */
public class IndexerControllerContext implements ControllerContext
{
  public static final int DEFAULT_MAX_CONCURRENT_STAGES = 1;
  public static final SegmentSource DEFAULT_SEGMENT_SOURCE = SegmentSource.NONE;

  private static final Logger log = new Logger(IndexerControllerContext.class);

  /**
   * Worker context keys that worker tasks require in their task context.
   */
  private static final Set<String> WORKER_TASK_CONTEXT_KEYS = ImmutableSet.of(
      QueryContextParameters.DURABLE_SHUFFLE_STORAGE.getName(),
      QueryContextParameters.MAX_PARSE_EXCEPTIONS.getName(),
      QueryContextParameters.IS_REINDEX.getName(),
      QueryContextParameters.MAX_CONCURRENT_STAGES.getName(),
      QueryContextParameters.ROW_BASED_FRAME_TYPE.getName(),
      QueryContextParameters.REMOVE_NULL_BYTES.getName(),
      QueryContextParameters.INCLUDE_ALL_COUNTERS.getName(),
      QueryContextParameters.MAX_FRAME_SIZE.getName(),
      QueryContextParameters.SELECT_DESTINATION.getName(),
      QueryContextParameters.LIVE_REPORT_COUNTERS.getName(),
      QueryContextParameters.MAX_THREADS.getName(),
      QueryContextParameters.VIRTUAL_STORAGE_PARTIAL_DOWNLOADS_ENABLED.getName(),
      QueryContextParameters.STORE_EMPTY_COLUMNS.getName(),
      QueryContextParameters.BUILD_V10.getName(),
      QueryContextParameters.QUERY_ID.getName(),
      QueryContextParameters.SQL_QUERY_ID.getName(),
      QueryContextParameters.DEBUG.getName()
  );

  private final MSQControllerTask task;
  private final TaskLockType taskLockType;
  private final String taskDataSource;
  private final QueryContext taskQuerySpecContext;
  private final Map<String, Object> taskContext;
  private final TaskToolbox toolbox;
  private final Injector injector;
  private final ServiceClientFactory clientFactory;
  private final OverlordClient overlordClient;
  private final MemoryIntrospector memoryIntrospector;
  private final List<InputSpecSlicerProvider> inputSpecSlicerProviders;

  public IndexerControllerContext(
      final MSQControllerTask task,
      final TaskToolbox toolbox,
      final Injector injector,
      final ServiceClientFactory clientFactory,
      final OverlordClient overlordClient
  )
  {
    this.task = task;
    this.taskLockType = task.getTaskLockType();
    this.taskDataSource = task.getDataSource();
    this.taskQuerySpecContext = task.getQuerySpec().getContext();
    this.taskContext = task.getContext();
    this.toolbox = toolbox;
    this.clientFactory = clientFactory;
    this.overlordClient = overlordClient;
    this.memoryIntrospector = injector.getInstance(MemoryIntrospector.class);
    final StorageConnectorProvider storageConnectorProvider = injector.getInstance(Key.get(StorageConnectorProvider.class, MultiStageQuery.class));
    final StorageConnector storageConnector = storageConnectorProvider.createStorageConnector(toolbox.getIndexingTmpDir());
    final Set<InputSpecSlicerProvider> inputSpecSlicerProviders =
        injector.getInstance(Key.get(new TypeLiteral<>() {}, IndexingService.class));
    this.inputSpecSlicerProviders = List.copyOf(inputSpecSlicerProviders);
    this.injector = injector.createChildInjector(
        binder -> binder.bind(Key.get(StorageConnector.class, MultiStageQuery.class))
                        .toInstance(storageConnector));
  }

  @Override
  public String queryId()
  {
    return task.getId();
  }

  @Override
  public ControllerQueryKernelConfig queryKernelConfig(final MSQSpec querySpec)
  {
    final ControllerMemoryParameters memoryParameters =
        ControllerMemoryParameters.createProductionInstance(
            memoryIntrospector,
            querySpec.getTuningConfig().getMaxNumWorkers(),
            MultiStageQueryContext.getFrameSize(querySpec.getContext())
        );

    final ControllerQueryKernelConfig config = makeQueryKernelConfig(querySpec, memoryParameters);

    log.debug(
        "Query[%s] using %s[%s], %s[%s], %s[%s].",
        queryId(),
        QueryContextParameters.DURABLE_SHUFFLE_STORAGE,
        config.isDurableStorage(),
        QueryContextParameters.FAULT_TOLERANCE,
        config.isFaultTolerant(),
        QueryContextParameters.MAX_CONCURRENT_STAGES,
        config.getMaxConcurrentStages()
    );

    return config;
  }

  @Override
  public ServiceMetricEvent.Builder makeMetricBuilder()
  {
    final ServiceMetricEvent.Builder metricBuilder = task.getMetricBuilder();
    MSQMetrics.setQueryDimensions(metricBuilder, taskQuerySpecContext, MSQTaskSqlEngine.NAME);
    return metricBuilder;
  }

  @Override
  public void emitMetric(ServiceMetricEvent.Builder metricBuilder)
  {
    toolbox.getEmitter().emit(metricBuilder);
  }

  @Override
  public QueryMetrics<?> makeQueryMetrics(final Query<?> query)
  {
    return MSQMetrics.makeQueryMetrics(injector, query, MSQTaskSqlEngine.NAME);
  }

  @Override
  public void emitQueryMetrics(final QueryMetrics<?> queryMetrics)
  {
    MSQMetrics.emitQueryMetrics(
        queryMetrics,
        toolbox.getEmitter(),
        MSQTaskSqlEngine.NAME,
        task.getMetricBuilder().getDimensions()
    );
  }

  @Override
  public ObjectMapper jsonMapper()
  {
    return toolbox.getJsonMapper();
  }

  @Override
  public Injector injector()
  {
    return injector;
  }

  @Override
  public DruidNode selfNode()
  {
    return injector.getInstance(Key.get(DruidNode.class, Self.class));
  }

  @Override
  public List<InputSpecSlicerProvider> inputSpecSlicerProviders()
  {
    return inputSpecSlicerProviders;
  }

  @Override
  public TaskActionClient taskActionClient()
  {
    return toolbox.getTaskActionClient();
  }

  @Override
  public TaskLockType taskLockType()
  {
    return taskLockType;
  }

  @Override
  public WorkerClient newWorkerClient()
  {
    return new IndexerWorkerClient(clientFactory, overlordClient, jsonMapper());
  }

  @Override
  public void registerController(Controller controller, final Closer closer)
  {
    ChatHandler chatHandler = new ControllerChatHandler(
        controller,
        taskDataSource,
        toolbox.getAuthorizerMapper()
    );
    toolbox.getChatHandlerProvider().register(controller.queryId(), chatHandler);
    closer.register(() -> toolbox.getChatHandlerProvider().unregister(controller.queryId()));
  }

  @Override
  public WorkerManager newWorkerManager(
      final String queryId,
      final MSQSpec querySpec,
      final ControllerQueryKernelConfig queryKernelConfig,
      final WorkerFailureListener workerFailureListener
  )
  {
    return new MSQWorkerTaskLauncher(
        queryId,
        taskDataSource,
        overlordClient,
        workerFailureListener,
        makeTaskContext(querySpec, queryKernelConfig, taskContext),
        // 10 minutes +- 2 minutes jitter
        TimeUnit.SECONDS.toMillis(600 + ThreadLocalRandom.current().nextInt(-4, 5) * 30L),
        task.getQuerySpec().getTuningConfig().getMaxNumWorkers(),
        new MSQWorkerTaskLauncherConfig()
    );
  }

  @Override
  public File taskTempDir()
  {
    return toolbox.getIndexingTmpDir();
  }

  @Override
  public int maxNonLeafWorkerCount()
  {
    return task.getQuerySpec().getTuningConfig().getMaxNumWorkers();
  }

  @Override
  public int targetPartitionsPerWorker()
  {
    // Assume tasks are symmetric: workers have the same number of processors available as a controller.
    // Create one partition per processor per worker, for maximum parallelism.
    return MultiStageQueryContext.getTargetPartitionsPerWorkerWithDefault(
        taskQuerySpecContext,
        memoryIntrospector.numProcessingThreads()
    );
  }

  @Override
  public boolean isDebug()
  {
    return taskQuerySpecContext.isDebug();
  }

  /**
   * Helper method for {@link #queryKernelConfig(MSQSpec)}. Also used in tests.
   */
  public static ControllerQueryKernelConfig makeQueryKernelConfig(
      final MSQSpec querySpec,
      final ControllerMemoryParameters memoryParameters
  )
  {
    final QueryContext queryContext = querySpec.getContext();
    final int maxConcurrentStages =
        MultiStageQueryContext.getMaxConcurrentStagesWithDefault(queryContext, DEFAULT_MAX_CONCURRENT_STAGES);
    final boolean isFaultToleranceEnabled = MultiStageQueryContext.isFaultToleranceEnabled(queryContext);
    final boolean isDurableStorageEnabled;

    if (isFaultToleranceEnabled) {
      if (!queryContext.has(QueryContextParameters.DURABLE_SHUFFLE_STORAGE)) {
        // if context key not set, enable durableStorage automatically.
        isDurableStorageEnabled = true;
      } else {
        // if context key is set, and durableStorage is turned on.
        if (MultiStageQueryContext.isDurableStorageEnabled(queryContext)) {
          isDurableStorageEnabled = true;
        } else {
          throw new MSQException(
              UnknownFault.forMessage(
                  StringUtils.format(
                      "Context param[%s] cannot be explicitly set to false when context param[%s] is"
                      + " set to true. Either remove the context param[%s] or explicitly set it to true.",
                      QueryContextParameters.DURABLE_SHUFFLE_STORAGE,
                      QueryContextParameters.FAULT_TOLERANCE,
                      QueryContextParameters.DURABLE_SHUFFLE_STORAGE
                  )
              )
          );
        }
      }
    } else {
      isDurableStorageEnabled = MultiStageQueryContext.isDurableStorageEnabled(queryContext);
    }

    return ControllerQueryKernelConfig
        .builder()
        .pipeline(maxConcurrentStages > 1)
        .durableStorage(isDurableStorageEnabled)
        .faultTolerance(isFaultToleranceEnabled)
        .destination(querySpec.getDestination())
        .maxConcurrentStages(maxConcurrentStages)
        .maxRetainedPartitionSketchBytes(memoryParameters.getPartitionStatisticsMaxRetainedBytes())
        .workerContextMap(makeWorkerContextMap(querySpec, isDurableStorageEnabled, maxConcurrentStages))
        .build();
  }

  /**
   * Helper method for {@link #makeQueryKernelConfig} and {@link #makeTaskContext}. Makes the worker context map,
   * i.e., the map that will become {@link WorkOrder#getWorkerContext()}.
   */
  public static Map<String, Object> makeWorkerContextMap(
      final MSQSpec querySpec,
      final boolean durableStorageEnabled,
      final int maxConcurrentStages
  )
  {
    final QueryContext queryContext = querySpec.getContext();
    final long maxParseExceptions = MultiStageQueryContext.getMaxParseExceptions(queryContext);
    final FrameType rowBasedFrameType = MultiStageQueryContext.getRowBasedFrameType(queryContext);
    final boolean removeNullBytes = MultiStageQueryContext.removeNullBytes(queryContext);
    final boolean includeAllCounters = MultiStageQueryContext.getIncludeAllCounters(queryContext);
    final boolean isReindex = MultiStageQueryContext.isReindex(queryContext);
    final int frameSize = MultiStageQueryContext.getFrameSize(queryContext);

    // Worker context is based on overall query context.
    final Map<String, Object> workerContextMap = new LinkedHashMap<>();
    for (Map.Entry<String, Object> entry : querySpec.getContext().asMap().entrySet()) {
      if (entry.getValue() != null) {
        workerContextMap.put(entry.getKey(), entry.getValue());
      }
    }

    // Override certain items to ensure they are the same across all workers; just in case workers have a different
    // default from the controller.
    QueryContextParameters.DURABLE_SHUFFLE_STORAGE.set(workerContextMap, durableStorageEnabled);
    QueryContextParameters.MAX_PARSE_EXCEPTIONS.set(workerContextMap, maxParseExceptions);
    QueryContextParameters.IS_REINDEX.set(workerContextMap, isReindex);
    QueryContextParameters.MAX_CONCURRENT_STAGES.set(workerContextMap, maxConcurrentStages);
    QueryContextParameters.ROW_BASED_FRAME_TYPE.set(workerContextMap, (int) rowBasedFrameType.version());
    QueryContextParameters.REMOVE_NULL_BYTES.set(workerContextMap, removeNullBytes);
    QueryContextParameters.INCLUDE_ALL_COUNTERS.set(workerContextMap, includeAllCounters);
    QueryContextParameters.MAX_FRAME_SIZE.set(workerContextMap, frameSize);

    if (querySpec.getId() != null) {
      QueryContextParameters.QUERY_ID.set(workerContextMap, querySpec.getId());
    }

    MSQDestination destination = querySpec.getDestination();
    if (destination.toSelectDestination() != null) {
      QueryContextParameters.SELECT_DESTINATION.set(
          workerContextMap,
          destination.toSelectDestination().getName()
      );
    }

    return workerContextMap;
  }

  /**
   * Helper method for {@link ControllerContext#newWorkerManager}, split out to be used in tests.
   *
   * @param querySpec MSQ query spec; used for
   */
  public static Map<String, Object> makeTaskContext(
      final MSQSpec querySpec,
      final ControllerQueryKernelConfig queryKernelConfig,
      final Map<String, Object> controllerTaskContext
  )
  {
    final Map<String, Object> workerContextMap = makeWorkerContextMap(
        querySpec,
        queryKernelConfig.isDurableStorage(),
        queryKernelConfig.getMaxConcurrentStages()
    );

    // Forward only the worker context keys that the task requires.
    final Map<String, Object> taskContext = new HashMap<>();
    for (String key : WORKER_TASK_CONTEXT_KEYS) {
      final Object value = workerContextMap.get(key);
      if (value != null) {
        taskContext.put(key, value);
      }
    }

    // Put the lookup loading info in the task context to facilitate selective loading of lookups.
    if (controllerTaskContext.get(LookupLoadingSpec.CTX_LOOKUP_LOADING_MODE) != null) {
      taskContext.put(
          LookupLoadingSpec.CTX_LOOKUP_LOADING_MODE,
          controllerTaskContext.get(LookupLoadingSpec.CTX_LOOKUP_LOADING_MODE)
      );
    }
    if (controllerTaskContext.get(LookupLoadingSpec.CTX_LOOKUPS_TO_LOAD) != null) {
      taskContext.put(
          LookupLoadingSpec.CTX_LOOKUPS_TO_LOAD,
          controllerTaskContext.get(LookupLoadingSpec.CTX_LOOKUPS_TO_LOAD)
      );
    }

    // propagate the controller's tags to the worker task for enhanced metrics reporting
    @SuppressWarnings("unchecked")
    Map<String, Object> tags = (Map<String, Object>) controllerTaskContext.get(DruidMetrics.TAGS);
    if (tags != null) {
      taskContext.put(DruidMetrics.TAGS, tags);
    }

    // Propagate the controller's Kubernetes pod settings so that workers run on the same pod template and image.
    if (controllerTaskContext.get(Tasks.POD_TEMPLATE_SELECTION_KEY) != null) {
      taskContext.put(
          Tasks.POD_TEMPLATE_SELECTION_KEY,
          controllerTaskContext.get(Tasks.POD_TEMPLATE_SELECTION_KEY)
      );
    }
    if (controllerTaskContext.get(Tasks.MIN_POD_IMAGE_TAG_KEY) != null) {
      taskContext.put(
          Tasks.MIN_POD_IMAGE_TAG_KEY,
          controllerTaskContext.get(Tasks.MIN_POD_IMAGE_TAG_KEY)
      );
    }

    return ImmutableMap.copyOf(taskContext);
  }
}
