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

package org.apache.druid.indexing.kafka;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.guice.PeonProcessingModule;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.common.actions.TaskActionClient;
import org.apache.druid.indexing.common.actions.TaskLocks;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.indexing.common.task.AbstractTask;
import org.apache.druid.indexing.common.task.PendingSegmentAllocatingTask;
import org.apache.druid.indexing.common.task.TaskResource;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.NoopQueryRunner;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryRunner;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.realtime.appenderator.Appenderator;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.ResourceAction;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class ShareGroupIndexTask extends AbstractTask implements PendingSegmentAllocatingTask
{
  private static final Logger log = new Logger(ShareGroupIndexTask.class);
  private static final String TYPE = "index_kafka_share_group";

  public static final Set<ResourceAction> INPUT_SOURCE_RESOURCES = Set.of(
      AuthorizationUtils.createExternalResourceReadAction(KafkaIndexTaskModule.SCHEME)
  );

  private final DataSchema dataSchema;
  private final KafkaIndexTaskTuningConfig tuningConfig;
  private final ShareGroupIndexTaskIOConfig ioConfig;
  private final ObjectMapper configMapper;

  private final AtomicBoolean stopRequested = new AtomicBoolean(false);
  private final AtomicReference<ShareGroupIndexTaskRunner> activeRunner = new AtomicReference<>();
  // Kept after the run so late queries report missing segments instead of returning no rows.
  private final AtomicReference<Appenderator> appenderator = new AtomicReference<>();

  @JsonCreator
  public ShareGroupIndexTask(
      @JsonProperty("id") @Nullable String id,
      @JsonProperty("resource") @Nullable TaskResource taskResource,
      @JsonProperty("dataSchema") DataSchema dataSchema,
      @JsonProperty("tuningConfig") KafkaIndexTaskTuningConfig tuningConfig,
      @JsonProperty("ioConfig") ShareGroupIndexTaskIOConfig ioConfig,
      @JsonProperty("context") @Nullable Map<String, Object> context,
      @JacksonInject ObjectMapper configMapper
  )
  {
    super(
        getOrMakeId(id, TYPE, dataSchema.getDataSource()),
        null,
        taskResource,
        dataSchema.getDataSource(),
        addConcurrentLocksContext(context),
        IngestionMode.APPEND
    );
    if (TaskLocks.determineLockTypeForAppend(getContext()) != TaskLockType.APPEND
        || !Boolean.TRUE.equals(getContextValue(Tasks.FORCE_TIME_CHUNK_LOCK_KEY, Tasks.DEFAULT_FORCE_TIME_CHUNK_LOCK))) {
      throw InvalidInput.exception("Kafka share-group tasks require time-chunk APPEND locks");
    }
    if (tuningConfig.getMaxRowsPerSegment() != PartitionsSpec.DEFAULT_MAX_ROWS_PER_SEGMENT) {
      throw InvalidInput.exception(
          "Kafka share-group tasks require the default maxRowsPerSegment [%d]",
          PartitionsSpec.DEFAULT_MAX_ROWS_PER_SEGMENT
      );
    }
    if (!PartitionsSpec.isEffectivelyNull(tuningConfig.getMaxTotalRows())) {
      throw InvalidInput.exception("Remove maxTotalRows from tuningConfig for Kafka share-group tasks");
    }
    this.dataSchema = dataSchema;
    this.tuningConfig = tuningConfig;
    this.ioConfig = ioConfig;
    this.configMapper = configMapper;
  }

  @Override
  public String getType()
  {
    return TYPE;
  }

  @Override
  public boolean isReady(TaskActionClient taskActionClient)
  {
    return true;
  }

  @Nonnull
  @JsonIgnore
  @Override
  public Set<ResourceAction> getInputSourceResources()
  {
    return INPUT_SOURCE_RESOURCES;
  }

  @Override
  public TaskStatus runTask(TaskToolbox toolbox) throws Exception
  {
    final ShareGroupIndexTaskRunner runner = new ShareGroupIndexTaskRunner(this, toolbox);
    activeRunner.set(runner);
    try {
      return runner.run();
    }
    finally {
      activeRunner.set(null);
    }
  }

  @Override
  public void stopGracefully(TaskConfig taskConfig)
  {
    log.info("Graceful stop requested for task[%s].", getId());
    stopRequested.set(true);
    final ShareGroupIndexTaskRunner runner = activeRunner.get();
    if (runner != null) {
      runner.requestWakeup();
    }
  }

  @Override
  public <T> QueryRunner<T> getQueryRunner(Query<T> query)
  {
    final Appenderator current = appenderator.get();
    if (current == null) {
      return new NoopQueryRunner<>();
    }
    return (queryPlus, responseContext) -> queryPlus.run(current, responseContext);
  }

  @Override
  public PeonProcessingModule.Config getPeonProcessingModuleConfig()
  {
    return new PeonProcessingModule.Config()
        .withProcessingBuffers()
        .withProcessingThreads()
        .withMergeBuffers();
  }

  @JsonProperty
  public DataSchema getDataSchema()
  {
    return dataSchema;
  }

  @JsonProperty
  public KafkaIndexTaskTuningConfig getTuningConfig()
  {
    return tuningConfig;
  }

  @JsonProperty("ioConfig")
  public ShareGroupIndexTaskIOConfig getIOConfig()
  {
    return ioConfig;
  }

  @Override
  public String getTaskAllocatorId()
  {
    return getTaskResource().getAvailabilityGroup();
  }

  @Override
  public int getDefaultPriority()
  {
    return Tasks.DEFAULT_REALTIME_TASK_PRIORITY;
  }

  boolean isStopRequested()
  {
    return stopRequested.get();
  }

  ObjectMapper getConfigMapper()
  {
    return configMapper;
  }

  void setAppenderator(Appenderator appenderator)
  {
    this.appenderator.set(appenderator);
  }

  private static Map<String, Object> addConcurrentLocksContext(@Nullable Map<String, Object> context)
  {
    final Map<String, Object> merged = new HashMap<>();
    if (context != null) {
      merged.putAll(context);
    }
    merged.putIfAbsent(Tasks.USE_CONCURRENT_LOCKS, true);
    return merged;
  }
}
