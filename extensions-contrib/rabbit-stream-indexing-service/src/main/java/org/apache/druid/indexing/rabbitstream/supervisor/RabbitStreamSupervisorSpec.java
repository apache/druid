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

package org.apache.druid.indexing.rabbitstream.supervisor;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.supervisor.Supervisor;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManagerConfig;
import org.apache.druid.indexing.rabbitstream.RabbitStreamIndexTaskClientFactory;
import org.apache.druid.indexing.seekablestream.supervisor.BoundedStreamConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorSpec;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.metrics.DruidMonitorSchedulerConfig;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.indexing.DataSchema;

import javax.annotation.Nullable;
import java.util.Map;

public class RabbitStreamSupervisorSpec extends SeekableStreamSupervisorSpec
{
  private static final String TASK_TYPE = "rabbit";

  @JsonCreator
  public RabbitStreamSupervisorSpec(
      @JsonProperty("id") @Nullable String id,
      @JsonProperty("spec") @Nullable RabbitStreamSupervisorIngestionSpec ingestionSchema,
      @JsonProperty("dataSchema") @Nullable DataSchema dataSchema,
      @JsonProperty("tuningConfig") @Nullable RabbitStreamSupervisorTuningConfig tuningConfig,
      @JsonProperty("ioConfig") @Nullable RabbitStreamSupervisorIOConfig ioConfig,
      @JsonProperty("context") Map<String, Object> context,
      @JsonProperty("suspended") Boolean suspended,
      @JacksonInject TaskStorage taskStorage,
      @JacksonInject TaskMaster taskMaster,
      @JacksonInject IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator,
      @JacksonInject RabbitStreamIndexTaskClientFactory rabbitStreamIndexTaskClientFactory,
      @JacksonInject @Json JsonMapper mapper,
      @JacksonInject ServiceEmitter emitter,
      @JacksonInject DruidMonitorSchedulerConfig monitorSchedulerConfig,
      @JacksonInject RowIngestionMetersFactory rowIngestionMetersFactory,
      @JacksonInject SupervisorStateManagerConfig supervisorStateManagerConfig)
  {
    super(
        id,
        ingestionSchema != null
            ? ingestionSchema
            : new RabbitStreamSupervisorIngestionSpec(
                dataSchema,
                ioConfig,
                tuningConfig != null
                    ? tuningConfig
                    : RabbitStreamSupervisorTuningConfig.defaultConfig()),
        context,
        suspended,
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        rabbitStreamIndexTaskClientFactory,
        mapper,
        emitter,
        monitorSchedulerConfig,
        rowIngestionMetersFactory,
        supervisorStateManagerConfig);
  }

  @Override
  public String getType()
  {
    return TASK_TYPE;
  }

  @Override
  public String getSource()
  {
    return getSpec().getIOConfig() != null ? getSpec().getIOConfig().getStream() : null;
  }

  @Override
  public Supervisor createSupervisor()
  {
    return new RabbitStreamSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        (RabbitStreamIndexTaskClientFactory) indexTaskClientFactory,
        mapper,
        this,
        rowIngestionMetersFactory);
  }

  @Override
  @Deprecated(since = "0.17.0", forRemoval = true)
  @JsonProperty
  @SuppressWarnings("removal") // kept for typed top-level JSON (preserves "type"); remove with the base getter
  public RabbitStreamSupervisorTuningConfig getTuningConfig()
  {
    return getSpec().getTuningConfig();
  }

  @Override
  @Deprecated(since = "0.17.0", forRemoval = true)
  @JsonProperty
  @SuppressWarnings("removal") // kept for typed top-level JSON (preserves "type"); remove with the base getter
  public RabbitStreamSupervisorIOConfig getIoConfig()
  {
    return getSpec().getIOConfig();
  }

  @Override
  @JsonProperty
  public RabbitStreamSupervisorIngestionSpec getSpec()
  {
    return (RabbitStreamSupervisorIngestionSpec) super.getSpec();
  }

  @Override
  protected RabbitStreamSupervisorSpec toggleSuspend(boolean suspend)
  {
    return new RabbitStreamSupervisorSpec(
        getId(),
        getSpec(),
        getSpec().getDataSchema(),
        getSpec().getTuningConfig(),
        getSpec().getIOConfig(),
        getContext(),
        suspend,
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        (RabbitStreamIndexTaskClientFactory) indexTaskClientFactory,
        mapper,
        emitter,
        monitorSchedulerConfig,
        rowIngestionMetersFactory,
        supervisorStateManagerConfig);
  }

  @Override
  public RabbitStreamSupervisorSpec createBackfillSpec(
      String backfillId,
      BoundedStreamConfig boundedStreamConfig,
      @Nullable Integer taskCount
  )
  {
    RabbitStreamSupervisorIOConfig ioConfig = getSpec().getIOConfig();
    RabbitStreamSupervisorIOConfig backfillIoConfig = new RabbitStreamSupervisorIOConfig(
        ioConfig.getStream(),
        ioConfig.getUri(),
        ioConfig.getInputFormat(),
        ioConfig.getReplicas(),
        taskCount != null ? taskCount : ioConfig.getTaskCount(),
        ioConfig.getTaskDuration().toPeriod(),
        ioConfig.getConsumerProperties(),
        ioConfig.getAutoScalerConfig(),
        ioConfig.getPollTimeout(),
        ioConfig.getStartDelay().toPeriod(),
        ioConfig.getPeriod().toPeriod(),
        ioConfig.getCompletionTimeout().toPeriod(),
        ioConfig.isUseEarliestSequenceNumber(),
        ioConfig.getLateMessageRejectionPeriod().isPresent() ? ioConfig.getLateMessageRejectionPeriod().get().toPeriod() : null,
        ioConfig.getEarlyMessageRejectionPeriod().isPresent() ? ioConfig.getEarlyMessageRejectionPeriod().get().toPeriod() : null,
        ioConfig.getLateMessageRejectionStartDateTime().isPresent() ? ioConfig.getLateMessageRejectionStartDateTime().get() : null,
        ioConfig.getStopTaskCount(),
        ioConfig.getServerPriorityToReplicas(),
        boundedStreamConfig
    );
    return new RabbitStreamSupervisorSpec(
        backfillId,
        null,
        getSpec().getDataSchema(),
        getSpec().getTuningConfig(),
        backfillIoConfig,
        getContext(),
        isSuspended(),
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        (RabbitStreamIndexTaskClientFactory) indexTaskClientFactory,
        mapper,
        emitter,
        monitorSchedulerConfig,
        rowIngestionMetersFactory,
        supervisorStateManagerConfig
    );
  }

  @Override
  public String toString()
  {
    return "RabbitStreamSupervisorSpec{" +
        "dataSchema=" + getSpec().getDataSchema() +
        ", tuningConfig=" + getSpec().getTuningConfig() +
        ", ioConfig=" + getSpec().getIOConfig() +
        ", context=" + getContext() +
        ", suspend=" + isSuspended() +
        '}';
  }

  @Override
  public Builder toBuilder()
  {
    return new Builder().copyFrom(this);
  }

  public static class Builder extends SeekableStreamSupervisorSpec.Builder<Builder>
  {
    @Override
    protected Builder self()
    {
      return this;
    }

    @Override
    public RabbitStreamSupervisorSpec build()
    {
      return new RabbitStreamSupervisorSpec(
          id,
          null,
          dataSchema,
          (RabbitStreamSupervisorTuningConfig) tuningConfig,
          (RabbitStreamSupervisorIOConfig) ioConfig,
          context,
          suspended,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null
      );
    }
  }
}
