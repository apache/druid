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

package org.apache.druid.indexing.kinesis.supervisor;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.inject.name.Named;
import org.apache.druid.common.aws.AWSCredentialsConfig;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.indexing.kinesis.KinesisIndexTask;
import org.apache.druid.indexing.kinesis.KinesisIndexTaskClientFactory;
import org.apache.druid.indexing.kinesis.KinesisIndexingServiceModule;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.supervisor.Supervisor;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManagerConfig;
import org.apache.druid.indexing.seekablestream.supervisor.BoundedStreamConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorSpec;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.metrics.DruidMonitorSchedulerConfig;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.server.security.ResourceAction;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Map;
import java.util.Set;

public class KinesisSupervisorSpec extends SeekableStreamSupervisorSpec
{
  static final String SUPERVISOR_TYPE = "kinesis";
  private final AWSCredentialsConfig awsCredentialsConfig;

  @JsonCreator
  public KinesisSupervisorSpec(
      @JsonProperty("id") @Nullable String id,
      @JsonProperty("spec") @Nullable KinesisSupervisorIngestionSpec ingestionSchema,
      @JsonProperty("dataSchema") @Nullable DataSchema dataSchema,
      @JsonProperty("tuningConfig") @Nullable KinesisSupervisorTuningConfig tuningConfig,
      @JsonProperty("ioConfig") @Nullable KinesisSupervisorIOConfig ioConfig,
      @JsonProperty("context") Map<String, Object> context,
      @JsonProperty("suspended") Boolean suspended,
      @JacksonInject TaskStorage taskStorage,
      @JacksonInject TaskMaster taskMaster,
      @JacksonInject IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator,
      @JacksonInject KinesisIndexTaskClientFactory kinesisIndexTaskClientFactory,
      @JacksonInject @Json JsonMapper mapper,
      @JacksonInject ServiceEmitter emitter,
      @JacksonInject DruidMonitorSchedulerConfig monitorSchedulerConfig,
      @JacksonInject RowIngestionMetersFactory rowIngestionMetersFactory,
      @JacksonInject @Named(KinesisIndexingServiceModule.AWS_SCOPE) AWSCredentialsConfig awsCredentialsConfig,
      @JacksonInject SupervisorStateManagerConfig supervisorStateManagerConfig
  )
  {
    super(
        id,
        ingestionSchema != null
        ? ingestionSchema
        : new KinesisSupervisorIngestionSpec(
            dataSchema,
            ioConfig,
            tuningConfig != null
            ? tuningConfig
            : KinesisSupervisorTuningConfig.defaultConfig()
        ),
        context,
        suspended,
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        kinesisIndexTaskClientFactory,
        mapper,
        emitter,
        monitorSchedulerConfig,
        rowIngestionMetersFactory,
        supervisorStateManagerConfig
    );
    this.awsCredentialsConfig = awsCredentialsConfig;
  }


  @Override
  public Supervisor createSupervisor()
  {
    return new KinesisSupervisor(
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        (KinesisIndexTaskClientFactory) indexTaskClientFactory,
        mapper,
        this,
        rowIngestionMetersFactory,
        awsCredentialsConfig
    );
  }

  @Override
  public String getType()
  {
    return SUPERVISOR_TYPE;
  }

  @Nonnull
  @JsonIgnore
  @Override
  public Set<ResourceAction> getInputSourceResources()
  {
    return KinesisIndexTask.INPUT_SOURCE_RESOURCES;
  }

  @Override
  public String getSource()
  {
    return getSpec().getIOConfig() != null ? getSpec().getIOConfig().getStream() : null;
  }

  @Override
  public String toString()
  {
    return "KinesisSupervisorSpec{" +
           "dataSchema=" + getSpec().getDataSchema() +
           ", tuningConfig=" + getSpec().getTuningConfig() +
           ", ioConfig=" + getSpec().getIOConfig() +
           ", suspended=" + isSuspended() +
           ", context=" + getContext() +
           '}';
  }

  @Override
  @Deprecated(since = "0.17.0", forRemoval = true)
  @JsonProperty
  @SuppressWarnings("removal") // kept for typed top-level JSON (preserves "type"); remove with the base getter
  public KinesisSupervisorTuningConfig getTuningConfig()
  {
    return getSpec().getTuningConfig();
  }

  @Override
  @Deprecated(since = "0.17.0", forRemoval = true)
  @JsonProperty
  @SuppressWarnings("removal") // kept for typed top-level JSON (preserves "type"); remove with the base getter
  public KinesisSupervisorIOConfig getIoConfig()
  {
    return getSpec().getIOConfig();
  }

  @Override
  @JsonProperty
  public KinesisSupervisorIngestionSpec getSpec()
  {
    return (KinesisSupervisorIngestionSpec) super.getSpec();
  }

  @Override
  public Builder toBuilder()
  {
    return new Builder().awsCredentialsConfig(awsCredentialsConfig).copyFrom(this);
  }

  public static class Builder extends SeekableStreamSupervisorSpec.Builder<Builder>
  {
    private AWSCredentialsConfig awsCredentialsConfig;

    public Builder awsCredentialsConfig(AWSCredentialsConfig awsCredentialsConfig)
    {
      this.awsCredentialsConfig = awsCredentialsConfig;
      return this;
    }

    @Override
    protected Builder self()
    {
      return this;
    }

    @Override
    public KinesisSupervisorSpec build()
    {
      return new KinesisSupervisorSpec(
          id,
          null,
          dataSchema,
          (KinesisSupervisorTuningConfig) tuningConfig,
          (KinesisSupervisorIOConfig) ioConfig,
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
          awsCredentialsConfig,
          null
      );
    }
  }

  @Override
  protected KinesisSupervisorSpec toggleSuspend(boolean suspend)
  {
    return new KinesisSupervisorSpec(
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
        (KinesisIndexTaskClientFactory) indexTaskClientFactory,
        mapper,
        emitter,
        monitorSchedulerConfig,
        rowIngestionMetersFactory,
        awsCredentialsConfig,
        supervisorStateManagerConfig
    );
  }

  @Override
  public KinesisSupervisorSpec createBackfillSpec(
      String backfillId,
      BoundedStreamConfig boundedStreamConfig,
      @Nullable Integer taskCount
  )
  {
    KinesisSupervisorIOConfig ioConfig = getSpec().getIOConfig();
    KinesisSupervisorIOConfig backfillIoConfig = new KinesisSupervisorIOConfig(
        ioConfig.getStream(),
        ioConfig.getInputFormat(),
        ioConfig.getEndpoint(),
        null,
        ioConfig.getReplicas(),
        taskCount != null ? taskCount : ioConfig.getTaskCount(),
        ioConfig.getTaskDuration().toPeriod(),
        ioConfig.getStartDelay().toPeriod(),
        ioConfig.getPeriod().toPeriod(),
        ioConfig.isUseEarliestSequenceNumber(),
        ioConfig.getCompletionTimeout().toPeriod(),
        ioConfig.getLateMessageRejectionPeriod().isPresent() ? ioConfig.getLateMessageRejectionPeriod().get().toPeriod() : null,
        ioConfig.getEarlyMessageRejectionPeriod().isPresent() ? ioConfig.getEarlyMessageRejectionPeriod().get().toPeriod() : null,
        ioConfig.getLateMessageRejectionStartDateTime().isPresent() ? ioConfig.getLateMessageRejectionStartDateTime().get() : null,
        ioConfig.getRecordsPerFetch(),
        ioConfig.getFetchDelayMillis(),
        ioConfig.getAwsAssumedRoleArn(),
        ioConfig.getAwsExternalId(),
        ioConfig.getAutoScalerConfig(),
        ioConfig.isDeaggregate(),
        ioConfig.getServerPriorityToReplicas(),
        boundedStreamConfig
    );
    return new KinesisSupervisorSpec(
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
        (KinesisIndexTaskClientFactory) indexTaskClientFactory,
        mapper,
        emitter,
        monitorSchedulerConfig,
        rowIngestionMetersFactory,
        awsCredentialsConfig,
        supervisorStateManagerConfig
    );
  }
}
