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

package org.apache.druid.indexing.kafka.supervisor;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.druid.data.input.kafka.KafkaTopicPartition;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStateManager;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorReportPayload;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class KafkaSupervisorReportPayload extends SeekableStreamSupervisorReportPayload<KafkaTopicPartition, Long>
{
  @Nullable
  private final Set<KafkaTopicPartition> missingStreamPartitions;
  @Nullable
  private final Set<KafkaTopicPartition> missingTaskPartitions;

  @JsonCreator
  public KafkaSupervisorReportPayload(
      @JsonProperty("id") String id,
      @JsonProperty("dataSource") String dataSource,
      @JsonProperty("stream") String stream,
      @JsonProperty("partitions") int partitions,
      @JsonProperty("replicas") int replicas,
      @JsonProperty("durationSeconds") long durationSeconds,
      @JsonProperty("latestOffsets") @Nullable Map<KafkaTopicPartition, Long> latestOffsets,
      @JsonProperty("minimumLag") @Nullable Map<KafkaTopicPartition, Long> minimumLag,
      @JsonProperty("minimumLagMillis") @Nullable Map<KafkaTopicPartition, Long> minimumLagMillis,
      @JsonProperty("aggregateLag") @Nullable Long aggregateLag,
      @JsonProperty("offsetsLastUpdated") @Nullable DateTime offsetsLastUpdated,
      @JsonProperty("suspended") boolean suspended,
      @JsonProperty("healthy") boolean healthy,
      @JsonProperty("ignored1") SupervisorStateManager.State state, // No serializer for State class
      @JsonProperty("ignored2") SupervisorStateManager.State detailedState,
      @JsonProperty("recentErrors") List<SupervisorStateManager.ExceptionEvent> recentErrors,
      @JsonProperty("missingStreamPartitions") @Nullable Set<KafkaTopicPartition> missingStreamPartitions,
      @JsonProperty("missingTaskPartitions") @Nullable Set<KafkaTopicPartition> missingTaskPartitions
  )
  {
    super(
        id,
        dataSource,
        stream,
        partitions,
        replicas,
        durationSeconds,
        latestOffsets,
        minimumLag,
        aggregateLag,
        minimumLagMillis,
        null,
        offsetsLastUpdated,
        suspended,
        healthy,
        state,
        detailedState,
        recentErrors
    );
    this.missingStreamPartitions = missingStreamPartitions;
    this.missingTaskPartitions = missingTaskPartitions;
  }

  /**
   * Partitions for which tasks or the metadata store have offsets, but which are not present in the Kafka topic,
   * as of the last offset snapshot. Null if offsets are not included in the report or not fetched yet.
   */
  @Nullable
  @JsonProperty
  public Set<KafkaTopicPartition> getMissingStreamPartitions()
  {
    return missingStreamPartitions;
  }

  /**
   * Partitions present in the Kafka topic, for which neither tasks nor the metadata store have offsets,
   * as of the last offset snapshot. Null if offsets are not included in the report or not fetched yet.
   */
  @Nullable
  @JsonProperty
  public Set<KafkaTopicPartition> getMissingTaskPartitions()
  {
    return missingTaskPartitions;
  }

  @Override
  public String toString()
  {
    return "KafkaSupervisorReportPayload{" +
           "id='" + getId() + '\'' +
           ", dataSource='" + getDataSource() + '\'' +
           ", topic='" + getStream() + '\'' +
           ", partitions=" + getPartitions() +
           ", replicas=" + getReplicas() +
           ", durationSeconds=" + getDurationSeconds() +
           ", active=" + getActiveTasks() +
           ", publishing=" + getPublishingTasks() +
           (getLatestOffsets() != null ? ", latestOffsets=" + getLatestOffsets() : "") +
           (getMinimumLag() != null ? ", minimumLag=" + getMinimumLag() : "") +
           (getAggregateLag() != null ? ", aggregateLag=" + getAggregateLag() : "") +
           (missingStreamPartitions != null ? ", missingStreamPartitions=" + missingStreamPartitions : "") +
           (missingTaskPartitions != null ? ", missingTaskPartitions=" + missingTaskPartitions : "") +
           (getOffsetsLastUpdated() != null ? ", sequenceLastUpdated=" + getOffsetsLastUpdated() : "") +
           ", suspended=" + isSuspended() +
           ", healthy=" + isHealthy() +
           ", state=" + getState() +
           ", detailedState=" + getDetailedState() +
           ", recentErrors=" + getRecentErrors() +
           '}';
  }
}
