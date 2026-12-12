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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.data.input.kafka.KafkaRecordEntity;
import org.apache.druid.data.input.kafka.KafkaTopicPartition;
import org.apache.druid.indexing.common.LockGranularity;
import org.apache.druid.indexing.common.TaskToolbox;
import org.apache.druid.indexing.seekablestream.SeekableStreamDataSourceMetadata;
import org.apache.druid.indexing.seekablestream.SeekableStreamEndSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskRunner;
import org.apache.druid.indexing.seekablestream.SeekableStreamSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SequenceMetadata;
import org.apache.druid.indexing.seekablestream.UnrecoverableStreamReadException;
import org.apache.druid.indexing.seekablestream.common.OrderedPartitionableRecord;
import org.apache.druid.indexing.seekablestream.common.OrderedSequenceNumber;
import org.apache.druid.indexing.seekablestream.common.RecordSupplier;
import org.apache.druid.indexing.seekablestream.common.StreamPartition;
import org.apache.druid.indexing.seekablestream.supervisor.BoundedStreamConfig;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.utils.CollectionUtils;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Kafka indexing task runner that supports incremental segment publishing.
 */
public class KafkaIndexTaskRunner extends SeekableStreamIndexTaskRunner<KafkaTopicPartition, Long, KafkaRecordEntity>
{
  private static final EmittingLogger log = new EmittingLogger(KafkaIndexTaskRunner.class);
  private static final TypeReference<List<SequenceMetadata<KafkaTopicPartition, Long>>>
      TYPE_REFERENCE_SEQUENCE_METADATA_LIST = new TypeReference<>() {};
  private static final TypeReference<TreeMap<Integer, Map<KafkaTopicPartition, Long>>>
      TYPE_REFERENCE_CHECKPOINTS = new TypeReference<>() {};
  private final KafkaIndexTask task;

  KafkaIndexTaskRunner(
      KafkaIndexTask task,
      LockGranularity lockGranularityToUse
  )
  {
    super(task, lockGranularityToUse);
    this.task = task;
  }

  @Override
  protected Long getNextStartOffset(@NotNull Long sequenceNumber)
  {
    return sequenceNumber + 1;
  }

  @Nonnull
  @Override
  protected List<OrderedPartitionableRecord<KafkaTopicPartition, Long, KafkaRecordEntity>> getRecords(
      RecordSupplier<KafkaTopicPartition, Long, KafkaRecordEntity> recordSupplier,
      TaskToolbox toolbox
  ) throws Exception
  {
    try {
      return recordSupplier.poll(task.getIOConfig().getPollTimeout());
    }
    catch (OffsetOutOfRangeException e) {
      //
      // Handles OffsetOutOfRangeException, which is thrown if the seeked-to offset is not present in the
      // topic-partition. This happens either when the offset has been removed from the partition, e.g. due to the
      // retention configuration, or when we're asking a task to read from data that has not been written yet (which
      // is totally legitimate). See possiblyResetOffsetsOrWait for how each case is handled.
      //
      log.warn("OffsetOutOfRangeException with message [%s]", e.getMessage());
      possiblyResetOffsetsOrWait(e.offsetOutOfRangePartitions(), recordSupplier, toolbox);
      return Collections.emptyList();
    }
  }

  @Override
  protected SeekableStreamEndSequenceNumbers<KafkaTopicPartition, Long> deserializePartitionsFromMetadata(
      ObjectMapper mapper,
      Object object
  )
  {
    return mapper.convertValue(object, mapper.getTypeFactory().constructParametrizedType(
        SeekableStreamEndSequenceNumbers.class,
        SeekableStreamEndSequenceNumbers.class,
        KafkaTopicPartition.class,
        Long.class
    ));
  }

  /**
   * Handles partitions whose next offset is out of range:
   * <ul>
   *   <li>If the next offset is below the earliest available offset of the partition, the data has been removed from
   *   the partition. If {@code resetOffsetAutomatically} is set, ask the supervisor to reset the offsets. Otherwise,
   *   throw {@link UnrecoverableStreamReadException} so that the task publishes what it has read and fails, instead
   *   of retrying an offset that will never become available again.</li>
   *   <li>Otherwise, the next offset has not been written yet, so wait for it to show up.</li>
   * </ul>
   */
  private void possiblyResetOffsetsOrWait(
      Map<TopicPartition, Long> outOfRangePartitions,
      RecordSupplier<KafkaTopicPartition, Long, KafkaRecordEntity> recordSupplier,
      TaskToolbox taskToolbox
  ) throws InterruptedException, IOException, UnrecoverableStreamReadException
  {
    final String stream = task.getIOConfig().getStartSequenceNumbers().getStream();
    final boolean isMultiTopic = task.getIOConfig().isMultiTopic();
    final Map<TopicPartition, Long> unavailablePartitions = new HashMap<>();
    final Map<TopicPartition, Long> earliestOffsets = new HashMap<>();
    for (Map.Entry<TopicPartition, Long> outOfRangePartition : outOfRangePartitions.entrySet()) {
      final TopicPartition topicPartition = outOfRangePartition.getKey();
      final long nextOffset = outOfRangePartition.getValue();
      // seek to the beginning to get the least available offset
      final StreamPartition<KafkaTopicPartition> streamPartition = StreamPartition.of(
          stream,
          new KafkaTopicPartition(isMultiTopic, topicPartition.topic(), topicPartition.partition())
      );
      final Long leastAvailableOffset = recordSupplier.getEarliestSequenceNumber(streamPartition);
      if (leastAvailableOffset == null) {
        throw new ISE(
            "got null sequence number for partition[%s] when fetching from kafka!",
            topicPartition.partition()
        );
      }
      // reset the seek
      recordSupplier.seek(streamPartition, nextOffset);
      // The next message offset that we are trying to fetch is no longer available
      if (leastAvailableOffset > nextOffset) {
        unavailablePartitions.put(topicPartition, nextOffset);
        earliestOffsets.put(topicPartition, leastAvailableOffset);
      }
    }

    if (!unavailablePartitions.isEmpty() && !task.getTuningConfig().isResetOffsetAutomatically()) {
      throw new UnrecoverableStreamReadException(
          StringUtils.format(
              "Offsets[%s] are no longer available in the stream, the earliest available offsets are [%s]. "
              + "This may happen when the offsets have been deleted by the retention configuration of the topic. "
              + "Use the supervisor's reset API to resume reading from a valid offset, "
              + "or set 'resetOffsetAutomatically' to true in the supervisor's tuningConfig.",
              unavailablePartitions,
              earliestOffsets
          )
      );
    }

    if (!unavailablePartitions.isEmpty()) {
      sendResetRequestAndWait(CollectionUtils.mapKeys(unavailablePartitions, topicPartition -> StreamPartition.of(
          stream,
          new KafkaTopicPartition(isMultiTopic, topicPartition.topic(), topicPartition.partition())
      )), taskToolbox);
    } else {
      log.warn("Retrying in %dms", task.getPollRetryMs());
      pollRetryLock.lockInterruptibly();
      try {
        long nanos = TimeUnit.MILLISECONDS.toNanos(task.getPollRetryMs());
        while (nanos > 0L && !pauseRequested && !stopRequested.get()) {
          nanos = isAwaitingRetry.awaitNanos(nanos);
        }
      }
      finally {
        pollRetryLock.unlock();
      }
    }
  }

  @Override
  protected SeekableStreamDataSourceMetadata<KafkaTopicPartition, Long> createDataSourceMetadata(
      SeekableStreamSequenceNumbers<KafkaTopicPartition, Long> partitions
  )
  {
    // Include bounded config if this is a bounded task
    BoundedStreamConfig boundedConfig = task.getIOConfig().getBoundedStreamConfig();
    return new KafkaDataSourceMetadata(partitions, boundedConfig);
  }

  @Override
  protected OrderedSequenceNumber<Long> createSequenceNumber(Long sequenceNumber)
  {
    return KafkaSequenceNumber.of(sequenceNumber);
  }

  @Override
  protected void possiblyResetDataSourceMetadata(
      TaskToolbox toolbox,
      RecordSupplier<KafkaTopicPartition, Long, KafkaRecordEntity> recordSupplier,
      Set<StreamPartition<KafkaTopicPartition>> assignment
  )
  {
    // do nothing
  }

  @Override
  protected boolean isEndOffsetExclusive()
  {
    return true;
  }

  @Override
  protected boolean isEndOfShard(Long seqNum)
  {
    return false;
  }

  @Override
  public TypeReference<List<SequenceMetadata<KafkaTopicPartition, Long>>> getSequenceMetadataTypeReference()
  {
    return TYPE_REFERENCE_SEQUENCE_METADATA_LIST;
  }

  @Nullable
  @Override
  protected TreeMap<Integer, Map<KafkaTopicPartition, Long>> getCheckPointsFromContext(
      TaskToolbox toolbox,
      String checkpointsString
  ) throws IOException
  {
    if (checkpointsString != null) {
      log.debug("Got checkpoints from task context[%s].", checkpointsString);
      return toolbox.getJsonMapper().readValue(
          checkpointsString,
          TYPE_REFERENCE_CHECKPOINTS
      );
    } else {
      return null;
    }
  }
}

