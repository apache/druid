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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Objects;
import com.google.common.collect.Sets;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.data.input.kafka.KafkaRecordEntity;
import org.apache.druid.data.input.kafka.KafkaTopicPartition;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.common.task.TaskResource;
import org.apache.druid.indexing.kafka.KafkaDataSourceMetadata;
import org.apache.druid.indexing.kafka.KafkaIndexTask;
import org.apache.druid.indexing.kafka.KafkaIndexTaskClientFactory;
import org.apache.druid.indexing.kafka.KafkaIndexTaskIOConfig;
import org.apache.druid.indexing.kafka.KafkaIndexTaskTuningConfig;
import org.apache.druid.indexing.kafka.KafkaRecordSupplier;
import org.apache.druid.indexing.kafka.KafkaSequenceNumber;
import org.apache.druid.indexing.overlord.DataSourceMetadata;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.supervisor.autoscaler.LagStats;
import org.apache.druid.indexing.seekablestream.SeekableStreamEndSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTask;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskIOConfig;
import org.apache.druid.indexing.seekablestream.SeekableStreamIndexTaskTuningConfig;
import org.apache.druid.indexing.seekablestream.SeekableStreamSequenceNumbers;
import org.apache.druid.indexing.seekablestream.SeekableStreamStartSequenceNumbers;
import org.apache.druid.indexing.seekablestream.common.OrderedPartitionableRecord;
import org.apache.druid.indexing.seekablestream.common.OrderedSequenceNumber;
import org.apache.druid.indexing.seekablestream.common.RecordSupplier;
import org.apache.druid.indexing.seekablestream.common.StreamException;
import org.apache.druid.indexing.seekablestream.common.StreamPartition;
import org.apache.druid.indexing.seekablestream.supervisor.OffsetSnapshot;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisor;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorIOConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorReportPayload;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.utils.CollectionUtils;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Supervisor responsible for managing the KafkaIndexTasks for a single dataSource. At a high level, the class accepts a
 * {@link KafkaSupervisorSpec} which includes the Kafka topic and configuration as well as an ingestion spec which will
 * be used to generate the indexing tasks. The run loop periodically refreshes its view of the Kafka topic's partitions
 * and the list of running indexing tasks and ensures that all partitions are being read from and that there are enough
 * tasks to satisfy the desired number of replicas. As tasks complete, new tasks are queued to process the next range of
 * Kafka offsets.
 */
public class KafkaSupervisor extends SeekableStreamSupervisor<KafkaTopicPartition, Long, KafkaRecordEntity>
{
  public static final TypeReference<TreeMap<Integer, Map<KafkaTopicPartition, Long>>> CHECKPOINTS_TYPE_REF =
      new TypeReference<>() {};

  private static final EmittingLogger log = new EmittingLogger(KafkaSupervisor.class);
  private static final Long NOT_SET = -1L;
  private static final Long END_OF_PARTITION = Long.MAX_VALUE;

  private final Pattern pattern;

  /**
   * Position of each selected partition ID in the sorted {@code partitionIds}, e.g. {@code [0, 3, 6]} gives
   * {@code {0=0, 3=1, 6=2}}. Used to spread selected partitions evenly across task groups ({@code rank % taskCount}),
   * where {@code partition % taskCount} could put them all in one group. Empty when no selection is configured.
   */
  private final Map<Integer, Integer> selectedPartitionRanks;

  private volatile Map<KafkaTopicPartition, Long> partitionToTimeLag;

  private final KafkaSupervisorSpec spec;

  private final AtomicReference<OffsetSnapshot<KafkaTopicPartition, Long>> offsetSnapshotRef = new AtomicReference<>(
      OffsetSnapshot.of(Map.of(), Map.of()));

  public KafkaSupervisor(
      final TaskStorage taskStorage,
      final TaskMaster taskMaster,
      final IndexerMetadataStorageCoordinator indexerMetadataStorageCoordinator,
      final KafkaIndexTaskClientFactory taskClientFactory,
      final ObjectMapper mapper,
      final KafkaSupervisorSpec spec,
      final RowIngestionMetersFactory rowIngestionMetersFactory
  )
  {
    super(
        StringUtils.format("KafkaSupervisor-%s", spec.getId()),
        taskStorage,
        taskMaster,
        indexerMetadataStorageCoordinator,
        taskClientFactory,
        mapper,
        spec,
        rowIngestionMetersFactory,
        false
    );

    this.spec = spec;
    this.pattern = getIoConfig().isMultiTopic() ? Pattern.compile(getIoConfig().getStream()) : null;
    final Set<Integer> selected = getIoConfig().getPartitionIds();
    if (selected == null) {
      this.selectedPartitionRanks = Map.of();
    } else {
      final List<Integer> sorted = new ArrayList<>(selected);
      Collections.sort(sorted);
      final Map<Integer, Integer> ranks = new HashMap<>();
      for (int i = 0; i < sorted.size(); i++) {
        ranks.put(sorted.get(i), i);
      }
      this.selectedPartitionRanks = Map.copyOf(ranks);
    }
  }

  @Override
  protected RecordSupplier<KafkaTopicPartition, Long, KafkaRecordEntity> setupRecordSupplier()
  {
    final KafkaSupervisorIOConfig ioConfig = spec.getSpec().getIOConfig();
    return new KafkaRecordSupplier(
        ioConfig.getConsumerProperties(),
        sortingMapper,
        ioConfig.getConfigOverrides(),
        ioConfig.isMultiTopic(),
        null,
        ioConfig.getHeaderBasedFilterConfig(),
        ioConfig.getPartitionIds()
    );
  }

  @Override
  protected int getTaskGroupIdForPartition(KafkaTopicPartition partitionId)
  {
    final int taskCount = spec.getSpec().getIOConfig().getTaskCount();
    if (partitionId.isMultiTopicPartition()) {
      return Math.abs(31 * partitionId.topic().hashCode() + partitionId.partition()) % taskCount;
    } else {
      final Integer rank = selectedPartitionRanks.get(partitionId.partition());
      if (rank != null) {
        return rank % taskCount;
      }
      // An adopted task can still refer to a partition excluded by this supervisor.
      return partitionId.partition() % taskCount;
    }
  }

  @Override
  protected boolean isTaskPartitionSetCurrent(int taskGroupId, Set<KafkaTopicPartition> taskPartitions)
  {
    // Removing a selection is handled by the spec-update restart, which requests existing readers to publish.
    // All-partition supervisors must still adopt readers that predate ordinary topic partition growth.
    return selectedPartitionRanks.isEmpty() || taskPartitions.equals(partitionGroups.get(taskGroupId));
  }

  /**
   * With {@code partitionIds} set, rejects resets naming a different topic or any partition outside the selection.
   * A full reset (null metadata) is always allowed.
   */
  @Override
  protected void validatePartitionReset(@Nullable DataSourceMetadata metadata)
  {
    final Set<Integer> selected = getIoConfig().getPartitionIds();
    if (selected == null || metadata == null) {
      return;
    }

    if (!(metadata instanceof KafkaDataSourceMetadata kafkaMetadata)) {
      throw InvalidInput.exception("Partition reset requires Kafka metadata for supervisor [%s]", spec.getId());
    }

    final SeekableStreamSequenceNumbers<KafkaTopicPartition, Long> sequences = kafkaMetadata.getSeekableStreamSequenceNumbers();
    if (sequences == null || !getIoConfig().getStream().equals(sequences.getStream())) {
      throw InvalidInput.exception("Partition reset must specify offsets for topic [%s]", getIoConfig().getStream());
    }

    final Set<KafkaTopicPartition> excluded = sequences.getPartitionSequenceNumberMap().keySet().stream()
                                                     .filter(p -> p.isMultiTopicPartition() || !selected.contains(p.partition()))
                                                     .collect(Collectors.toSet());
    if (!excluded.isEmpty()) {
      throw InvalidInput.exception(
          "Cannot reset excluded or topic-qualified partitions [%s] for supervisor [%s] with partition IDs [%s]",
          excluded, spec.getId(), selected
      );
    }
  }

  @Override
  protected boolean checkSourceMetadataMatch(DataSourceMetadata metadata)
  {
    return metadata instanceof KafkaDataSourceMetadata;
  }

  @Override
  protected boolean doesTaskMatchSupervisor(Task task)
  {
    if (task instanceof KafkaIndexTask) {
      final String supervisorId = ((KafkaIndexTask) task).getSupervisorId();
      return Objects.equal(supervisorId, spec.getId());
    } else {
      return false;
    }
  }

  @Override
  protected SeekableStreamSupervisorReportPayload<KafkaTopicPartition, Long> createReportPayload(
      int numPartitions,
      boolean includeOffsets
  )
  {
    final KafkaSupervisorIOConfig ioConfig = spec.getSpec().getIOConfig();
    OffsetSnapshot<KafkaTopicPartition, Long> offsetSnapshot = offsetSnapshotRef.get();
    Map<KafkaTopicPartition, Long> partitionLag = getRecordLagPerPartitionInLatestSequences(offsetSnapshot);
    return new KafkaSupervisorReportPayload(
        spec.getId(),
        spec.getSpec().getDataSchema().getDataSource(),
        ioConfig.getStream(),
        numPartitions,
        ioConfig.getReplicas(),
        ioConfig.getTaskDuration().getMillis() / 1000,
        includeOffsets ? offsetSnapshot.getLatestOffsetsFromStream() : null,
        includeOffsets ? partitionLag : null,
        includeOffsets ? getPartitionTimeLag() : null,
        includeOffsets ? aggregatePartitionLags(partitionLag).getTotalLag() : null,
        includeOffsets ? sequenceLastUpdated : null,
        spec.isSuspended(),
        stateManager.isHealthy(),
        stateManager.getSupervisorState().getBasicState(),
        stateManager.getSupervisorState(),
        stateManager.getExceptionEvents()
    );
  }


  @Override
  protected SeekableStreamIndexTaskIOConfig createTaskIoConfig(
      int groupId,
      Map<KafkaTopicPartition, Long> startPartitions,
      Map<KafkaTopicPartition, Long> endPartitions,
      String baseSequenceName,
      DateTime minimumMessageTime,
      DateTime maximumMessageTime,
      Set<KafkaTopicPartition> exclusiveStartSequenceNumberPartitions,
      SeekableStreamSupervisorIOConfig ioConfig
  )
  {
    KafkaSupervisorIOConfig kafkaIoConfig = (KafkaSupervisorIOConfig) ioConfig;
    return new KafkaIndexTaskIOConfig(
        groupId,
        baseSequenceName,
        null,
        null,
        new SeekableStreamStartSequenceNumbers<>(kafkaIoConfig.getStream(), startPartitions, Collections.emptySet()),
        new SeekableStreamEndSequenceNumbers<>(kafkaIoConfig.getStream(), endPartitions),
        kafkaIoConfig.getConsumerProperties(),
        kafkaIoConfig.getPollTimeout(),
        true,
        minimumMessageTime,
        maximumMessageTime,
        ioConfig.getInputFormat(),
        kafkaIoConfig.getConfigOverrides(),
        kafkaIoConfig.isMultiTopic(),
        ioConfig.getTaskDuration().getStandardMinutes(),
        kafkaIoConfig.getBoundedStreamConfig(),  // Pass through bounded config
        kafkaIoConfig.getHeaderBasedFilterConfig()
    );
  }

  @Override
  protected List<SeekableStreamIndexTask<KafkaTopicPartition, Long, KafkaRecordEntity>> createIndexTasks(
      int replicas,
      String baseSequenceName,
      ObjectMapper sortingMapper,
      TreeMap<Integer, Map<KafkaTopicPartition, Long>> sequenceOffsets,
      SeekableStreamIndexTaskIOConfig taskIoConfig,
      SeekableStreamIndexTaskTuningConfig taskTuningConfig,
      RowIngestionMetersFactory rowIngestionMetersFactory,
      @Nullable List<Integer> serverPrioritiesToAssign
  ) throws JsonProcessingException
  {
    final String checkpoints = sortingMapper.writerFor(CHECKPOINTS_TYPE_REF).writeValueAsString(sequenceOffsets);
    final Map<String, Object> context = createBaseTaskContexts();
    context.put(CHECKPOINTS_CTX_KEY, checkpoints);

    List<SeekableStreamIndexTask<KafkaTopicPartition, Long, KafkaRecordEntity>> taskList = new ArrayList<>();
    for (int i = 0; i < replicas; i++) {
      String taskId = IdUtils.getRandomIdWithPrefix(baseSequenceName);
      taskList.add(new KafkaIndexTask(
          taskId,
          spec.getId(),
          new TaskResource(baseSequenceName, 1),
          spec.getSpec().getDataSchema(),
          (KafkaIndexTaskTuningConfig) taskTuningConfig,
          (KafkaIndexTaskIOConfig) taskIoConfig,
          context,
          sortingMapper,
          CollectionUtils.isNullOrEmpty(serverPrioritiesToAssign) ? null : serverPrioritiesToAssign.get(i)
      ));
    }
    return taskList;
  }

  /** Keeps offsets for the configured partitions only. */
  @Override
  protected Map<KafkaTopicPartition, Long> getHighestCurrentOffsets()
  {
    final Set<Integer> selected = getIoConfig().getPartitionIds();
    if (selected == null) {
      return super.getHighestCurrentOffsets();
    }
    final Map<KafkaTopicPartition, Long> offsets = new HashMap<>(super.getHighestCurrentOffsets());
    offsets.keySet().removeIf(partition -> !selected.contains(partition.partition()));
    return offsets;
  }

  @Override
  protected Map<KafkaTopicPartition, Long> getPartitionRecordLag()
  {
    OffsetSnapshot<KafkaTopicPartition, Long> offsetSnapshot = offsetSnapshotRef.get();
    Map<KafkaTopicPartition, Long> latestSequencesFromStream = offsetSnapshot.getLatestOffsetsFromStream();
    Map<KafkaTopicPartition, Long> highestIngestedOffsets = offsetSnapshot.getHighestIngestedOffsets();

    if (latestSequencesFromStream.isEmpty()) {
      return null;
    }

    Set<KafkaTopicPartition> kafkaPartitions = latestSequencesFromStream.keySet();
    Set<KafkaTopicPartition> taskPartitions = highestIngestedOffsets.keySet();
    if (!kafkaPartitions.equals(taskPartitions)) {
      try {
        log.warn("Mismatched kafka and task partitions: Missing Task Partitions %s, Missing Kafka Partitions %s",
                sortingMapper.writeValueAsString(Sets.difference(kafkaPartitions, taskPartitions)),
                 sortingMapper.writeValueAsString(Sets.difference(taskPartitions, kafkaPartitions)));
      }
      catch (JsonProcessingException e) {
        throw DruidException.defensive("Failed to serialize KafkaTopicPartition when getting partition record lag: %s",
                                       e.getMessage());
      }
    }

    return getRecordLagPerPartitionInLatestSequences(offsetSnapshot);
  }

  @Nullable
  @Override
  protected Map<KafkaTopicPartition, Long> getPartitionTimeLag()
  {
    return partitionToTimeLag;
  }

  // suppress use of CollectionUtils.mapValues() since the valueMapper function is dependent on map key here
  @SuppressWarnings("SSBasedInspection")
  // Used while calculating cummulative lag for entire stream
  private Map<KafkaTopicPartition, Long> getRecordLagPerPartitionInLatestSequences(OffsetSnapshot<KafkaTopicPartition, Long> offsetSnapshot)
  {
    return offsetSnapshot.getLatestOffsetsFromStream()
                         .entrySet()
                         .stream()
                         .collect(Collectors.toMap(
                             Entry::getKey,
                             e -> e.getValue() - offsetSnapshot.getHighestIngestedOffsets().getOrDefault(e.getKey(), 0L)
                         ));
  }

  /**
   * Computes the record lag for the specified partitions.
   * <p>
   * This method is called by the parent class to calculate lag only for the partitions present in
   * {@code currentOffsets}. The values in {@code currentOffsets} are ignored; only the keys (partitions)
   * are used to determine which partitions to compute lag for.
   * <p>
   * Lag is calculated as {@code latestOffsetFromStream - highestIngestedOffset} using the current atomic
   * {@link OffsetSnapshot} to ensure consistency between the two offset maps.
   *
   * @param currentOffsets map whose keys indicate the partitions to compute lag for (values are ignored)
   * @return map of partition to its record lag, or empty map if no valid data is available
   */
  @Override
  protected Map<KafkaTopicPartition, Long> getRecordLagPerPartition(Map<KafkaTopicPartition, Long> currentOffsets)
  {
    OffsetSnapshot<KafkaTopicPartition, Long> offsetSnapshot = offsetSnapshotRef.get();
    Map<KafkaTopicPartition, Long> latestSequencesFromStream = offsetSnapshot.getLatestOffsetsFromStream();
    Map<KafkaTopicPartition, Long> highestIngestedOffsets = offsetSnapshot.getHighestIngestedOffsets();

    if (latestSequencesFromStream.isEmpty() || currentOffsets == null) {
      return Collections.emptyMap();
    }

    return currentOffsets.keySet().stream()
                         .filter(latestSequencesFromStream::containsKey)
                         .collect(Collectors.toMap(
                             Function.identity(),
                             // compute the lag using offsets from the snapshot.
                             p -> latestSequencesFromStream.get(p) - highestIngestedOffsets.getOrDefault(p, 0L)
                         ));
  }

  @Override
  protected Map<KafkaTopicPartition, Long> getTimeLagPerPartition(Map<KafkaTopicPartition, Long> currentOffsets)
  {
    // Currently not supported
    return null;
  }

  @Override
  public KafkaDataSourceMetadata createDataSourceMetaDataForReset(String topic, Map<KafkaTopicPartition, Long> map)
  {
    return new KafkaDataSourceMetadata(new SeekableStreamEndSequenceNumbers<>(topic, map));
  }

  @Override
  protected OrderedSequenceNumber<Long> makeSequenceNumber(Long seq, boolean isExclusive)
  {
    return KafkaSequenceNumber.of(seq);
  }

  @Override
  protected Long getNotSetMarker()
  {
    return NOT_SET;
  }

  @Override
  protected Long getEndOfPartitionMarker()
  {
    return END_OF_PARTITION;
  }

  @Override
  protected boolean isEndOfShard(Long seqNum)
  {
    return false;
  }

  @Override
  protected boolean isShardExpirationMarker(Long seqNum)
  {
    return false;
  }

  @Override
  protected boolean isOffsetAtOrBeyond(Long current, Long target)
  {
    return current >= target;
  }

  @Override
  protected KafkaTopicPartition createPartitionIdFromString(String partitionIdString)
  {
    return KafkaTopicPartition.fromString(partitionIdString);
  }

  @Override
  protected Long createSequenceOffsetFromObject(Object offsetObj)
  {
    // Jackson may deserialize numbers as Integer if they fit, but Kafka needs Long
    if (offsetObj instanceof Number) {
      return ((Number) offsetObj).longValue();
    }
    if (offsetObj instanceof String) {
      return Long.parseLong((String) offsetObj);
    }
    throw new IllegalArgumentException("Cannot convert " + offsetObj.getClass() + " to Long offset");
  }

  @Override
  protected boolean useExclusiveStartSequenceNumberForNonFirstSequence()
  {
    return false;
  }

  @Override
  protected boolean isEndOffsetExclusive()
  {
    return true;
  }

  @Override
  public LagStats computeLagStats()
  {
    Map<KafkaTopicPartition, Long> partitionRecordLag = getPartitionRecordLag();
    if (partitionRecordLag == null) {
      return new LagStats(0, 0, 0);
    }

    return aggregatePartitionLags(partitionRecordLag);
  }

  /**
   * Partitions to report lag for. A bounded supervisor, such as a backfill, only assigns the partitions in its bounded
   * config, which can be a subset of the topic. Reading positions of any other partition would fail.
   * Must be called while holding the record supplier lock.
   */
  private Set<KafkaTopicPartition> getPartitionsForLag()
  {
    if (getIoConfig().isBounded()) {
      return new HashSet<>(partitionIds);
    }
    try {
      return recordSupplier.getPartitionIds(getIoConfig().getStream());
    }
    catch (Exception e) {
      log.warn("Could not fetch partitions for topic/stream [%s]", getIoConfig().getStream());
      throw new StreamException(e);
    }
  }

  /**
   * This method is similar to updatePartitionLagFromStream
   * but also determines time lag. Once this method has been
   * tested, we can remove the older one.
   */
  private void updatePartitionTimeAndRecordLagFromStream()
  {
    final Map<KafkaTopicPartition, Long> highestCurrentOffsets = getHighestCurrentOffsets();

    getRecordSupplierLock().lock();
    try {
      final Set<KafkaTopicPartition> partitionIds = getPartitionsForLag();

      final Set<StreamPartition<KafkaTopicPartition>> partitions = partitionIds
          .stream()
          .map(e -> new StreamPartition<>(getIoConfig().getStream(), e))
          .collect(Collectors.toSet());

      // Since we cannot compute the current timestamp for partitions for
      // which we haven't started reading yet explictly set them.
      final Set<KafkaTopicPartition> yetToReadPartitions = new HashSet<>();
      for (KafkaTopicPartition partition : partitionIds) {
        Long highestCurrentOffset = highestCurrentOffsets.get(partition);
        if (highestCurrentOffset == null || highestCurrentOffset == 0) {
          yetToReadPartitions.add(partition);
        } else {
          recordSupplier.seek(new StreamPartition<>(getIoConfig().getStream(), partition), highestCurrentOffset - 1);
        }
      }

      final Map<KafkaTopicPartition, Long> lastIngestedTimestamps = getTimestampPerPartitionAtCurrentOffset(partitions);
      // Note: this might give weird values for lag when the tasks are yet to start processing
      yetToReadPartitions.forEach(p -> lastIngestedTimestamps.put(p, 0L));

      recordSupplier.seekToLatest(partitions);
      Map<KafkaTopicPartition, Long> latestSequenceFromStream = recordSupplier.getLatestSequenceNumbers(partitions);

      for (Map.Entry<KafkaTopicPartition, Long> entry : latestSequenceFromStream.entrySet()) {
        // if there are no messages .getEndOffset would return 0, but if there are n msgs it would return n+1
        // and hence we need to seek to n - 2 to get the nth msg in the next poll.
        if (entry.getValue() != 0) {
          recordSupplier.seek(new StreamPartition<>(getIoConfig().getStream(), entry.getKey()), entry.getValue() - 2);
        }
      }

      partitionToTimeLag = getTimestampPerPartitionAtCurrentOffset(partitions)
          .entrySet().stream().filter(e -> lastIngestedTimestamps.containsKey(e.getKey()))
          .collect(
              Collectors.toMap(
                  Entry::getKey,
                  e -> e.getValue() - lastIngestedTimestamps.get(e.getKey())
              )
          );

      updateOffsetSnapshot(highestCurrentOffsets, latestSequenceFromStream);
    }
    catch (InterruptedException e) {
      throw new StreamException(e);
    }
    finally {
      getRecordSupplierLock().unlock();
    }
  }

  private Map<KafkaTopicPartition, Long> getTimestampPerPartitionAtCurrentOffset(Set<StreamPartition<KafkaTopicPartition>> allPartitions)
  {
    Map<KafkaTopicPartition, Long> result = new HashMap<>();
    Set<StreamPartition<KafkaTopicPartition>> remainingPartitions = new HashSet<>(allPartitions);

    try {
      int maxPolls = 5;
      while (!remainingPartitions.isEmpty() && maxPolls-- > 0) {
        for (OrderedPartitionableRecord<KafkaTopicPartition, Long, KafkaRecordEntity> record : recordSupplier.poll(getIoConfig().getPollTimeout())) {
          if (!result.containsKey(record.getPartitionId())) {
            result.put(record.getPartitionId(), record.getTimestamp());
            remainingPartitions.remove(new StreamPartition<>(getIoConfig().getStream(), record.getPartitionId()));
            if (remainingPartitions.isEmpty()) {
              break;
            }
          }
          recordSupplier.assign(remainingPartitions);
        }
      }
    }
    finally {
      recordSupplier.assign(allPartitions);
    }

    if (!remainingPartitions.isEmpty()) {
      log.info("Could not fetch the latest timestamp for partitions [%s].", remainingPartitions);
    }
    return result;
  }

  /**
   * Fetches latest stream offsets, combines with the highest ingested offsets into a snapshot,
   * and atomically updates {@link #offsetSnapshotRef}.
   * <p>
   * Lag is computed consistently from the snapshot in downstream methods.
   * </p>
   */
  @Override
  public void updatePartitionLagFromStream()
  {
    if (getIoConfig().isEmitTimeLagMetrics()) {
      updatePartitionTimeAndRecordLagFromStream();
      return;
    }

    Map<KafkaTopicPartition, Long> highestCurrentOffsets = getHighestCurrentOffsets();

    getRecordSupplierLock().lock();
    try {
      final Set<KafkaTopicPartition> partitionIds = getPartitionsForLag();

      Set<StreamPartition<KafkaTopicPartition>> partitions = partitionIds
          .stream()
          .map(e -> new StreamPartition<>(getIoConfig().getStream(), e))
          .collect(Collectors.toSet());

      recordSupplier.seekToLatest(partitions);

      Map<KafkaTopicPartition, Long> latestSequenceFromStream =
          partitions.stream().collect(Collectors.toMap(StreamPartition::getPartitionId, recordSupplier::getPosition));

      updateOffsetSnapshot(highestCurrentOffsets, latestSequenceFromStream);
    }
    catch (InterruptedException e) {
      throw new StreamException(e);
    }
    finally {
      getRecordSupplierLock().unlock();
    }
  }

  private void updateOffsetSnapshot(
      Map<KafkaTopicPartition, Long> highestIngestedOffsets,
      Map<KafkaTopicPartition, Long> latestOffsetsFromStream
  )
  {
    offsetSnapshotRef.set(OffsetSnapshot.of(highestIngestedOffsets, latestOffsetsFromStream));
  }

  @Override
  public Map<KafkaTopicPartition, Long> getLatestSequencesFromStream()
  {
    return offsetSnapshotRef.get().getLatestOffsetsFromStream();
  }

  @Override
  protected String baseTaskName()
  {
    return "index_kafka";
  }

  @Override
  @VisibleForTesting
  public KafkaSupervisorIOConfig getIoConfig()
  {
    return spec.getSpec().getIOConfig();
  }

  @VisibleForTesting
  public KafkaSupervisorTuningConfig getTuningConfig()
  {
    return spec.getSpec().getTuningConfig();
  }

  protected boolean isMultiTopic()
  {
    return getIoConfig().isMultiTopic() && pattern != null;
  }

  /**
   * Gets the offsets as stored in the metadata store. The map returned will only contain
   * offsets from topic partitions that match the current supervisor config stream, and from the partitions
   * selected by {@code partitionIds} if it is set. This
   * override is needed because in the case of multi-topic, a user could have updated the supervisor
   * config from single topic to multi-topic, where the new multi-topic pattern regex matches the
   * old config single topic. Without this override, the previously stored metadata for the single
   * topic would be deemed as different from the currently configure stream, and not be included in
   * the offset map returned. This implementation handles these cases appropriately.
   *
   * @return the previoulsy stored offsets from metadata storage, possibly updated with offsets removed
   * for topics that do not match the currently configured supervisor topic. Topic partition keys may also be
   * updated to single topic or multi-topic depending on the supervisor config, as needed.
   */
  @Override
  public Map<KafkaTopicPartition, Long> getOffsetsFromMetadataStorage()
  {
    final DataSourceMetadata dataSourceMetadata = retrieveDataSourceMetadata();
    if (checkSourceMetadataMatch(dataSourceMetadata)) {
      @SuppressWarnings("unchecked")
      SeekableStreamSequenceNumbers<KafkaTopicPartition, Long> partitions = ((KafkaDataSourceMetadata) dataSourceMetadata)
          .getSeekableStreamSequenceNumbers();
      if (partitions != null && partitions.getPartitionSequenceNumberMap() != null) {
        Map<KafkaTopicPartition, Long> partitionOffsets = new HashMap<>();
        Set<String> topicMisMatchLogged = new HashSet<>();
        partitions.getPartitionSequenceNumberMap().forEach((kafkaTopicPartition, value) -> {
          final String matchValue;
          // previous offsets are from multi-topic config
          if (kafkaTopicPartition.topic().isPresent()) {
            matchValue = kafkaTopicPartition.topic().get();
          } else {
            // previous offsets are from single topic config
            matchValue = partitions.getStream();
          }

          KafkaTopicPartition matchingTopicPartition = getMatchingKafkaTopicPartition(kafkaTopicPartition, matchValue);

          if (matchingTopicPartition == null && !topicMisMatchLogged.contains(matchValue)) {
            log.warn(
                "Topic/stream in metadata storage [%s] doesn't match spec topic/stream [%s], ignoring stored sequences",
                matchValue,
                getIoConfig().getStream()
            );
            topicMisMatchLogged.add(matchValue);
          }
          if (matchingTopicPartition != null) {
            partitionOffsets.put(matchingTopicPartition, value);
          }
        });

        // Keep offsets for the configured partitions only. Offsets of excluded partitions stay in metadata storage.
        final Set<Integer> selected = getIoConfig().getPartitionIds();
        if (selected != null) {
          partitionOffsets.keySet().removeIf(partition -> !selected.contains(partition.partition()));
        }

        return partitionOffsets;
      }
    }

    return Collections.emptyMap();
  }

  @Nullable
  private KafkaTopicPartition getMatchingKafkaTopicPartition(
      final KafkaTopicPartition kafkaTopicPartition,
      final String streamMatchValue
  )
  {
    final boolean match;

    match = pattern != null
        ? pattern.matcher(streamMatchValue).matches()
        : getIoConfig().getStream().equals(streamMatchValue);

    return match ? new KafkaTopicPartition(isMultiTopic(), streamMatchValue, kafkaTopicPartition.partition()) : null;
  }
}
