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

package org.apache.druid.indexing.overlord.supervisor;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.base.Optional;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.indexing.overlord.DataSourceMetadata;
import org.apache.druid.indexing.overlord.ObjectMetadata;
import org.apache.druid.indexing.seekablestream.SeekableStreamStartSequenceNumbers;
import org.apache.druid.indexing.seekablestream.TestSeekableStreamDataSourceMetadata;
import org.apache.druid.indexing.seekablestream.supervisor.BoundedStreamConfig;
import org.apache.druid.indexing.seekablestream.supervisor.LagAggregator;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisor;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorIOConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorIngestionSpec;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorSpec;
import org.apache.druid.indexing.seekablestream.supervisor.SupervisorIOConfigBuilder;
import org.apache.druid.indexing.seekablestream.supervisor.autoscaler.CostBasedAutoScalerConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.metadata.MetadataSupervisorManager;
import org.apache.druid.metadata.PendingSegmentRecord;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.realtime.appenderator.SegmentIdWithShardSpec;
import org.apache.druid.server.metrics.SupervisorStatsProvider;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.easymock.Capture;
import org.easymock.EasyMock;
import org.easymock.EasyMockExtension;
import org.easymock.EasyMockSupport;
import org.easymock.IMocksControl;
import org.easymock.Mock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import javax.annotation.Nullable;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@ExtendWith(EasyMockExtension.class)
public class SupervisorManagerTest extends EasyMockSupport
{
  private static final JsonMapper MAPPER = new DefaultObjectMapper();

  @Mock
  private MetadataSupervisorManager metadataSupervisorManager;

  @Mock
  private StreamSupervisor supervisor1;

  @Mock
  private StreamSupervisor supervisor2;

  @Mock
  private Supervisor supervisor3;

  private SupervisorManager manager;

  @BeforeEach
  public void setUp()
  {
    manager = new SupervisorManager(MAPPER, metadataSupervisorManager);
  }

  @Test
  public void testCreateUpdateAndRemoveSupervisor()
  {
    SupervisorSpec spec = new TestSupervisorSpec("id1", supervisor1);
    SupervisorSpec spec2 = new TestSupervisorSpec("id1", supervisor2);
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id3", new TestSupervisorSpec("id3", supervisor3)
    );

    Assertions.assertTrue(manager.getSupervisorIds().isEmpty());

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    metadataSupervisorManager.insert("id1", spec);
    supervisor3.start();
    EasyMock.expect(supervisor3.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.start();
    Assertions.assertEquals(1, manager.getSupervisorIds().size());

    manager.createOrUpdateAndStartSupervisor(spec, false);
    Assertions.assertEquals(2, manager.getSupervisorIds().size());
    Assertions.assertEquals(spec, manager.getSupervisorSpec("id1").get());
    verifyAll();

    resetAll();
    supervisor2.start();
    EasyMock.expect(supervisor2.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.stop(true);
    replayAll();

    manager.createOrUpdateAndStartSupervisor(spec2, false);
    Assertions.assertEquals(2, manager.getSupervisorIds().size());
    Assertions.assertEquals(spec2, manager.getSupervisorSpec("id1").get());
    verifyAll();

    resetAll();
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.anyObject(NoopSupervisorSpec.class));
    supervisor2.stop(true);
    replayAll();

    boolean retVal = manager.stopAndRemoveSupervisor("id1");
    Assertions.assertTrue(retVal);
    Assertions.assertEquals(1, manager.getSupervisorIds().size());
    Assertions.assertEquals(Optional.absent(), manager.getSupervisorSpec("id1"));
    verifyAll();

    resetAll();
    SettableFuture<Void> stopFuture = SettableFuture.create();
    stopFuture.set(null);
    EasyMock.expect(supervisor3.stopAsync()).andReturn(stopFuture);
    replayAll();

    manager.stop();
    verifyAll();

    Assertions.assertTrue(manager.getSupervisorIds().isEmpty());
  }

  @Test
  public void testCreateOrUpdateAndStartSupervisorIllegalEvolution()
  {
    SupervisorSpec spec = new TestSupervisorSpec("id1", supervisor1)
    {
      @Override
      public void validateSpecUpdateTo(SupervisorSpec proposedSpec) throws DruidException
      {
        throw InvalidInput.exception("Illegal spec update proposed");
      }
    };
    SupervisorSpec spec2 = new TestSupervisorSpec("id1", supervisor2);

    Assertions.assertTrue(manager.getSupervisorIds().isEmpty());

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    metadataSupervisorManager.insert("id1", spec);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.start();
    Assertions.assertEquals(0, manager.getSupervisorIds().size());

    manager.createOrUpdateAndStartSupervisor(spec, false);
    Assertions.assertEquals(1, manager.getSupervisorIds().size());
    Assertions.assertEquals(spec, manager.getSupervisorSpec("id1").get());
    verifyAll();

    resetAll();
    replayAll();

    Assertions.assertThrows(
        DruidException.class,
        () -> manager.createOrUpdateAndStartSupervisor(spec2, false)
    );
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateAndStartSupervisorNotStarted()
  {
    Assertions.assertThrows(
        IllegalStateException.class,
        () -> manager.createOrUpdateAndStartSupervisor(new TestSupervisorSpec("id", null), false)
    );
  }

  @Test
  public void testCreateOrUpdateAndStartSupervisorNullSpec()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();

    manager.start();
    Assertions.assertThrows(
        NullPointerException.class,
        () -> manager.createOrUpdateAndStartSupervisor(null, false)
    );
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateAndStartSupervisorNullSpecId()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();

    manager.start();
    Assertions.assertThrows(
        NullPointerException.class,
        () -> manager.createOrUpdateAndStartSupervisor(new TestSupervisorSpec(null, null), false)
    );
    verifyAll();
  }

  @Test
  public void testUnchangedSpecDoesNotRestart()
  {
    SupervisorSpec spec = new TestSupervisorSpec("id1", supervisor1);
    Map<String, SupervisorSpec> existingSpecs = Map.of("id1", spec);
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    manager.start();
    final SupervisorSpecUpdateResult result = manager.createOrUpdateAndStartSupervisor(spec, true);
    Assertions.assertFalse(result.isModified());
    Assertions.assertFalse(result.isRestarted());
    verifyAll();
  }

  @Test
  public void testNewSupervisorRequiresRestart()
  {
    SupervisorSpec spec2 = new TestSupervisorSpec("id2", supervisor2);
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    manager.start();
    verifyAll();

    resetAll();
    supervisor2.start();
    EasyMock.expect(supervisor2.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    metadataSupervisorManager.insert(EasyMock.eq("id2"), EasyMock.anyObject());
    replayAll();
    final SupervisorSpecUpdateResult result = manager.createOrUpdateAndStartSupervisor(spec2, true);
    Assertions.assertTrue(result.isModified());
    Assertions.assertTrue(result.isRestarted());
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateSkipRestart_changedNoRestart_persistsWithoutRestart()
  {
    final Capture<TestSupervisorSpec> capturedInsert = Capture.newInstance();
    final Map<String, SupervisorSpec> existingSpecs =
        Map.of("id1", new VersionedTestSupervisorSpec("id1", supervisor1, 1));
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    // Persist is expected; supervisor1.stop(...) is NOT expected, so verifyAll() asserts no restart.
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.capture(capturedInsert));
    replayAll();

    manager.start();
    // version differs (byte change) but requireRestart() is false.
    final SupervisorSpec updated = new VersionedTestSupervisorSpec("id1", supervisor1, 2);
    final SupervisorSpecUpdateResult updateResult = manager.createOrUpdateAndStartSupervisor(updated, true);
    Assertions.assertTrue(updateResult.isModified());
    Assertions.assertFalse(updateResult.isRestarted());
    Assertions.assertSame(updated, capturedInsert.getValue());
    Assertions.assertSame(updated, manager.getSupervisorSpec("id1").get());
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateSkipRestart_identicalSpec_isNoop()
  {
    final Map<String, SupervisorSpec> existingSpecs = Map.of("id1", new TestSupervisorSpec("id1", supervisor1));
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    // No insert and no stop expected for an identical spec.
    replayAll();

    manager.start();
    final SupervisorSpecUpdateResult updateResult =
        manager.createOrUpdateAndStartSupervisor(new TestSupervisorSpec("id1", supervisor1), true);
    Assertions.assertFalse(updateResult.isModified());
    Assertions.assertFalse(updateResult.isRestarted());
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateSkipRestart_changedRequiringRestart_restartsAndPersists()
  {
    // The restart decision belongs to the running spec, so requireRestart=true is set on the existing spec.
    final Map<String, SupervisorSpec> existingSpecs =
        Map.of("id1", new VersionedTestSupervisorSpec("id1", supervisor1, 1, true));
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    manager.start();
    verifyAll();

    resetAll();
    // A changed spec that requires a restart must be fully applied (stop + recreate + persist), even on the
    // skip-restart path — it must never be silently dropped or persisted without restarting.
    supervisor1.stop(true);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.anyObject());
    replayAll();

    final SupervisorSpec updated = new VersionedTestSupervisorSpec("id1", supervisor1, 2);
    final SupervisorSpecUpdateResult updateResult = manager.createOrUpdateAndStartSupervisor(updated, true);
    Assertions.assertTrue(updateResult.isModified());
    Assertions.assertTrue(updateResult.isRestarted());
    Assertions.assertSame(updated, manager.getSupervisorSpec("id1").get());
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateSkipRestart_mergesBeforeDiffAndRestartDecision()
  {
    final MergingVersionedTestSupervisorSpec existing =
        new MergingVersionedTestSupervisorSpec("id1", supervisor1, 1);
    final Map<String, SupervisorSpec> existingSpecs = Map.of("id1", existing);
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.start();
    final MergingVersionedTestSupervisorSpec updated =
        new MergingVersionedTestSupervisorSpec("id1", supervisor1, null);
    final SupervisorSpecUpdateResult updateResult = manager.createOrUpdateAndStartSupervisor(updated, true);
    Assertions.assertFalse(updateResult.isModified());
    Assertions.assertFalse(updateResult.isRestarted());
    Assertions.assertEquals(Integer.valueOf(1), updated.getVersion());
    Assertions.assertSame(existing, manager.getSupervisorSpec("id1").get());
    verifyAll();
  }

  @Test
  public void testCreateOrUpdateWithoutSkipRestart_forcesRestartWhenSpecUnchanged()
  {
    final Map<String, SupervisorSpec> existingSpecs = Map.of("id1", new TestSupervisorSpec("id1", supervisor1));
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    manager.start();
    verifyAll();

    resetAll();
    supervisor1.stop(true);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    final SupervisorSpecUpdateResult updateResult =
        manager.createOrUpdateAndStartSupervisor(new TestSupervisorSpec("id1", supervisor1), false);
    Assertions.assertFalse(updateResult.isModified());
    Assertions.assertTrue(updateResult.isRestarted());
    verifyAll();
  }

  @Test
  public void testShouldUpdateSupervisorIllegalEvolution()
  {
    SupervisorSpec spec = new TestSupervisorSpec("id1", supervisor1)
    {
      @Override
      public void validateSpecUpdateTo(SupervisorSpec proposedSpec) throws DruidException
      {
        throw InvalidInput.exception("Illegal spec update proposed");
      }
    };
    SupervisorSpec spec2 = new TestSupervisorSpec("id1", supervisor2);
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", spec
    );
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    manager.start();
    Assertions.assertThrows(
        DruidException.class,
        () -> manager.createOrUpdateAndStartSupervisor(spec2, true)
    );
    verifyAll();
  }

  @Test
  public void testStopAndRemoveSupervisorNotStarted()
  {
    Assertions.assertThrows(IllegalStateException.class, () -> manager.stopAndRemoveSupervisor("id"));
  }

  @Test
  public void testStopAndRemoveSupervisorNullSpecId()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();

    manager.start();
    Assertions.assertThrows(NullPointerException.class, () -> manager.stopAndRemoveSupervisor(null));
    verifyAll();
  }

  @Test
  public void testGetSupervisorHistory()
  {
    Map<String, List<VersionedSupervisorSpec>> supervisorHistory = ImmutableMap.of();

    EasyMock.expect(metadataSupervisorManager.getAll()).andReturn(supervisorHistory);
    replayAll();

    Map<String, List<VersionedSupervisorSpec>> history = manager.getSupervisorHistory();
    verifyAll();

    Assertions.assertEquals(supervisorHistory, history);
  }

  @Test
  public void testGetSupervisorHistoryForId()
  {
    String id = "test-supervisor-1";
    List<VersionedSupervisorSpec> supervisorHistory = ImmutableList.of();

    EasyMock.expect(metadataSupervisorManager.getAllForId(id, null)).andReturn(supervisorHistory);
    replayAll();

    List<VersionedSupervisorSpec> history = manager.getSupervisorHistoryForId(id, null);
    verifyAll();

    Assertions.assertEquals(supervisorHistory, history);
  }

  @Test
  public void testGetSupervisorHistoryForIdWithLimit()
  {
    String id = "test-supervisor-1";
    Integer limit = 5;
    List<VersionedSupervisorSpec> supervisorHistory = ImmutableList.of();

    EasyMock.expect(metadataSupervisorManager.getAllForId(id, limit)).andReturn(supervisorHistory);
    replayAll();

    List<VersionedSupervisorSpec> history = manager.getSupervisorHistoryForId(id, limit);
    verifyAll();

    Assertions.assertEquals(supervisorHistory, history);
  }

  @Test
  public void testGetSupervisorStatus()
  {
    SupervisorReport<Void> report = new SupervisorReport<>("id1", DateTimes.nowUtc(), null);

    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    EasyMock.expect(supervisor1.getStatus()).andReturn(report);
    replayAll();

    manager.start();

    Assertions.assertEquals(Optional.absent(), manager.getSupervisorStatus("non-existent-id"));
    Assertions.assertEquals(report, manager.getSupervisorStatus("id1").get());

    verifyAll();
  }

  @Test
  public void testGetSupervisorStatsWithNoSupervisors()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();

    manager.start();

    Collection<SupervisorStatsProvider.SupervisorStats> stats = manager.getSupervisorStats();
    Assertions.assertTrue(stats.isEmpty());

    verifyAll();
  }

  @Test
  public void testGetSupervisorStatsWithActiveSupervisors()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    EasyMock.expect(supervisor1.getState()).andReturn(SupervisorStateManager.BasicState.RUNNING);
    replayAll();

    manager.start();

    Collection<SupervisorStatsProvider.SupervisorStats> stats = manager.getSupervisorStats();
    Assertions.assertEquals(1, stats.size());

    SupervisorStatsProvider.SupervisorStats stat = stats.iterator().next();
    Assertions.assertEquals("id1", stat.getSupervisorId());
    Assertions.assertEquals("TestSupervisorSpec", stat.getType());
    Assertions.assertEquals("RUNNING", stat.getState());
    Assertions.assertEquals("id1", stat.getDataSource());
    Assertions.assertEquals("", stat.getStream());
    Assertions.assertEquals("RUNNING", stat.getDetailedState());

    verifyAll();
  }

  @Test
  public void testGetSupervisorStatsWithNullState()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    EasyMock.expect(supervisor1.getState()).andReturn(null);
    replayAll();

    manager.start();

    Collection<SupervisorStatsProvider.SupervisorStats> stats = manager.getSupervisorStats();
    Assertions.assertEquals(1, stats.size());

    SupervisorStatsProvider.SupervisorStats stat = stats.iterator().next();
    Assertions.assertEquals("id1", stat.getSupervisorId());
    Assertions.assertEquals("TestSupervisorSpec", stat.getType());
    Assertions.assertEquals("UNKNOWN", stat.getState());
    Assertions.assertEquals("UNKNOWN", stat.getDetailedState());

    verifyAll();
  }

  @Test
  public void testGetSupervisorStatsSkipsEntryWithNullSupervisor() throws Exception
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();

    manager.start();

    final ConcurrentHashMap<String, Pair<Supervisor, SupervisorSpec>> supervisorsMap = getSupervisorsMap();
    supervisorsMap.put("id1", new Pair<>(null, new TestSupervisorSpec("id1", supervisor1)));

    final Collection<SupervisorStatsProvider.SupervisorStats> stats = manager.getSupervisorStats();
    Assertions.assertTrue(stats.isEmpty());

    verifyAll();
  }

  @Test
  public void testGetSupervisorStatsSkipsNullEntryButRetainsValid() throws Exception
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    EasyMock.expect(supervisor2.getState()).andReturn(SupervisorStateManager.BasicState.RUNNING);
    replayAll();

    manager.start();

    final ConcurrentHashMap<String, Pair<Supervisor, SupervisorSpec>> supervisorsMap = getSupervisorsMap();
    supervisorsMap.put("id1", new Pair<>(null, new TestSupervisorSpec("id1", supervisor1)));
    supervisorsMap.put("id2", new Pair<>(supervisor2, new TestSupervisorSpec("id2", supervisor2)));

    final Collection<SupervisorStatsProvider.SupervisorStats> stats = manager.getSupervisorStats();
    Assertions.assertEquals(1, stats.size());

    final SupervisorStatsProvider.SupervisorStats stat = stats.iterator().next();
    Assertions.assertEquals("id2", stat.getSupervisorId());
    Assertions.assertEquals("RUNNING", stat.getState());

    verifyAll();
  }

  @SuppressWarnings("unchecked")
  private ConcurrentHashMap<String, Pair<Supervisor, SupervisorSpec>> getSupervisorsMap() throws Exception
  {
    final Field field = SupervisorManager.class.getDeclaredField("supervisors");
    field.setAccessible(true);
    return (ConcurrentHashMap<String, Pair<Supervisor, SupervisorSpec>>) field.get(manager);
  }

  @Test
  public void testSimulateAutoscalingUsesLiveTaskCountAboveConfiguredMaximum() throws Exception
  {
    final String supervisorId = "supervisor";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> supervisor = EasyMock.createMock(
        SeekableStreamSupervisor.class
    );
    final int partitionCount = 10;
    EasyMock.expect(supervisor.getKnownPartitionCount()).andReturn(partitionCount);
    EasyMock.replay(supervisor);

    final TestBackfillSupervisorSpec.IngestionSpec ingestionSpec = new TestBackfillSupervisorSpec.IngestionSpec(
        new TestBackfillSupervisorSpec.IOConfig("test-stream", null, null)
    );
    getSupervisorsMap().put(
        supervisorId,
        Pair.of(supervisor, new TestBackfillSupervisorSpec(supervisorId, ingestionSpec))
    );

    final Map<String, Object> result = manager.simulateAutoscaling(
        supervisorId,
        CostBasedAutoScalerConfig.forSimulation(1, 10, 0.1, null, null),
        100,
        null
    );

    final Object[] data = (Object[]) result.get("data");
    Assertions.assertEquals(200, data.length);
    Assertions.assertInstanceOf(Map.class, data[0]);
    final Map<?, ?> firstDataPoint = (Map<?, ?>) data[0];
    Assertions.assertTrue(firstDataPoint.containsKey("lag"));
    Assertions.assertTrue(firstDataPoint.containsKey("taskCount"));
    for (Object dataPoint : data) {
      Assertions.assertInstanceOf(Map.class, dataPoint);
      final Number taskCount = (Number) ((Map<?, ?>) dataPoint).get("taskCount");
      Assertions.assertTrue(taskCount.intValue() >= 1 && taskCount.intValue() <= 10);
    }
    EasyMock.verify(supervisor);
  }

  @Test
  public void testSimulateAutoscalingRejectsExplicitTaskCountAboveConfiguredMaximum() throws Exception
  {
    final String supervisorId = "supervisor";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> supervisor = EasyMock.createMock(
        SeekableStreamSupervisor.class
    );
    EasyMock.replay(supervisor);

    final TestBackfillSupervisorSpec.IngestionSpec ingestionSpec = new TestBackfillSupervisorSpec.IngestionSpec(
        new TestBackfillSupervisorSpec.IOConfig("test-stream", null, null)
    );
    getSupervisorsMap().put(
        supervisorId,
        Pair.of(supervisor, new TestBackfillSupervisorSpec(supervisorId, ingestionSpec))
    );

    DruidExceptionMatcher.assertThat(
        Assertions.assertThrows(
            DruidException.class,
            () -> manager.simulateAutoscaling(
                supervisorId,
                CostBasedAutoScalerConfig.forSimulation(1, 10, 0.1, null, null),
                100,
                11
            )
        ),
        DruidExceptionMatcher.invalidInput().expectMessageIs(
            "Value of currentTaskCount[11] must be within taskCountMin[1] and taskCountMax[10]"
        )
    );
    EasyMock.verify(supervisor);
  }

  @Test
  public void testHandoffTaskGroupsEarly()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.handoffTaskGroupsEarly(ImmutableList.of(1));

    replayAll();

    manager.start();

    Assertions.assertTrue(manager.handoffTaskGroupsEarly("id1", ImmutableList.of(1)));
    Assertions.assertFalse(manager.handoffTaskGroupsEarly("id2", ImmutableList.of(1)));

    verifyAll();
  }

  @Test
  public void testHandoffTaskGroupsEarlyOnNonStreamSupervisor()
  {
    final Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id3", new TestSupervisorSpec("id3", supervisor3)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor3.start();
    EasyMock.expect(supervisor3.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();

    replayAll();

    manager.start();

    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> manager.handoffTaskGroupsEarly("id3", ImmutableList.of(1))
    );
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.UNSUPPORTED, exception.getCategory());
    Assertions.assertEquals("general", exception.getErrorCode());
    Assertions.assertEquals(
        "Operation[handoff] is not supported by supervisor[id3] of type[TestSupervisorSpec].",
        exception.getMessage()
    );
    verifyAll();
  }

  @Test
  public void testStartAlreadyStarted()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();

    manager.start();
    Assertions.assertThrows(IllegalStateException.class, () -> manager.start());
  }

  @Test
  public void testStartIndividualSupervisorsFailStart()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1),
        "id3", new TestSupervisorSpec("id3", supervisor3)
    );


    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor3.start();
    EasyMock.expect(supervisor3.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.start();
    EasyMock.expectLastCall().andThrow(new RuntimeException("supervisor explosion"));
    replayAll();

    manager.start();

    // if we get here, we are properly insulated from exploding supervisors
  }

  @Test
  public void testNoPersistOnFailedStart()
  {
    Capture<TestSupervisorSpec> capturedInsert = Capture.newInstance();

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(Collections.emptyMap());
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.capture(capturedInsert));
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.stop(true);
    EasyMock.expect(supervisor2.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor2.start();
    EasyMock.expectLastCall().andThrow(new RuntimeException("supervisor failed to start"));
    replayAll();

    final SupervisorSpec testSpecOld = new TestSupervisorSpec("id1", supervisor1);
    final SupervisorSpec testSpecNew = new TestSupervisorSpec("id1", supervisor2);

    manager.start();
    Assertions.assertThrows(
        RuntimeException.class,
        () -> {
          manager.createOrUpdateAndStartSupervisor(testSpecOld, false);
          manager.createOrUpdateAndStartSupervisor(testSpecNew, false);
        }
    );
    Assertions.assertEquals(testSpecOld, capturedInsert.getValue());
  }

  @Test
  public void testStopThrowsException()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.stopAsync();
    EasyMock.expectLastCall().andThrow(new RuntimeException("RTE"));
    replayAll();

    manager.start();
    manager.stop();
    verifyAll();
  }

  @Test
  public void testResetSupervisor()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.reset(EasyMock.anyObject(DataSourceMetadata.class));
    replayAll();

    manager.start();
    Assertions.assertTrue(manager.resetSupervisor("id1", null), "resetValidSupervisor");
    Assertions.assertFalse(manager.resetSupervisor("nobody_home", null), "resetInvalidSupervisor");

    verifyAll();
  }

  @Test
  public void testResetOnNonStreamSupervisor()
  {
    final Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id3", new TestSupervisorSpec("id3", supervisor3)
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor3.start();
    EasyMock.expect(supervisor3.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.start();

    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> manager.resetSupervisor("id3", null)
    );
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.UNSUPPORTED, exception.getCategory());
    Assertions.assertEquals("general", exception.getErrorCode());
    Assertions.assertEquals(
        "Operation[reset] is not supported by supervisor[id3] of type[TestSupervisorSpec].",
        exception.getMessage()
    );

    verifyAll();
  }

  @Test
  public void testResetSupervisorWithSpecificOffsets()
  {
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id1", new TestSupervisorSpec("id1", supervisor1)
    );

    DataSourceMetadata datasourceMetadata = new TestSeekableStreamDataSourceMetadata(
        new SeekableStreamStartSequenceNumbers<>(
            "topic",
            ImmutableMap.of("0", "10", "1", "20", "2", "30"),
            ImmutableSet.of()
        )
    );

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.resetOffsets(datasourceMetadata);
    replayAll();

    manager.start();
    Assertions.assertTrue(manager.resetSupervisor("id1", datasourceMetadata), "resetValidSupervisor");
    Assertions.assertFalse(manager.resetSupervisor("nobody_home", datasourceMetadata), "resetInvalidSupervisor");

    verifyAll();
  }

  @Test
  public void testSuspendPersistsBeforeStoppingAndStartsReplacementAfterStop()
  {
    final IMocksControl control = EasyMock.createStrictControl();
    final MetadataSupervisorManager metadata = control.createMock(MetadataSupervisorManager.class);
    final Supervisor currentSupervisor = control.createMock(Supervisor.class);
    final Supervisor replacementSupervisor = control.createMock(Supervisor.class);
    final SupervisorSpec currentSpec = control.createMock(SupervisorSpec.class);
    final SupervisorSpec nextSpec = control.createMock(SupervisorSpec.class);
    final SupervisorManager testManager = new SupervisorManager(MAPPER, metadata);

    EasyMock.expect(metadata.getLatest()).andReturn(ImmutableMap.of("id", currentSpec));
    EasyMock.expect(currentSpec.getId()).andReturn("id");
    EasyMock.expect(currentSpec.createSupervisor()).andReturn(currentSupervisor);
    EasyMock.expect(currentSupervisor.createAutoscaler(currentSpec)).andReturn(null);
    currentSupervisor.start();

    EasyMock.expect(currentSpec.isSuspended()).andReturn(false);
    EasyMock.expect(currentSpec.createSuspendedSpec()).andReturn(nextSpec);
    EasyMock.expect(nextSpec.getId()).andReturn("id");
    metadata.insert("id", nextSpec);
    EasyMock.expect(nextSpec.getId()).andReturn("id");
    currentSupervisor.stop(true);
    EasyMock.expect(nextSpec.getId()).andReturn("id");
    EasyMock.expect(nextSpec.createSupervisor()).andReturn(replacementSupervisor);
    EasyMock.expect(replacementSupervisor.createAutoscaler(nextSpec)).andReturn(null);
    replacementSupervisor.start();
    control.replay();

    testManager.start();

    Assertions.assertTrue(testManager.suspendOrResumeSupervisor("id", true));
    Assertions.assertSame(nextSpec, testManager.getSupervisorSpec("id").get());
    control.verify();
  }

  @Test
  public void testSuspendMetadataFailureLeavesCurrentSupervisorRegistered()
  {
    final IMocksControl control = EasyMock.createStrictControl();
    final MetadataSupervisorManager metadata = control.createMock(MetadataSupervisorManager.class);
    final Supervisor currentSupervisor = control.createMock(Supervisor.class);
    final SupervisorSpec currentSpec = control.createMock(SupervisorSpec.class);
    final SupervisorSpec nextSpec = control.createMock(SupervisorSpec.class);
    final SupervisorManager testManager = new SupervisorManager(MAPPER, metadata);
    final RuntimeException metadataFailure = new RuntimeException("metadata failure");

    EasyMock.expect(metadata.getLatest()).andReturn(ImmutableMap.of("id", currentSpec));
    EasyMock.expect(currentSpec.getId()).andReturn("id");
    EasyMock.expect(currentSpec.createSupervisor()).andReturn(currentSupervisor);
    EasyMock.expect(currentSupervisor.createAutoscaler(currentSpec)).andReturn(null);
    currentSupervisor.start();

    EasyMock.expect(currentSpec.isSuspended()).andReturn(false);
    EasyMock.expect(currentSpec.createSuspendedSpec()).andReturn(nextSpec);
    EasyMock.expect(nextSpec.getId()).andReturn("id");
    metadata.insert("id", nextSpec);
    EasyMock.expectLastCall().andThrow(metadataFailure);
    control.replay();

    testManager.start();

    Assertions.assertSame(
        metadataFailure,
        Assertions.assertThrows(
            RuntimeException.class,
            () -> testManager.suspendOrResumeSupervisor("id", true)
        )
    );
    Assertions.assertSame(currentSpec, testManager.getSupervisorSpec("id").get());
    control.verify();
  }

  @Test
  public void testCreateSuspendResumeAndStopSupervisor()
  {
    Capture<TestSupervisorSpec> capturedInsert = Capture.newInstance();
    SupervisorSpec spec = new TestSupervisorSpec("id1", supervisor1, false, supervisor2);
    Map<String, SupervisorSpec> existingSpecs = ImmutableMap.of(
        "id3", new TestSupervisorSpec("id3", supervisor3)
    );

    // mock adding a supervisor to manager with existing supervisor then suspending it
    Assertions.assertTrue(manager.getSupervisorIds().isEmpty());

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(existingSpecs);
    metadataSupervisorManager.insert("id1", spec);
    supervisor3.start();
    EasyMock.expect(supervisor3.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.start();
    Assertions.assertEquals(1, manager.getSupervisorIds().size());

    manager.createOrUpdateAndStartSupervisor(spec, false);
    Assertions.assertEquals(2, manager.getSupervisorIds().size());
    Assertions.assertEquals(spec, manager.getSupervisorSpec("id1").get());
    verifyAll();

    // mock suspend, which stops supervisor1 and sets suspended state in metadata, flipping to supervisor2
    // in TestSupervisorSpec implementation of createSuspendedSpec
    resetAll();
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.capture(capturedInsert));
    supervisor2.start();
    EasyMock.expect(supervisor2.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    supervisor1.stop(true);
    replayAll();

    manager.suspendOrResumeSupervisor("id1", true);
    Assertions.assertEquals(2, manager.getSupervisorIds().size());
    Assertions.assertEquals(capturedInsert.getValue(), manager.getSupervisorSpec("id1").get());
    Assertions.assertTrue(capturedInsert.getValue().suspended);
    verifyAll();

    // mock resume, which stops supervisor2 and sets suspended to false in metadata, flipping to supervisor1
    // in TestSupervisorSpec implementation of createRunningSpec
    resetAll();
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.capture(capturedInsert));
    supervisor2.stop(true);
    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.suspendOrResumeSupervisor("id1", false);
    Assertions.assertEquals(2, manager.getSupervisorIds().size());
    Assertions.assertEquals(capturedInsert.getValue(), manager.getSupervisorSpec("id1").get());
    Assertions.assertFalse(capturedInsert.getValue().suspended);
    verifyAll();

    // mock stop of suspended then resumed supervisor
    resetAll();
    metadataSupervisorManager.insert(EasyMock.eq("id1"), EasyMock.anyObject(NoopSupervisorSpec.class));
    supervisor1.stop(true);
    replayAll();

    boolean retVal = manager.stopAndRemoveSupervisor("id1");
    Assertions.assertTrue(retVal);
    Assertions.assertEquals(1, manager.getSupervisorIds().size());
    Assertions.assertEquals(Optional.absent(), manager.getSupervisorSpec("id1"));
    verifyAll();

    // mock manager shutdown to ensure supervisor 3 stops
    resetAll();
    SettableFuture<Void> stopFuture = SettableFuture.create();
    stopFuture.set(null);
    EasyMock.expect(supervisor3.stopAsync()).andReturn(stopFuture);
    replayAll();

    manager.stop();
    verifyAll();

    Assertions.assertTrue(manager.getSupervisorIds().isEmpty());
  }

  @Test
  public void testGetActiveSupervisorIdsForDatasourceWithAppendLock()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(Collections.emptyMap());

    NoopSupervisorSpec noopSupervisorSpec = new NoopSupervisorSpec("noop", ImmutableList.of("noopDS"));
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    SeekableStreamSupervisorSpec suspendedSpec = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    Supervisor suspendedSupervisor = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    EasyMock.expect(suspendedSpec.getId()).andReturn("suspendedSpec").anyTimes();
    EasyMock.expect(suspendedSpec.isSuspended()).andReturn(true).anyTimes();
    EasyMock.expect(suspendedSpec.getDataSources()).andReturn(ImmutableList.of("suspendedDS")).anyTimes();
    EasyMock.expect(suspendedSpec.createSupervisor()).andReturn(suspendedSupervisor).anyTimes();
    EasyMock.expect(suspendedSpec.createAutoscaler(suspendedSupervisor)).andReturn(null).anyTimes();
    EasyMock.expect(suspendedSpec.getContext()).andReturn(null).anyTimes();
    EasyMock.replay(suspendedSpec, suspendedSupervisor);
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    SeekableStreamSupervisorSpec activeSpec = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    Supervisor activeSupervisor = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    EasyMock.expect(activeSpec.getId()).andReturn("activeSpec").anyTimes();
    EasyMock.expect(activeSpec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(activeSpec.getDataSources()).andReturn(ImmutableList.of("activeDS")).anyTimes();
    EasyMock.expect(activeSpec.createSupervisor()).andReturn(activeSupervisor).anyTimes();
    EasyMock.expect(activeSpec.createAutoscaler(activeSupervisor)).andReturn(null).anyTimes();
    EasyMock.expect(activeSpec.getContext()).andReturn(null).anyTimes();
    EasyMock.replay(activeSpec, activeSupervisor);
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    SeekableStreamSupervisorSpec activeSpecWithConcurrentLocks = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    Supervisor activeSupervisorWithConcurrentLocks = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    EasyMock.expect(activeSpecWithConcurrentLocks.getId()).andReturn("activeSpecWithConcurrentLocks").anyTimes();
    EasyMock.expect(activeSpecWithConcurrentLocks.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(activeSpecWithConcurrentLocks.getDataSources())
            .andReturn(ImmutableList.of("activeConcurrentLocksDS")).anyTimes();
    EasyMock.expect(activeSpecWithConcurrentLocks.createSupervisor())
            .andReturn(activeSupervisorWithConcurrentLocks).anyTimes();
    EasyMock.expect(activeSpecWithConcurrentLocks.createAutoscaler(activeSupervisorWithConcurrentLocks))
            .andReturn(null).anyTimes();
    EasyMock.expect(activeSpecWithConcurrentLocks.getContext())
            .andReturn(ImmutableMap.of(Tasks.USE_CONCURRENT_LOCKS, true)).anyTimes();
    EasyMock.replay(activeSpecWithConcurrentLocks, activeSupervisorWithConcurrentLocks);
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    SeekableStreamSupervisorSpec activeAppendSpec = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    Supervisor activeAppendSupervisor = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    EasyMock.expect(activeAppendSpec.getId()).andReturn("activeAppendSpec").anyTimes();
    EasyMock.expect(activeAppendSpec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(activeAppendSpec.getDataSources()).andReturn(ImmutableList.of("activeAppendDS")).anyTimes();
    EasyMock.expect(activeAppendSpec.createSupervisor()).andReturn(activeAppendSupervisor).anyTimes();
    EasyMock.expect(activeAppendSpec.createAutoscaler(activeAppendSupervisor)).andReturn(null).anyTimes();
    EasyMock.expect(activeAppendSpec.getContext()).andReturn(ImmutableMap.of(
        Tasks.TASK_LOCK_TYPE,
        TaskLockType.APPEND.name()
    )).anyTimes();
    EasyMock.replay(activeAppendSpec, activeAppendSupervisor);
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    // A supervisor with useConcurrentLocks set to false explicitly must not use an append lock
    SeekableStreamSupervisorSpec specWithUseConcurrentLocksFalse = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    Supervisor supervisorWithUseConcurrentLocksFalse = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    EasyMock.expect(specWithUseConcurrentLocksFalse.getId()).andReturn("useConcurrentLocksFalse").anyTimes();
    EasyMock.expect(specWithUseConcurrentLocksFalse.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(specWithUseConcurrentLocksFalse.getDataSources())
            .andReturn(ImmutableList.of("dsWithuseConcurrentLocksFalse")).anyTimes();
    EasyMock.expect(specWithUseConcurrentLocksFalse.createSupervisor()).andReturn(supervisorWithUseConcurrentLocksFalse).anyTimes();
    EasyMock.expect(specWithUseConcurrentLocksFalse.createAutoscaler(supervisorWithUseConcurrentLocksFalse))
            .andReturn(null).anyTimes();
    EasyMock.expect(specWithUseConcurrentLocksFalse.getContext()).andReturn(ImmutableMap.of(
        Tasks.USE_CONCURRENT_LOCKS,
        false,
        Tasks.TASK_LOCK_TYPE,
        TaskLockType.APPEND.name()
    )).anyTimes();
    EasyMock.replay(specWithUseConcurrentLocksFalse, supervisorWithUseConcurrentLocksFalse);
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    replayAll();
    manager.start();

    Assertions.assertTrue(manager.getActiveSupervisorIdsForDatasourceWithAppendLock("nonExistent").isEmpty());

    manager.createOrUpdateAndStartSupervisor(noopSupervisorSpec, false);
    Assertions.assertTrue(manager.getActiveSupervisorIdsForDatasourceWithAppendLock("noopDS").isEmpty());

    manager.createOrUpdateAndStartSupervisor(suspendedSpec, false);
    Assertions.assertTrue(manager.getActiveSupervisorIdsForDatasourceWithAppendLock("activeDS").isEmpty());

    manager.createOrUpdateAndStartSupervisor(activeSpec, false);
    Assertions.assertTrue(manager.getActiveSupervisorIdsForDatasourceWithAppendLock("activeDS").isEmpty());

    manager.createOrUpdateAndStartSupervisor(activeAppendSpec, false);
    Assertions.assertFalse(manager.getActiveSupervisorIdsForDatasourceWithAppendLock("activeAppendDS").isEmpty());

    manager.createOrUpdateAndStartSupervisor(activeSpecWithConcurrentLocks, false);
    Assertions.assertFalse(manager.getActiveSupervisorIdsForDatasourceWithAppendLock("activeConcurrentLocksDS").isEmpty());

    manager.createOrUpdateAndStartSupervisor(specWithUseConcurrentLocksFalse, false);
    Assertions.assertTrue(
        manager.getActiveSupervisorIdsForDatasourceWithAppendLock("dsWithUseConcurrentLocksFalse").isEmpty()
    );

    verifyAll();
  }

  @Test
  public void testRegisterUpgradedPendingSegmentOnSupervisor()
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(Collections.emptyMap());

    NoopSupervisorSpec noopSpec = new NoopSupervisorSpec("noop", ImmutableList.of("noopDS"));
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());

    SeekableStreamSupervisorSpec streamingSpec = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    SeekableStreamSupervisor streamSupervisor = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    EasyMock.expect(streamSupervisor.registerNewVersionOfPendingSegment(EasyMock.anyObject())).andReturn(1).once();
    EasyMock.expect(streamingSpec.getId()).andReturn("sss").anyTimes();
    EasyMock.expect(streamingSpec.isSuspended()).andReturn(false).anyTimes();
    EasyMock.expect(streamingSpec.getDataSources()).andReturn(ImmutableList.of("DS")).anyTimes();
    EasyMock.expect(streamingSpec.createSupervisor()).andReturn(streamSupervisor).anyTimes();
    EasyMock.expect(streamingSpec.createAutoscaler(streamSupervisor)).andReturn(null).anyTimes();
    EasyMock.expect(streamingSpec.getContext()).andReturn(null).anyTimes();
    EasyMock.replay(streamingSpec, streamSupervisor);
    metadataSupervisorManager.insert(EasyMock.anyString(), EasyMock.anyObject());
    EasyMock.expectLastCall().once();

    replayAll();

    final PendingSegmentRecord pendingSegment = PendingSegmentRecord.create(
        new SegmentIdWithShardSpec(
            "DS",
            Intervals.ETERNITY,
            "version",
            new NumberedShardSpec(0, 0)
        ),
        "sequenceName",
        "prevSegmentId",
        "upgradedFromSegmentId",
        "taskAllocatorId"
    );
    manager.start();

    manager.createOrUpdateAndStartSupervisor(noopSpec, false);
    Assertions.assertFalse(manager.registerUpgradedPendingSegmentOnSupervisor("noop", pendingSegment).isPresent());

    manager.createOrUpdateAndStartSupervisor(streamingSpec, false);
    Assertions.assertEquals(OptionalInt.of(1), manager.registerUpgradedPendingSegmentOnSupervisor("sss", pendingSegment));

    verifyAll();
  }

  @Test
  public void test_isTaskReadyToPublishSegments_throwsException_ifSupervisorIdIsNull()
  {
    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> manager.isTaskReadyToPublishSegments(null, "task1", null)
    );
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, exception.getCategory());
    Assertions.assertEquals("invalidInput", exception.getErrorCode());
    Assertions.assertEquals("'supervisorId' cannot be null", exception.getMessage());
  }

  @Test
  public void test_isTaskReadyToPublishSegments_throwsException_ifSupervisorNotFound()
  {
    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> manager.isTaskReadyToPublishSegments("supervisor1", "task1", null)
    );
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.NOT_FOUND, exception.getCategory());
    Assertions.assertEquals("notFound", exception.getErrorCode());
    Assertions.assertEquals("Could not find supervisor[supervisor1]", exception.getMessage());
  }

  @Test
  public void test_isTaskReadyToPublishSegments_returnsCompleteFuture_forNonStreamingSupervisor()
      throws Exception
  {
    final String supervisorId = "supervisor1";
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(
        Map.of(supervisorId, new TestSupervisorSpec(supervisorId, supervisor1))
    );

    supervisor1.start();
    EasyMock.expect(supervisor1.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();

    manager.start();

    Assertions.assertTrue(
        manager.isTaskReadyToPublishSegments(supervisorId, "task1", null).get()
    );
  }

  @Test
  public void test_isTaskReadyToPublishSegments_throwsException_ifMetadataIsNull()
  {
    final String supervisorId = "supervisor1";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> seekableStreamSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(
        Map.of(supervisorId, new TestSupervisorSpec(supervisorId, seekableStreamSupervisor))
    );

    seekableStreamSupervisor.start();
    EasyMock.expect(seekableStreamSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    EasyMock.replay(seekableStreamSupervisor);

    manager.start();

    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> manager.isTaskReadyToPublishSegments(supervisorId, "task1", null)
    );
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, exception.getCategory());
    Assertions.assertEquals("invalidInput", exception.getErrorCode());
    Assertions.assertEquals(
        "Start metadata[null] of type[null] is not valid streaming metadata",
        exception.getMessage()
    );
  }

  @Test
  public void test_isTaskReadyToPublishSegments_throwsException_ifMetadataIsInvalid()
  {
    final String supervisorId = "supervisor1";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> seekableStreamSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(
        Map.of(supervisorId, new TestSupervisorSpec(supervisorId, seekableStreamSupervisor))
    );

    seekableStreamSupervisor.start();
    EasyMock.expect(seekableStreamSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    replayAll();
    EasyMock.replay(seekableStreamSupervisor);

    manager.start();

    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> manager.isTaskReadyToPublishSegments(supervisorId, "task1", new ObjectMetadata("abc"))
    );
    Assertions.assertEquals(DruidException.Persona.USER, exception.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, exception.getCategory());
    Assertions.assertEquals("invalidInput", exception.getErrorCode());
    Assertions.assertEquals(
        "Start metadata[ObjectMetadata{theObject=abc}] of"
        + " type[class org.apache.druid.indexing.overlord.ObjectMetadata]"
        + " is not valid streaming metadata",
        exception.getMessage()
    );
  }

  @Test
  public void test_isTaskReadyToPublishSegments() throws Exception
  {
    final String supervisorId = "supervisor1";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> seekableStreamSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(
        Map.of(supervisorId, new TestSupervisorSpec(supervisorId, seekableStreamSupervisor))
    );

    seekableStreamSupervisor.start();
    EasyMock.expect(seekableStreamSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();

    // Expect a readyTaskId for which no other group is currently publishing
    final String readyTaskId = "task1";
    EasyMock.expect(
        seekableStreamSupervisor.isTaskReadyToPublishSegments(
            EasyMock.eq(readyTaskId),
            EasyMock.anyObject()
        )
    ).andReturn(Futures.immediateFuture(true)).atLeastOnce();

    // Expect a conflictingTaskId for which another group is currently publishing
    final String conflictingTaskId = "task2";
    EasyMock.expect(
        seekableStreamSupervisor.isTaskReadyToPublishSegments(
            EasyMock.eq(conflictingTaskId),
            EasyMock.anyObject()
        )
    ).andReturn(SettableFuture.create()).atLeastOnce();

    replayAll();
    EasyMock.replay(seekableStreamSupervisor);
    manager.start();

    final DataSourceMetadata startMetadata = TestSeekableStreamDataSourceMetadata.start(
        "topic",
        Map.of("0", "10")
    );

    final ListenableFuture<Boolean> conflictingTaskFuture =
        manager.isTaskReadyToPublishSegments(supervisorId, conflictingTaskId, startMetadata);
    Assertions.assertFalse(conflictingTaskFuture.isDone());

    final ListenableFuture<Boolean> readyTaskFuture =
        manager.isTaskReadyToPublishSegments(supervisorId, readyTaskId, startMetadata);
    Assertions.assertTrue(readyTaskFuture.isDone());
    Assertions.assertTrue(readyTaskFuture.get());
  }

  @Test
  public void test_isTaskReadyToPublishSegments_returnsFalse_whileSupervisorIsBeingReplaced() throws Exception
  {
    final String supervisorId = "supervisor1";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> oldSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);
    final SeekableStreamSupervisor<Integer, String, ByteEntity> newSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);

    final CountDownLatch stopEntered = new CountDownLatch(1);
    final CountDownLatch allowStopToFinish = new CountDownLatch(1);
    final CountDownLatch startEntered = new CountDownLatch(1);
    final CountDownLatch allowStartToFinish = new CountDownLatch(1);

    final SupervisorSpec initialSpec = new VersionedTestSupervisorSpec(supervisorId, oldSupervisor, 1, true);
    final SupervisorSpec replacementSpec = new VersionedTestSupervisorSpec(supervisorId, newSupervisor, 2, true);

    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(Map.of(supervisorId, initialSpec));
    oldSupervisor.start();
    EasyMock.expect(oldSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    oldSupervisor.stop(true);
    EasyMock.expectLastCall().andAnswer(() -> {
      stopEntered.countDown();
      Assertions.assertTrue(allowStopToFinish.await(10, TimeUnit.SECONDS));
      return null;
    });

    newSupervisor.start();
    EasyMock.expectLastCall().andAnswer(() -> {
      startEntered.countDown();
      Assertions.assertTrue(allowStartToFinish.await(10, TimeUnit.SECONDS));
      return null;
    });
    EasyMock.expect(newSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    EasyMock.expect(newSupervisor.isTaskReadyToPublishSegments(EasyMock.eq("task1"), EasyMock.anyObject()))
            .andReturn(Futures.immediateFuture(true))
            .once();
    metadataSupervisorManager.insert(EasyMock.eq(supervisorId), EasyMock.eq(replacementSpec));

    replayAll();
    EasyMock.replay(oldSupervisor, newSupervisor);

    manager.start();

    final DataSourceMetadata startMetadata = TestSeekableStreamDataSourceMetadata.start("topic", Map.of("0", "10"));
    final ExecutorService executor = Execs.singleThreaded("supervisor-replace-test-%d");
    try {
      final Future<SupervisorSpecUpdateResult> replaceFuture = executor.submit(
          () -> manager.createOrUpdateAndStartSupervisor(replacementSpec, true)
      );

      // While oldSupervisor.stop() is running, publish readiness is deferred instead of querying the stopping supervisor.
      Assertions.assertTrue(stopEntered.await(10, TimeUnit.SECONDS));
      final ListenableFuture<Boolean> duringStop =
          manager.isTaskReadyToPublishSegments(supervisorId, "task1", startMetadata);
      Assertions.assertTrue(duringStop.isDone());
      Assertions.assertFalse(duringStop.get());
      allowStopToFinish.countDown();

      // While newSupervisor.start() is running, oldSupervisor has already been removed from the map.
      Assertions.assertTrue(startEntered.await(10, TimeUnit.SECONDS));
      Assertions.assertFalse(manager.getSupervisorSpec(supervisorId).isPresent());
      final ListenableFuture<Boolean> duringStart =
          manager.isTaskReadyToPublishSegments(supervisorId, "task1", startMetadata);
      Assertions.assertTrue(duringStart.isDone());
      Assertions.assertFalse(duringStart.get());
      allowStartToFinish.countDown();

      final SupervisorSpecUpdateResult updateResult = replaceFuture.get(10, TimeUnit.SECONDS);
      Assertions.assertTrue(updateResult.isRestarted());

      // Once replacement finishes, publish readiness delegates to the new supervisor.
      final ListenableFuture<Boolean> afterReplace =
          manager.isTaskReadyToPublishSegments(supervisorId, "task1", startMetadata);
      Assertions.assertTrue(afterReplace.isDone());
      Assertions.assertTrue(afterReplace.get());
    }
    finally {
      allowStopToFinish.countDown();
      allowStartToFinish.countDown();
      executor.shutdownNow();
    }

    verifyAll();
    EasyMock.verify(oldSupervisor, newSupervisor);
  }

  @Test
  public void test_isTaskReadyToPublishSegments_clearsRestartingState_whenSuspendFails() throws Exception
  {
    final String supervisorId = "supervisor1";
    final SeekableStreamSupervisor<Integer, String, ByteEntity> oldSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);
    final SeekableStreamSupervisor<Integer, String, ByteEntity> failingSuspendedSupervisor =
        EasyMock.createMock(SeekableStreamSupervisor.class);

    final CountDownLatch startEntered = new CountDownLatch(1);
    final CountDownLatch allowStartToFail = new CountDownLatch(1);

    final SupervisorSpec initialSpec = new TestSupervisorSpec(
        supervisorId,
        oldSupervisor,
        false,
        failingSuspendedSupervisor
    );

    final Capture<SupervisorSpec> persistedSpec = Capture.newInstance();
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(Map.of(supervisorId, initialSpec));
    oldSupervisor.start();
    EasyMock.expect(oldSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();
    oldSupervisor.persistSpecBeforeStop(EasyMock.eq(metadataSupervisorManager), EasyMock.capture(persistedSpec));
    oldSupervisor.stop(true);

    failingSuspendedSupervisor.start();
    EasyMock.expectLastCall().andAnswer(() -> {
      startEntered.countDown();
      Assertions.assertTrue(allowStartToFail.await(10, TimeUnit.SECONDS));
      throw new RuntimeException("boom");
    });
    EasyMock.expect(failingSuspendedSupervisor.createAutoscaler(EasyMock.anyObject())).andReturn(null).anyTimes();

    replayAll();
    EasyMock.replay(oldSupervisor, failingSuspendedSupervisor);

    manager.start();

    final DataSourceMetadata startMetadata = TestSeekableStreamDataSourceMetadata.start("topic", Map.of("0", "10"));
    final ExecutorService executor = Execs.singleThreaded("supervisor-suspend-fail-test-%d");
    try {
      final Future<Boolean> suspendFuture = executor.submit(
          () -> manager.suspendOrResumeSupervisor(supervisorId, true)
      );

      Assertions.assertTrue(startEntered.await(10, TimeUnit.SECONDS));
      Assertions.assertFalse(manager.getSupervisorSpec(supervisorId).isPresent());
      final ListenableFuture<Boolean> duringSuspend =
          manager.isTaskReadyToPublishSegments(supervisorId, "task1", startMetadata);
      Assertions.assertTrue(duringSuspend.isDone());
      Assertions.assertFalse(duringSuspend.get());

      allowStartToFail.countDown();
      Assertions.assertThrows(Exception.class, () -> suspendFuture.get(10, TimeUnit.SECONDS));

      // After the failed replacement, the restarting flag is cleared and the missing supervisor throws NOT_FOUND.
      final DruidException exception = Assertions.assertThrows(
          DruidException.class,
          () -> manager.isTaskReadyToPublishSegments(supervisorId, "task1", startMetadata)
      );
      Assertions.assertEquals(DruidException.Category.NOT_FOUND, exception.getCategory());
    }
    finally {
      allowStartToFail.countDown();
      executor.shutdownNow();
    }

    verifyAll();
    EasyMock.verify(oldSupervisor, failingSuspendedSupervisor);
    Assertions.assertTrue(persistedSpec.getValue().isSuspended());
  }

  @Test
  public void test_isTaskReadyToPublishSegments_neverThrowsNotFound_duringConcurrentRestarts() throws Exception
  {
    final String supervisorId = "supervisor1";
    final Supervisor stubSupervisor = new Supervisor()
    {
      @Override
      public void start()
      {
      }

      @Override
      public void stop(boolean stopGracefully)
      {
      }

      @Override
      public SupervisorReport getStatus()
      {
        return null;
      }

      @Override
      public SupervisorStateManager.State getState()
      {
        return null;
      }

      @Override
      public void reset(DataSourceMetadata dataSourceMetadata)
      {
      }
    };

    final SupervisorSpec initialSpec = new TestSupervisorSpec(supervisorId, stubSupervisor);
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(Map.of(supervisorId, initialSpec));
    replayAll();

    manager.start();

    final int numReaders = Math.max(4, Runtime.getRuntime().availableProcessors() + 1);
    final CountDownLatch workersReady = new CountDownLatch(numReaders + 1);
    final CountDownLatch startSignal = new CountDownLatch(1);
    final AtomicBoolean done = new AtomicBoolean(false);
    final ExecutorService executor = Execs.multiThreaded(numReaders + 1, "supervisor-restart-concurrency-test-%d");

    try {
      final List<Future<?>> readerFutures = new ArrayList<>();
      for (int i = 0; i < numReaders; i++) {
        final String taskId = "task-" + i;
        readerFutures.add(executor.submit(() -> {
          workersReady.countDown();
          Assertions.assertTrue(startSignal.await(10, TimeUnit.SECONDS));
          while (!done.get()) {
            final Boolean ready = manager.isTaskReadyToPublishSegments(supervisorId, taskId, null).get();
            Assertions.assertNotNull(ready);
          }
          return null;
        }));
      }

      final Future<?> writerFuture = executor.submit(() -> {
        workersReady.countDown();
        Assertions.assertTrue(startSignal.await(10, TimeUnit.SECONDS));
        try {
          for (int i = 0; i < 100; i++) {
            manager.createOrUpdateAndStartSupervisor(new TestSupervisorSpec(supervisorId, stubSupervisor), false);
          }
        }
        finally {
          done.set(true);
        }
        return null;
      });

      Assertions.assertTrue(workersReady.await(10, TimeUnit.SECONDS));
      startSignal.countDown();

      writerFuture.get(30, TimeUnit.SECONDS);
      for (Future<?> readerFuture : readerFutures) {
        readerFuture.get(30, TimeUnit.SECONDS);
      }
    }
    finally {
      done.set(true);
      startSignal.countDown();
      executor.shutdownNow();
    }

    verifyAll();
  }

  @Test
  public void testResetToLatestAndBackfill() throws Exception
  {
    EasyMock.expect(metadataSupervisorManager.getLatest()).andReturn(ImmutableMap.of());
    replayAll();
    manager.start();

    final ConcurrentHashMap<String, Pair<Supervisor, SupervisorSpec>> supervisorsMap = getSupervisorsMap();
    final SeekableStreamSupervisorSpec streamSpec = EasyMock.createNiceMock(SeekableStreamSupervisorSpec.class);
    final SeekableStreamSupervisor streamSupervisor = EasyMock.createNiceMock(SeekableStreamSupervisor.class);
    final SeekableStreamSupervisorIOConfig ioConfig = EasyMock.createNiceMock(SeekableStreamSupervisorIOConfig.class);

    // non-SeekableStream supervisor → IAE
    // Use a concrete anonymous Supervisor (not a mock) to reliably fail instanceof SeekableStreamSupervisor
    final Supervisor nonStreamSupervisor = new Supervisor()
    {
      @Override
      public void start()
      {
      }

      @Override
      public void stop(boolean stopGracefully)
      {
      }

      @Override
      public SupervisorReport getStatus()
      {
        return null;
      }

      @Override
      public SupervisorStateManager.State getState()
      {
        return null;
      }

      @Override
      public void reset(DataSourceMetadata dataSourceMetadata)
      {
      }
    };
    EasyMock.expect(streamSpec.getType()).andReturn("stream").anyTimes();
    EasyMock.replay(streamSpec);
    supervisorsMap.put("id1", Pair.of(nonStreamSupervisor, streamSpec));
    Assertions.assertThrows(
        DruidException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSpec);

    // useEarliestSequenceNumber=true → IAE
    supervisorsMap.put("id1", Pair.of(streamSupervisor, streamSpec));
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(true).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // useConcurrentLocks not set (null context) → IAE
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(null).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // useConcurrentLocks=false → IAE
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(ImmutableMap.of("useConcurrentLocks", false)).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // useConcurrentLocks="true" (string) → accepted, fails at next guard (not RUNNING)
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(ImmutableMap.of("useConcurrentLocks", "true")).once();
    EasyMock.expect(streamSupervisor.getState()).andReturn(SupervisorStateManager.BasicState.SUSPENDED).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // taskLockType=APPEND → accepted, fails at next guard (not RUNNING)
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(ImmutableMap.of("taskLockType", "APPEND")).once();
    EasyMock.expect(streamSupervisor.getState()).andReturn(SupervisorStateManager.BasicState.SUSPENDED).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // supervisor not RUNNING → IAE
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(ImmutableMap.of("useConcurrentLocks", true)).once();
    EasyMock.expect(streamSupervisor.getState()).andReturn(SupervisorStateManager.BasicState.SUSPENDED).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // empty latest offsets → ISE
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(ImmutableMap.of("useConcurrentLocks", true)).once();
    EasyMock.expect(streamSupervisor.getState()).andReturn(SupervisorStateManager.BasicState.RUNNING).once();
    streamSupervisor.updatePartitionLagFromStream();
    EasyMock.expectLastCall().once();
    EasyMock.expect(streamSupervisor.getLatestSequencesFromStream()).andReturn(ImmutableMap.of()).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalStateException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );
    EasyMock.reset(streamSupervisor, streamSpec, ioConfig);

    // empty start offsets from metadata → ISE
    EasyMock.expect(streamSupervisor.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(ioConfig.isUseEarliestSequenceNumber()).andReturn(false).once();
    EasyMock.expect(streamSpec.getContext()).andReturn(ImmutableMap.of("useConcurrentLocks", true)).once();
    EasyMock.expect(streamSupervisor.getState()).andReturn(SupervisorStateManager.BasicState.RUNNING).once();
    streamSupervisor.updatePartitionLagFromStream();
    EasyMock.expectLastCall().once();
    EasyMock.expect(streamSupervisor.getLatestSequencesFromStream()).andReturn(ImmutableMap.of("0", 100L)).once();
    EasyMock.expect(streamSupervisor.getOffsetsFromMetadataStorage()).andReturn(ImmutableMap.of()).once();
    EasyMock.replay(streamSupervisor, streamSpec, ioConfig);
    Assertions.assertThrows(
        IllegalStateException.class,
        () -> manager.resetToLatestAndBackfill("id1", null)
    );

    verifyAll();
  }

  @Test
  public void testCreateBackfillSpec()
  {
    final TestBackfillSupervisorSpec.IOConfig ioConfig = new TestBackfillSupervisorSpec.IOConfig("test-stream", null, null);
    final TestBackfillSupervisorSpec.IngestionSpec ingestionSpec = new TestBackfillSupervisorSpec.IngestionSpec(ioConfig);
    final SeekableStreamSupervisorSpec sourceSpec = new TestBackfillSupervisorSpec("original-id", ingestionSpec);

    final BoundedStreamConfig boundedStreamConfig = new BoundedStreamConfig(
        ImmutableMap.of("0", 100L),
        ImmutableMap.of("0", 200L)
    );

    // Without overriding taskCount
    final SupervisorSpec backfillSpec = sourceSpec.createBackfillSpec("backfill-id", boundedStreamConfig, null);
    Assertions.assertEquals("backfill-id", backfillSpec.getId());
    final TestBackfillSupervisorSpec backfillCast = (TestBackfillSupervisorSpec) backfillSpec;
    final BoundedStreamConfig actualConfig = backfillCast.getSpec().getIOConfig().getBoundedStreamConfig();
    Assertions.assertNotNull(actualConfig);
    Assertions.assertEquals(ImmutableMap.of("0", 100L), actualConfig.getStartSequenceNumbers());
    Assertions.assertEquals(ImmutableMap.of("0", 200L), actualConfig.getEndSequenceNumbers());
    Assertions.assertEquals(1, backfillCast.getSpec().getIOConfig().getTaskCount());

    // With overriding taskCount
    final SupervisorSpec backfillSpecWithCount = sourceSpec.createBackfillSpec("backfill-id-2", boundedStreamConfig, 5);
    Assertions.assertEquals("backfill-id-2", backfillSpecWithCount.getId());
    final TestBackfillSupervisorSpec backfillWithCount = (TestBackfillSupervisorSpec) backfillSpecWithCount;
    Assertions.assertEquals(5, backfillWithCount.getSpec().getIOConfig().getTaskCount());
  }

  private static class TestSupervisorSpec implements SupervisorSpec
  {
    private final String id;
    private final Supervisor supervisor;
    private final boolean suspended;
    private final Supervisor suspendedSupervisor;


    TestSupervisorSpec(String id, Supervisor supervisor)
    {
      this(id, supervisor, false, null);
    }

    TestSupervisorSpec(String id, Supervisor supervisor, boolean suspended, Supervisor suspendedSupervisor)
    {
      this.id = id;
      this.supervisor = supervisor;
      this.suspended = suspended;
      this.suspendedSupervisor = suspendedSupervisor;
    }

    @Override
    public SupervisorSpec createSuspendedSpec()
    {
      return new TestSupervisorSpec(id, suspendedSupervisor, true, supervisor);
    }

    @Override
    public SupervisorSpec createRunningSpec()
    {
      return new TestSupervisorSpec(id, suspendedSupervisor, false, supervisor);
    }

    @Override
    public String getId()
    {
      return id;
    }

    @Override
    public Supervisor createSupervisor()
    {
      return supervisor;
    }

    @Override
    public boolean isSuspended()
    {
      return suspended;
    }

    @Override
    public String getType()
    {
      return "TestSupervisorSpec";
    }

    @Override
    public String getSource()
    {
      return null;
    }

    @Override
    public List<String> getDataSources()
    {
      return Collections.singletonList(id);
    }
  }

  @JsonTypeName("testBackfill")
  private static class TestBackfillSupervisorSpec extends SeekableStreamSupervisorSpec
  {
    @JsonCreator
    TestBackfillSupervisorSpec(
        @JsonProperty("id") String id,
        @JsonProperty("spec") IngestionSpec ingestionSpec
    )
    {
      super(
          id,
          ingestionSpec,
          ImmutableMap.of("useConcurrentLocks", true),
          false,
          null, null, null, null,
          MAPPER,
          null, null, null, null
      );
    }

    @Override
    public Supervisor createSupervisor()
    {
      return null;
    }

    @Override
    public String getType()
    {
      return "testBackfill";
    }

    @Override
    public String getSource()
    {
      return "test-stream";
    }

    @Override
    protected SeekableStreamSupervisorSpec toggleSuspend(boolean suspend)
    {
      return this;
    }

    @Override
    public SeekableStreamSupervisorSpec createBackfillSpec(
        String backfillId,
        BoundedStreamConfig boundedStreamConfig,
        @Nullable Integer taskCount
    )
    {
      return new TestBackfillSupervisorSpec(
          backfillId,
          new IngestionSpec(new IOConfig(getSpec().getIOConfig().getStream(), taskCount, boundedStreamConfig))
      );
    }

    @Override
    public Builder<?> toBuilder()
    {
      throw new UnsupportedOperationException();
    }

    @JsonTypeName("testBackfillIngestionSpec")
    static class IngestionSpec extends SeekableStreamSupervisorIngestionSpec
    {
      @JsonCreator
      IngestionSpec(
          @JsonProperty("ioConfig") IOConfig ioConfig
      )
      {
        super(
            DataSchema.builder()
                      .withDataSource("testDS")
                      .withTimestamp(new TimestampSpec("time", "auto", null))
                      .withDimensions(new DimensionsSpec(Collections.emptyList()))
                      .build(),
            ioConfig,
            null
        );
      }
    }

    @JsonTypeName("testBackfillIOConfig")
    static class IOConfig extends SeekableStreamSupervisorIOConfig
    {
      @JsonCreator
      IOConfig(
          @JsonProperty("stream") String stream,
          @JsonProperty("taskCount") Integer taskCount,
          @JsonProperty("boundedStreamConfig") BoundedStreamConfig boundedStreamConfig
      )
      {
        super(stream, null, 1, taskCount, null, null, null, false, null, null, null, null, LagAggregator.DEFAULT, null, null, null, null, boundedStreamConfig);
      }

      @Override
      public SupervisorIOConfigBuilder<?, ?> toBuilder()
      {
        return new SupervisorIOConfigBuilder.DefaultSupervisorIOConfigBuilder().copyFromBase(this);
      }
    }
  }

  /**
   * A {@link TestSupervisorSpec} with an explicitly-serialized {@code version} field, so two specs
   * sharing the same id can still differ in their serialized form (the base spec serializes only
   * id-derived properties).
   */
  private static class VersionedTestSupervisorSpec extends TestSupervisorSpec
  {
    private final int version;
    private final boolean requireRestart;

    VersionedTestSupervisorSpec(String id, Supervisor supervisor, int version)
    {
      this(id, supervisor, version, false);
    }

    VersionedTestSupervisorSpec(String id, Supervisor supervisor, int version, boolean requireRestart)
    {
      super(id, supervisor);
      this.version = version;
      this.requireRestart = requireRestart;
    }

    @JsonProperty
    public int getVersion()
    {
      return version;
    }

    /**
     * Lets a test model either a no-restart change (default) or a restart-requiring change.
     * Invoked on therunning spec, so this models whether the running supervisor requires a restart.
     * The default {@link SupervisorSpec#getActionOnUpdateTo} is conservative and
     * returns {@link SupervisorSpecUpdateAction#RESTART_SUPERVISOR_AND_TASKS}.
     */
    @Override
    public SupervisorSpecUpdateAction getActionOnUpdateTo(SupervisorSpec proposedSpec)
    {
      return requireRestart ? SupervisorSpecUpdateAction.RESTART_SUPERVISOR_AND_TASKS : SupervisorSpecUpdateAction.NONE;
    }
  }

  private static class MergingVersionedTestSupervisorSpec extends TestSupervisorSpec
  {
    @Nullable
    private Integer version;

    MergingVersionedTestSupervisorSpec(
        final String id,
        final Supervisor supervisor,
        @Nullable final Integer version
    )
    {
      super(id, supervisor);
      this.version = version;
    }

    @JsonProperty
    @Nullable
    public Integer getVersion()
    {
      return version;
    }

    @Override
    public void merge(@Nullable final SupervisorSpec existingSpec)
    {
      if (version == null && existingSpec instanceof MergingVersionedTestSupervisorSpec) {
        version = ((MergingVersionedTestSupervisorSpec) existingSpec).version;
      }
    }
  }
}
