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

package org.apache.druid.server.coordination;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.segment.loading.SegmentLoaderConfig;
import org.apache.druid.segment.loading.SegmentLoadingException;
import org.apache.druid.segment.loading.StorageLocationConfig;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.coordination.SegmentChangeStatus.State;
import org.apache.druid.server.http.SegmentLoadingMode;
import org.apache.druid.test.utils.TestSegmentCacheManager;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.druid.segment.TestSegmentUtils.makeSegment;

public class SegmentLoadDropHandlerTest
{
  private TestDataSegmentAnnouncer segmentAnnouncer;
  private List<Runnable> scheduledRunnable;
  private SegmentLoaderConfig segmentLoaderConfig;
  private ScheduledExecutorFactory scheduledExecutorFactory;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @BeforeEach
  public void setUp() throws IOException
  {
    final File segmentCacheDir = temporaryFolder.newFolder();

    scheduledRunnable = new ArrayList<>();
    segmentAnnouncer = new TestDataSegmentAnnouncer();
    segmentLoaderConfig = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(5)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    scheduledExecutorFactory = (corePoolSize, nameFormat) ->
      // Override normal behavior by adding the runnable to a list so that you can make sure
      // all the scheduled runnables are executed by explicitly calling run() on each item in the list
      new ScheduledThreadPoolExecutor(corePoolSize, Execs.makeThreadFactory(nameFormat))
      {
        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit)
        {
          scheduledRunnable.add(command);
          return null;
        }
      };

    EmittingLogger.registerEmitter(new StubServiceEmitter());
  }

  /**
   * Steps:
   * <ul>
   * <li> {@code removeSegment()} schedules a delete runnable to deletes segment files. </li>
   * <li> {@code addSegment()} succesfully loads the segment and announces it. </li>
   * <li> scheduled delete task executes and realizes it should not delete the segment files. </li>
   * </ul>
   */
  @Test
  public void testSegmentLoading1()
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    final DataSegment segment = makeSegment("test", "1", Intervals.of("P1d/2011-04-01"));

    handler.removeSegment(segment, DataSegmentChangeCallback.NOOP);

    Assertions.assertFalse(segmentAnnouncer.getObservedSegments().contains(segment));

    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);

    // Make sure the scheduled runnable that "deletes" segment files has been executed.
    // Because another addSegment() call is executed, which removes the segment from segmentsToDelete field in
    // SegmentLoadDropHandler, the scheduled runnable will not actually delete segment files.
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    Assertions.assertEquals(ImmutableList.of(segment), cacheManager.getObservedSegments());
    Assertions.assertEquals(ImmutableList.of(), cacheManager.getObservedBootstrapSegments());

    Assertions.assertEquals(ImmutableList.of(segment), segmentAnnouncer.getObservedSegments());
    Assertions.assertFalse(
        cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
        "segment files shouldn't be deleted"
    );
  }

  /**
   * Steps:
   * <ul>
   * <li> {@code addSegment()} succesfully loads the segment and announces it. </li>
   * <li> {@code removeSegment()} unannounces the segment and schedules a delete runnable to delete segment files. </li>
   * <li> {@code addSegment()} calls {@code loadSegment()} and announces it again. </li>
   * <li> scheduled delete task executes and realizes it should not delete the segment files. </li>
   * </ul>
   */
  @Test
  public void testSegmentLoading2()
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    // handler.start();

    // Assert.assertEquals(1, serverAnnouncer.getObservedCount());

    final DataSegment segment = makeSegment("test", "1", Intervals.of("P1d/2011-04-01"));

    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);

    Assertions.assertTrue(segmentAnnouncer.getObservedSegments().contains(segment));

    handler.removeSegment(segment, DataSegmentChangeCallback.NOOP);

    Assertions.assertFalse(segmentAnnouncer.getObservedSegments().contains(segment));

    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);

    // Make sure the scheduled runnable that "deletes" segment files has been executed.
    // Because another addSegment() call is executed, which removes the segment from segmentsToDelete field in
    // SegmentLoadDropHandler, the scheduled runnable will not actually delete segment files.
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }

    // The same segment reference will be fetched more than once in the above sequence, but the segment should
    // be loaded only once onto the page cache.
    Assertions.assertEquals(ImmutableList.of(segment, segment), cacheManager.getObservedSegments());
    Assertions.assertEquals(ImmutableList.of(), cacheManager.getObservedBootstrapSegments());

    Assertions.assertTrue(segmentAnnouncer.getObservedSegments().contains(segment));
    Assertions.assertFalse(
        cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
        "segment files shouldn't be deleted"
    );
  }

  @Test
  public void testFailedReloadKeepsTheSegmentServing()
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    cacheManager.failLoadsAfter(1);
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    final DataSegment segment = makeSegment("test", "1", Intervals.of("P1d/2011-04-01"));

    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);
    Assertions.assertTrue(segmentManager.isSegmentLoaded(segment));
    Assertions.assertTrue(segmentAnnouncer.getObservedSegments().contains(segment));

    // Second request for the same segment is a reload, and this cache manager fails it.
    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }

    Assertions.assertTrue(
        segmentManager.isSegmentLoaded(segment),
        "a failed reload must leave the replica in the timeline, still queryable"
    );
    Assertions.assertTrue(
        segmentAnnouncer.getObservedSegments().contains(segment),
        "a failed reload must not unannounce the replica, the coordinator still counts it and asks again"
    );
    Assertions.assertFalse(
        cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
        "a failed reload must not drop the replica's cached data"
    );
  }

  @Test
  public void testFailedFirstLoadIsStillCleanedUp()
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    cacheManager.failLoadsAfter(0);
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    final DataSegment segment = makeSegment("test", "1", Intervals.of("P1d/2011-04-01"));

    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }

    Assertions.assertFalse(segmentManager.isSegmentLoaded(segment));
    Assertions.assertFalse(segmentAnnouncer.getObservedSegments().contains(segment));
    Assertions.assertTrue(
        cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
        "a failed new load is cleaned up"
    );
  }

  @Test
  public void testFailedLoadPreservesAReplicaThatAppearedWhileItWasLoading()
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    final DataSegment segment = makeSegment("test", "1", Intervals.of("P1d/2011-04-01"));

    // Stand in for the concurrent loader: the segment lands in the timeline, then this load fails. A snapshot taken
    // before the load would have said "not serving" and torn the replica down.
    cacheManager.failLoadsAfter(1);
    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);
    Assertions.assertTrue(segmentManager.isSegmentLoaded(segment), "precondition: the replica is serving");
    segmentAnnouncer.getObservedSegments().clear();
    segmentAnnouncer.announceSegment(segment);

    handler.addSegment(segment, DataSegmentChangeCallback.NOOP, null);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }

    Assertions.assertTrue(segmentManager.isSegmentLoaded(segment), "the serving replica stays in the timeline");
    Assertions.assertTrue(
        segmentAnnouncer.getObservedSegments().contains(segment),
        "and stays announced"
    );
    Assertions.assertFalse(
        cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
        "and keeps its cached data"
    );
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testProcessBatch() throws Exception
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    DataSegment segment1 = makeSegment("batchtest1", "1", Intervals.of("P1d/2011-04-01"));
    DataSegment segment2 = makeSegment("batchtest2", "1", Intervals.of("P1d/2011-04-01"));

    List<DataSegmentChangeRequest> batch = ImmutableList.of(
        new SegmentChangeRequestLoad(segment1),
        new SegmentChangeRequestDrop(segment2)
    );

    ListenableFuture<List<DataSegmentChangeResponse>> future = handler.processBatch(batch, SegmentLoadingMode.TURBO);

    Map<DataSegmentChangeRequest, SegmentChangeStatus> expectedStatusMap = new HashMap<>();
    expectedStatusMap.put(batch.get(0), SegmentChangeStatus.pending(SegmentLoadingMode.TURBO));
    expectedStatusMap.put(batch.get(1), SegmentChangeStatus.success());
    List<DataSegmentChangeResponse> result = future.get();
    for (DataSegmentChangeResponse requestAndStatus : result) {
      Assertions.assertEquals(expectedStatusMap.get(requestAndStatus.getRequest()), requestAndStatus.getStatus());
    }

    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }

    result = handler.processBatch(ImmutableList.of(new SegmentChangeRequestLoad(segment1)), SegmentLoadingMode.TURBO).get();
    Assertions.assertEquals(SegmentChangeStatus.success(SegmentLoadingMode.TURBO), result.get(0).getStatus());

    Assertions.assertEquals(ImmutableList.of(segment1), segmentAnnouncer.getObservedSegments());

    final ImmutableList<DataSegment> expectedSegments = ImmutableList.of(segment1);
    Assertions.assertEquals(expectedSegments, cacheManager.getObservedSegments());
    Assertions.assertEquals(ImmutableList.of(), cacheManager.getObservedBootstrapSegments());
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testProcessBatchDuplicateLoadRequestsWhenFirstRequestFailsSecondRequestShouldSucceed() throws Exception
  {
    final SegmentManager segmentManager = Mockito.mock(SegmentManager.class);
    // loadSegment returns DataSegment, so doNothing() would be rejected by Mockito. Throw on the first call,
    // then return the input segment on subsequent calls (the announcement path uses the returned segment).
    Mockito.when(segmentManager.loadSegment(ArgumentMatchers.any()))
           .thenThrow(new RuntimeException("segment loading failure test"))
           .thenAnswer(invocation -> invocation.getArgument(0));

    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);


    DataSegment segment1 = makeSegment("batchtest1", "1", Intervals.of("P1d/2011-04-01"));
    List<DataSegmentChangeRequest> batch = ImmutableList.of(new SegmentChangeRequestLoad(segment1));

    ListenableFuture<List<DataSegmentChangeResponse>> future = handler.processBatch(batch, SegmentLoadingMode.NORMAL);

    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    List<DataSegmentChangeResponse> result = future.get();
    Assertions.assertEquals(State.FAILED, result.get(0).getStatus().getState());
    Assertions.assertEquals(ImmutableList.of(), segmentAnnouncer.getObservedSegments());

    future = handler.processBatch(batch, SegmentLoadingMode.NORMAL);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    result = future.get();
    Assertions.assertEquals(SegmentChangeStatus.success(SegmentLoadingMode.NORMAL), result.get(0).getStatus());
    Assertions.assertEquals(ImmutableList.of(segment1, segment1), segmentAnnouncer.getObservedSegments());

  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testProcessBatchLoadDropLoadSequenceForSameSegment() throws Exception
  {
    final SegmentManager segmentManager = Mockito.mock(SegmentManager.class);
    // loadSegment returns DataSegment; return the input so the announcement path sees a plain DataSegment.
    Mockito.when(segmentManager.loadSegment(ArgumentMatchers.any()))
           .thenAnswer(invocation -> invocation.getArgument(0));
    Mockito.doNothing().when(segmentManager).dropSegment(ArgumentMatchers.any());

    final File storageDir = temporaryFolder.newFolder();
    final SegmentLoaderConfig noAnnouncerSegmentLoaderConfig = SegmentLoaderConfig.builder()
        .infoDir(storageDir)
        .numLoadingThreads(5)
        .announceIntervalMillis(0)
        .locations(new StorageLocationConfig(storageDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(
        noAnnouncerSegmentLoaderConfig,
        segmentManager
    );


    final DataSegment segment1 = makeSegment("batchtest1", "1", Intervals.of("P1d/2011-04-01"));
    List<DataSegmentChangeRequest> batch = ImmutableList.of(new SegmentChangeRequestLoad(segment1));

    // Request 1: Load the segment
    ListenableFuture<List<DataSegmentChangeResponse>> future = handler.processBatch(batch, SegmentLoadingMode.NORMAL);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    List<DataSegmentChangeResponse> result = future.get();
    Assertions.assertEquals(State.SUCCESS, result.get(0).getStatus().getState());
    Assertions.assertEquals(ImmutableList.of(segment1), segmentAnnouncer.getObservedSegments());
    scheduledRunnable.clear();

    // Request 2: Drop the segment
    batch = ImmutableList.of(new SegmentChangeRequestDrop(segment1));
    future = handler.processBatch(batch, SegmentLoadingMode.NORMAL);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    result = future.get();
    Assertions.assertEquals(State.SUCCESS, result.get(0).getStatus().getState());
    Assertions.assertEquals(ImmutableList.of(), segmentAnnouncer.getObservedSegments());
    Assertions.assertFalse(segmentAnnouncer.getObservedSegments().contains(segment1)); //
    scheduledRunnable.clear();

    // check invocations after a load-drop sequence
    Mockito.verify(segmentManager, Mockito.times(1))
           .loadSegment(ArgumentMatchers.any());
    Mockito.verify(segmentManager, Mockito.times(1))
           .dropSegment(ArgumentMatchers.any());

    // Request 3: Reload the segment
    batch = ImmutableList.of(new SegmentChangeRequestLoad(segment1));
    future = handler.processBatch(batch, SegmentLoadingMode.NORMAL);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    result = future.get();
    Assertions.assertEquals(State.SUCCESS, result.get(0).getStatus().getState());
    Assertions.assertEquals(ImmutableList.of(segment1), segmentAnnouncer.getObservedSegments());
    scheduledRunnable.clear();

    // check invocations - 1 more load has happened
    Mockito.verify(segmentManager, Mockito.times(2))
           .loadSegment(ArgumentMatchers.any());
    Mockito.verify(segmentManager, Mockito.times(1))
           .dropSegment(ArgumentMatchers.any());

    // Request 4: Try to reload the segment - segment is loaded and announced again
    batch = ImmutableList.of(new SegmentChangeRequestLoad(segment1));
    future = handler.processBatch(batch, SegmentLoadingMode.NORMAL);
    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    result = future.get();
    Assertions.assertEquals(State.SUCCESS, result.get(0).getStatus().getState());
    Assertions.assertEquals(ImmutableList.of(segment1, segment1), segmentAnnouncer.getObservedSegments());
    scheduledRunnable.clear();

    // check invocations - the load segment counter should bump up
    Mockito.verify(segmentManager, Mockito.times(3))
           .loadSegment(ArgumentMatchers.any());
    Mockito.verify(segmentManager, Mockito.times(1))
           .dropSegment(ArgumentMatchers.any());

  }

  /**
   * The coordinator sends a drop again while the delayed drop from the first request is still pending. The second
   * request must report success, and the segment files must be dropped once.
   */
  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testProcessBatchDuplicateDropRequestWhileDropIsPendingShouldSucceed() throws Exception
  {
    final SegmentManager segmentManager = Mockito.mock(SegmentManager.class);
    Mockito.doNothing().when(segmentManager).dropSegment(ArgumentMatchers.any());

    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);

    final DataSegment segment = makeSegment("batchtest1", "1", Intervals.of("P1d/2011-04-01"));
    final List<DataSegmentChangeRequest> batch = ImmutableList.of(new SegmentChangeRequestDrop(segment));

    // Request 1: the drop is scheduled, but the scheduled runnable does not run yet.
    List<DataSegmentChangeResponse> result = handler.processBatch(batch, SegmentLoadingMode.NORMAL).get();
    Assertions.assertEquals(SegmentChangeStatus.success(), result.get(0).getStatus());
    Assertions.assertEquals(1, scheduledRunnable.size());
    Assertions.assertEquals(ImmutableList.of(segment), ImmutableList.copyOf(handler.getSegmentsToDelete()));

    // Request 2: the same drop arrives while the first drop is pending.
    result = handler.processBatch(batch, SegmentLoadingMode.NORMAL).get();
    Assertions.assertEquals(SegmentChangeStatus.success(), result.get(0).getStatus());
    Assertions.assertEquals(1, scheduledRunnable.size(), "The duplicate drop must not schedule another drop");

    for (Runnable runnable : scheduledRunnable) {
      runnable.run();
    }
    Mockito.verify(segmentManager, Mockito.times(1)).dropSegment(segment);
    Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty());
  }

  /**
   * A load finishes, and its callback resolves the waiting futures, after {@code processBatch()} has seen it as
   * pending but before the future for the batch has been registered. The future must still be resolved right away,
   * rather than waiting for another request to finish or for the HTTP request to time out.
   */
  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testProcessBatchResolvesWhenLoadFinishesBeforeFutureIsRegistered() throws Exception
  {
    final SegmentManager segmentManager = Mockito.mock(SegmentManager.class);
    Mockito.when(segmentManager.loadSegment(ArgumentMatchers.any()))
           .thenAnswer(invocation -> invocation.getArgument(0));

    // Holds back each submitted load until the next one is submitted, and then runs it on the submitting thread.
    // The first load thus finishes after processBatch() has checked its status, and the second load never finishes.
    final List<Runnable> heldLoads = new ArrayList<>();
    final ScheduledThreadPoolExecutor normalLoadExec =
        new ScheduledThreadPoolExecutor(1, Execs.makeThreadFactory("LoadDropHandlerTest-[%d]"))
        {
          @Override
          public Future<?> submit(Runnable task)
          {
            if (!heldLoads.isEmpty()) {
              heldLoads.remove(0).run();
            }
            heldLoads.add(task);
            return null;
          }
        };

    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        normalLoadExec,
        (ThreadPoolExecutor) scheduledExecutorFactory.create(5, "TurboSegmentLoadDropHandlerTest-[%d]")
    );

    final DataSegment segment1 = makeSegment("batchtest1", "1", Intervals.of("P1d/2011-04-01"));
    final DataSegment segment2 = makeSegment("batchtest2", "1", Intervals.of("P1d/2011-04-01"));
    final List<DataSegmentChangeRequest> batch = ImmutableList.of(
        new SegmentChangeRequestLoad(segment1),
        new SegmentChangeRequestLoad(segment2)
    );

    final ListenableFuture<List<DataSegmentChangeResponse>> future =
        handler.processBatch(batch, SegmentLoadingMode.NORMAL);
    Assertions.assertEquals(1, heldLoads.size(), "Loads must go through the overridden submit() to force the race");
    Assertions.assertTrue(future.isDone());

    final Map<DataSegmentChangeRequest, SegmentChangeStatus> expectedStatusMap = Map.of(
        batch.get(0), SegmentChangeStatus.success(SegmentLoadingMode.NORMAL),
        batch.get(1), SegmentChangeStatus.pending(SegmentLoadingMode.NORMAL)
    );
    for (DataSegmentChangeResponse requestAndStatus : future.get()) {
      Assertions.assertEquals(expectedStatusMap.get(requestAndStatus.getRequest()), requestAndStatus.getStatus());
    }
    Assertions.assertEquals(ImmutableList.of(segment1), segmentAnnouncer.getObservedSegments());
  }

  @ParameterizedTest
  @EnumSource(SegmentLoadingMode.class)
  public void testDefaultStatusCacheRetainsPendingRequests(SegmentLoadingMode mode) throws Exception
  {
    final List<Runnable> submittedLoads = new ArrayList<>();
    scheduledExecutorFactory = (corePoolSize, nameFormat) ->
        new ScheduledThreadPoolExecutor(corePoolSize, Execs.makeThreadFactory(nameFormat))
        {
          @Override
          public Future<?> submit(Runnable task)
          {
            final FutureTask<?> future = new FutureTask<>(task, null);
            submittedLoads.add(future);
            return future;
          }
        };
    final SegmentManager segmentManager = new SegmentManager(new TestSegmentCacheManager());
    final SegmentLoadDropHandler handler = initSegmentLoadDropHandler(segmentManager);
    final List<DataSegmentChangeRequest> batch = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      batch.add(new SegmentChangeRequestLoad(makeSegment("batch" + i, "1", Intervals.of("P1d/2011-04-01"))));
    }

    final ListenableFuture<List<DataSegmentChangeResponse>> first = handler.processBatch(batch, mode);
    final ListenableFuture<List<DataSegmentChangeResponse>> second = handler.processBatch(batch, mode);
    // Both loading executors hold submitted tasks so repeated polls see only pending requests.
    Assertions.assertEquals(100, submittedLoads.size());
    Assertions.assertFalse(first.isDone());
    Assertions.assertFalse(second.isDone());
    for (final Runnable runnable : submittedLoads) {
      runnable.run();
    }
    // Each long poll resolves on the first completion, returning the remaining requests as pending.
    for (final List<DataSegmentChangeResponse> responses : ImmutableList.of(
        first.get(1, TimeUnit.SECONDS),
        second.get(1, TimeUnit.SECONDS)
    )) {
      Assertions.assertEquals(100, responses.size());
      Assertions.assertEquals(1, responses.stream().filter(r -> r.getStatus().getState() == State.SUCCESS).count());
      Assertions.assertEquals(99, responses.stream().filter(r -> r.getStatus().getState() == State.PENDING).count());
    }
    Assertions.assertEquals(100, segmentAnnouncer.getObservedSegments().size());
  }

  /**
   * Reproduces the minimal race from issue #21238: a drop arrives while a load of the same segment is in flight.
   * When the load finishes after the drop has unannounced the segment and scheduled a delayed drop, the handler must
   * not re-announce the segment, must report the load as failed, and the delayed drop must remove the segment files.
   */
  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDropDuringInFlightLoadDoesNotReannounceSegment() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("race_minimal", "1", Intervals.of("P1d/2011-04-01"));

    final CountDownLatch loadStarted = new CountDownLatch(1);
    final CountDownLatch releaseLoad = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment s) throws SegmentLoadingException
      {
        if (s.equals(segment)) {
          loadStarted.countDown();
          try {
            if (!releaseLoad.await(10, TimeUnit.SECONDS)) {
              throw new SegmentLoadingException("Timed out waiting to release load for [%s]", s.getId());
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SegmentLoadingException(e, "Interrupted while waiting to release load for [%s]", s.getId());
          }
        }
        return super.load(s);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();
    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(5)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(200)
        .build();

    final ScheduledExecutorService normalExec = Executors.newScheduledThreadPool(
        4,
        Execs.makeThreadFactory("LoadDropRaceTest-normal-%d")
    );
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("LoadDropRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS), "Load should have started");

      handler.removeSegment(segment, DataSegmentChangeCallback.NOOP);
      Assertions.assertFalse(announced.contains(segment));

      releaseLoad.countDown();
      final List<DataSegmentChangeResponse> loadResult = loadFuture.get(10, TimeUnit.SECONDS);

      // Wait for the delayed drop to complete.
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!handler.getSegmentsToDelete().isEmpty() && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }

      Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty(), "Delayed drop should have completed");
      Assertions.assertTrue(
          cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
          "Delayed drop should have deleted segment files"
      );
      Assertions.assertFalse(segmentManager.isSegmentLoaded(segment), "Segment should not remain loaded");
      Assertions.assertFalse(
          announced.contains(segment),
          "Segment must not remain announced after its delayed drop deleted the files"
      );
      Assertions.assertEquals(
          State.FAILED,
          loadResult.get(0).getStatus().getState(),
          "Load that finishes after a drop arrives should report FAILED"
      );
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  /**
   * Reproduces the production sequence from issue #21238: request-status cache eviction causes a duplicate load of a
   * segment while the first load is still in flight. Load 1 announces the segment, a drop unannounces it and
   * schedules a delayed drop, and then load 2 finishes. The handler must not re-announce the segment, must report
   * load 2 as failed, and the delayed drop must remove the segment files.
   */
  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDropDuringDuplicateLoadAfterStatusEvictionDoesNotReannounceSegment() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("race_eviction", "1", Intervals.of("P1d/2011-04-01"));

    final AtomicInteger targetLoadCalls = new AtomicInteger(0);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);
    final CountDownLatch load2Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad2 = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment s) throws SegmentLoadingException
      {
        if (s.equals(segment)) {
          final int call = targetLoadCalls.incrementAndGet();
          try {
            if (call == 1) {
              load1Started.countDown();
              if (!releaseLoad1.await(10, TimeUnit.SECONDS)) {
                throw new SegmentLoadingException("Timed out waiting to release load 1 for [%s]", s.getId());
              }
            } else if (call == 2) {
              load2Started.countDown();
              if (!releaseLoad2.await(10, TimeUnit.SECONDS)) {
                throw new SegmentLoadingException("Timed out waiting to release load 2 for [%s]", s.getId());
              }
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SegmentLoadingException(e, "Interrupted while waiting to release load for [%s]", s.getId());
          }
        }
        return super.load(s);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();
    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(5)
        .statusQueueMaxSize(2)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(200)
        .build();

    final CountDownLatch load2TaskFinished = new CountDownLatch(1);
    final AtomicInteger submittedTasks = new AtomicInteger(0);
    final ScheduledExecutorService normalExec = new ScheduledThreadPoolExecutor(
        5,
        Execs.makeThreadFactory("LoadDropEvictionRaceTest-normal-%d")
    )
    {
      @Override
      public Future<?> submit(Runnable task)
      {
        // Task 1 is load 1, tasks 2-4 are other1-other3, task 5 is duplicate load 2.
        final int taskNum = submittedTasks.incrementAndGet();
        if (taskNum == 5) {
          return super.submit(() -> {
            try {
              task.run();
            }
            finally {
              load2TaskFinished.countDown();
            }
          });
        }
        return super.submit(task);
      }
    };
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("LoadDropEvictionRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      // Start load 1 of target segment (blocked).
      final ListenableFuture<List<DataSegmentChangeResponse>> load1Future = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS), "Load 1 should have started");

      // Load 3 other segments in one batch so all 3 enter the size-2 requestStatuses cache and evict target segment.
      final List<DataSegmentChangeRequest> otherLoads = ImmutableList.of(
          new SegmentChangeRequestLoad(makeSegment("other1", "1", Intervals.of("P1d/2011-04-01"))),
          new SegmentChangeRequestLoad(makeSegment("other2", "1", Intervals.of("P1d/2011-04-01"))),
          new SegmentChangeRequestLoad(makeSegment("other3", "1", Intervals.of("P1d/2011-04-01")))
      );
      final ListenableFuture<List<DataSegmentChangeResponse>> otherFuture = handler.processBatch(
          otherLoads,
          SegmentLoadingMode.NORMAL
      );

      // Re-send load of target segment; eviction causes a second concurrent load to start.
      final ListenableFuture<List<DataSegmentChangeResponse>> load2Future = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load2Started.await(10, TimeUnit.SECONDS), "Duplicate load 2 should have started");
      otherFuture.get(10, TimeUnit.SECONDS);

      // Release load 1 so the segment becomes announced.
      releaseLoad1.countDown();
      final long announceDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!announced.contains(segment) && System.nanoTime() < announceDeadline) {
        Thread.sleep(20);
      }
      Assertions.assertTrue(announced.contains(segment), "Load 1 should have announced the segment");
      load1Future.get(10, TimeUnit.SECONDS);

      // Drop the segment while load 2 is still in flight.
      handler.removeSegment(segment, DataSegmentChangeCallback.NOOP);
      Assertions.assertFalse(announced.contains(segment), "Drop should have unannounced the segment");

      // Release load 2 after the drop and wait for it to finish.
      // (load2Future may already have resolved as PENDING when load 1 or otherLoads completed.)
      releaseLoad2.countDown();
      Assertions.assertTrue(load2TaskFinished.await(10, TimeUnit.SECONDS), "Duplicate load 2 should have finished");
      load2Future.get(10, TimeUnit.SECONDS);

      // Wait for the delayed drop to complete.
      final long dropDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!handler.getSegmentsToDelete().isEmpty() && System.nanoTime() < dropDeadline) {
        Thread.sleep(20);
      }

      Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty(), "Delayed drop should have completed");
      Assertions.assertTrue(
          cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
          "Delayed drop should have deleted segment files"
      );
      Assertions.assertFalse(segmentManager.isSegmentLoaded(segment), "Segment should not remain loaded");
      Assertions.assertFalse(
          announced.contains(segment),
          "Segment must not remain announced after its delayed drop deleted the files"
      );
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testLoadDoesNotAnnounceAfterDropCompletesBeforePostLoadCheck() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("completed_drop_race", "1", Intervals.of("P1d/2011-04-01"));
    final CountDownLatch loadStarted = new CountDownLatch(1);
    final CountDownLatch releaseLoad = new CountDownLatch(1);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final AtomicInteger removeInfoCalls = new AtomicInteger(0);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          loadStarted.countDown();
          try {
            if (!releaseLoad.await(10, TimeUnit.SECONDS)) {
              throw new SegmentLoadingException("Timed out waiting to release load for [%s]", seg.getId());
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SegmentLoadingException(e, "Interrupted while waiting to release load for [%s]", seg.getId());
          }
        }
        return super.load(seg);
      }

      @Override
      public void removeInfoFile(DataSegment seg)
      {
        if (seg.equals(segment)) {
          removeInfoCalls.incrementAndGet();
        }
        super.removeInfoFile(seg);
      }

      @Override
      public void drop(DataSegment seg)
      {
        if (seg.equals(segment)) {
          dropCalls.incrementAndGet();
        }
        super.drop(seg);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager);

    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(2)
        .statusQueueMaxSize(10)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    final ScheduledExecutorService normalExec = new ScheduledThreadPoolExecutor(
        2,
        Execs.makeThreadFactory("CompletedDropRaceTest-normal-%d")
    );
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("CompletedDropRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );

      Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS), "Load should have started");

      // Run a drop to completion (including removing its drop latch) before the in-flight load finishes.
      handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty(), "Drop latch should already be removed");
      Assertions.assertEquals(1, dropCalls.get());
      Assertions.assertEquals(1, removeInfoCalls.get());

      // Now allow the stale in-flight load to finish and perform its post-load check.
      releaseLoad.countDown();
      final SegmentChangeStatus status = loadFuture.get(10, TimeUnit.SECONDS).get(0).getStatus();

      Assertions.assertFalse(
          announced.contains(segment),
          "Segment must not be announced after a drop completed while the load was in flight"
      );
      Assertions.assertFalse(
          segmentManager.isSegmentLoaded(segment),
          "Drop-aborted load must not leave segment loaded in SegmentManager"
      );
      Assertions.assertEquals(
          2,
          dropCalls.get(),
          "Drop-aborted load must drop cached segment state after loadSegment finishes"
      );
      Assertions.assertEquals(
          2,
          removeInfoCalls.get(),
          "Drop-aborted load must remove segment info file after loadSegment finishes"
      );
      Assertions.assertEquals(SegmentChangeStatus.State.FAILED, status.getState());
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testLoadDoesNotAnnounceWhenDropCompletesDuringInitialDropAwait() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("initial_handoff_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch drop1Started = new CountDownLatch(1);
    final CountDownLatch releaseDrop1 = new CountDownLatch(1);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public void drop(DataSegment seg)
      {
        if (seg.equals(segment) && dropCalls.incrementAndGet() == 1) {
          drop1Started.countDown();
          try {
            if (!releaseDrop1.await(10, TimeUnit.SECONDS)) {
              throw new RuntimeException("Timed out waiting to release drop 1 for [" + seg.getId() + "]");
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        }
        super.drop(seg);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(2)
        .statusQueueMaxSize(10)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    final ScheduledExecutorService normalExec = new ScheduledThreadPoolExecutor(
        2,
        Execs.makeThreadFactory("InitialHandoffRaceTest-normal-%d")
    );
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("InitialHandoffRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      // Start drop 1 and pause it in DROPPING state so addSegment blocks in cancelOrAwait().
      final Future<?> drop1Future = normalExec.submit(
          () -> handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false)
      );
      Assertions.assertTrue(drop1Started.await(10, TimeUnit.SECONDS), "Drop 1 should have started");

      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );

      // Wait until addSegment removes drop 1's latch and is awaiting drop 1 completion.
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!handler.getSegmentsToDelete().isEmpty() && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty(), "Load should have removed drop 1 latch");

      // Complete a second zero-delay drop while addSegment is paused in cancelOrAwait().
      handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty(), "Drop 2 latch should already be removed");

      // Release drop 1 so addSegment proceeds to loadSegment() and its post-load check.
      releaseDrop1.countDown();
      drop1Future.get(10, TimeUnit.SECONDS);

      final SegmentChangeStatus status = loadFuture.get(10, TimeUnit.SECONDS).get(0).getStatus();
      Assertions.assertFalse(
          announced.contains(segment),
          "Segment must not be announced after a drop completed during initial load/drop handoff"
      );
      Assertions.assertFalse(
          segmentManager.isSegmentLoaded(segment),
          "Drop-aborted load must not leave segment loaded in SegmentManager"
      );
      Assertions.assertTrue(
          dropCalls.get() >= 3,
          "Drop-aborted load must clean up cache after loadSegment finishes"
      );
      Assertions.assertEquals(SegmentChangeStatus.State.FAILED, status.getState());
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDropAbortedLoadDoesNotRemoveSupersedingLoad() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("superseding_load_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment) && loadCalls.incrementAndGet() == 1) {
          load1Started.countDown();
          try {
            if (!releaseLoad1.await(10, TimeUnit.SECONDS)) {
              throw new SegmentLoadingException("Timed out waiting to release load 1 for [%s]", seg.getId());
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SegmentLoadingException(e, "Interrupted while waiting to release load 1 for [%s]", seg.getId());
          }
        }
        return super.load(seg);
      }

      @Override
      public void drop(DataSegment seg)
      {
        if (seg.equals(segment)) {
          dropCalls.incrementAndGet();
        }
        super.drop(seg);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(3)
        .statusQueueMaxSize(10)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    final ScheduledExecutorService normalExec = new ScheduledThreadPoolExecutor(
        3,
        Execs.makeThreadFactory("SupersedingLoadRaceTest-normal-%d")
    );
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("SupersedingLoadRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      final ListenableFuture<List<DataSegmentChangeResponse>> load1Future = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS), "Load 1 should have started");

      // Drop runs to completion before load 2 arrives.
      handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertEquals(1, dropCalls.get());

      // Superseding load 2 starts after the drop, loads, and announces the segment.
      final CountDownLatch load2Done = new CountDownLatch(1);
      normalExec.submit(() -> handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS), "Superseding load 2 should have completed");
      Assertions.assertTrue(announced.contains(segment), "Superseding load 2 should have announced the segment");
      Assertions.assertTrue(segmentManager.isSegmentLoaded(segment), "Superseding load 2 segment must be loaded");

      // Now release stale load 1; it must fail without announcing and without dropping load 2's segment.
      releaseLoad1.countDown();
      final SegmentChangeStatus load1Status = load1Future.get(10, TimeUnit.SECONDS).get(0).getStatus();
      Assertions.assertEquals(SegmentChangeStatus.State.FAILED, load1Status.getState());
      Assertions.assertTrue(announced.contains(segment), "Superseding segment must remain announced");
      Assertions.assertTrue(segmentManager.isSegmentLoaded(segment), "Superseding segment must remain loaded");
      Assertions.assertEquals(
          1,
          dropCalls.get(),
          "Aborted load must not drop a segment owned by a superseding load"
      );
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDropAbortedLoadCleansUpWhenDropIsCurrentlyDropping() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("dropping_handoff_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch loadStarted = new CountDownLatch(1);
    final CountDownLatch releaseLoad = new CountDownLatch(1);
    final CountDownLatch loadReturned = new CountDownLatch(1);
    final CountDownLatch dropStarted = new CountDownLatch(1);
    final CountDownLatch releaseDrop = new CountDownLatch(1);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          loadStarted.countDown();
          try {
            if (!releaseLoad.await(10, TimeUnit.SECONDS)) {
              throw new SegmentLoadingException("Timed out waiting to release load for [%s]", seg.getId());
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SegmentLoadingException(e, "Interrupted while waiting to release load for [%s]", seg.getId());
          }
        }
        return super.load(seg);
      }

      @Override
      public void drop(DataSegment seg)
      {
        if (seg.equals(segment) && dropCalls.incrementAndGet() == 1) {
          dropStarted.countDown();
          try {
            if (!releaseDrop.await(10, TimeUnit.SECONDS)) {
              throw new RuntimeException("Timed out waiting to release drop for [" + seg.getId() + "]");
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        }
        super.drop(seg);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager)
    {
      @Override
      public DataSegment loadSegment(DataSegment dataSegment) throws SegmentLoadingException, IOException
      {
        final DataSegment loaded = super.loadSegment(dataSegment);
        if (dataSegment.equals(segment)) {
          loadReturned.countDown();
        }
        return loaded;
      }
    };

    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(3)
        .statusQueueMaxSize(10)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    final ScheduledExecutorService normalExec = new ScheduledThreadPoolExecutor(
        3,
        Execs.makeThreadFactory("DroppingHandoffRaceTest-normal-%d")
    );
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("DroppingHandoffRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS), "Load should have started");

      // Start the drop and pause it in DROPPING state (past SegmentManager timeline removal).
      final Future<?> dropFuture = normalExec.submit(
          () -> handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false)
      );
      Assertions.assertTrue(dropStarted.await(10, TimeUnit.SECONDS), "Drop should have started");

      // Let the load finish while the drop is still in DROPPING state.
      releaseLoad.countDown();
      Assertions.assertTrue(loadReturned.await(10, TimeUnit.SECONDS), "loadSegment should have returned");

      // Now let the in-progress drop finish; the aborted load must await it and then clean up.
      releaseDrop.countDown();
      dropFuture.get(10, TimeUnit.SECONDS);

      final SegmentChangeStatus status = loadFuture.get(10, TimeUnit.SECONDS).get(0).getStatus();
      Assertions.assertEquals(SegmentChangeStatus.State.FAILED, status.getState());
      Assertions.assertFalse(announced.contains(segment), "Segment must not be announced");
      Assertions.assertFalse(
          segmentManager.isSegmentLoaded(segment),
          "Drop-aborted load must clean up SegmentManager after in-progress drop finishes"
      );
      Assertions.assertTrue(handler.getSegmentsToDelete().isEmpty());
      Assertions.assertEquals(2, dropCalls.get(), "Post-load cleanup drop must run after the in-progress drop");
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testSupersedingLoadFailureCleansUpAfterAbortedLoadSkippedCleanup() throws Exception
  {
    final File segmentCacheDir = temporaryFolder.newFolder();
    final DataSegment segment = makeSegment("superseding_fail_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final AtomicBoolean failLoad2 = new AtomicBoolean(false);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);
    final CountDownLatch load2Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad2 = new CountDownLatch(1);
    final List<DataSegment> announced = new CopyOnWriteArrayList<>();

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          final int call = loadCalls.incrementAndGet();
          try {
            if (call == 1) {
              load1Started.countDown();
              if (!releaseLoad1.await(10, TimeUnit.SECONDS)) {
                throw new SegmentLoadingException("Timed out waiting to release load 1 for [%s]", seg.getId());
              }
            } else if (call == 2) {
              load2Started.countDown();
              if (!releaseLoad2.await(10, TimeUnit.SECONDS)) {
                throw new SegmentLoadingException("Timed out waiting to release load 2 for [%s]", seg.getId());
              }
              if (failLoad2.get()) {
                throw new SegmentLoadingException("Induced failure for superseding load 2 [%s]", seg.getId());
              }
            }
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SegmentLoadingException(e, "Interrupted while waiting to release load for [%s]", seg.getId());
          }
        }
        return super.load(seg);
      }

      @Override
      public void drop(DataSegment seg)
      {
        if (seg.equals(segment)) {
          dropCalls.incrementAndGet();
        }
        super.drop(seg);
      }
    };

    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final DataSegmentAnnouncer announcer = new NoopDataSegmentAnnouncer()
    {
      @Override
      public void announceSegment(DataSegment s)
      {
        announced.add(s);
      }

      @Override
      public void unannounceSegment(DataSegment s)
      {
        announced.remove(s);
      }
    };

    final SegmentLoaderConfig config = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(3)
        .statusQueueMaxSize(10)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .dropSegmentDelayMillis(0)
        .build();

    final ScheduledExecutorService normalExec = new ScheduledThreadPoolExecutor(
        3,
        Execs.makeThreadFactory("SupersedingFailRaceTest-normal-%d")
    );
    final ThreadPoolExecutor turboExec = new ThreadPoolExecutor(
        1,
        1,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(),
        Execs.makeThreadFactory("SupersedingFailRaceTest-turbo-%d")
    );

    try {
      final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
          config,
          announcer,
          segmentManager,
          normalExec,
          turboExec
      );

      final ListenableFuture<List<DataSegmentChangeResponse>> load1Future = handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS), "Load 1 should have started");

      // Drop completes before superseding load 2 starts.
      handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertEquals(1, dropCalls.get());

      // Load 2 starts and blocks before failing.
      final CountDownLatch load2Done = new CountDownLatch(1);
      normalExec.submit(() -> handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Started.await(10, TimeUnit.SECONDS), "Load 2 should have started");

      // Load 1 finishes while load 2 is in flight, so load 1 aborts and defers ownership to load 2.
      releaseLoad1.countDown();
      final SegmentChangeStatus load1Status = load1Future.get(10, TimeUnit.SECONDS).get(0).getStatus();
      Assertions.assertEquals(SegmentChangeStatus.State.FAILED, load1Status.getState());
      Assertions.assertFalse(announced.contains(segment));

      // Now load 2 fails; it must clean up the unannounced segment left by aborted load 1.
      failLoad2.set(true);
      releaseLoad2.countDown();
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS), "Load 2 should have finished");
      Assertions.assertFalse(announced.contains(segment), "Segment must remain unannounced");
      Assertions.assertFalse(
          segmentManager.isSegmentLoaded(segment),
          "Failed superseding load must clean up unannounced segment left by aborted load"
      );
      Assertions.assertEquals(2, dropCalls.get(), "Failed superseding load must drop cached segment state");
    }
    finally {
      normalExec.shutdownNow();
      turboExec.shutdownNow();
    }
  }

  private SegmentLoadDropHandler initSegmentLoadDropHandler(SegmentManager segmentManager)
  {
    return initSegmentLoadDropHandler(segmentLoaderConfig, segmentManager);
  }

  private SegmentLoadDropHandler initSegmentLoadDropHandler(
      SegmentLoaderConfig config,
      SegmentManager segmentManager
  )
  {
    return new SegmentLoadDropHandler(
        config,
        segmentAnnouncer,
        segmentManager,
        scheduledExecutorFactory.create(5, "LoadDropHandlerTest-[%d]"),
        (ThreadPoolExecutor) scheduledExecutorFactory.create(5, "TurboSegmentLoadDropHandlerTest-[%d]")
    );
  }

}
