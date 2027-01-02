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
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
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
          awaitLatch(releaseLoad, "release load for [" + s.getId() + "]");
        }
        return super.load(s);
      }
    };

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 200)) {
      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS), "Load should have started");

      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP);
      Assertions.assertFalse(harness.announced.contains(segment));

      releaseLoad.countDown();
      final List<DataSegmentChangeResponse> loadResult = loadFuture.get(10, TimeUnit.SECONDS);

      // Wait for the delayed drop to complete.
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!harness.handler.getSegmentsToDelete().isEmpty() && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }

      Assertions.assertTrue(harness.handler.getSegmentsToDelete().isEmpty(), "Delayed drop should have completed");
      Assertions.assertTrue(
          cacheManager.getObservedSegmentsRemovedFromCache().contains(segment.getId()),
          "Delayed drop should have deleted segment files"
      );
      Assertions.assertFalse(harness.segmentManager.isSegmentLoaded(segment), "Segment should not remain loaded");
      Assertions.assertFalse(
          harness.announced.contains(segment),
          "Segment must not remain announced after its delayed drop deleted the files"
      );
      Assertions.assertEquals(
          State.FAILED,
          loadResult.get(0).getStatus().getState(),
          "Load that finishes after a drop arrives should report FAILED"
      );
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testLoadDoesNotAnnounceAfterDropCompletesBeforePostLoadCheck() throws Exception
  {
    final DataSegment segment = makeSegment("completed_drop_race", "1", Intervals.of("P1d/2011-04-01"));
    final CountDownLatch loadStarted = new CountDownLatch(1);
    final CountDownLatch releaseLoad = new CountDownLatch(1);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final AtomicInteger removeInfoCalls = new AtomicInteger(0);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          loadStarted.countDown();
          awaitLatch(releaseLoad, "release load for [" + seg.getId() + "]");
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS), "Load should have started");

      // Run a drop to completion (including removing its drop latch) before the in-flight load finishes.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertTrue(harness.handler.getSegmentsToDelete().isEmpty(), "Drop latch should already be removed");
      Assertions.assertEquals(1, dropCalls.get());
      Assertions.assertEquals(1, removeInfoCalls.get());

      // Now allow the stale in-flight load to finish and perform its post-load check.
      releaseLoad.countDown();
      final SegmentChangeStatus status = loadFuture.get(10, TimeUnit.SECONDS).get(0).getStatus();

      Assertions.assertFalse(
          harness.announced.contains(segment),
          "Segment must not be announced after a drop completed while the load was in flight"
      );
      Assertions.assertFalse(
          harness.segmentManager.isSegmentLoaded(segment),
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
      Assertions.assertEquals(State.FAILED, status.getState());
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testLoadDoesNotAnnounceWhenDropCompletesDuringInitialDropAwait() throws Exception
  {
    final DataSegment segment = makeSegment("initial_handoff_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch drop1Started = new CountDownLatch(1);
    final CountDownLatch releaseDrop1 = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public void drop(DataSegment seg)
      {
        if (seg.equals(segment) && dropCalls.incrementAndGet() == 1) {
          drop1Started.countDown();
          try {
            awaitLatch(releaseDrop1, "release drop 1 for [" + seg.getId() + "]");
          }
          catch (SegmentLoadingException e) {
            throw new RuntimeException(e);
          }
        }
        super.drop(seg);
      }
    };

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      // Start drop 1 and pause it in DROPPING state so addSegment blocks in cancelOrAwait().
      final Future<?> drop1Future = harness.normalExec.submit(
          () -> harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false)
      );
      Assertions.assertTrue(drop1Started.await(10, TimeUnit.SECONDS), "Drop 1 should have started");

      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );

      // Wait until addSegment removes drop 1's latch and is awaiting drop 1 completion.
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!harness.handler.getSegmentsToDelete().isEmpty() && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      Assertions.assertTrue(harness.handler.getSegmentsToDelete().isEmpty(), "Load should have removed drop 1 latch");

      // Complete a second zero-delay drop while addSegment is paused in cancelOrAwait().
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertTrue(harness.handler.getSegmentsToDelete().isEmpty(), "Drop 2 latch should already be removed");

      // Release drop 1 so addSegment proceeds to loadSegment() and its post-load check.
      releaseDrop1.countDown();
      drop1Future.get(10, TimeUnit.SECONDS);

      final SegmentChangeStatus status = loadFuture.get(10, TimeUnit.SECONDS).get(0).getStatus();
      Assertions.assertFalse(
          harness.announced.contains(segment),
          "Segment must not be announced after a drop completed during initial load/drop handoff"
      );
      Assertions.assertFalse(
          harness.segmentManager.isSegmentLoaded(segment),
          "Drop-aborted load must not leave segment loaded in SegmentManager"
      );
      Assertions.assertTrue(
          dropCalls.get() >= 3,
          "Drop-aborted load must clean up cache after loadSegment finishes"
      );
      Assertions.assertEquals(State.FAILED, status.getState());
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDropAbortedLoadDoesNotRemoveSupersedingLoad() throws Exception
  {
    final DataSegment segment = makeSegment("superseding_load_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment) && loadCalls.incrementAndGet() == 1) {
          load1Started.countDown();
          awaitLatch(releaseLoad1, "release load 1 for [" + seg.getId() + "]");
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      final ListenableFuture<List<DataSegmentChangeResponse>> load1Future = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS), "Load 1 should have started");

      // Drop runs to completion before load 2 arrives.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertEquals(1, dropCalls.get());

      // Superseding load 2 starts after the drop, loads, and announces the segment.
      final CountDownLatch load2Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS), "Superseding load 2 should have completed");
      Assertions.assertTrue(harness.announced.contains(segment), "Superseding load 2 should have announced the segment");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Superseding load 2 segment must be loaded");

      // Now release stale load 1; it must fail without announcing and without dropping load 2's segment.
      releaseLoad1.countDown();
      final SegmentChangeStatus load1Status = load1Future.get(10, TimeUnit.SECONDS).get(0).getStatus();
      Assertions.assertEquals(State.FAILED, load1Status.getState());
      Assertions.assertTrue(harness.announced.contains(segment), "Superseding segment must remain announced");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Superseding segment must remain loaded");
      Assertions.assertEquals(
          1,
          dropCalls.get(),
          "Aborted load must not drop a segment owned by a superseding load"
      );
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testFailedLoadAfterDropCleansUpSegment() throws Exception
  {
    final DataSegment segment = makeSegment("failed_after_drop_race", "1", Intervals.of("P1d/2011-04-01"));
    final CountDownLatch loadStarted = new CountDownLatch(1);
    final CountDownLatch releaseLoad = new CountDownLatch(1);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final AtomicInteger removeInfoCalls = new AtomicInteger(0);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          loadStarted.countDown();
          awaitLatch(releaseLoad, "release load for [" + seg.getId() + "]");
        }
        return super.load(seg);
      }

      @Override
      public void storeInfoFile(DataSegment seg)
      {
        if (seg.equals(segment)) {
          throw new RuntimeException("Simulated storeInfoFile failure for [" + seg.getId() + "]");
        }
        super.storeInfoFile(seg);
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      final ListenableFuture<List<DataSegmentChangeResponse>> loadFuture = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS), "Load should have started");

      // Run a drop to completion while the load is in flight.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertTrue(harness.handler.getSegmentsToDelete().isEmpty(), "Drop latch should already be removed");
      Assertions.assertEquals(1, dropCalls.get());
      Assertions.assertEquals(1, removeInfoCalls.get());

      // Release the load so it adds the segment to the timeline and then fails in storeInfoFile().
      releaseLoad.countDown();
      final SegmentChangeStatus status = loadFuture.get(10, TimeUnit.SECONDS).get(0).getStatus();

      Assertions.assertEquals(State.FAILED, status.getState());
      Assertions.assertFalse(harness.announced.contains(segment), "Failed load after drop must not announce segment");
      Assertions.assertFalse(
          harness.segmentManager.isSegmentLoaded(segment),
          "Failed load after drop must not leave segment loaded in SegmentManager"
      );
      Assertions.assertEquals(
          2,
          dropCalls.get(),
          "Failed load after drop must drop cached segment state"
      );
      Assertions.assertEquals(
          2,
          removeInfoCalls.get(),
          "Failed load after drop must remove segment info file"
      );
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testFailedLoadAfterDropDoesNotRemoveSupersedingLoad() throws Exception
  {
    final DataSegment segment = makeSegment("failed_after_drop_superseding", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger storeInfoCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment) && loadCalls.incrementAndGet() == 1) {
          load1Started.countDown();
          awaitLatch(releaseLoad1, "release load 1 for [" + seg.getId() + "]");
        }
        return super.load(seg);
      }

      @Override
      public void storeInfoFile(DataSegment seg)
      {
        if (seg.equals(segment) && storeInfoCalls.incrementAndGet() == 2) {
          throw new RuntimeException("Simulated storeInfoFile failure for stale load 1 [" + seg.getId() + "]");
        }
        super.storeInfoFile(seg);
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      final ListenableFuture<List<DataSegmentChangeResponse>> load1Future = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS), "Load 1 should have started");

      // Drop runs to completion before superseding load 2 arrives.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertEquals(1, dropCalls.get());

      // Superseding load 2 starts after the drop, loads, and announces the segment.
      final CountDownLatch load2Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS), "Superseding load 2 should have completed");
      Assertions.assertTrue(harness.announced.contains(segment), "Superseding load 2 should have announced the segment");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Superseding load 2 segment must be loaded");

      // Release stale load 1 so it fails in storeInfoFile() after adding to the timeline.
      releaseLoad1.countDown();
      final SegmentChangeStatus load1Status = load1Future.get(10, TimeUnit.SECONDS).get(0).getStatus();

      Assertions.assertEquals(State.FAILED, load1Status.getState());
      Assertions.assertTrue(harness.announced.contains(segment), "Superseding segment must remain announced");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Superseding segment must remain loaded");
      Assertions.assertEquals(
          1,
          dropCalls.get(),
          "Failed stale load must not drop a segment owned by a superseding load"
      );
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testFailedNewerLoadDoesNotPreserveStaleUnannouncedLoad() throws Exception
  {
    final DataSegment segment = makeSegment("stale_load_newer_failure", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);
    final CountDownLatch load1Materialized = new CountDownLatch(1);
    final CountDownLatch releaseLoad1AfterMaterialize = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          final int call = loadCalls.incrementAndGet();
          if (call == 1) {
            load1Started.countDown();
            awaitLatch(releaseLoad1, "release load 1 for [" + seg.getId() + "]");
          } else if (call == 2) {
            throw new SegmentLoadingException("Simulated failure for newer load 2 [%s]", seg.getId());
          }
        }
        return super.load(seg);
      }

      @Override
      public void storeInfoFile(DataSegment seg)
      {
        super.storeInfoFile(seg);
        if (seg.equals(segment)) {
          // Segment is now materialized in SegmentManager and cache, but load 1 has not yet re-acquired
          // segmentDropLock to see that it was invalidated by the drop.
          load1Materialized.countDown();
          try {
            awaitLatch(releaseLoad1AfterMaterialize, "release load 1 after materializing [" + seg.getId() + "]");
          }
          catch (SegmentLoadingException e) {
            throw new RuntimeException(e);
          }
        }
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      // Load 1 starts at drop generation 0.
      final ListenableFuture<List<DataSegmentChangeResponse>> load1Future = harness.handler.processBatch(
          ImmutableList.of(new SegmentChangeRequestLoad(segment)),
          SegmentLoadingMode.NORMAL
      );
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS), "Load 1 should have started");

      // Drop completes, bumping drop generation to 1 and removing its latch.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertEquals(1, dropCalls.get());

      // Release load 1 so it materializes the segment into SegmentManager, then pauses before post-load check.
      releaseLoad1.countDown();
      Assertions.assertTrue(load1Materialized.await(10, TimeUnit.SECONDS), "Load 1 should have materialized segment");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment));

      // Newer load 2 starts at generation 1 and fails before materializing. It must not treat load 1's unannounced
      // timeline entry as a serving replica.
      final CountDownLatch load2Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS), "Load 2 should have completed");

      // Now let load 1 finish its post-load check.
      releaseLoad1AfterMaterialize.countDown();
      final SegmentChangeStatus load1Status = load1Future.get(10, TimeUnit.SECONDS).get(0).getStatus();

      Assertions.assertEquals(State.FAILED, load1Status.getState());
      Assertions.assertFalse(harness.announced.contains(segment), "Segment must never be announced after drop");
      Assertions.assertFalse(
          harness.segmentManager.isSegmentLoaded(segment),
          "Unannounced segment materialized by stale load must be cleaned up"
      );
      Assertions.assertTrue(
          dropCalls.get() >= 2,
          "Cleanup must drop the stale materialized segment state"
      );
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testFailedConcurrentLoadCleansUpAfterCancelledPendingDrop() throws Exception
  {
    final DataSegment segment = makeSegment("cancelled_drop_concurrent_failure", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch load2Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad2 = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          final int call = loadCalls.incrementAndGet();
          if (call == 2) {
            load2Started.countDown();
            awaitLatch(releaseLoad2, "release load 2 for [" + seg.getId() + "]");
            throw new SegmentLoadingException("Simulated failure for load 2 [%s]", seg.getId());
          } else if (call == 3) {
            throw new SegmentLoadingException("Simulated failure for load 3 [%s]", seg.getId());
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 5_000)) {
      // Load 1 succeeds and serves the segment.
      final CountDownLatch load1Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load1Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load1Done.await(10, TimeUnit.SECONDS));
      Assertions.assertTrue(harness.announced.contains(segment));
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment));

      // Pending drop unannounces the segment and registers a drop latch.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, true);
      Assertions.assertFalse(harness.announced.contains(segment));
      Assertions.assertEquals(1, harness.handler.getSegmentsToDelete().size());

      // Load 2 removes/cancels the pending drop latch and pauses inside load().
      final CountDownLatch load2Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Started.await(10, TimeUnit.SECONDS));
      Assertions.assertTrue(harness.handler.getSegmentsToDelete().isEmpty());

      // Load 3 starts with no drop latch present and fails; it must still clean up the unannounced segment.
      final CountDownLatch load3Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load3Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load3Done.await(10, TimeUnit.SECONDS));
      Assertions.assertFalse(harness.announced.contains(segment));
      Assertions.assertFalse(
          harness.segmentManager.isSegmentLoaded(segment),
          "Failed load must clean up segment that was unannounced by a cancelled pending drop"
      );
      Assertions.assertTrue(dropCalls.get() >= 1);

      releaseLoad2.countDown();
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS));
    }
  }

  @Test
  @Timeout(value = 60_000L, unit = TimeUnit.MILLISECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testFailedLoadWithStaleActiveLoadDoesNotRemoveAnnouncedSameGenerationRetry() throws Exception
  {
    final DataSegment segment = makeSegment("failed_stale_retry_race", "1", Intervals.of("P1d/2011-04-01"));
    final AtomicInteger loadCalls = new AtomicInteger(0);
    final AtomicInteger dropCalls = new AtomicInteger(0);
    final CountDownLatch load1Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad1 = new CountDownLatch(1);
    final CountDownLatch load2Started = new CountDownLatch(1);
    final CountDownLatch releaseLoad2 = new CountDownLatch(1);

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager()
    {
      @Override
      public DataSegment load(DataSegment seg) throws SegmentLoadingException
      {
        if (seg.equals(segment)) {
          final int call = loadCalls.incrementAndGet();
          if (call == 1) {
            load1Started.countDown();
            awaitLatch(releaseLoad1, "release stale load 1 for [" + seg.getId() + "]");
          } else if (call == 2) {
            load2Started.countDown();
            awaitLatch(releaseLoad2, "release failing load 2 for [" + seg.getId() + "]");
            throw new SegmentLoadingException("Simulated failure for load 2 [%s]", seg.getId());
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

    try (RaceTestHarness harness = newRaceTestHarness(cacheManager, 0)) {
      // Load 1 starts at generation 0 and remains active across the drop.
      final CountDownLatch load1Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load1Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load1Started.await(10, TimeUnit.SECONDS));

      // Drop completes, bumping dropGeneration to 1 while load 1 is still active.
      harness.handler.removeSegment(segment, DataSegmentChangeCallback.NOOP, false);
      Assertions.assertEquals(1, dropCalls.get());

      // Load 2 starts at generation 1 and pauses before failing.
      final CountDownLatch load2Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load2Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load2Started.await(10, TimeUnit.SECONDS));

      // Same-generation retry (load 3) succeeds and announces the segment while load 2 is still in flight.
      final CountDownLatch load3Done = new CountDownLatch(1);
      harness.normalExec.submit(() -> harness.handler.addSegment(segment, load3Done::countDown, SegmentLoadingMode.NORMAL));
      Assertions.assertTrue(load3Done.await(10, TimeUnit.SECONDS));
      Assertions.assertTrue(harness.announced.contains(segment), "Retry load 3 should have announced the segment");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Retry load 3 segment must be loaded");

      // Now let load 2 fail; it must not unannounce or drop load 3's live segment.
      releaseLoad2.countDown();
      Assertions.assertTrue(load2Done.await(10, TimeUnit.SECONDS));
      Assertions.assertTrue(harness.announced.contains(segment), "Retry load 3 segment must remain announced");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Retry load 3 segment must remain loaded");
      Assertions.assertEquals(
          1,
          dropCalls.get(),
          "Failed load must not drop a segment announced by a same-generation retry"
      );

      // Releasing stale load 1 must also leave load 3's segment intact.
      releaseLoad1.countDown();
      Assertions.assertTrue(load1Done.await(10, TimeUnit.SECONDS));
      Assertions.assertTrue(harness.announced.contains(segment), "Retry load 3 segment must remain announced");
      Assertions.assertTrue(harness.segmentManager.isSegmentLoaded(segment), "Retry load 3 segment must remain loaded");
      Assertions.assertEquals(1, dropCalls.get());
    }
  }

  private static void awaitLatch(CountDownLatch latch, String description) throws SegmentLoadingException
  {
    try {
      if (!latch.await(10, TimeUnit.SECONDS)) {
        throw new SegmentLoadingException("Timed out waiting to %s", description);
      }
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new SegmentLoadingException(e, "Interrupted while waiting to %s", description);
    }
  }

  private RaceTestHarness newRaceTestHarness(
      TestSegmentCacheManager cacheManager,
      int dropSegmentDelayMillis
  ) throws IOException
  {
    return new RaceTestHarness(temporaryFolder.newFolder(), cacheManager, dropSegmentDelayMillis);
  }

  private static final class RaceTestHarness implements AutoCloseable
  {
    private final SegmentManager segmentManager;
    private final List<DataSegment> announced = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService normalExec;
    private final ThreadPoolExecutor turboExec;
    private final SegmentLoadDropHandler handler;

    private RaceTestHarness(
        File segmentCacheDir,
        TestSegmentCacheManager cacheManager,
        int dropSegmentDelayMillis
    )
    {
      this.segmentManager = new SegmentManager(cacheManager);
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
          .dropSegmentDelayMillis(dropSegmentDelayMillis)
          .build();
      this.normalExec = new ScheduledThreadPoolExecutor(3, Execs.makeThreadFactory("LoadDropRaceTest-normal-%d"));
      this.turboExec = new ThreadPoolExecutor(
          1,
          1,
          60L,
          TimeUnit.SECONDS,
          new LinkedBlockingQueue<>(),
          Execs.makeThreadFactory("LoadDropRaceTest-turbo-%d")
      );
      this.handler = new SegmentLoadDropHandler(config, announcer, segmentManager, normalExec, turboExec);
    }

    @Override
    public void close()
    {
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
