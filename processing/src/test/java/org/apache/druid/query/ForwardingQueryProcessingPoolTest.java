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

package org.apache.druid.query;

import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.query.context.ResponseContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class ForwardingQueryProcessingPoolTest
{
  private ExecutorService exec;
  private ScheduledExecutorService timeoutService;
  private ForwardingQueryProcessingPool pool;

  @BeforeEach
  public void setUp()
  {
    // Single threaded, so that a second task submitted has to wait in the queue for the first one to finish.
    exec = Execs.singleThreaded("ForwardingQueryProcessingPoolTest-%d");
    timeoutService = Execs.scheduledSingleThreaded("ForwardingQueryProcessingPoolTest-timeout-%d");
    pool = new ForwardingQueryProcessingPool(exec, timeoutService);
  }

  @AfterEach
  public void tearDown()
  {
    pool.shutdownNow();
    exec.shutdownNow();
    timeoutService.shutdownNow();
  }

  /**
   * The timeout of a task must not run down while the task is still waiting in the pool's queue.
   */
  @Test
  @Timeout(30)
  public void testTimeoutStartsWhenTaskIsPickedUpAndNotWhenSubmitted() throws Exception
  {
    final CountDownLatch blockerStarted = new CountDownLatch(1);
    final CountDownLatch releaseBlocker = new CountDownLatch(1);

    final ListenableFuture<Integer> blockerFuture = pool.submitRunnerTask(callable(() -> {
      blockerStarted.countDown();
      releaseBlocker.await();
      return 1;
    }));
    blockerStarted.await();

    // Queued behind the blocker, with a timeout much shorter than the time it spends waiting.
    final ListenableFuture<Integer> queuedFuture = pool.submitRunnerTask(
        callable(() -> 2),
        500,
        TimeUnit.MILLISECONDS
    );

    Assertions.assertFalse(queuedFuture.isDone());
    Thread.sleep(1500);
    Assertions.assertFalse(queuedFuture.isDone(), "Queued task should not time out before it starts running");

    releaseBlocker.countDown();
    Assertions.assertEquals(1, blockerFuture.get().intValue());
    Assertions.assertEquals(2, queuedFuture.get().intValue());
  }

  @Test
  @Timeout(30)
  public void testTimeoutFiresOnceTheTaskIsRunningForTooLong()
  {
    for (final QueryProcessingPool executionPool : List.of(pool, workBudget(new AtomicLong(), 1, false, 1))) {
      final ListenableFuture<Integer> future = executionPool.submitRunnerTask(
          callable(() -> {
            Thread.sleep(60_000L);
            return 1;
          }),
          100,
          TimeUnit.MILLISECONDS
      );

      final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
      Assertions.assertInstanceOf(TimeoutException.class, e.getCause());
    }
  }

  @Test
  @Timeout(30)
  public void testTaskCompletesNormallyWithinTimeout() throws Exception
  {
    Assertions.assertEquals(
        1,
        pool.submitRunnerTask(callable(() -> 1), 30_000, TimeUnit.MILLISECONDS).get().intValue()
    );
  }

  /**
   * Cancelling the returned future must cancel the underlying task even while it is still sitting in the queue.
   */
  @Test
  @Timeout(30)
  public void testCancelWhileQueued() throws Exception
  {
    final CountDownLatch blockerStarted = new CountDownLatch(1);
    final CountDownLatch releaseBlocker = new CountDownLatch(1);
    final AtomicBoolean queuedTaskRan = new AtomicBoolean(false);

    final ListenableFuture<Integer> blockerFuture = pool.submitRunnerTask(callable(() -> {
      blockerStarted.countDown();
      releaseBlocker.await();
      return 1;
    }));
    blockerStarted.await();

    final ListenableFuture<Integer> queuedFuture = pool.submitRunnerTask(
        callable(() -> {
          queuedTaskRan.set(true);
          return 2;
        }),
        30_000,
        TimeUnit.MILLISECONDS
    );
    Assertions.assertTrue(queuedFuture.cancel(true));

    releaseBlocker.countDown();
    Assertions.assertEquals(1, blockerFuture.get().intValue());
    // Give the pool a chance to (incorrectly) run the cancelled task.
    Thread.sleep(500);
    Assertions.assertFalse(queuedTaskRan.get(), "Cancelled task should not have been run");
  }

  /**
   * A cancelled task should not leave the returned future hanging, since it never gets to start.
   */
  @Test
  @Timeout(30)
  public void testCancelWhileQueuedCompletesReturnedFuture() throws Exception
  {
    final CountDownLatch blockerStarted = new CountDownLatch(1);
    final CountDownLatch releaseBlocker = new CountDownLatch(1);

    final ListenableFuture<Integer> blockerFuture = pool.submitRunnerTask(callable(() -> {
      blockerStarted.countDown();
      releaseBlocker.await();
      return 1;
    }));
    blockerStarted.await();

    final ListenableFuture<Integer> queuedFuture = pool.submitRunnerTask(
        callable(() -> 2),
        30_000,
        TimeUnit.MILLISECONDS
    );
    queuedFuture.cancel(true);
    releaseBlocker.countDown();

    Assertions.assertEquals(1, blockerFuture.get().intValue());
    Assertions.assertTrue(queuedFuture.isDone());
    Assertions.assertTrue(queuedFuture.isCancelled());
  }

  @Test
  @Timeout(30)
  public void testPriorityAndRunnerArePreserved()
  {
    final QueryRunner<Object> runner = (queryPlus, responseContext) -> null;
    final PrioritizedQueryRunnerCallable<Integer, Object> task =
        new AbstractPrioritizedQueryRunnerCallable<>(7, runner)
        {
          @Override
          public Integer call()
          {
            return 1;
          }
        };

    final PrioritizedQueryRunnerCallable<?, ?>[] submitted = new PrioritizedQueryRunnerCallable<?, ?>[1];
    final ForwardingQueryProcessingPool capturingPool = new ForwardingQueryProcessingPool(exec, timeoutService)
    {
      @Override
      public <T, V> ListenableFuture<T> submitRunnerTask(PrioritizedQueryRunnerCallable<T, V> task)
      {
        submitted[0] = task;
        return super.submitRunnerTask(task);
      }
    };

    capturingPool.submitRunnerTask(task, 30_000, TimeUnit.MILLISECONDS);
    Assertions.assertEquals(7, submitted[0].getPriority());
    Assertions.assertSame(runner, submitted[0].getRunner());
  }

  @Test
  public void testWorkBudgetRejectsAndSkipsLaterTasks() throws Exception
  {
    final AtomicLong clock = new AtomicLong();
    final WorkBudgetQueryProcessingPool view = workBudget(clock, 1, false, 100);
    final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, () -> view.submitRunnerTask(
        callable(() -> {
          clock.addAndGet(2_000_000);
          return 7;
        })
    ).get());
    Assertions.assertInstanceOf(ResourceLimitExceededException.class, failure.getCause());
    final AtomicBoolean ran = new AtomicBoolean();
    Assertions.assertThrows(ExecutionException.class, () -> view.submitRunnerTask(callable(() -> {
      ran.set(true);
      return 7;
    })).get());
    Assertions.assertFalse(ran.get());
  }

  @Test
  public void testWorkBudgetMonitorAndOriginalFailures() throws Exception
  {
    final AtomicLong clock = new AtomicLong();
    final WorkBudgetQueryProcessingPool monitor = workBudget(clock, 1, true, 2);
    for (int i = 0; i < 2; i++) {
      Assertions.assertEquals(7, monitor.submitRunnerTask(callable(() -> {
        clock.addAndGet(2_000_000);
        return 7;
      })).get().intValue());
    }
    final WorkBudgetQueryProcessingPool enforcing = workBudget(clock, 1, false, 1);
    final IllegalStateException original = new IllegalStateException("original failure");
    final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, () -> enforcing.submitRunnerTask(
        callable(() -> {
          clock.addAndGet(2_000_000);
          throw original;
        })
    ).get());
    Assertions.assertSame(original, failure.getCause());
  }

  @Test
  @Timeout(10)
  public void testWorkBudgetWaitsForInitialStragglerBeforePredicting() throws Exception
  {
    exec.shutdownNow();
    exec = Execs.multiThreaded(2, "work-budget-%d");
    pool = new ForwardingQueryProcessingPool(exec, timeoutService);
    final AtomicLong clock = new AtomicLong();
    final ResponseContext context = ResponseContext.createEmpty();
    final WorkBudgetQueryProcessingPool view = workBudget(clock, 50_000, false, 1000, context);
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final ListenableFuture<Integer> straggler = view.submitRunnerTask(callable(() -> {
      started.countDown();
      release.await();
      return 7;
    }));
    try {
      started.await();
      // Even 16 completed tasks cannot be used while the first started task is still running.
      for (int i = 0; i < 16; i++) {
        Assertions.assertEquals(7, view.submitRunnerTask(callable(() -> {
          clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
          return 7;
        })).get().intValue());
      }
      release.countDown();
      final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, straggler::get);
      Assertions.assertInstanceOf(ResourceLimitExceededException.class, failure.getCause());
      Assertions.assertTrue(failure.getCause().getMessage().contains("reason [predicted]"));
      context.addMissingSegments(List.of(new SegmentDescriptor(Intervals.of("2000/2001"), "v1", 0)));
      final AtomicBoolean ran = new AtomicBoolean();
      final ExecutionException rejected = Assertions.assertThrows(ExecutionException.class, () -> view.submitRunnerTask(
          callable(() -> {
            ran.set(true);
            return 7;
          })
      ).get());
      Assertions.assertEquals(failure.getCause().getMessage(), rejected.getCause().getMessage());
      Assertions.assertFalse(ran.get());
    }
    finally {
      release.countDown();
    }
  }

  @Test
  public void testMissingSegmentsSuppressPredictionButNotMeasuredBudget() throws Exception
  {
    final AtomicLong clock = new AtomicLong();
    final ResponseContext context = ResponseContext.createEmpty();
    final WorkBudgetQueryProcessingPool view = workBudget(clock, 50_000, false, 1000, context);
    for (int i = 0; i < 50; i++) {
      if (i == 15) {
        context.addMissingSegments(List.of(new SegmentDescriptor(Intervals.of("2000/2001"), "v1", 0)));
      }
      Assertions.assertEquals(7, view.submitRunnerTask(callable(() -> {
        clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
        return 7;
      })).get().intValue());
    }
    final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, () -> view.submitRunnerTask(
        callable(() -> {
          clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
          return 7;
        })
    ).get());
    Assertions.assertInstanceOf(ResourceLimitExceededException.class, failure.getCause());
    Assertions.assertTrue(failure.getCause().getMessage().contains("reason [measured]"));
  }

  @Test
  @Timeout(10)
  public void testWorkBudgetExcludesQueueWaitForTimedTasks() throws Exception
  {
    final AtomicLong clock = new AtomicLong();
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final ListenableFuture<Integer> blocker = pool.submitRunnerTask(callable(() -> {
      started.countDown();
      release.await();
      return 0;
    }));
    try {
      started.await();
      final WorkBudgetQueryProcessingPool view = workBudget(clock, 1, false, 1);
      final ListenableFuture<Integer> result = view.submitRunnerTask(callable(() -> 7), 1, TimeUnit.DAYS);
      clock.addAndGet(TimeUnit.DAYS.toNanos(1));
      release.countDown();
      Assertions.assertEquals(7, result.get().intValue());
      Assertions.assertEquals(0, blocker.get().intValue());
    }
    finally {
      release.countDown();
    }
  }

  @Test
  @Timeout(10)
  public void testWorkBudgetInterruptsSingleRunningSegment() throws Exception
  {
    final CountDownLatch interrupted = new CountDownLatch(1);
    final WorkBudgetQueryProcessingPool view = new WorkBudgetQueryProcessingPool(
        pool,
        Druids.newTimeseriesQueryBuilder()
              .dataSource("test")
              .intervals("2000/2001")
              .context(Map.of("nodeWorkBudgetMs", 1, "nodeWorkBudgetMonitorOnly", false))
              .build(),
        1,
        ResponseContext.createEmpty(),
        new StubServiceEmitter(),
        timeoutService
    );
    try (view) {
      final ListenableFuture<Integer> result = view.submitRunnerTask(callable(() -> {
        try {
          new CountDownLatch(1).await();
          return 7;
        }
        finally {
          interrupted.countDown();
        }
      }));
      final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, result::get);
      Assertions.assertInstanceOf(ResourceLimitExceededException.class, failure.getCause());
      Assertions.assertTrue(interrupted.await(5, TimeUnit.SECONDS));
    }
    // Closing a query-scoped view must leave the shared processing pool usable.
    Assertions.assertEquals(7, pool.submitRunnerTask(callable(() -> 7)).get().intValue());
  }

  @Test
  @Timeout(10)
  public void testWorkBudgetPreservesZeroTimeout()
  {
    try (final WorkBudgetQueryProcessingPool view = workBudget(new AtomicLong(), 1000, false, 1)) {
      final ListenableFuture<Integer> result = view.submitRunnerTask(callable(() -> {
        new CountDownLatch(1).await();
        return 7;
      }), 0, TimeUnit.MILLISECONDS);
      final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, result::get);
      Assertions.assertInstanceOf(TimeoutException.class, failure.getCause());
    }
  }

  @Test
  @Timeout(10)
  public void testWorkBudgetCancellationWhileQueued() throws Exception
  {
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    pool.submitRunnerTask(callable(() -> {
      started.countDown();
      release.await();
      return 7;
    }));
    final AtomicBoolean ran = new AtomicBoolean();
    try (final WorkBudgetQueryProcessingPool view = workBudget(new AtomicLong(), 1000, false, 1)) {
      started.await();
      final ListenableFuture<Integer> result = view.submitRunnerTask(callable(() -> {
        ran.set(true);
        return 7;
      }));
      result.cancel(true);
      release.countDown();
      pool.submitRunnerTask(callable(() -> 7)).get();
      Assertions.assertFalse(ran.get());
    }
    finally {
      release.countDown();
    }
  }

  @Test
  public void testWorkMetricsIncludeFailedTasksAndEmitOnce()
  {
    final AtomicLong clock = new AtomicLong();
    final StubServiceEmitter emitter = new StubServiceEmitter();
    final WorkBudgetQueryProcessingPool view = new WorkBudgetQueryProcessingPool(
        pool,
        Druids.newTimeseriesQueryBuilder()
              .dataSource("test")
              .intervals("2000/2001")
              .context(Map.of("nodeWorkBudgetMs", 1, "nodeWorkBudgetMonitorOnly", true))
              .build(),
        1,
        ResponseContext.createEmpty(),
        emitter,
        null,
        clock::get
    );
    try (view) {
      final IllegalStateException original = new IllegalStateException("original failure");
      final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, () -> view.submitRunnerTask(
          callable(() -> {
            clock.addAndGet(2_000_000);
            throw original;
          })
      ).get());
      Assertions.assertSame(original, failure.getCause());
    }
    view.close();
    Assertions.assertEquals(
        List.of(2.0),
        emitter.getMetricValues("query/node/work/time", Map.of("dataSource", "test", "workStatus", "partial"))
    );
    Assertions.assertEquals(List.of(1), emitter.getMetricValues("query/node/work/breach", null));
  }

  @Test
  @Timeout(10)
  public void testCloseAccountsForRunningWorkUntilCallableExits() throws Exception
  {
    final AtomicLong clock = new AtomicLong();
    final StubServiceEmitter emitter = new StubServiceEmitter();
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final WorkBudgetQueryProcessingPool view = new WorkBudgetQueryProcessingPool(
        pool,
        Druids.newTimeseriesQueryBuilder()
              .dataSource("test")
              .intervals("2000/2001")
              .context(Map.of("nodeWorkBudgetMs", 100, "nodeWorkBudgetMonitorOnly", true))
              .build(),
        1,
        ResponseContext.createEmpty(),
        emitter,
        null,
        clock::get
    );
    view.submitRunnerTask(callable(() -> {
      started.countDown();
      while (release.getCount() > 0) {
        try {
          release.await();
        }
        catch (InterruptedException ignored) {
          // Simulate a task that takes time to honor cancellation.
        }
      }
      clock.addAndGet(3_000_000);
      return 7;
    }));
    try {
      started.await();
      view.close();
      Assertions.assertTrue(emitter.getMetricEvents("query/node/work/time").isEmpty());
    }
    finally {
      release.countDown();
    }
    // The single-threaded pool's next task can start only after accounting has finished.
    pool.submitRunnerTask(callable(() -> 7)).get();
    Assertions.assertEquals(List.of(3.0), emitter.getMetricValues("query/node/work/time", null));
  }

  @Test
  public void testHistoricalWorkBudgetCeilingClampsLargerBudgetsAndHonorsSmallerBudgets()
  {
    for (final Map.Entry<Long, Long> budget : Map.of(6000L, 3000L, 2000L, 2000L).entrySet()) {
      final Map<String, Object> context = new HashMap<>(Map.of(
          "nodeWorkBudgetMs", budget.getKey(),
          "nodeWorkBudgetMonitorOnly", true
      ));
      WorkBudgetQueryProcessingPool.applyMaxNodeWorkBudget(context, 3000);
      Assertions.assertEquals(budget.getValue(), context.get("nodeWorkBudgetMs"));
      Assertions.assertEquals(false, context.get("nodeWorkBudgetMonitorOnly"));
    }
  }

  private WorkBudgetQueryProcessingPool workBudget(AtomicLong clock, long budget, boolean monitorOnly, int segments)
  {
    return workBudget(clock, budget, monitorOnly, segments, ResponseContext.createEmpty());
  }

  private WorkBudgetQueryProcessingPool workBudget(
      AtomicLong clock,
      long budget,
      boolean monitorOnly,
      int segments,
      ResponseContext context
  )
  {
    return new WorkBudgetQueryProcessingPool(
        pool,
        Druids.newTimeseriesQueryBuilder()
              .dataSource("test")
              .intervals("2000/2001")
              .context(Map.of("nodeWorkBudgetMs", budget, "nodeWorkBudgetMonitorOnly", monitorOnly))
              .build(),
        segments,
        context,
        clock::get
    );
  }

  private static PrioritizedQueryRunnerCallable<Integer, Object> callable(ThrowingSupplier supplier)
  {
    return new AbstractPrioritizedQueryRunnerCallable<>(0, null)
    {
      @Override
      public Integer call() throws Exception
      {
        return supplier.get();
      }
    };
  }

  private interface ThrowingSupplier
  {
    Integer get() throws Exception;
  }
}
