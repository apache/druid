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

package org.apache.druid.msq.exec;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.report.TaskReport;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.dart.controller.ControllerThreadPool;
import org.apache.druid.msq.dart.controller.DartControllerRegistry;
import org.apache.druid.msq.dart.guice.DartControllerConfig;
import org.apache.druid.msq.indexing.error.CancellationReason;
import org.apache.druid.msq.indexing.error.MSQErrorReport;
import org.apache.druid.msq.indexing.report.MSQStatusReport;
import org.apache.druid.msq.indexing.report.MSQTaskReport;
import org.apache.druid.msq.indexing.report.MSQTaskReportPayload;
import org.apache.druid.msq.test.NoopQueryListener;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.security.AuthenticationResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class ControllerHolderTest
{
  private static final Logger log = new Logger(ControllerHolderTest.class);
  private ControllerThreadPool controllerThreadPool;

  @BeforeEach
  public void setUp()
  {
    controllerThreadPool = new ControllerThreadPool(
        MoreExecutors.listeningDecorator(Execs.multiThreaded(2, "controller-holder-test-%s")),
        Executors.newSingleThreadScheduledExecutor(
            Execs.makeThreadFactory("controller-holder-test-timeout-%s")
        )
    );
  }

  @AfterEach
  public void tearDown() throws InterruptedException
  {
    final ListeningExecutorService exec = controllerThreadPool.getRunExecutorService();
    final ScheduledExecutorService scheduledExec = controllerThreadPool.getTimeoutExecutorService();
    controllerThreadPool.stop();
    if (!exec.awaitTermination(5, TimeUnit.MINUTES)) {
      log.warn("Could not terminate run executor within 5 minutes");
    }
    if (!scheduledExec.awaitTermination(5, TimeUnit.MINUTES)) {
      log.warn("Could not terminate timeout executor within 5 minutes");
    }
  }

  @Test
  public void testInterruptionOfLongRunningController() throws Exception
  {
    final CountDownLatch controllerStarted = new CountDownLatch(1);
    final CountDownLatch controllerFinished = new CountDownLatch(1);
    final AtomicBoolean wasInterrupted = new AtomicBoolean(false);
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        try {
          controllerStarted.countDown();
          Thread.sleep(300_000);
        }
        catch (InterruptedException e) {
          wasInterrupted.set(true);
        }
        finally {
          complete(listener, makeSuccessReport());
          controllerFinished.countDown();
        }
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    final ListenableFuture<?> future = holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);

    controllerStarted.await();
    holder.cancel(CancellationReason.USER_REQUEST, null);
    controllerFinished.await();

    try {
      future.get(5, TimeUnit.SECONDS);
    }
    catch (Exception ignored) {
      // ignore
    }

    Assertions.assertTrue(wasInterrupted.get(), "Controller should have been interrupted");
    Assertions.assertEquals(ControllerHolder.State.CANCELED, holder.getState());
  }

  @Test
  public void testCancelCallsStop() throws Exception
  {
    final CountDownLatch controllerStarted = new CountDownLatch(1);
    final CountDownLatch controllerFinished = new CountDownLatch(1);
    final AtomicBoolean stopCalled = new AtomicBoolean(false);
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        try {
          controllerStarted.countDown();
          Thread.sleep(300_000);
        }
        catch (InterruptedException e) {
          // expected
        }
        finally {
          complete(listener, makeSuccessReport());
          controllerFinished.countDown();
        }
      }

      @Override
      public void stop(final CancellationReason reason, @Nullable Throwable cause)
      {
        stopCalled.set(true);
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);

    controllerStarted.await();
    holder.cancel(CancellationReason.USER_REQUEST, null);
    controllerFinished.await();

    Assertions.assertTrue(stopCalled.get(), "stop() should have been called as failsafe");
  }

  @Test
  public void testCancelPassesCauseToStop() throws Exception
  {
    final CountDownLatch controllerStarted = new CountDownLatch(1);
    final CountDownLatch controllerFinished = new CountDownLatch(1);
    final AtomicReference<Throwable> stopCause = new AtomicReference<>();
    final RuntimeException cause = new RuntimeException("error writing to client");
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        try {
          controllerStarted.countDown();
          Thread.sleep(300_000);
        }
        catch (InterruptedException e) {
          // expected
        }
        finally {
          complete(listener, makeSuccessReport());
          controllerFinished.countDown();
        }
      }

      @Override
      public void stop(final CancellationReason reason, @Nullable final Throwable cause)
      {
        stopCause.set(cause);
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);

    controllerStarted.await();
    holder.cancel(CancellationReason.UNKNOWN, cause);
    controllerFinished.await();

    Assertions.assertSame(cause, stopCause.get(), "stop() should have received the cause");
  }

  @Test
  public void testSuccessfulCompletion() throws Exception
  {
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        complete(listener, makeSuccessReport());
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    final ListenableFuture<?> future = holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);
    future.get(5, TimeUnit.SECONDS);

    Assertions.assertEquals(ControllerHolder.State.SUCCESS, holder.getState());
  }

  @Test
  public void testCancelBeforeRun() throws Exception
  {
    final AtomicBoolean controllerRan = new AtomicBoolean(false);
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        controllerRan.set(true);
        complete(listener, makeSuccessReport());
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());

    // Cancel before run
    holder.cancel(CancellationReason.USER_REQUEST, null);
    Assertions.assertEquals(ControllerHolder.State.CANCELED, holder.getState());

    // Run should complete quickly without running the controller
    final ListenableFuture<?> future = holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);
    future.get(5, TimeUnit.SECONDS);

    Assertions.assertFalse(controllerRan.get(), "Controller should not have run");
  }

  @Test
  public void testDoubleCancelIsIdempotent() throws Exception
  {
    final CountDownLatch controllerStarted = new CountDownLatch(1);
    final CountDownLatch controllerFinished = new CountDownLatch(1);
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        try {
          controllerStarted.countDown();
          Thread.sleep(300_000);
        }
        catch (InterruptedException e) {
          // expected
        }
        finally {
          complete(listener, makeSuccessReport());
          controllerFinished.countDown();
        }
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);

    controllerStarted.await();

    // Cancel twice — should not throw
    holder.cancel(CancellationReason.USER_REQUEST, null);
    holder.cancel(CancellationReason.USER_REQUEST, null);
    controllerFinished.await();

    Assertions.assertEquals(ControllerHolder.State.CANCELED, holder.getState());
  }

  @Test
  public void testCancelAfterCompletion() throws Exception
  {
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        complete(listener, makeSuccessReport());
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    final ListenableFuture<?> future = holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);
    future.get(5, TimeUnit.SECONDS);

    Assertions.assertEquals(ControllerHolder.State.SUCCESS, holder.getState());

    // Cancel after completion — should be a no-op
    holder.cancel(CancellationReason.USER_REQUEST, null);
    Assertions.assertEquals(ControllerHolder.State.SUCCESS, holder.getState());
  }

  @Test
  public void testWithNullRegistry() throws Exception
  {
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        complete(listener, makeSuccessReport());
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "id", null, null, DateTimes.nowUtc());
    final ControllerThreadPool directPool = new ControllerThreadPool(
        Execs.directExecutor(),
        controllerThreadPool.getTimeoutExecutorService()
    );
    final ListenableFuture<?> future = holder.runAsync(
        new NoopQueryListener(),
        null,
        directPool
    );
    future.get(5, TimeUnit.SECONDS);

    Assertions.assertEquals(ControllerHolder.State.SUCCESS, holder.getState());
  }

  @Test
  public void testWithRegistry() throws Exception
  {
    final AtomicBoolean registered = new AtomicBoolean(false);
    final AtomicBoolean deregistered = new AtomicBoolean(false);
    final ControllerRegistry registry = new ControllerRegistry()
    {
      @Override
      public void register(final ControllerHolder holder)
      {
        registered.set(true);
      }

      @Override
      public void deregister(final ControllerHolder holder, @Nullable final TaskReport.ReportMap report)
      {
        deregistered.set(true);
      }
    };

    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        complete(listener, makeSuccessReport());
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    final ListenableFuture<?> future = holder.runAsync(new NoopQueryListener(), registry, controllerThreadPool);
    future.get(5, TimeUnit.SECONDS);

    Assertions.assertTrue(registered.get(), "Should have been registered");
    Assertions.assertTrue(deregistered.get(), "Should have been deregistered");
  }

  @Test
  public void testTimeout() throws Exception
  {
    final Controller controller = new TestController("test-query")
    {
      @Override
      public QueryContext getQueryContext()
      {
        return QueryContext.of(QueryContextParameters.TIMEOUT, 1L);
      }

      @Override
      public void run(final QueryListener listener)
      {
        try {
          Thread.sleep(300_000);
        }
        catch (InterruptedException ignored) {
          // expected — canceled due to timeout
        }
        finally {
          complete(listener, makeSuccessReport());
        }
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    final ListenableFuture<?> future = holder.runAsync(new NoopQueryListener(), null, controllerThreadPool);
    future.get(30, TimeUnit.SECONDS);

    Assertions.assertEquals(ControllerHolder.State.CANCELED, holder.getState());
  }

  @Test
  public void testCancelBeforeRunDoesNotBlockGetStateWhileListenerRuns() throws Exception
  {
    final CountDownLatch listenerCalled = new CountDownLatch(1);
    final CountDownLatch releaseListener = new CountDownLatch(1);
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        throw new AssertionError("Controller should not run after it is canceled");
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    holder.cancel(CancellationReason.USER_REQUEST, null);
    final ListenableFuture<?> future = holder.runAsync(
        makeBlockingListener(listenerCalled, releaseListener),
        null,
        controllerThreadPool
    );

    try {
      Assertions.assertTrue(listenerCalled.await(10, TimeUnit.SECONDS));

      // getState() is synchronized, so this would block if the listener were called under the holder's lock.
      final ListenableFuture<ControllerHolder.State> stateFuture =
          controllerThreadPool.getRunExecutorService().submit(holder::getState);
      Assertions.assertEquals(ControllerHolder.State.CANCELED, stateFuture.get(10, TimeUnit.SECONDS));
    }
    finally {
      releaseListener.countDown();
      future.get(10, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testCancelBeforeRunReportVisibleWhileListenerRuns() throws Exception
  {
    final CountDownLatch listenerCalled = new CountDownLatch(1);
    final CountDownLatch releaseListener = new CountDownLatch(1);
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        throw new AssertionError("Controller should not run after it is canceled");
      }
    };

    final ControllerHolder holder = new ControllerHolder(controller, "sql-1", null, null, DateTimes.nowUtc());
    holder.cancel(CancellationReason.USER_REQUEST, null);
    final ListenableFuture<?> future = holder.runAsync(
        makeBlockingListener(listenerCalled, releaseListener),
        null,
        controllerThreadPool
    );

    try {
      Assertions.assertTrue(listenerCalled.await(10, TimeUnit.SECONDS));

      // The controller never ran, so its own getReports() is null; the holder must supply the canceled report.
      Assertions.assertNull(controller.getReports());
      final TaskReport.ReportMap reports = holder.getReports();
      Assertions.assertNotNull(reports);
      final MSQTaskReport report = (MSQTaskReport) reports.get(MSQTaskReport.REPORT_KEY);
      Assertions.assertEquals(TaskState.FAILED, report.getPayload().getStatus().getStatus());
    }
    finally {
      releaseListener.countDown();
      future.get(10, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testFinalReportVisibleThroughRegistryWhileListenerRuns() throws Exception
  {
    final MSQTaskReportPayload finalPayload = makeSuccessReport();
    final CountDownLatch listenerCalled = new CountDownLatch(1);
    final CountDownLatch releaseListener = new CountDownLatch(1);
    final DartControllerRegistry registry = new DartControllerRegistry(new DartControllerConfig());
    final Controller controller = new TestController("test-query")
    {
      @Override
      public void run(final QueryListener listener)
      {
        complete(listener, finalPayload);
      }
    };

    final ControllerHolder holder = new ControllerHolder(
        controller,
        "sql-1",
        "SELECT 1",
        new AuthenticationResult("user", null, "authn", Map.of()),
        DateTimes.nowUtc()
    )
    {
      @Override
      public String getControllerHost()
      {
        // TestController has no ControllerContext, which the default implementation needs.
        return "localhost:8082";
      }
    };

    final ListenableFuture<?> future = holder.runAsync(
        makeBlockingListener(listenerCalled, releaseListener),
        registry,
        controllerThreadPool
    );

    try {
      Assertions.assertTrue(listenerCalled.await(10, TimeUnit.SECONDS));

      // The controller is still registered, so this reads through the holder rather than a retained report.
      Assertions.assertSame(holder, registry.getController("test-query"));
      Assertions.assertSame(
          finalPayload,
          registry.getQueryDetailsBySqlQueryId("sql-1").getReportMap().get(MSQTaskReport.REPORT_KEY).getPayload()
      );

      // State changes only after run() returns, so the query can still be canceled while the listener runs.
      Assertions.assertEquals(ControllerHolder.State.RUNNING, holder.getState());
    }
    finally {
      releaseListener.countDown();
      future.get(10, TimeUnit.SECONDS);
    }
  }

  /**
   * Creates a listener whose {@link QueryListener#onQueryComplete} counts down {@code called}, then blocks until
   * {@code release} is counted down. Callers must count down {@code release}, or the controller thread never exits.
   */
  private static QueryListener makeBlockingListener(final CountDownLatch called, final CountDownLatch release)
  {
    return new NoopQueryListener()
    {
      @Override
      public void onQueryComplete(final MSQTaskReportPayload report)
      {
        called.countDown();
        try {
          release.await();
        }
        catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(e);
        }
      }
    };
  }

  private static MSQTaskReportPayload makeSuccessReport()
  {
    final MSQStatusReport statusReport =
        new MSQStatusReport(TaskState.SUCCESS, null, null, null, 0, Map.of(), 0, 0, null, null);
    return new MSQTaskReportPayload(statusReport, null, null, null);
  }

  /**
   * Base class for test controllers that implements all required methods as no-ops.
   */
  private abstract static class TestController implements Controller
  {
    private final String queryId;

    @Nullable
    private volatile TaskReport.ReportMap finalReport;

    TestController(final String queryId)
    {
      this.queryId = queryId;
    }

    /**
     * Publishes the final report and then notifies the listener, as {@link Controller#run} requires.
     */
    protected void complete(final QueryListener listener, final MSQTaskReportPayload report)
    {
      finalReport = TaskReport.buildTaskReports(new MSQTaskReport(queryId, report));
      listener.onQueryComplete(report);
    }

    @Override
    public String queryId()
    {
      return queryId;
    }

    @Override
    public void stop(final CancellationReason reason, @Nullable Throwable cause)
    {
    }

    @Override
    public void resultsComplete(
        final String queryId,
        final int stageNumber,
        final int workerNumber,
        final Object resultObject
    )
    {
    }

    @Override
    public void updatePartialKeyStatisticsInformation(
        final int stageNumber,
        final int workerNumber,
        final Object partialKeyStatisticsInformationObject
    )
    {
    }

    @Override
    public void doneReadingInput(final int stageNumber, final int workerNumber)
    {
    }

    @Override
    public void workerError(final MSQErrorReport errorReport)
    {
    }

    @Override
    public void workerWarning(final java.util.List<MSQErrorReport> errorReports)
    {
    }

    @Override
    public void updateCounters(
        final String taskId,
        final org.apache.druid.msq.counters.CounterSnapshotsTree snapshotsTree
    )
    {
    }

    @Override
    public boolean hasWorker(final String workerId)
    {
      return false;
    }

    @Override
    public java.util.List<String> getWorkerIds()
    {
      return java.util.List.of();
    }

    @Override
    public TaskReport.ReportMap getReports()
    {
      return finalReport;
    }

    @Override
    public ControllerContext getControllerContext()
    {
      return null;
    }

    @Override
    public QueryContext getQueryContext()
    {
      return QueryContext.empty();
    }
  }
}
