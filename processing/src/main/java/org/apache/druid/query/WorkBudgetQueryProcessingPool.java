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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.math.LongMath;
import com.google.common.util.concurrent.ForwardingListeningExecutorService;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Query-scoped pool view measuring elapsed segment work, including sequence consumption but excluding queue wait.
 * A periodic check includes running tasks. Cancellation is cooperative, as with per-segment timeouts.
 */
public class WorkBudgetQueryProcessingPool extends ForwardingListeningExecutorService
    implements QueryProcessingPool, Closeable
{
  private static final Logger log = new Logger(WorkBudgetQueryProcessingPool.class);
  private static final int SAMPLE_SEGMENTS = 16;

  private final QueryProcessingPool delegate;
  private final Query<?> query;
  private final ResponseContext responseContext;
  private final int totalSegments;
  private final long budgetMs;
  private final boolean monitorOnly;
  private final LongSupplier clock;
  @Nullable
  private final ServiceEmitter emitter;
  @Nullable
  private final ScheduledExecutorService scheduler;

  // Guard accounting, sample completion and admission with the same lock.
  private final Map<Task<?>, Long> active = new HashMap<>();
  private final Set<Task<?>> pending = new HashSet<>();
  private int started;
  private int completed;
  private int sampleCompleted;
  private long workNanos;
  private boolean predictionUsable = true;
  private boolean breached;
  private boolean closed;
  private boolean emitted;
  @Nullable
  private String rejection;
  @Nullable
  private ScheduledFuture<?> monitor;

  public WorkBudgetQueryProcessingPool(
      QueryProcessingPool delegate,
      Query<?> query,
      int totalSegments,
      ResponseContext responseContext,
      ServiceEmitter emitter,
      ScheduledExecutorService scheduler
  )
  {
    this(delegate, query, totalSegments, responseContext, emitter, scheduler, System::nanoTime);
  }

  @VisibleForTesting
  WorkBudgetQueryProcessingPool(
      QueryProcessingPool delegate,
      Query<?> query,
      int totalSegments,
      ResponseContext responseContext,
      LongSupplier clock
  )
  {
    this(delegate, query, totalSegments, responseContext, null, null, clock);
  }

  @VisibleForTesting
  public WorkBudgetQueryProcessingPool(
      QueryProcessingPool delegate,
      Query<?> query,
      int totalSegments,
      ResponseContext responseContext,
      @Nullable ServiceEmitter emitter,
      @Nullable ScheduledExecutorService scheduler,
      LongSupplier clock
  )
  {
    this.delegate = delegate;
    this.query = query;
    this.totalSegments = totalSegments;
    this.responseContext = responseContext;
    this.emitter = emitter;
    this.scheduler = scheduler;
    this.clock = clock;
    budgetMs = query.context().getOrDefault(QueryContextParameters.NODE_WORK_BUDGET_MS);
    monitorOnly = query.context().getOrDefault(QueryContextParameters.NODE_WORK_BUDGET_MONITOR_ONLY);
  }

  /** Apply the explicit Historical ceiling, honoring smaller positive client budgets and enforcing the result. */
  public static void applyMaxNodeWorkBudget(Map<String, Object> context, long budgetMs)
  {
    if (budgetMs > 0) {
      final QueryContext requested = QueryContext.of(context);
      final long requestedMs = requested.getOrDefault(QueryContextParameters.NODE_WORK_BUDGET_MS);
      context.put(
          QueryContextParameters.NODE_WORK_BUDGET_MS.getName(),
          requestedMs > 0 ? Math.min(requestedMs, budgetMs) : budgetMs
      );
      context.put(QueryContextParameters.NODE_WORK_BUDGET_MONITOR_ONLY.getName(), false);
    }
  }

  @Override
  protected ListeningExecutorService delegate()
  {
    return delegate;
  }

  @Override
  public <T, V> ListenableFuture<T> submitRunnerTask(PrioritizedQueryRunnerCallable<T, V> task)
  {
    return submitTracked(task, 0, null);
  }

  @Override
  public <T, V> ListenableFuture<T> submitRunnerTask(
      PrioritizedQueryRunnerCallable<T, V> task,
      long timeout,
      TimeUnit unit
  )
  {
    return submitTracked(task, timeout, unit);
  }

  private <T, V> ListenableFuture<T> submitTracked(
      PrioritizedQueryRunnerCallable<T, V> callable,
      long timeout,
      @Nullable TimeUnit unit
  )
  {
    if (callable.getRunner() instanceof NoopQueryRunner) {
      return unit != null ? delegate.submitRunnerTask(callable, timeout, unit) : delegate.submitRunnerTask(callable);
    }
    final Task<T> task = new Task<>();
    synchronized (this) {
      if (rejection != null) {
        return Futures.immediateFailedFuture(new ResourceLimitExceededException(rejection));
      }
      if (closed) {
        return Futures.immediateCancelledFuture();
      }
      pending.add(task);
    }
    final PrioritizedQueryRunnerCallable<T, V> tracked = new AbstractPrioritizedQueryRunnerCallable<>(
        callable.getPriority(),
        callable.getRunner()
    )
    {
      @Override
      public T call() throws Exception
      {
        final int index = begin(task);
        boolean success = false;
        try {
          final T result = callable.call();
          success = true;
          return result;
        }
        finally {
          complete(task, index, success);
        }
      }
    };
    try {
      task.future = unit != null
                    ? delegate.submitRunnerTask(tracked, timeout, unit)
                    : delegate.submitRunnerTask(tracked);
    }
    catch (RuntimeException | Error e) {
      synchronized (this) {
        pending.remove(task);
      }
      throw e;
    }
    task.result.addListener(
        () -> {
          synchronized (this) {
            pending.remove(task);
          }
          if (task.result.isCancelled()) {
            task.future.cancel(true);
          }
        },
        MoreExecutors.directExecutor()
    );
    Futures.addCallback(
        task.future,
        new FutureCallback<>()
        {
          @Override
          public void onSuccess(T result)
          {
            task.result.set(result);
          }

          @Override
          public void onFailure(Throwable t)
          {
            if (task.future.isCancelled()) {
              task.result.cancel(true);
            } else {
              task.result.setException(t);
            }
          }
        },
        MoreExecutors.directExecutor()
    );
    // A check or close may have happened before the underlying future was registered.
    synchronized (this) {
      if (rejection != null) {
        task.result.setException(new ResourceLimitExceededException(rejection));
      }
      if (closed || task.result.isDone()) {
        task.future.cancel(true);
      }
    }
    return task.result;
  }

  private synchronized int begin(Task<?> task)
  {
    if (rejection != null) {
      throw new ResourceLimitExceededException(rejection);
    }
    if (closed) {
      throw new QueryInterruptedException(new CancellationException());
    }
    if (monitor == null && scheduler != null) {
      monitor = scheduler.scheduleAtFixedRate(this::checkRunningTasks, 100, 100, TimeUnit.MILLISECONDS);
    }
    active.put(task, clock.getAsLong());
    return started++;
  }

  private synchronized void complete(Task<?> task, int index, boolean success)
  {
    workNanos = LongMath.saturatedAdd(workNanos, Math.max(0, clock.getAsLong() - active.remove(task)));
    if (!success) {
      // Preserve the task's original exception and exclude incomplete work from extrapolation.
      predictionUsable = false;
    } else {
      completed++;
      if (index < SAMPLE_SEGMENTS) {
        sampleCompleted++;
      }
    }
    checkBudget(workNanos);
    emitIfFinished();
    if (success && rejection != null) {
      throw new ResourceLimitExceededException(rejection);
    }
  }

  private void checkBudget(long observedNanos)
  {
    double projected = 0;
    // Wait for every member of the first started wave, rather than extrapolating from its fastest completions.
    if (predictionUsable && sampleCompleted == SAMPLE_SEGMENTS && workNanos >= TimeUnit.SECONDS.toNanos(1)
        && (responseContext.getMissingSegments() == null || responseContext.getMissingSegments().isEmpty())) {
      projected = (double) workNanos / completed * totalSegments;
    }
    final boolean measured = observedNanos > budgetMs * 1_000_000.0;
    final boolean predicted = completed < totalSegments && projected > budgetMs * 1_500_000.0;
    if (!breached && (measured || predicted)) {
      breached = true;
      log.info(
          "Query [%s] on tables [%s] exceeds node work budget [%d worker-ms], observed [%d ns], "
          + "projected [%s ns], completed segments [%d/%d], monitorOnly [%s].",
          query.getId(), query.getDataSource().getTableNames(), budgetMs, observedNanos,
          projected, completed, totalSegments, monitorOnly
      );
    }
    if (!monitorOnly && rejection == null && (measured || predicted)) {
      rejection = StringUtils.format(
          "Node work budget exceeded for tables [%s]: reason [%s], budget [%d worker-ms], observed [%d ns], "
          + "projected [%s ns], completed segments [%d/%d].",
          query.getDataSource().getTableNames(), measured ? "measured" : "predicted", budgetMs,
          observedNanos, projected, completed, totalSegments
      );
    }
  }

  private void checkRunningTasks()
  {
    final List<Task<?>> rejected;
    final String reason;
    synchronized (this) {
      if (closed || breached) {
        return;
      }
      long observed = workNanos;
      final long now = clock.getAsLong();
      for (final long start : active.values()) {
        observed = LongMath.saturatedAdd(observed, Math.max(0, now - start));
      }
      checkBudget(observed);
      reason = rejection;
      rejected = reason == null ? List.of() : List.copyOf(pending);
    }
    // Publish the resource error before interrupting work, so callers retain its classification and reason.
    for (final Task<?> task : rejected) {
      task.result.setException(new ResourceLimitExceededException(reason));
      final ListenableFuture<?> future = task.future;
      if (future != null) {
        future.cancel(true);
      }
    }
  }

  @Override
  public void close()
  {
    final List<Task<?>> remaining;
    synchronized (this) {
      closed = true;
      if (monitor != null) {
        monitor.cancel(false);
      }
      remaining = List.copyOf(pending);
      emitIfFinished();
    }
    for (final Task<?> task : remaining) {
      task.result.cancel(true);
    }
  }

  private void emitIfFinished()
  {
    // Future cancellation may precede callable exit. Charge that work before emitting even on failed queries.
    if (closed && active.isEmpty() && !emitted && emitter != null) {
      emitted = true;
      final ServiceMetricEvent.Builder builder = ServiceMetricEvent.builder()
          .setDimension(DruidMetrics.DATASOURCE, DefaultQueryMetrics.getTableNamesAsString(query.getDataSource().getTableNames()))
          .setDimension(DruidMetrics.TYPE, query.getType())
          .setDimension("monitorOnly", String.valueOf(monitorOnly))
          .setDimension(
              "workStatus",
              completed == totalSegments
              && (responseContext.getMissingSegments() == null || responseContext.getMissingSegments().isEmpty())
              ? "complete" : "partial"
          );
      emitter.emit(builder.setMetric("query/node/work/time", workNanos / 1_000_000.0));
      emitter.emit(builder.setMetric("query/node/work/breach", breached ? 1 : 0));
    }
  }

  private static class Task<T>
  {
    private final SettableFuture<T> result = SettableFuture.create();
    @Nullable
    private volatile ListenableFuture<T> future;
  }
}
