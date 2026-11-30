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

package org.apache.druid.query.groupby.epinephelinae;

import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ForwardingListeningExecutorService;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.UOE;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.AbstractPrioritizedCallable;
import org.apache.druid.query.PrioritizedCallable;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.utils.CloseableUtils;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;

/**
 * Runs every submitted task while it holds a reference to each of the given resources, such as the merge buffers of a
 * query.
 *
 * Cancelling a task only interrupts it; the task keeps running until it notices. The reference keeps the resource
 * from being released, for example a merge buffer from going back to the global pool, until the task has actually
 * finished. A task that starts after a resource was released fails without running.
 *
 * Only {@link #submit(Callable)} is supported, which is all {@link ConcurrentGrouper} and {@link ParallelCombiner} use.
 */
class ReferenceHoldingExecutorService extends ForwardingListeningExecutorService
{
  private final ListeningExecutorService delegate;
  private final Supplier<? extends List<? extends ReferenceCountingResourceHolder<?>>> holders;

  /**
   * @param holders read when a task is submitted, so it may include resources created after this executor, such as
   *                the grouper that is given this executor
   */
  public ReferenceHoldingExecutorService(
      final ListeningExecutorService delegate,
      final Supplier<? extends List<? extends ReferenceCountingResourceHolder<?>>> holders
  )
  {
    this.delegate = delegate;
    this.holders = holders;
  }

  /**
   * Runs {@code body} while holding a reference to each of {@code holders}.
   *
   * @throws QueryInterruptedException without running {@code body} if one of the holders is already closed, which
   *                                   means the query was closed before the task started
   */
  public static <T> T callWithReferences(
      final List<? extends ReferenceCountingResourceHolder<?>> holders,
      final Callable<T> body
  ) throws Exception
  {
    // releases in reverse order of registration and keeps going if one release throws: releasing the last reference
    // closes the resource, and a release that is skipped would keep a merge buffer out of the pool for good
    final Closer releaser = Closer.create();
    final T result;
    try {
      for (ReferenceCountingResourceHolder<?> holder : holders) {
        releaser.register(increment(holder));
      }
      result = body.call();
    }
    catch (Exception e) {
      // the task's own failure is the one thrown; failed releases are added to it as suppressed
      throw CloseableUtils.closeInCatch(e, releaser);
    }
    catch (Error e) {
      throw CloseableUtils.closeInCatch(e, releaser);
    }
    releaser.close();
    return result;
  }

  @Override
  protected ListeningExecutorService delegate()
  {
    return delegate;
  }

  @Override
  public <T> ListenableFuture<T> submit(final Callable<T> task)
  {
    final List<? extends ReferenceCountingResourceHolder<?>> taskHolders = ImmutableList.copyOf(holders.get());
    final Callable<T> referencing;
    // PrioritizedExecutorService rejects tasks that do not carry a priority
    if (task instanceof PrioritizedCallable) {
      referencing = new AbstractPrioritizedCallable<>(((PrioritizedCallable<T>) task).getPriority())
      {
        @Override
        public T call() throws Exception
        {
          return callWithReferences(taskHolders, task);
        }
      };
    } else {
      referencing = () -> callWithReferences(taskHolders, task);
    }
    return delegate.submit(referencing);
  }

  @Override
  public ListenableFuture<?> submit(final Runnable task)
  {
    throw new UOE("Only submit(Callable) runs the task with references held");
  }

  @Override
  public <T> ListenableFuture<T> submit(final Runnable task, final T result)
  {
    throw new UOE("Only submit(Callable) runs the task with references held");
  }

  @Override
  public void execute(final Runnable command)
  {
    throw new UOE("Only submit(Callable) runs the task with references held");
  }

  private static ResourceHolder<?> increment(final ReferenceCountingResourceHolder<?> holder)
  {
    try {
      return holder.increment();
    }
    catch (ISE e) {
      // increment() fails only once the holder is closed
      throw new QueryInterruptedException(
          new CancellationException("Query resources were released before the task started")
      );
    }
  }
}
