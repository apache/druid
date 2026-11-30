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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ForwardingListeningExecutorService;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.query.AbstractPrioritizedCallable;
import org.apache.druid.query.PrioritizedCallable;
import org.apache.druid.query.QueryInterruptedException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ReferenceHoldingExecutorServiceTest
{
  private final ListeningExecutorService exec =
      MoreExecutors.listeningDecorator(Execs.singleThreaded("reference-holding-executor-test-%d"));

  @AfterEach
  public void tearDown()
  {
    exec.shutdownNow();
  }

  @Test
  public void testResourceIsReleasedOnlyAfterRunningTaskFinishes() throws Exception
  {
    final AtomicInteger releases = new AtomicInteger();
    final ReferenceCountingResourceHolder<Object> holder =
        new ReferenceCountingResourceHolder<>(new Object(), releases::incrementAndGet);
    final ReferenceHoldingExecutorService referencing = new ReferenceHoldingExecutorService(exec, () -> List.of(holder));

    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);
    try {
      final ListenableFuture<Void> task = referencing.submit(() -> {
        started.countDown();
        // keep running through the cancel interrupt, like a task in the middle of a hash table resize
        while (true) {
          try {
            finish.await();
            return null;
          }
          catch (InterruptedException ignored) {
            // keep waiting
          }
        }
      });
      Assertions.assertTrue(started.await(10, TimeUnit.SECONDS), "the task did not start");

      task.cancel(true);
      holder.close();
      Assertions.assertEquals(0, releases.get(), "the resource was released while a task could still use it");
    }
    finally {
      // released even if an assertion fails, so the worker does not keep waiting through shutdownNow()
      finish.countDown();
    }

    // a no-op task on the same single thread orders us after the cancelled task has exited
    exec.submit(() -> {}).get(10, TimeUnit.SECONDS);
    Assertions.assertEquals(1, releases.get());
  }

  @Test
  public void testTaskStartingAfterResourceIsReleasedDoesNotRun()
  {
    final ReferenceCountingResourceHolder<Object> holder =
        new ReferenceCountingResourceHolder<>(new Object(), () -> {});
    final ReferenceHoldingExecutorService referencing = new ReferenceHoldingExecutorService(exec, () -> List.of(holder));
    holder.close();

    final AtomicBoolean ran = new AtomicBoolean(false);
    final ListenableFuture<Void> task = referencing.submit(() -> {
      ran.set(true);
      return null;
    });

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, task::get);
    Assertions.assertInstanceOf(QueryInterruptedException.class, e.getCause());
    Assertions.assertFalse(ran.get());
  }

  @Test
  public void testReferencesAreReleasedWhenTaskFails()
  {
    final AtomicInteger releases = new AtomicInteger();
    final ReferenceCountingResourceHolder<Object> holder =
        new ReferenceCountingResourceHolder<>(new Object(), releases::incrementAndGet);

    Assertions.assertThrows(
        IllegalStateException.class,
        () -> ReferenceHoldingExecutorService.callWithReferences(
            ImmutableList.of(holder),
            () -> {
              throw new IllegalStateException("task failed");
            }
        )
    );

    holder.close();
    Assertions.assertEquals(1, releases.get());
  }

  @Test
  public void testEveryReferenceIsReleasedWhenOneReleaseFails()
  {
    final AtomicInteger bufferReleases = new AtomicInteger();
    final ReferenceCountingResourceHolder<Object> buffer =
        new ReferenceCountingResourceHolder<>(new Object(), bufferReleases::incrementAndGet);
    final ReferenceCountingResourceHolder<Object> failing = new ReferenceCountingResourceHolder<>(
        new Object(),
        () -> {
          throw new IOException("simulated close failure");
        }
    );

    // released in reverse order, so the failing release comes first and must not skip the buffer
    final RuntimeException e = Assertions.assertThrows(
        RuntimeException.class,
        () -> ReferenceHoldingExecutorService.callWithReferences(
            ImmutableList.of(buffer, failing),
            () -> {
              // the query closes its holders while the task runs, so the task's references are the last ones
              buffer.close();
              failing.close();
              return null;
            }
        )
    );

    Assertions.assertInstanceOf(IOException.class, e.getCause());
    Assertions.assertEquals(1, bufferReleases.get(), "the buffer was not released after another release failed");
  }

  @Test
  public void testTaskFailureIsKeptWhenReleaseFails()
  {
    final AtomicInteger bufferReleases = new AtomicInteger();
    final ReferenceCountingResourceHolder<Object> buffer =
        new ReferenceCountingResourceHolder<>(new Object(), bufferReleases::incrementAndGet);
    final ReferenceCountingResourceHolder<Object> failing = new ReferenceCountingResourceHolder<>(
        new Object(),
        () -> {
          throw new IOException("simulated close failure");
        }
    );

    final IllegalStateException e = Assertions.assertThrows(
        IllegalStateException.class,
        () -> ReferenceHoldingExecutorService.callWithReferences(
            ImmutableList.of(buffer, failing),
            () -> {
              buffer.close();
              failing.close();
              throw new IllegalStateException("task failed");
            }
        )
    );

    Assertions.assertEquals("task failed", e.getMessage());
    Assertions.assertEquals(1, e.getSuppressed().length);
    Assertions.assertEquals(1, bufferReleases.get());
  }

  @Test
  public void testSubmitKeepsPriority()
  {
    final List<Callable<?>> submitted = new ArrayList<>();
    final ListeningExecutorService capturing = new ForwardingListeningExecutorService()
    {
      @Override
      protected ListeningExecutorService delegate()
      {
        return MoreExecutors.newDirectExecutorService();
      }

      @Override
      public <T> ListenableFuture<T> submit(Callable<T> task)
      {
        submitted.add(task);
        return super.submit(task);
      }
    };
    final ReferenceCountingResourceHolder<Object> holder =
        new ReferenceCountingResourceHolder<>(new Object(), () -> {});

    new ReferenceHoldingExecutorService(capturing, () -> List.of(holder)).submit(
        new AbstractPrioritizedCallable<Void>(7)
        {
          @Override
          public Void call()
          {
            return null;
          }
        }
    );

    Assertions.assertEquals(1, submitted.size());
    Assertions.assertInstanceOf(PrioritizedCallable.class, submitted.get(0));
    Assertions.assertEquals(7, ((PrioritizedCallable<?>) submitted.get(0)).getPriority());
  }

  @Test
  public void testHoldersAreReadWhenTaskIsSubmitted() throws Exception
  {
    final List<ReferenceCountingResourceHolder<?>> holders = new ArrayList<>();
    final ReferenceHoldingExecutorService referencing = new ReferenceHoldingExecutorService(
        MoreExecutors.newDirectExecutorService(),
        () -> holders
    );
    // added after the executor was created, like the grouper that is given this executor
    final AtomicInteger releases = new AtomicInteger();
    final ReferenceCountingResourceHolder<Object> grouperHolder =
        new ReferenceCountingResourceHolder<>(new Object(), releases::incrementAndGet);
    holders.add(grouperHolder);

    referencing.submit(() -> {
      grouperHolder.close();
      Assertions.assertEquals(0, releases.get(), "the grouper was closed under a running task");
      return null;
    }).get();

    Assertions.assertEquals(1, releases.get());
  }
}
