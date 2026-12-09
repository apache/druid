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

package org.apache.druid.query.groupby;

import org.apache.druid.collections.DefaultBlockingPool;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.error.DruidException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

public class GroupByQueryResourcesTest
{
  @Test
  public void testCloseReleasesBuffersWhenNoneIsInUse()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 3);
    final GroupByQueryResources resources = new GroupByQueryResources(pool.takeBatch(1), pool.takeBatch(2));
    resources.getMergingQueryRunnerMergeBuffer().close();
    Assertions.assertEquals(0, pool.getPoolSize());

    resources.close();

    Assertions.assertEquals(3, pool.getPoolSize());
  }

  @Test
  public void testSecondCloseOfOldHolderDoesNotReleaseBufferStillInUse()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 1);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(1));

    final ResourceHolder<ByteBuffer> first = resources.getMergingQueryRunnerMergeBuffer();
    first.close();
    final ResourceHolder<ByteBuffer> second = resources.getMergingQueryRunnerMergeBuffer();
    Assertions.assertSame(first.get(), second.get());

    resources.close();
    Assertions.assertEquals(0, pool.getPoolSize());

    first.close();
    Assertions.assertEquals(0, pool.getPoolSize(), "a stale holder released a buffer that a later checkout still uses");

    second.close();
    Assertions.assertEquals(1, pool.getPoolSize());
  }

  @Test
  public void testSecondCloseBeforeQueryCloseDoesNotReturnBufferTwice()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 1);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(1));

    final ResourceHolder<ByteBuffer> holder = resources.getMergingQueryRunnerMergeBuffer();
    holder.close();
    holder.close();

    // a buffer returned twice could be handed to two checkouts at once
    final ResourceHolder<ByteBuffer> checkout = resources.getMergingQueryRunnerMergeBuffer();
    Assertions.assertThrows(DruidException.class, resources::getMergingQueryRunnerMergeBuffer);

    checkout.close();
    resources.close();
    Assertions.assertEquals(1, pool.getPoolSize());
  }

  @Test
  public void testToolchestBufferNotReturnedIsReleasedOnClose()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 2);
    final GroupByQueryResources resources = new GroupByQueryResources(pool.takeBatch(1), pool.takeBatch(1));

    // toolchest buffers are used only on the query's own thread; one that an error path never returned must not stay
    // out of the pool for good. A merging query runner buffer still checked out must stay out until it is returned.
    final ResourceHolder<ByteBuffer> toolchest = resources.getToolchestMergeBuffer();
    final ResourceHolder<ByteBuffer> merging = resources.getMergingQueryRunnerMergeBuffer();

    resources.close();
    Assertions.assertEquals(1, pool.getPoolSize(), "only the toolchest buffer should be back");

    // a late close() of the toolchest holder must not return its buffer a second time
    toolchest.close();
    Assertions.assertEquals(1, pool.getPoolSize());

    merging.close();
    Assertions.assertEquals(2, pool.getPoolSize());
  }

  @Test
  public void testBufferStillReferencedByTaskStaysOutOfPoolUntilTaskFinishes()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 2);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(2));

    // the same wrapping GroupByMergingQueryRunner does; processing tasks hold references to it while they run
    final ResourceHolder<ByteBuffer> perQueryHolder = resources.getMergingQueryRunnerMergeBuffer();
    final ReferenceCountingResourceHolder<ByteBuffer> mergeBufferHolder =
        new ReferenceCountingResourceHolder<>(perQueryHolder.get(), perQueryHolder);
    final ResourceHolder<ByteBuffer> taskReference = mergeBufferHolder.increment();

    // the query is cancelled: the runner releases its own reference and the resources are closed
    mergeBufferHolder.close();
    Assertions.assertFalse(resources.isClosed());
    resources.close();
    Assertions.assertTrue(resources.isClosed());
    Assertions.assertEquals(1, pool.getPoolSize(), "a buffer was released while a task could still write to it");

    // the task notices the cancellation and finishes
    taskReference.get().putInt(0, 42);
    taskReference.close();

    Assertions.assertEquals(2, pool.getPoolSize());
  }

  @Test
  public void testBufferReturnedAfterCloseIsNotHandedOutAgain()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 2);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(2));
    final ResourceHolder<ByteBuffer> holder = resources.getMergingQueryRunnerMergeBuffer();

    resources.close();
    holder.close();

    Assertions.assertEquals(2, pool.getPoolSize());
    Assertions.assertEquals(0, resources.getNumMergingQueryRunnerMergeBuffers());
    Assertions.assertThrows(DruidException.class, resources::getMergingQueryRunnerMergeBuffer);
  }

  @Test
  public void testReleaseActionWaitsForLastBufferInUse()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 2);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(2));
    final ResourceHolder<ByteBuffer> first = resources.getMergingQueryRunnerMergeBuffer();
    final ResourceHolder<ByteBuffer> second = resources.getMergingQueryRunnerMergeBuffer();
    final AtomicInteger runs = new AtomicInteger();
    final AtomicInteger poolSizeSeenByAction = new AtomicInteger(-1);

    resources.runWhenReleased(() -> {
      poolSizeSeenByAction.set(pool.getPoolSize());
      runs.incrementAndGet();
    });
    resources.close();
    first.close();
    Assertions.assertEquals(0, runs.get(), "action ran while a buffer was still in use");

    second.close();
    Assertions.assertEquals(1, runs.get());
    Assertions.assertEquals(2, poolSizeSeenByAction.get(), "buffers must be back in the pool before the action runs");
  }

  @Test
  public void testReleaseActionRunsAtCloseWhenNothingIsInUse()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 1);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(1));
    final AtomicInteger runs = new AtomicInteger();

    resources.runWhenReleased(runs::incrementAndGet);
    Assertions.assertEquals(0, runs.get());
    resources.close();
    Assertions.assertEquals(1, runs.get());

    // registered after the release, so it runs straight away
    resources.runWhenReleased(runs::incrementAndGet);
    Assertions.assertEquals(2, runs.get());
  }

  @Test
  public void testFailingReleaseActionDoesNotStopTheOthers()
  {
    final DefaultBlockingPool<ByteBuffer> pool = new DefaultBlockingPool<>(() -> ByteBuffer.allocate(16), 1);
    final GroupByQueryResources resources = new GroupByQueryResources(null, pool.takeBatch(1));
    final AtomicInteger runs = new AtomicInteger();

    resources.runWhenReleased(() -> {
      throw new IllegalStateException("release action failed");
    });
    resources.runWhenReleased(runs::incrementAndGet);
    resources.close();

    Assertions.assertEquals(1, runs.get());
    Assertions.assertEquals(1, pool.getPoolSize());
  }
}
