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

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.TestKeySerdeFactory;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.TestResourceHolder;
import org.apache.druid.query.groupby.epinephelinae.Grouper.Entry;
import org.apache.druid.query.groupby.epinephelinae.Grouper.KeySerdeFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class ParallelCombinerTest extends InitializedNullHandlingTest
{
  private static final int THREAD_NUM = 8;
  private static final ExecutorService SERVICE = Execs.multiThreaded(THREAD_NUM, "parallel-combiner-test-%d");
  private static final TestResourceHolder TEST_RESOURCE_HOLDER = new TestResourceHolder(512);
  private static final KeySerdeFactory<ConcurrentGrouperTest.LongKey> KEY_SERDE_FACTORY = new TestKeySerdeFactory();

  private static class TestIterator implements CloseableIterator<Entry<ConcurrentGrouperTest.LongKey>>
  {
    private final Iterator<Entry<ConcurrentGrouperTest.LongKey>> innerIterator;
    private boolean closed;

    TestIterator(Iterator<Entry<ConcurrentGrouperTest.LongKey>> innerIterator)
    {
      this.innerIterator = innerIterator;
    }

    @Override
    public boolean hasNext()
    {
      return innerIterator.hasNext();
    }

    @Override
    public Entry<ConcurrentGrouperTest.LongKey> next()
    {
      return innerIterator.next();
    }

    public boolean isClosed()
    {
      return closed;
    }

    @Override
    public void close()
    {
      if (!closed) {
        closed = true;
      }
    }
  }

  @AfterAll
  public static void teardown()
  {
    SERVICE.shutdownNow();
  }

  @Test
  public void testCombine() throws IOException
  {
    final ParallelCombiner<ConcurrentGrouperTest.LongKey> combiner = new ParallelCombiner<>(
        TEST_RESOURCE_HOLDER,
        new AggregatorFactory[]{new CountAggregatorFactory("cnt").getCombiningFactory()},
        KEY_SERDE_FACTORY,
        MoreExecutors.listeningDecorator(SERVICE),
        false,
        THREAD_NUM,
        0, // default priority
        0, // default timeout
        4
    );

    final int numRows = 1000;
    final List<Entry<ConcurrentGrouperTest.LongKey>> baseIterator = new ArrayList<>(numRows);
    for (long i = 0; i < numRows; i++) {
      baseIterator.add(new ReusableEntry<>(new ConcurrentGrouperTest.LongKey(i), new Object[]{i * 10}));
    }

    final int leafNum = 8;
    final List<TestIterator> iterators = new ArrayList<>(leafNum);
    for (int i = 0; i < leafNum; i++) {
      iterators.add(new TestIterator(baseIterator.iterator()));
    }

    try (final CloseableIterator<Entry<ConcurrentGrouperTest.LongKey>> iterator =
             combiner.combine(iterators, new ArrayList<>())) {
      long expectedKey = 0;
      while (iterator.hasNext()) {
        final Entry<ConcurrentGrouperTest.LongKey> expectedEntry = new ReusableEntry<>(
            new ConcurrentGrouperTest.LongKey(expectedKey),
            new Object[]{expectedKey * leafNum * 10}
        );

        final Entry<ConcurrentGrouperTest.LongKey> actualEntry = iterator.next();

        GrouperTestUtil.assertEntriesEqual(expectedEntry, actualEntry);
        expectedKey++;
      }
    }

    iterators.forEach(it -> Assertions.assertTrue(it.isClosed()));
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.SECONDS)
  public void testInterruptWhileBuildingTreeClosesAllInputs() throws Exception
  {
    // a busy single thread keeps every combining task queued, so the caller waits for a first row that never comes
    final CountDownLatch release = new CountDownLatch(1);
    final ExecutorService busy = Execs.singleThreaded("parallel-combiner-busy-%d");
    try {
      busy.submit(() -> {
        release.await();
        return null;
      });
      final ParallelCombiner<ConcurrentGrouperTest.LongKey> combiner =
          newCombiner(MoreExecutors.listeningDecorator(busy));

      final List<TestIterator> iterators = new ArrayList<>();
      for (int i = 0; i < 8; i++) {
        iterators.add(new TestIterator(List.<Entry<ConcurrentGrouperTest.LongKey>>of().iterator()));
      }

      Thread.currentThread().interrupt();
      try {
        Assertions.assertThrows(QueryInterruptedException.class, () -> combiner.combine(iterators, new ArrayList<>()));
      }
      finally {
        Thread.interrupted();
      }

      // inputs of tasks that never started and inputs not handed to any task yet must both be closed
      iterators.forEach(it -> Assertions.assertTrue(it.isClosed()));
    }
    finally {
      release.countDown();
      busy.shutdownNow();
    }
  }

  @Test
  public void testCombineBufferTooSmallClosesAllInputs()
  {
    // a combining node needs three records; 16 bytes cannot hold one record of a long key and a count
    final ParallelCombiner<ConcurrentGrouperTest.LongKey> combiner =
        newCombiner(MoreExecutors.listeningDecorator(SERVICE), new TestResourceHolder(16));

    final List<TestIterator> iterators = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      iterators.add(new TestIterator(List.<Entry<ConcurrentGrouperTest.LongKey>>of().iterator()));
    }

    Assertions.assertThrows(ISE.class, () -> combiner.combine(iterators, new ArrayList<>()));
    iterators.forEach(it -> Assertions.assertTrue(it.isClosed()));
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.SECONDS)
  public void testInputFailingWhileMergeIsBuiltIsClosed()
  {
    // single thread, so the task has finished with its inputs by the time the failure reaches the caller
    final ExecutorService single = Execs.singleThreaded("parallel-combiner-failing-input-%d");
    try {
      final ParallelCombiner<ConcurrentGrouperTest.LongKey> combiner =
          newCombiner(MoreExecutors.listeningDecorator(single));

      // building the merge calls hasNext() on every input, which for spilled data reads from disk
      final List<TestIterator> iterators = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        iterators.add(new TestIterator(List.<Entry<ConcurrentGrouperTest.LongKey>>of().iterator())
        {
          @Override
          public boolean hasNext()
          {
            throw new RuntimeException("simulated spill read failure");
          }
        });
      }

      Assertions.assertThrows(RuntimeException.class, () -> {
        try (CloseableIterator<Entry<ConcurrentGrouperTest.LongKey>> combined =
                 combiner.combine(iterators, new ArrayList<>())) {
          while (combined.hasNext()) {
            combined.next();
          }
        }
      });
      iterators.forEach(it -> Assertions.assertTrue(it.isClosed()));
    }
    finally {
      single.shutdownNow();
    }
  }

  @Test
  public void testCheckCombineFuturesIgnoresFailuresCausedByItsOwnCancellation()
  {
    // the caller closed the results early: cancelling the leaf makes the root, which reads from it, fail too
    final SettableFuture<Object> leaf = SettableFuture.create();
    final SettableFuture<Object> root = SettableFuture.create();
    leaf.addListener(
        () -> root.setException(new QueryInterruptedException(new RuntimeException("leaf was cancelled"))),
        MoreExecutors.directExecutor()
    );

    // leaf futures come first in the list, so the root has already failed when the loop reaches it
    Assertions.assertDoesNotThrow(() -> ParallelCombiner.checkCombineFutures(List.of(leaf, root)));
    Assertions.assertTrue(leaf.isCancelled());
    Assertions.assertTrue(root.isDone());
  }

  @Test
  public void testCheckCombineFuturesCancelsAllBeforeRethrowing()
  {
    final RuntimeException failure = new RuntimeException("combine task failed");
    final SettableFuture<Void> running1 = SettableFuture.create();
    final SettableFuture<Void> running2 = SettableFuture.create();
    final List<Future> futures = List.of(Futures.immediateFailedFuture(failure), running1, running2);

    final RuntimeException e = Assertions.assertThrows(
        RuntimeException.class,
        () -> ParallelCombiner.checkCombineFutures(futures)
    );

    Assertions.assertSame(failure, e.getCause().getCause());
    Assertions.assertTrue(running1.isCancelled());
    Assertions.assertTrue(running2.isCancelled());
  }

  @Test
  public void testCheckCombineFuturesCancelsUnfinishedWithoutFailing()
  {
    final SettableFuture<Void> running = SettableFuture.create();

    ParallelCombiner.checkCombineFutures(List.of(Futures.immediateFuture(null), running));

    Assertions.assertTrue(running.isCancelled());
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.SECONDS)
  public void testCheckCombineFuturesDoesNotWaitForTaskThatRefusesCancel()
  {
    final Future<Void> uncancellable = new CompletableFuture<>()
    {
      @Override
      public boolean cancel(boolean mayInterruptIfRunning)
      {
        return false;
      }

      @Override
      public Void get()
      {
        throw new AssertionError("get() would block until the task finishes");
      }
    };

    ParallelCombiner.checkCombineFutures(List.of(uncancellable));
  }

  private static ParallelCombiner<ConcurrentGrouperTest.LongKey> newCombiner(ListeningExecutorService executor)
  {
    return newCombiner(executor, TEST_RESOURCE_HOLDER);
  }

  private static ParallelCombiner<ConcurrentGrouperTest.LongKey> newCombiner(
      ListeningExecutorService executor,
      TestResourceHolder combineBufferHolder
  )
  {
    return new ParallelCombiner<>(
        combineBufferHolder,
        new AggregatorFactory[]{new CountAggregatorFactory("cnt").getCombiningFactory()},
        KEY_SERDE_FACTORY,
        executor,
        false,
        THREAD_NUM,
        0, // default priority
        System.currentTimeMillis() + 60_000L,
        4
    );
  }
}
