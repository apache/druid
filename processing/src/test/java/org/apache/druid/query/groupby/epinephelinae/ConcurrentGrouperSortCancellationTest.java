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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.google.common.util.concurrent.ForwardingListeningExecutorService;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.LongKey;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.TestKeySerdeFactory;
import org.apache.druid.query.groupby.epinephelinae.Grouper.BufferComparator;
import org.apache.druid.query.groupby.epinephelinae.Grouper.KeySerde;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class ConcurrentGrouperSortCancellationTest extends InitializedNullHandlingTest
{
  private static final String SORT_THREAD_PREFIX = "groupby-spill-sort-";
  private static final long WAIT_SECONDS = 10;

  @Test
  public void testCancelledParallelSortClosesSpillReaders(@TempDir Path tempDir) throws Exception
  {
    final Path spillDir = tempDir.resolve("spill");
    final CountDownLatch sortStarted = new CountDownLatch(1);
    final CountDownLatch resumeSort = new CountDownLatch(1);
    final AtomicReference<Thread> queryThread = new AtomicReference<>();
    final ExecutorService queryExecutor = Execs.singleThreaded("groupby-query-%d");
    final ExecutorService sortExecutor = Execs.singleThreaded(SORT_THREAD_PREFIX + "%d");

    try (final SpillReaderTracker readers = new SpillReaderTracker(); final Closer queryCloser = Closer.create()) {
      try {
        final GroupByStatsProvider.PerQueryStats stats = new GroupByStatsProvider.PerQueryStats();
        final ReferenceCountingResourceHolder<LimitedTemporaryStorage> storageHolder = queryCloser.register(
            ReferenceCountingResourceHolder.fromCloseable(
                new LimitedTemporaryStorage(spillDir.toFile(), 1024 * 1024, 1000, stats)
            )
        );
        final List<ReferenceCountingResourceHolder<?>> taskHolders = new ArrayList<>();
        taskHolders.add(storageHolder);
        final TestKeySerdeFactory serdeFactory = new TestKeySerdeFactory()
        {
          @Override
          public KeySerde<LongKey> factorize()
          {
            return new BlockingSortKeySerde(super.factorize(), sortStarted, resumeSort);
          }
        };
        final ConcurrentGrouper<LongKey> grouper = new ConcurrentGrouper<>(
            () -> ByteBuffer.allocate(4096),
            null,
            serdeFactory,
            serdeFactory,
            GrouperTestUtil.newColumnSelectorFactory(),
            new AggregatorFactory[]{new CountAggregatorFactory("cnt")},
            4,
            0.7f,
            1,
            storageHolder.get(),
            new DefaultObjectMapper(readers.factory, null),
            2,
            null,
            false,
            new ReferenceHoldingExecutorService(
                MoreExecutors.listeningDecorator(sortExecutor),
                () -> taskHolders
            ),
            0,
            false,
            0,
            4,
            1,
            true,
            0L,
            stats
        );
        taskHolders.add(queryCloser.register(ReferenceCountingResourceHolder.fromCloseable(grouper)));
        grouper.init();
        // Spill with a few keys left in memory so the sort gets to the buffer comparator before opening spill inputs.
        for (int key = 0; key < 10; key++) {
          Assertions.assertTrue(grouper.aggregate(new LongKey(key)).isOk());
        }
        try (var files = Files.list(spillDir)) {
          Assertions.assertTrue(files.findAny().isPresent(), "The query must have data on disk");
        }

        final Future<?> queryResult = queryExecutor.submit(() -> {
          queryThread.set(Thread.currentThread());
          try {
            Assertions.assertThrows(QueryInterruptedException.class, () -> grouper.iterator(true).close());
          }
          finally {
            queryCloser.close();
          }
          return null;
        });
        Assertions.assertTrue(sortStarted.await(WAIT_SECONDS, TimeUnit.SECONDS), "The sorter did not start");
        queryThread.get().interrupt();
        // The caller must cancel the sort futures and release ownership before the sorter can continue.
        queryResult.get(WAIT_SECONDS, TimeUnit.SECONDS);

        resumeSort.countDown();
        // A cancelled Future is done even if its callable is still running. Wait for the worker itself to finish.
        sortExecutor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
        readers.assertAllClosed();
      }
      finally {
        resumeSort.countDown();
        queryExecutor.shutdownNow();
        sortExecutor.shutdownNow();
        Assertions.assertTrue(queryExecutor.awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
        Assertions.assertTrue(sortExecutor.awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testRejectedSortSubmissionClosesAcceptedSortResults(@TempDir Path tempDir) throws Exception
  {
    final Path spillDir = tempDir.resolve("spill");
    // Finish the first sort before rejecting the second submission so there are spill readers to close.
    final ListeningExecutorService sortExecutor = MoreExecutors.newDirectExecutorService();
    final AtomicInteger submissions = new AtomicInteger();
    final ListeningExecutorService rejectingExecutor = new ForwardingListeningExecutorService()
    {
      @Override
      protected ListeningExecutorService delegate()
      {
        return sortExecutor;
      }

      @Override
      public <T> ListenableFuture<T> submit(Callable<T> task)
      {
        if (submissions.incrementAndGet() > 1) {
          throw new RejectedExecutionException("rejected for the test");
        }
        return sortExecutor.submit(task);
      }
    };

    try (final SpillReaderTracker readers = new SpillReaderTracker(); final Closer queryCloser = Closer.create()) {
      try {
        final GroupByStatsProvider.PerQueryStats stats = new GroupByStatsProvider.PerQueryStats();
        final ReferenceCountingResourceHolder<LimitedTemporaryStorage> storageHolder = queryCloser.register(
            ReferenceCountingResourceHolder.fromCloseable(
                new LimitedTemporaryStorage(spillDir.toFile(), 1024 * 1024, 1000, stats)
            )
        );
        final List<ReferenceCountingResourceHolder<?>> taskHolders = new ArrayList<>();
        taskHolders.add(storageHolder);
        final TestKeySerdeFactory serdeFactory = new TestKeySerdeFactory();
        final ConcurrentGrouper<LongKey> grouper = new ConcurrentGrouper<>(
            () -> ByteBuffer.allocate(4096),
            null,
            serdeFactory,
            serdeFactory,
            GrouperTestUtil.newColumnSelectorFactory(),
            new AggregatorFactory[]{new CountAggregatorFactory("cnt")},
            4,
            0.7f,
            1,
            storageHolder.get(),
            new DefaultObjectMapper(readers.factory, null),
            2,
            null,
            false,
            new ReferenceHoldingExecutorService(rejectingExecutor, () -> taskHolders),
            0,
            false,
            0,
            4,
            1,
            true,
            0L,
            stats
        );
        taskHolders.add(queryCloser.register(ReferenceCountingResourceHolder.fromCloseable(grouper)));
        grouper.init();
        // thread-local merging puts all rows in the first grouper, whose sort task is the one accepted
        for (int key = 0; key < 10; key++) {
          Assertions.assertTrue(grouper.aggregate(new LongKey(key)).isOk());
        }

        Assertions.assertThrows(RejectedExecutionException.class, () -> grouper.iterator(true).close());
        Assertions.assertFalse(readers.readers.isEmpty(), "The accepted sort must have opened spill readers");
        readers.assertAllClosed();
      }
      finally {
        sortExecutor.shutdownNow();
        Assertions.assertTrue(sortExecutor.awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
      }
    }
  }

  private static class SpillReaderTracker implements AutoCloseable
  {
    private final List<TrackedSpillReader> readers = new ArrayList<>();
    private final JsonFactory factory = new JsonFactory()
    {
      @Override
      public JsonParser createParser(InputStream input) throws IOException
      {
        final TrackedSpillReader reader = new TrackedSpillReader(input);
        readers.add(reader);
        return super.createParser(reader);
      }
    };

    void assertAllClosed()
    {
      final long openReaders = readers.stream().filter(reader -> !reader.closed).count();
      Assertions.assertEquals(0L, openReaders, "Spill readers still open after the cancelled sorter exited");
    }

    @Override
    public void close() throws IOException
    {
      // Avoid leaking on test failure and allow the temp directory to be cleaned up on every platform.
      try (final Closer cleanup = Closer.create()) {
        readers.stream().filter(reader -> !reader.closed).forEach(cleanup::register);
      }
    }
  }

  private static class TrackedSpillReader extends FilterInputStream
  {
    private boolean closed;

    TrackedSpillReader(InputStream input)
    {
      super(input);
    }

    @Override
    public void close() throws IOException
    {
      super.close();
      closed = true;
    }
  }

  private static class BlockingSortKeySerde implements KeySerde<LongKey>
  {
    private final KeySerde<LongKey> delegate;
    private final CountDownLatch sortStarted;
    private final CountDownLatch resumeSort;

    BlockingSortKeySerde(KeySerde<LongKey> delegate, CountDownLatch sortStarted, CountDownLatch resumeSort)
    {
      this.delegate = delegate;
      this.sortStarted = sortStarted;
      this.resumeSort = resumeSort;
    }

    @Override
    public int keySize()
    {
      return delegate.keySize();
    }

    @Override
    public Class<LongKey> keyClazz()
    {
      return delegate.keyClazz();
    }

    @Override
    public List<String> getDictionary()
    {
      return delegate.getDictionary();
    }

    @Override
    public Long getDictionarySize()
    {
      return delegate.getDictionarySize();
    }

    @Override
    public ByteBuffer toByteBuffer(LongKey key)
    {
      return delegate.toByteBuffer(key);
    }

    @Override
    public LongKey createKey()
    {
      return delegate.createKey();
    }

    @Override
    public void readFromByteBuffer(LongKey key, ByteBuffer buffer, int position)
    {
      delegate.readFromByteBuffer(key, buffer, position);
    }

    @Override
    public BufferComparator bufferComparator()
    {
      final BufferComparator comparator = delegate.bufferComparator();
      return (left, right, leftPosition, rightPosition) -> {
        if (Thread.currentThread().getName().startsWith(SORT_THREAD_PREFIX)) {
          sortStarted.countDown();
          Uninterruptibles.awaitUninterruptibly(resumeSort);
        }
        return comparator.compare(left, right, leftPosition, rightPosition);
      };
    }

    @Override
    public BufferComparator bufferComparatorWithAggregators(AggregatorFactory[] factories, int[] offsets)
    {
      return delegate.bufferComparatorWithAggregators(factories, offsets);
    }

    @Override
    public void reset()
    {
      delegate.reset();
    }
  }
}
