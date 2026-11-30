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

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.MapBasedRow;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.groupby.epinephelinae.Grouper.Entry;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class StreamingMergeSortedGrouperTest extends InitializedNullHandlingTest
{

  @Test
  public void testAggregate()
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(columnSelectorFactory, 1024);

    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    grouper.aggregate(new IntKey(6));
    grouper.aggregate(new IntKey(6));
    grouper.aggregate(new IntKey(6));
    grouper.aggregate(new IntKey(10));
    grouper.aggregate(new IntKey(12));
    grouper.aggregate(new IntKey(12));

    grouper.finish();

    final List<Entry<IntKey>> expected = ImmutableList.of(
        new ReusableEntry<>(new IntKey(6), new Object[]{30L, 3L}),
        new ReusableEntry<>(new IntKey(10), new Object[]{10L, 1L}),
        new ReusableEntry<>(new IntKey(12), new Object[]{20L, 2L})
    );

    GrouperTestUtil.assertEntriesEquals(
        expected.iterator(),
        grouper.iterator(true)
    );
  }

  @Test
  @Timeout(value = 60_000, unit = TimeUnit.MILLISECONDS)
  public void testEmptyIterator()
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(columnSelectorFactory, 1024);

    grouper.finish();

    Assertions.assertFalse(grouper.iterator(true).hasNext());
  }

  @Test
  @Timeout(value = 60_000, unit = TimeUnit.MILLISECONDS)
  public void testStreamingAggregateWithLargeBuffer() throws ExecutionException, InterruptedException
  {
    testStreamingAggregate(1024);
  }

  @Test
  @Timeout(value = 60_000, unit = TimeUnit.MILLISECONDS)
  public void testStreamingAggregateWithMinimumBuffer() throws ExecutionException, InterruptedException
  {
    testStreamingAggregate(83);
  }

  private void testStreamingAggregate(int bufferSize) throws ExecutionException, InterruptedException
  {
    final ExecutorService exec = Execs.multiThreaded(2, "merge-sorted-grouper-test-%d");
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(columnSelectorFactory, bufferSize);

    final List<Entry<IntKey>> expected = new ArrayList<>(1024);
    for (int i = 0; i < 1024; i++) {
      expected.add(new ReusableEntry<>(new IntKey(i), new Object[]{100L, 10L}));
    }

    try {
      final Future future = exec.submit(() -> {
        columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));

        for (int i = 0; i < 1024; i++) {
          for (int j = 0; j < 10; j++) {
            grouper.aggregate(new IntKey(i));
          }
        }

        grouper.finish();
      });

      final CloseableIterator<Entry<IntKey>> grouperIterator = grouper.iterator();

      GrouperTestUtil.assertEntriesEquals(
          expected.iterator(),
          GrouperTestUtil.sortedEntries(
              grouperIterator,
              k -> new IntKey(k.intValue()),
              Comparator.comparing(IntKey::intValue)
          ).iterator()
      );

      // Ensure future resolves successfully.
      future.get();
    }
    finally {
      exec.shutdownNow();
    }
  }

  @Test
  public void testResetAfterWriterFailure() throws Exception
  {
    final GroupByTestColumnSelectorFactory selector = GrouperTestUtil.newColumnSelectorFactory();
    try (StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(selector, 1024)) {
      selector.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
      grouper.aggregate(new IntKey(3));
      grouper.fail(new IllegalStateException("first batch failed"));

      grouper.reset();
      grouper.aggregate(new IntKey(7));
      grouper.finish();

      try (CloseableIterator<Entry<IntKey>> rows = grouper.iterator()) {
        GrouperTestUtil.assertEntriesEquals(
            ImmutableList.<Entry<IntKey>>of(new ReusableEntry<>(new IntKey(7), new Object[]{10L, 1L})).iterator(),
            rows
        );
      }
    }
  }

  @Test
  public void testNotEnoughBuffer()
  {
    IllegalStateException e = Assertions.assertThrows(
        IllegalStateException.class,
        () -> newGrouper(GrouperTestUtil.newColumnSelectorFactory(), 50)
    );
    Assertions.assertTrue(e.getMessage().contains("Buffer[50] should be large enough to store at least three records[21]"));
  }

  @Test
  public void testTimeout()
  {
    Assertions.assertThrows(QueryTimeoutException.class, () -> {
      final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
      final StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(columnSelectorFactory, 100);

      columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
      grouper.aggregate(new IntKey(6));

      grouper.iterator();
    });
  }

  @Test
  public void testInterruptedWriterOnFullBufferThrowsWithoutWriting()
  {
    final ByteBuffer buffer = ByteBuffer.allocate(100);
    final StreamingMergeSortedGrouper<IntKey> grouper = fillFourSlots(buffer);

    // the next key has to wait for a reader; an interrupt must fail the write instead of reusing slot 0
    Thread.currentThread().interrupt();
    try {
      Assertions.assertThrows(QueryInterruptedException.class, () -> grouper.aggregate(new IntKey(14)));
    }
    finally {
      Thread.interrupted();
    }
    Assertions.assertEquals(10, buffer.getInt(0), "slot 0 was overwritten");
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.SECONDS)
  public void testWriterInterruptedWhileWaitingThrowsWithoutWriting() throws Exception
  {
    final ByteBuffer buffer = ByteBuffer.allocate(100);
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final StreamingMergeSortedGrouper<IntKey> grouper =
        newGrouper(columnSelectorFactory, buffer, System.currentTimeMillis() + 60_000L);
    final ExecutorService exec = Execs.singleThreaded("streaming-grouper-writer-%d");
    try {
      final Future<?> writer = exec.submit(() -> {
        // the row is thread-local, so it has to be set on the writing thread
        columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
        for (int key = 10; key < 15; key++) {
          grouper.aggregate(new IntKey(key));
        }
      });
      // let the writer fill the four slots and start waiting for a reader that never comes
      Thread.sleep(200);
      Assertions.assertFalse(writer.isDone());

      writer.cancel(true);
      exec.shutdown();
      Assertions.assertTrue(exec.awaitTermination(4, TimeUnit.SECONDS), "the writer kept waiting after an interrupt");
      Assertions.assertEquals(10, buffer.getInt(0), "slot 0 was overwritten");
    }
    finally {
      exec.shutdownNow();
    }
  }

  @Test
  public void testInterruptedReaderOnEmptyBufferThrows()
  {
    final StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(GrouperTestUtil.newColumnSelectorFactory(), 100);

    Thread.currentThread().interrupt();
    try {
      Assertions.assertThrows(QueryInterruptedException.class, grouper::iterator);
    }
    finally {
      Thread.interrupted();
    }
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.SECONDS)
  public void testWriterFailureReachesReaderInsteadOfTimeout()
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final StreamingMergeSortedGrouper<IntKey> grouper = newGrouper(
        columnSelectorFactory,
        ByteBuffer.allocate(100),
        System.currentTimeMillis() + 60_000L
    );
    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    grouper.aggregate(new IntKey(10));

    final RuntimeException failure = new RuntimeException("writer failed");
    grouper.fail(failure);

    Assertions.assertSame(failure, Assertions.assertThrows(RuntimeException.class, grouper::iterator));
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.SECONDS)
  public void testAggregateFailureIsNotReportedAsEndOfStream()
  {
    final StreamingMergeSortedGrouper<IntKey> grouper = fillFourSlots(ByteBuffer.allocate(100));

    // the next key has to wait for the reader to free a slot, and the writer is interrupted while waiting
    Thread.currentThread().interrupt();
    try {
      Assertions.assertThrows(QueryInterruptedException.class, () -> grouper.aggregate(new IntKey(14)));
    }
    finally {
      Thread.interrupted();
    }

    // the four keys written before the failure must not be read as a complete result
    Assertions.assertThrows(QueryInterruptedException.class, () -> {
      try (CloseableIterator<Entry<IntKey>> iterator = grouper.iterator()) {
        while (iterator.hasNext()) {
          iterator.next();
        }
      }
    });
  }

  /**
   * Fills every slot of a 100-byte buffer (4 records of 21 bytes) with keys 10 to 13 and no reader.
   */
  private StreamingMergeSortedGrouper<IntKey> fillFourSlots(ByteBuffer buffer)
  {
    final GroupByTestColumnSelectorFactory columnSelectorFactory = GrouperTestUtil.newColumnSelectorFactory();
    final StreamingMergeSortedGrouper<IntKey> grouper =
        newGrouper(columnSelectorFactory, buffer, System.currentTimeMillis() + 1000L);
    columnSelectorFactory.setRow(new MapBasedRow(0, ImmutableMap.of("value", 10L)));
    for (int key = 10; key < 14; key++) {
      grouper.aggregate(new IntKey(key));
    }
    Assertions.assertEquals(10, buffer.getInt(0));
    return grouper;
  }

  private StreamingMergeSortedGrouper<IntKey> newGrouper(
      GroupByTestColumnSelectorFactory columnSelectorFactory,
      int bufferSize
  )
  {
    return newGrouper(columnSelectorFactory, ByteBuffer.allocate(bufferSize), System.currentTimeMillis() + 1000L);
  }

  private StreamingMergeSortedGrouper<IntKey> newGrouper(
      GroupByTestColumnSelectorFactory columnSelectorFactory,
      ByteBuffer buffer,
      long queryTimeoutAtMs
  )
  {
    final StreamingMergeSortedGrouper<IntKey> grouper = new StreamingMergeSortedGrouper<>(
        Suppliers.ofInstance(buffer),
        GrouperTestUtil.intKeySerde(),
        columnSelectorFactory,
        new AggregatorFactory[]{
            new LongSumAggregatorFactory("valueSum", "value"),
            new CountAggregatorFactory("count")
        },
        queryTimeoutAtMs
    );
    grouper.init();
    return grouper;
  }
}
