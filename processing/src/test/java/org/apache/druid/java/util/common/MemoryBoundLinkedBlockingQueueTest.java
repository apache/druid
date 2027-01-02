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

package org.apache.druid.java.util.common;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class MemoryBoundLinkedBlockingQueueTest
{
  @Test
  public void test_offer_emptyQueueWithEnoughCapacity_true()
  {

    long byteCapacity = 10L;
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, ImmutableList.of());
    byte[] item = "item".getBytes(StandardCharsets.UTF_8);

    boolean succeeds = queue.offer(new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item, item.length));

    long expectedByteSize = item.length;
    Assertions.assertTrue(succeeds);
    Assertions.assertEquals(1, queue.size());
    Assertions.assertEquals(expectedByteSize, queue.byteSize());
    Assertions.assertEquals(byteCapacity - item.length, queue.remainingCapacity());
  }

  @Test
  public void test_offer_nonEmptyQueueWithEnoughCapacity_true()
  {

    long byteCapacity = 10L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    byte[] item2 = "item2".getBytes(StandardCharsets.UTF_8);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> items = buildItemContainers(
        ImmutableList.of(item1)
    );
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, items);

    boolean succeeds = queue.offer(new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item2, item2.length));

    long expectedByteSize = item1.length + item2.length;
    Assertions.assertTrue(succeeds);
    Assertions.assertEquals(2, queue.size());
    Assertions.assertEquals(expectedByteSize, queue.byteSize());
    Assertions.assertEquals(byteCapacity - expectedByteSize, queue.remainingCapacity());
  }

  @Test
  public void test_offer_queueWithoutEnoughCapacity_false()
  {

    long byteCapacity = 7L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    byte[] item2 = "item2".getBytes(StandardCharsets.UTF_8);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> items = buildItemContainers(
        ImmutableList.of(item1)
    );
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, items);

    boolean succeeds = queue.offer(new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item2, item2.length));

    long expectedByteSize = item1.length;
    Assertions.assertFalse(succeeds);
    Assertions.assertEquals(1, queue.size());
    Assertions.assertEquals(expectedByteSize, queue.byteSize());
    Assertions.assertEquals(byteCapacity - expectedByteSize, queue.remainingCapacity());
  }

  @Test
  public void test_offerWithTimeLimit_interruptedExceptinThrown_throws()
  {
    long byteCapacity = 10L;
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(
        byteCapacity,
        ImmutableList.of(),
        new InterruptedExceptionThrowingQueue()
    );
    byte[] item = "item".getBytes(StandardCharsets.UTF_8);

    Assertions.assertThrows(
        InterruptedException.class,
        () -> queue.offer(
            new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item, item.length),
            1L,
            TimeUnit.MILLISECONDS
        )
    );

    Assertions.assertEquals(0, queue.size());
    Assertions.assertEquals(0L, queue.byteSize());
    Assertions.assertEquals(byteCapacity, queue.remainingCapacity());
  }

  @Test
  public void testTimedOfferReleasesOnlyTheRejectedReservation() throws InterruptedException
  {
    // The underlying queue can be full while the byte budget still has room.
    final MemoryBoundLinkedBlockingQueue<String> queue = new MemoryBoundLinkedBlockingQueue<>(
        new LinkedBlockingQueue<>(1),
        10
    );
    final MemoryBoundLinkedBlockingQueue.ObjectContainer<String> first =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("first", 6);
    final MemoryBoundLinkedBlockingQueue.ObjectContainer<String> next =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("next", 4);

    Assertions.assertTrue(queue.offer(first, 0, TimeUnit.MILLISECONDS));
    Assertions.assertFalse(queue.offer(next, 0, TimeUnit.MILLISECONDS));
    Assertions.assertEquals(6, queue.byteSize());
    Assertions.assertSame(first, queue.take());
    Assertions.assertEquals(0, queue.byteSize());

    Assertions.assertTrue(queue.offer(next, 0, TimeUnit.MILLISECONDS));
    Assertions.assertEquals(4, queue.byteSize());
    Assertions.assertSame(next, queue.take());
    Assertions.assertEquals(10, queue.remainingCapacity());
  }

  @Test
  public void testTakeUnblocksAllOffersThatFit() throws Exception
  {
    final MemoryBoundLinkedBlockingQueue<String> queue = new MemoryBoundLinkedBlockingQueue<>(10);
    Assertions.assertTrue(queue.offer(new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("full", 10)));
    final MemoryBoundLinkedBlockingQueue.ObjectContainer<String> item =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("half", 5);
    final FutureTask<Boolean> first = new FutureTask<>(() -> queue.offer(item, 1, TimeUnit.MINUTES));
    final FutureTask<Boolean> second = new FutureTask<>(() -> queue.offer(item, 1, TimeUnit.MINUTES));
    final Thread producer1 = new Thread(first);
    final Thread producer2 = new Thread(second);
    producer1.start();
    producer2.start();
    try {
      // Both offers must be waiting before the single removal makes room for both of them.
      awaitCapacityWait(producer1, producer2);
      Assertions.assertEquals("full", queue.take().getData());
      Assertions.assertTrue(first.get(5, TimeUnit.SECONDS));
      Assertions.assertTrue(second.get(5, TimeUnit.SECONDS));
      Assertions.assertEquals(2, queue.size());
      Assertions.assertEquals(10, queue.byteSize());
    }
    finally {
      producer1.interrupt();
      producer2.interrupt();
      producer1.join(5000);
      producer2.join(5000);
    }
  }

  @Test
  public void testInterruptedOfferWhileWaitingForCapacity() throws Exception
  {
    final MemoryBoundLinkedBlockingQueue<String> queue = new MemoryBoundLinkedBlockingQueue<>(10);
    Assertions.assertTrue(queue.offer(new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("first", 10)));
    final MemoryBoundLinkedBlockingQueue.ObjectContainer<String> next =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("next", 4);
    final FutureTask<Boolean> offer = new FutureTask<>(() -> queue.offer(next, 1, TimeUnit.MINUTES));
    final Thread producer = new Thread(offer);
    producer.start();
    try {
      // Interrupt the capacity wait, before the underlying queue gets an offer.
      awaitCapacityWait(producer);
    }
    finally {
      producer.interrupt();
      producer.join(5000);
    }

    Assertions.assertFalse(producer.isAlive());
    final ExecutionException failure = Assertions.assertThrows(ExecutionException.class, offer::get);
    Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
    Assertions.assertEquals(10, queue.byteSize());
    Assertions.assertEquals(0, queue.remainingCapacity());
    Assertions.assertFalse(queue.offer(next));
    Assertions.assertEquals("first", queue.take().getData());
    Assertions.assertEquals(0, queue.byteSize());
  }

  @Test
  public void test_offerWithTimeLimit_fullQueue_waitsTime() throws InterruptedException
  {
    long timeoutMillis = 2000L;
    long byteCapacity = 10L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    byte[] item2 = "item2".getBytes(StandardCharsets.UTF_8);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> items = buildItemContainers(
        ImmutableList.of(item1, item2)
    );
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(
        byteCapacity,
        items,
        new InterruptedExceptionThrowingQueue()
    );
    byte[] item = "item".getBytes(StandardCharsets.UTF_8);
    long start = System.currentTimeMillis();
    boolean succeeds = queue.offer(
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item, item.length),
        timeoutMillis,
        TimeUnit.MILLISECONDS
    );
    long end = System.currentTimeMillis();

    Assertions.assertFalse(succeeds);
    Assertions.assertTrue(
        TimeUnit.MILLISECONDS.toNanos(end - start) >= TimeUnit.MILLISECONDS.toNanos(timeoutMillis),
        StringUtils.format(
            "offer only waited at most [%d] nanos instead of expected [%d] nanos",
            TimeUnit.MILLISECONDS.toNanos(end - start),
            TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
        )
    );
    Assertions.assertEquals(2, queue.size());
    Assertions.assertEquals(10L, queue.byteSize());
    Assertions.assertEquals(0L, queue.remainingCapacity());
  }

  @Test
  public void test_take_nonEmptyQueue_expected() throws InterruptedException
  {

    long byteCapacity = 10L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    byte[] item2 = "item2".getBytes(StandardCharsets.UTF_8);
    MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]> item1Container =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item1, item1.length);
    MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]> item2Container =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(item2, item2.length);
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, ImmutableList.of());
    Assertions.assertTrue(queue.offer(item1Container));
    Assertions.assertTrue(queue.offer(item2Container));

    MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]> takenItem = queue.take();
    long expectedByteSize = item2.length;

    Assertions.assertSame(item1Container, takenItem);
    Assertions.assertEquals(1, queue.size());
    Assertions.assertEquals(expectedByteSize, queue.byteSize());
    Assertions.assertEquals(byteCapacity - expectedByteSize, queue.remainingCapacity());
  }

  @Test
  public void testDrainWakesProducerBeforeWaitingForNextItem() throws Exception
  {
    final MemoryBoundLinkedBlockingQueue<String> queue = new MemoryBoundLinkedBlockingQueue<>(10);
    final MemoryBoundLinkedBlockingQueue.ObjectContainer<String> first =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("first", 10);
    final MemoryBoundLinkedBlockingQueue.ObjectContainer<String> second =
        new MemoryBoundLinkedBlockingQueue.ObjectContainer<>("second", 10);
    Assertions.assertTrue(queue.offer(first));
    final FutureTask<Boolean> offer = new FutureTask<>(() -> queue.offer(second, 1, TimeUnit.MINUTES));
    final Thread producer = new Thread(offer);
    producer.start();
    try {
      // The second record must be waiting for capacity before the drain starts.
      awaitCapacityWait(producer);

      final Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<String>> buffer = new ArrayList<>();
      Assertions.assertEquals(2, queue.drain(buffer, 20, 5, TimeUnit.SECONDS));
      Assertions.assertTrue(offer.get(5, TimeUnit.SECONDS));
      Assertions.assertEquals(ImmutableList.of(first, second), buffer);
      Assertions.assertEquals(0, queue.byteSize());
      Assertions.assertEquals(10, queue.remainingCapacity());
    }
    finally {
      producer.interrupt();
      producer.join(5000);
    }
  }

  @Test
  public void test_drain_emptyQueue_succeeds() throws InterruptedException
  {

    long byteCapacity = 7L;
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, ImmutableList.of());
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> buffer = new ArrayList<>();

    int numAdded = queue.drain(buffer, 1, 1, TimeUnit.SECONDS);

    Assertions.assertTrue(numAdded == 0 && numAdded == buffer.size());
    Assertions.assertEquals(0, queue.size());
    Assertions.assertEquals(0L, queue.byteSize());
    Assertions.assertEquals(byteCapacity, queue.remainingCapacity());
  }

  @Test
  public void test_drain_queueWithOneItem_succeeds() throws InterruptedException
  {

    long byteCapacity = 7L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> items = buildItemContainers(
        ImmutableList.of(item1)
    );
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, items);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> buffer = new ArrayList<>();

    int numAdded = queue.drain(buffer, 1, 1, TimeUnit.MINUTES);

    Assertions.assertTrue(numAdded == 1 && numAdded == buffer.size());
    Assertions.assertEquals(0, queue.size());
    Assertions.assertEquals(0L, queue.byteSize());
    Assertions.assertEquals(byteCapacity, queue.remainingCapacity());
  }

  @Test
  public void test_drain_queueWithMultipleItems_succeeds() throws InterruptedException
  {

    long byteCapacity = 15L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    byte[] item2 = "item2".getBytes(StandardCharsets.UTF_8);
    byte[] item3 = "item3".getBytes(StandardCharsets.UTF_8);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> items = buildItemContainers(
        ImmutableList.of(item1, item2, item3)
    );
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, items, new NotAllDrainedQueue());
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> buffer = new ArrayList<>();

    int numAdded = queue.drain(buffer, 10, 1, TimeUnit.MINUTES);

    Assertions.assertTrue(numAdded == 2 && numAdded == buffer.size());
    Assertions.assertEquals(1, queue.size());
    Assertions.assertEquals(item3.length, queue.byteSize());
    Assertions.assertEquals(byteCapacity - item3.length, queue.remainingCapacity());
  }

  @Test
  public void test_drain_queueWithFirstItemSizeGreaterThanLimit_succeeds() throws InterruptedException
  {

    long byteCapacity = 15L;
    byte[] item1 = "item1".getBytes(StandardCharsets.UTF_8);
    byte[] item2 = "item2".getBytes(StandardCharsets.UTF_8);
    byte[] item3 = "item3".getBytes(StandardCharsets.UTF_8);
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> items = buildItemContainers(
        ImmutableList.of(item1, item2, item3)
    );
    MemoryBoundLinkedBlockingQueue<byte[]> queue = setupQueue(byteCapacity, items, new NotAllDrainedQueue());
    Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> buffer = new ArrayList<>();

    int numAdded = queue.drain(buffer, item1.length - 1, 1, TimeUnit.MINUTES);

    Assertions.assertTrue(numAdded == 1 && numAdded == buffer.size());
    Assertions.assertEquals(2, queue.size());
    Assertions.assertEquals(item2.length + item3.length, queue.byteSize());
    Assertions.assertEquals(byteCapacity - (item2.length + item3.length), queue.remainingCapacity());
  }

  private static void awaitCapacityWait(Thread... producers) throws InterruptedException
  {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    for (final Thread producer : producers) {
      while (producer.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
        Thread.sleep(1);
      }
      Assertions.assertEquals(Thread.State.TIMED_WAITING, producer.getState());
    }
  }

  private static <T> MemoryBoundLinkedBlockingQueue<T> setupQueue(
      long byteCapacity,
      Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<T>> items
  )
  {
    return setupQueue(byteCapacity, items, null);
  }

  private static <T> MemoryBoundLinkedBlockingQueue<T> setupQueue(
      long byteCapacity,
      Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<T>> items,
      @Nullable LinkedBlockingQueue<MemoryBoundLinkedBlockingQueue.ObjectContainer<T>> underlyingQueue
  )
  {
    Assertions.assertTrue(getTotalSizeOfItems(items) <= byteCapacity);
    MemoryBoundLinkedBlockingQueue<T> queue = underlyingQueue != null ?
        new MemoryBoundLinkedBlockingQueue<>(underlyingQueue, byteCapacity) : new MemoryBoundLinkedBlockingQueue<>(byteCapacity);
    items.forEach(i -> Assertions.assertTrue(queue.offer(i)));
    return queue;
  }

  private static Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> buildItemContainers(
      Collection<byte[]> items
  )
  {
    return items.stream()
        .map(i -> new MemoryBoundLinkedBlockingQueue.ObjectContainer<>(i, i.length))
        .collect(Collectors.toList());
  }

  private static <T> long getTotalSizeOfItems(Collection<MemoryBoundLinkedBlockingQueue.ObjectContainer<T>> items)
  {
    return items.stream().mapToLong(MemoryBoundLinkedBlockingQueue.ObjectContainer::getSize).sum();
  }

  static class InterruptedExceptionThrowingQueue
      extends LinkedBlockingQueue<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>>
  {
    @Override
    public boolean offer(MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]> item, long timeout, TimeUnit unit)
        throws InterruptedException
    {
      throw new InterruptedException("exception thrown");
    }
  }

  static class NotAllDrainedQueue
      extends LinkedBlockingQueue<MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>>
  {
    @Override
    public int drainTo(Collection<? super MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]>> c, int maxElements)
    {
      MemoryBoundLinkedBlockingQueue.ObjectContainer<byte[]> firstItem = this.poll();
      c.add(firstItem);
      return 1;
    }
  }
}
