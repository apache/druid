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

package org.apache.druid.messages.server;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.messages.MessageBatch;
import org.apache.druid.messages.client.MessageRelay;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

public class OutboxImplTest
{
  private static final String HOST = "h1";

  private OutboxImpl<String> outbox;

  @BeforeEach
  public void setUp()
  {
    outbox = new OutboxImpl<>();
  }

  @AfterEach
  public void tearDown()
  {
    outbox.stop();
  }

  @Test
  public void test_normalOperation() throws InterruptedException, ExecutionException
  {
    // Send first three messages.
    final ListenableFuture<?> sendFuture1 = outbox.sendMessage(HOST, "1");
    final ListenableFuture<?> sendFuture2 = outbox.sendMessage(HOST, "2");
    final ListenableFuture<?> sendFuture3 = outbox.sendMessage(HOST, "3");

    final long outboxEpoch = outbox.getOutboxEpoch(HOST);

    // No messages are acknowledged.
    Assertions.assertFalse(sendFuture1.isDone());
    Assertions.assertFalse(sendFuture2.isDone());
    Assertions.assertFalse(sendFuture3.isDone());

    // Request all three messages (startWatermark = 0).
    Assertions.assertEquals(
        new MessageBatch<>(ImmutableList.of("1", "2", "3"), outboxEpoch, 0),
        outbox.getMessages(HOST, MessageRelay.INIT, 0).get()
    );

    // No messages are acknowledged.
    Assertions.assertFalse(sendFuture1.isDone());
    Assertions.assertFalse(sendFuture2.isDone());
    Assertions.assertFalse(sendFuture3.isDone());

    // Request two of those messages again (startWatermark = 1).
    Assertions.assertEquals(
        new MessageBatch<>(ImmutableList.of("2", "3"), outboxEpoch, 1),
        outbox.getMessages(HOST, outboxEpoch, 1).get()
    );

    // First message is acknowledged.
    Assertions.assertTrue(sendFuture1.isDone());
    Assertions.assertFalse(sendFuture2.isDone());
    Assertions.assertFalse(sendFuture3.isDone());

    // Request the high watermark (startWatermark = 3).
    final ListenableFuture<MessageBatch<String>> futureBatch = outbox.getMessages(HOST, outboxEpoch, 3);

    // It's not available yet.
    Assertions.assertFalse(futureBatch.isDone());

    // All messages are acknowledged.
    Assertions.assertTrue(sendFuture1.isDone());
    Assertions.assertTrue(sendFuture2.isDone());
    Assertions.assertTrue(sendFuture3.isDone());

    // Send one more message; futureBatch resolves.
    final ListenableFuture<?> sendFuture4 = outbox.sendMessage(HOST, "4");
    Assertions.assertTrue(futureBatch.isDone());

    // sendFuture4 is not resolved.
    Assertions.assertFalse(sendFuture4.isDone());
  }

  @Test
  public void test_getMessages_wrongEpoch() throws InterruptedException, ExecutionException
  {
    final ListenableFuture<?> sendFuture = outbox.sendMessage(HOST, "1");
    final long outboxEpoch = outbox.getOutboxEpoch(HOST);

    // Fetch with the wrong epoch.
    final MessageBatch<String> batch = outbox.getMessages(HOST, outboxEpoch + 1, 0).get();
    Assertions.assertEquals(
        new MessageBatch<>(Collections.emptyList(), outboxEpoch, 0),
        batch
    );

    Assertions.assertFalse(sendFuture.isDone());
  }

  @Test
  public void test_getMessages_nonexistentHost() throws InterruptedException, ExecutionException
  {
    // Calling getMessages with a nonexistent host creates an outbox. The first call, with INIT, returns right away
    // with the epoch.
    final String nonexistentHost = "nonexistent";
    final ListenableFuture<MessageBatch<String>> initFuture = outbox.getMessages(
        nonexistentHost,
        MessageRelay.INIT,
        0
    );
    Assertions.assertTrue(initFuture.isDone());

    // Check that an outbox was created (it has an epoch).
    MatcherAssert.assertThat(outbox.getOutboxEpoch(nonexistentHost), Matchers.greaterThanOrEqualTo(0L));
    Assertions.assertEquals(
        new MessageBatch<>(ImmutableList.of(), outbox.getOutboxEpoch(nonexistentHost), 0),
        initFuture.get()
    );

    // Calls with the epoch wait for messages.
    final ListenableFuture<MessageBatch<String>> batchFuture =
        outbox.getMessages(nonexistentHost, outbox.getOutboxEpoch(nonexistentHost), 0);
    Assertions.assertFalse(batchFuture.isDone());

    // getMessages future resolves when a message is sent.
    final ListenableFuture<?> sendFuture = outbox.sendMessage(nonexistentHost, "foo");
    Assertions.assertTrue(batchFuture.isDone());
    Assertions.assertEquals(
        new MessageBatch<>(ImmutableList.of("foo"), outbox.getOutboxEpoch(nonexistentHost), 0),
        batchFuture.get()
    );

    // As usual, sendFuture resolves when the high watermark is requested.
    Assertions.assertFalse(sendFuture.isDone());
    final ListenableFuture<MessageBatch<String>> batchFuture2 =
        outbox.getMessages(nonexistentHost, outbox.getOutboxEpoch(nonexistentHost), 1);

    Assertions.assertTrue(sendFuture.isDone());

    outbox.resetOutbox(nonexistentHost);
    Assertions.assertTrue(batchFuture2.isDone());
  }

  @Test
  public void test_getMessages_initDoesNotWait() throws InterruptedException, ExecutionException
  {
    outbox.sendMessage(HOST, "1");
    final long epoch = outbox.getOutboxEpoch(HOST);

    // Acknowledge the message, leaving the outbox empty.
    final ListenableFuture<MessageBatch<String>> waitingFuture = outbox.getMessages(HOST, epoch, 1);
    Assertions.assertFalse(waitingFuture.isDone());

    // A poll with INIT, as from a newly started client, returns right away with the epoch and current watermark.
    final ListenableFuture<MessageBatch<String>> initFuture = outbox.getMessages(HOST, MessageRelay.INIT, 0);
    Assertions.assertTrue(initFuture.isDone());
    Assertions.assertEquals(new MessageBatch<>(ImmutableList.of(), epoch, 1), initFuture.get());
  }

  @Test
  public void test_stop_cancelsSendMessage()
  {
    final ListenableFuture<?> sendFuture = outbox.sendMessage(HOST, "1");
    outbox.stop();
    Assertions.assertTrue(sendFuture.isCancelled());
  }

  @Test
  public void test_stop_cancelsGetMessages()
  {
    final ListenableFuture<MessageBatch<String>> futureBatch = outbox.getMessages(HOST, getEpoch(HOST), 0);
    outbox.stop();
    Assertions.assertTrue(futureBatch.isCancelled());
  }

  @Test
  public void test_reset_cancelsSendMessage()
  {
    final ListenableFuture<?> sendFuture = outbox.sendMessage(HOST, "1");
    outbox.resetOutbox(HOST);
    Assertions.assertTrue(sendFuture.isCancelled());
  }

  @Test
  public void test_reset_cancelsGetMessages()
  {
    final ListenableFuture<MessageBatch<String>> futureBatch = outbox.getMessages(HOST, getEpoch(HOST), 0);
    outbox.resetOutbox(HOST);
    Assertions.assertTrue(futureBatch.isCancelled());
  }

  @Test
  public void test_reset_nonexistentHost_doesNothing()
  {
    outbox.resetOutbox("nonexistent");
  }

  @Test
  public void test_stop_preventsSendMessage()
  {
    outbox.stop();
    final ListenableFuture<?> sendFuture = outbox.sendMessage(HOST, "1");
    Assertions.assertTrue(sendFuture.isCancelled());
  }

  @Test
  public void test_stop_preventsGetMessages()
  {
    outbox.stop();
    final ListenableFuture<MessageBatch<String>> futureBatch = outbox.getMessages(HOST, MessageRelay.INIT, 0);
    Assertions.assertTrue(futureBatch.isCancelled());
  }

  @Test
  public void test_stop_racingSendMessageDoesNotLeakOrLoseWork() throws Exception
  {
    // N workers all call sendMessage from a CyclicBarrier at the same instant the main thread
    // calls stop(). The fix is correct iff every returned future is resolved (cancelled is fine)
    // after join, AND no orphan queue is left in the map under the caller's host after stop()
    // returns — which on current master was reproducible as "the queue remains and its FutureBox
    // is never closed, so the send future the caller holds stays pending". The assertion loop
    // fires because sendMessage's computeIfAbsent runs with stopped == true in effect but the
    // stop() iterator had already finished its single pass.
    final int iterations = 200;
    final int workers = 32;
    final ExecutorService exec = Execs.multiThreaded(workers, "OutboxImplTest-stop-race-%d");
    try {
      for (int iter = 0; iter < iterations; iter++) {
        final OutboxImpl<String> localOutbox = new OutboxImpl<>();
        final CyclicBarrier barrier = new CyclicBarrier(workers + 1);
        final List<ListenableFuture<?>> sendFutures =
            Collections.synchronizedList(new ArrayList<>(workers));
        final CountDownLatch done = new CountDownLatch(workers);
        for (int i = 0; i < workers; i++) {
          final String host = "host-" + i;
          exec.submit(() -> {
            try {
              barrier.await();
              sendFutures.add(localOutbox.sendMessage(host, "m"));
            }
            catch (Exception e) {
              throw new RuntimeException(e);
            }
            finally {
              done.countDown();
            }
          });
        }
        barrier.await();
        localOutbox.stop();
        Assertions.assertTrue(
            done.await(10, TimeUnit.SECONDS),
            "workers did not finish on iter " + iter
        );
        for (int i = 0; i < sendFutures.size(); i++) {
          Assertions.assertTrue(
              sendFutures.get(i).isDone(),
              "sendFuture[" + i + "] left pending on iter " + iter
          );
        }
        for (int i = 0; i < workers; i++) {
          Assertions.assertEquals(
              MessageRelay.INIT,
              localOutbox.getOutboxEpoch("host-" + i),
              "orphan queue remained for host-" + i + " on iter " + iter
          );
        }
      }
    }
    finally {
      exec.shutdownNow();
    }
  }

  /**
   * Returns the epoch of the outbox for a client, creating the outbox if needed, as a client's first poll would.
   */
  private long getEpoch(final String clientHost)
  {
    try {
      return outbox.getMessages(clientHost, MessageRelay.INIT, 0).get().getEpoch();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
