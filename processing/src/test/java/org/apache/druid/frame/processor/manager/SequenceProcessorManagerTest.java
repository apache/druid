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

package org.apache.druid.frame.processor.manager;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import org.apache.druid.frame.processor.FrameProcessor;
import org.apache.druid.java.util.common.Unit;
import org.apache.druid.java.util.common.guava.Sequences;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

public class SequenceProcessorManagerTest
{
  @Test
  public void test_empty() throws Exception
  {
    final AtomicLong closed = new AtomicLong();

    try (final SequenceProcessorManager<Object, FrameProcessor<Object>> manager =
             new SequenceProcessorManager<>(
                 Sequences.<FrameProcessor<Object>>empty()
                          .withBaggage(closed::getAndIncrement))) {
      final ListenableFuture<Optional<ProcessorAndCallback<Object>>> future = manager.next();
      Assertions.assertTrue(future.isDone());
      Assertions.assertFalse(future.get().isPresent());
    }

    Assertions.assertEquals(1, closed.get());
  }

  @Test
  public void test_one() throws Exception
  {
    final NilFrameProcessor<Unit> processor = new NilFrameProcessor<>();
    final AtomicLong closed = new AtomicLong();

    try (final SequenceProcessorManager<Unit, FrameProcessor<Unit>> manager =
             new SequenceProcessorManager<>(
                 Sequences.<FrameProcessor<Unit>>simple(Collections.singleton(processor))
                          .withBaggage(closed::getAndIncrement))) {
      // First element.
      ListenableFuture<Optional<ProcessorAndCallback<Unit>>> future = manager.next();
      Assertions.assertTrue(future.isDone());
      Assertions.assertTrue(future.get().isPresent());
      Assertions.assertSame(processor, future.get().get().processor());

      // End of sequence.
      future = manager.next();
      Assertions.assertTrue(future.isDone());
      Assertions.assertFalse(future.get().isPresent());
    }

    Assertions.assertEquals(1, closed.get());
  }

  @Test
  public void test_two() throws Exception
  {
    final NilFrameProcessor<Unit> processor0 = new NilFrameProcessor<>();
    final NilFrameProcessor<Unit> processor1 = new NilFrameProcessor<>();
    final AtomicLong closed = new AtomicLong();

    try (final SequenceProcessorManager<Unit, FrameProcessor<Unit>> manager =
             new SequenceProcessorManager<>(
                 Sequences.<FrameProcessor<Unit>>simple(ImmutableList.of(processor0, processor1))
                          .withBaggage(closed::getAndIncrement))) {
      // First element.
      ListenableFuture<Optional<ProcessorAndCallback<Unit>>> future = manager.next();
      Assertions.assertTrue(future.isDone());
      Assertions.assertTrue(future.get().isPresent());
      Assertions.assertSame(processor0, future.get().get().processor());

      // Second element.
      future = manager.next();
      Assertions.assertTrue(future.isDone());
      Assertions.assertTrue(future.get().isPresent());
      Assertions.assertSame(processor1, future.get().get().processor());

      // End of sequence.
      future = manager.next();
      Assertions.assertTrue(future.isDone());
      Assertions.assertFalse(future.get().isPresent());

      // One more, should throw because there's nothing left.
      Assertions.assertThrows(
          NoSuchElementException.class,
          manager::next
      );
    }

    Assertions.assertEquals(1, closed.get());
  }

  @Test
  public void test_closeAfterOne_doesNotMaterializeSecond() throws Exception
  {
    final AtomicLong materialized = new AtomicLong();
    final AtomicLong closed = new AtomicLong();

    final SequenceProcessorManager<Unit, FrameProcessor<Unit>> manager =
        new SequenceProcessorManager<>(
            Sequences.simple(ImmutableList.of(0, 1))
                     .<FrameProcessor<Unit>>map(i -> {
                       materialized.incrementAndGet();
                       return new NilFrameProcessor<>();
                     })
                     .withBaggage(closed::getAndIncrement));

    final ListenableFuture<Optional<ProcessorAndCallback<Unit>>> future = manager.next();
    Assertions.assertTrue(future.get().isPresent());
    manager.close();

    // Only the processor that was returned was materialized, so close() does not strand an undelivered one.
    Assertions.assertEquals(1, materialized.get());
    Assertions.assertEquals(1, closed.get());
  }

  @Test
  public void test_empty_closeThenNext()
  {
    final AtomicLong closed = new AtomicLong();

    final SequenceProcessorManager<Object, FrameProcessor<Object>> manager =
        new SequenceProcessorManager<>(
            Sequences.<FrameProcessor<Object>>empty()
                     .withBaggage(closed::getAndIncrement));
    manager.close();

    // IllegalStateException instead of NoSuchElementException because the problem is that we are closed.
    Assertions.assertThrows(
        IllegalStateException.class,
        manager::next
    );

    // Sequence is not closed because it never started iterating.
    Assertions.assertEquals(0, closed.get());
  }
}
