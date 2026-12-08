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

package org.apache.druid.java.util.common.guava;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 */
public class WrappingSequenceTest
{
  @Test
  public void testSanity() throws Exception
  {
    final AtomicInteger closedCounter = new AtomicInteger(0);
    Closeable closeable = () -> closedCounter.incrementAndGet();

    final List<Integer> nums = Arrays.asList(1, 2, 3, 4, 5);

    SequenceTestHelper.testAll(Sequences.simple(nums).withBaggage(closeable), nums);

    Assertions.assertEquals(3, closedCounter.get());

    closedCounter.set(0);
    SequenceTestHelper.testClosed(closedCounter, new UnsupportedSequence().withBaggage(closeable));
  }

  @Test
  public void testConsistentCloseOrder()
  {
    final AtomicInteger closed1 = new AtomicInteger();
    final AtomicInteger closed2 = new AtomicInteger();
    final AtomicInteger counter = new AtomicInteger();

    Sequence<Integer> sequence = Sequences
        .simple(Arrays.asList(1, 2, 3))
        .withBaggage(() -> closed1.set(counter.incrementAndGet()))
        .withBaggage(() -> closed2.set(counter.incrementAndGet()));
    // Run sequence via accumulate
    sequence.toList();
    Assertions.assertEquals(1, closed1.get());
    Assertions.assertEquals(2, closed2.get());

    // Ensure sequence runs via Yielder, because LimitedSequence extends YieldingSequenceBase
    Sequence<Integer> yieldingSequence = sequence.limit(1);
    yieldingSequence.toList();
    Assertions.assertEquals(3, closed1.get());
    Assertions.assertEquals(4, closed2.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testAccumulatePreservesFailureAndSuppressedException(final boolean error)
  {
    final Throwable failure = error ? new AssertionError("error") : new IllegalStateException("runtime");
    final Exception suppressed = new Exception("cleanup");
    final Sequence<Integer> sequence = failingSequence(failure, suppressed);

    Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(), sequence::toList));
    Assertions.assertArrayEquals(new Throwable[]{suppressed}, failure.getSuppressed());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testToYielderPreservesFailureAndSuppressedException(final boolean error)
  {
    final Throwable failure = error ? new AssertionError("error") : new IllegalStateException("runtime");
    final Exception suppressed = new Exception("cleanup");
    final Sequence<Integer> sequence = failingSequence(failure, suppressed);

    Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(), () -> Yielders.each(sequence)));
    Assertions.assertArrayEquals(new Throwable[]{suppressed}, failure.getSuppressed());
  }

  private static Sequence<Integer> failingSequence(final Throwable failure, final Exception suppressed)
  {
    return Sequences.wrap(Sequences.simple(List.of(1)), new SequenceWrapper()
    {
      @Override
      public void before()
      {
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw (RuntimeException) failure;
      }

      @Override
      public void after(final boolean isDone, final Throwable thrown) throws Exception
      {
        Assertions.assertFalse(isDone);
        Assertions.assertSame(failure, thrown);
        throw suppressed;
      }
    });
  }
}
