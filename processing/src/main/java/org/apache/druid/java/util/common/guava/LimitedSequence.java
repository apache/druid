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

import com.google.common.base.Preconditions;

import java.io.IOException;

/**
 * Limits the number of inputs from this sequence.  For example, if there are actually 100 things in the sequence
 * but the limit is set to 10, the Sequence will act as if it only had 10 things.
 */
final class LimitedSequence<T> extends YieldingSequenceBase<T>
{
  private final Sequence<T> baseSequence;
  private final long limit;

  LimitedSequence(
      Sequence<T> baseSequence,
      long limit
  )
  {
    Preconditions.checkNotNull(baseSequence);
    Preconditions.checkArgument(limit >= 0, "limit is negative");

    this.baseSequence = baseSequence;
    this.limit = limit;
  }

  @Override
  public <OutType> Yielder<OutType> toYielder(OutType initValue, YieldingAccumulator<OutType, T> accumulator)
  {
    final LimitedYieldingAccumulator<OutType> limitedAccumulator = new LimitedYieldingAccumulator<>(accumulator);
    final Yielder<OutType> subYielder = baseSequence.toYielder(initValue, limitedAccumulator);
    return new LimitedYielder<>(subYielder, limitedAccumulator);
  }

  // False alarm: This is flagged as InnerClassMayBeStatic by IDEA inspections, but can't actually be static, because
  // it depends on the non-static inner class LimitedYieldingAccumulator.
  @SuppressWarnings("InnerClassMayBeStatic")
  private class LimitedYielder<OutType> implements Yielder<OutType>
  {
    private final Yielder<OutType> subYielder;
    private final LimitedYieldingAccumulator<OutType> limitedAccumulator;

    LimitedYielder(
        Yielder<OutType> subYielder,
        LimitedYieldingAccumulator<OutType> limitedAccumulator
    )
    {
      this.subYielder = subYielder;
      this.limitedAccumulator = limitedAccumulator;
    }

    @Override
    public OutType get()
    {
      return subYielder.get();
    }

    @Override
    public Yielder<OutType> next(OutType initValue)
    {
      if (!limitedAccumulator.withinThreshold()) {
        // The caller consumed the last yield. We won't call subYielder.next() to reset it.
        limitedAccumulator.reset();
        return Yielders.done(initValue, subYielder);
      }

      return new LimitedYielder<>(subYielder.next(initValue), limitedAccumulator);
    }

    @Override
    public boolean isDone()
    {
      return subYielder.isDone() || limitedAccumulator.isInterruptYield();
    }

    @Override
    public void close() throws IOException
    {
      subYielder.close();
    }
  }

  private class LimitedYieldingAccumulator<OutType> extends DelegatingYieldingAccumulator<OutType, T>
  {
    private long count;

    LimitedYieldingAccumulator(YieldingAccumulator<OutType, T> accumulator)
    {
      super(accumulator);
      count = 0;
    }

    @Override
    public OutType accumulate(OutType accumulated, T in)
    {
      if (!withinThreshold()) {
        return accumulated;
      }
      ++count;
      return super.accumulate(accumulated, in);
    }

    @Override
    public boolean yielded()
    {
      // Stop only the base sequence. The delegate may be shared with later sequences in a concat.
      return !withinThreshold() || super.yielded();
    }

    boolean isInterruptYield()
    {
      // If the delegate yielded on the last row, the caller still needs to consume that value.
      return !withinThreshold() && !super.yielded();
    }

    private boolean withinThreshold()
    {
      return count < limit;
    }
  }
}
