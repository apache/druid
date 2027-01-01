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

package org.apache.druid.java.util.common.parsers;

import org.apache.druid.java.util.common.CloseableIterators;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class CloseableIteratorTest
{
  @Test
  public void testMap()
  {
    final CloseableIterator<List<Integer>> actual = generateTestIterator(8)
        .map(list -> {
          final List<Integer> newList = new ArrayList<>(list.size());
          for (Integer i : list) {
            newList.add(i * 10);
          }
          return newList;
        });
    final Iterator<List<Integer>> expected = IntStream.range(0, 8)
        .mapToObj(i -> IntStream.range(0, i).map(j -> j * 10).boxed().collect(Collectors.toList()))
        .iterator();
    while (expected.hasNext() && actual.hasNext()) {
      Assertions.assertEquals(expected.next(), actual.next());
    }
    Assertions.assertFalse(actual.hasNext());
    Assertions.assertFalse(expected.hasNext());
  }

  @Test
  public void testFlatMap() throws IOException
  {
    List<CloseTrackingCloseableIterator<Integer>> innerIterators = new ArrayList<>();
    final CloseTrackingCloseableIterator<Integer> actual = new CloseTrackingCloseableIterator<>(
        generateTestIterator(8)
            .flatMap(list -> {
              CloseTrackingCloseableIterator<Integer> inner =
                  new CloseTrackingCloseableIterator<>(CloseableIterators.withEmptyBaggage(list.iterator()));
              innerIterators.add(inner);
              return inner;
            })
    );
    final Iterator<Integer> expected = IntStream
        .range(0, 8)
        .flatMap(i -> IntStream.range(0, i))
        .iterator();
    while (expected.hasNext() && actual.hasNext()) {
      Assertions.assertEquals(expected.next(), actual.next());
    }
    Assertions.assertFalse(actual.hasNext());
    Assertions.assertFalse(expected.hasNext());
    actual.close();
    Assertions.assertEquals(1, actual.closeCount);
    for (CloseTrackingCloseableIterator iter : innerIterators) {
      Assertions.assertEquals(1, iter.closeCount);
    }
  }

  @Test
  public void testFlatMapClosedEarly() throws IOException
  {
    final int numIterations = 8;
    List<CloseTrackingCloseableIterator<Integer>> innerIterators = new ArrayList<>();
    final CloseTrackingCloseableIterator<Integer> actual = new CloseTrackingCloseableIterator<>(
        generateTestIterator(numIterations)
            .flatMap(list -> {
              CloseTrackingCloseableIterator<Integer> inner =
                  new CloseTrackingCloseableIterator<>(CloseableIterators.withEmptyBaggage(list.iterator()));
              innerIterators.add(inner);
              return inner;
            })
    );
    final Iterator<Integer> expected = IntStream
        .range(0, numIterations)
        .flatMap(i -> IntStream.range(0, i))
        .iterator();

    // burn through the first few iterators
    int cnt = 0;
    int numFlatIterations = 5;
    while (expected.hasNext() && actual.hasNext() && cnt++ < numFlatIterations) {
      Assertions.assertEquals(expected.next(), actual.next());
    }
    // but stop while we still have an open current inner iterator and a few remaining inner iterators
    Assertions.assertTrue(actual.hasNext());
    Assertions.assertTrue(expected.hasNext());
    Assertions.assertEquals(4, innerIterators.size());
    Assertions.assertTrue(innerIterators.get(innerIterators.size() - 1).hasNext());
    actual.close();
    Assertions.assertEquals(1, actual.closeCount);
    for (CloseTrackingCloseableIterator iter : innerIterators) {
      Assertions.assertEquals(1, iter.closeCount);
    }
  }

  @Test
  public void testFlatMapClosesInnerWhenOuterCloseFails()
  {
    final IOException outerFailure = new IOException("outer");
    final IOException innerFailure = new IOException("inner");
    final CloseableIterator<Integer> outer = CloseableIterators.wrap(
        List.of(1).iterator(),
        () -> {
          throw outerFailure;
        }
    );
    final CloseableIterator<Integer> flat = outer.flatMap(
        item -> CloseableIterators.wrap(
            List.of(item).iterator(),
            () -> {
              throw innerFailure;
            }
        )
    );

    Assertions.assertTrue(flat.hasNext());
    final IOException failure = Assertions.assertThrows(IOException.class, flat::close);
    Assertions.assertSame(outerFailure, failure);
    Assertions.assertArrayEquals(new Throwable[]{innerFailure}, failure.getSuppressed());
  }

  @Test
  public void testFlatMapInnerClose() throws IOException
  {
    List<CloseTrackingCloseableIterator<Integer>> innerIterators = new ArrayList<>();
    // the nested iterators is : [ [], [0], [0, 1] ]
    try (final CloseTrackingCloseableIterator<Integer> actual = new CloseTrackingCloseableIterator<>(
        generateTestIterator(3)
            .flatMap(list -> {
              CloseTrackingCloseableIterator<Integer> inner =
                  new CloseTrackingCloseableIterator<>(CloseableIterators.withEmptyBaggage(list.iterator()));
              innerIterators.add(inner);
              return inner;
            })
    )) {
      final Iterator<Integer> expected = IntStream
          .range(0, 3)
          .flatMap(i -> IntStream.range(0, i))
          .iterator();

      int iterCount = 0, innerIteratorIdx = 0;
      while (actual.hasNext()) {
        iterCount++;
        if (iterCount == 1) {
          Assertions.assertEquals(2, innerIterators.size()); //empty iterator and single element iterator
          innerIteratorIdx++;
        } else if (iterCount == 2) {
          Assertions.assertEquals(3, innerIterators.size()); //empty iterator + single element iterator + double element iterator
          innerIteratorIdx++;
        }
        Assertions.assertEquals(expected.next(), actual.next()); // assert expected value to the iterator's value
        for (int i = 0; i < innerIteratorIdx; i++) {
          Assertions.assertEquals(1, innerIterators.get(i).closeCount); // expect all previous iterators to be closed
        }
        // never expect the current iterator to be closed, even after doing the last next call on it
        Assertions.assertEquals(0, innerIterators.get(innerIteratorIdx).closeCount);
      }
    }
    // check the last inner iterator is closed
    Assertions.assertEquals(1, innerIterators.get(2).closeCount);
  }

  private static CloseableIterator<List<Integer>> generateTestIterator(int numIterates)
  {
    return new CloseableIterator<>()
    {
      private int cnt = 0;

      @Override
      public boolean hasNext()
      {
        return cnt < numIterates;
      }

      @Override
      public List<Integer> next()
      {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        final List<Integer> integers = IntStream.range(0, cnt).boxed().collect(Collectors.toList());
        cnt++;
        return integers;
      }

      @Override
      public void close()
      {
        // do nothing
      }
    };
  }

  static class CloseTrackingCloseableIterator<T> implements CloseableIterator<T>
  {
    CloseableIterator<T> inner;
    int closeCount;

    public CloseTrackingCloseableIterator(CloseableIterator<T> toTrack)
    {
      this.inner = toTrack;
      this.closeCount = 0;
    }


    @Override
    public void close() throws IOException
    {
      inner.close();
      closeCount++;
    }

    @Override
    public boolean hasNext()
    {
      return inner.hasNext();
    }

    @Override
    public T next()
    {
      return inner.next();
    }
  }
}
