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

import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.stream.Stream;

public class WrappingYielderTest
{
  @ParameterizedTest
  @MethodSource("uncheckedFailures")
  public void testNextPreservesFailureAndSuppressedException(final Throwable failure)
  {
    final Yielder<Integer> baseYielder = EasyMock.createMock(Yielder.class);
    EasyMock.expect(baseYielder.next(null)).andThrow(failure);
    EasyMock.replay(baseYielder);
    final Exception suppressed = new Exception("cleanup");
    final Yielder<Integer> yielder = new WrappingYielder<>(baseYielder, new SequenceWrapper()
    {
      @Override
      public void after(final boolean isDone, final Throwable thrown) throws Exception
      {
        Assertions.assertFalse(isDone);
        Assertions.assertSame(failure, thrown);
        throw suppressed;
      }
    });

    Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(), () -> yielder.next(null)));
    Assertions.assertArrayEquals(new Throwable[]{suppressed}, failure.getSuppressed());
    EasyMock.verify(baseYielder);
  }

  @ParameterizedTest
  @MethodSource("closeFailures")
  public void testClosePreservesFailureAndSuppressedException(final Throwable failure) throws IOException
  {
    final Yielder<Integer> baseYielder = EasyMock.createMock(Yielder.class);
    EasyMock.expect(baseYielder.isDone()).andReturn(false);
    baseYielder.close();
    EasyMock.expectLastCall().andThrow(failure);
    EasyMock.replay(baseYielder);
    final Exception suppressed = new Exception("cleanup");
    final Yielder<Integer> yielder = new WrappingYielder<>(baseYielder, new SequenceWrapper()
    {
      @Override
      public void after(final boolean isDone, final Throwable thrown) throws Exception
      {
        Assertions.assertFalse(isDone);
        Assertions.assertSame(failure, thrown);
        throw suppressed;
      }
    });

    Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(), yielder::close));
    Assertions.assertArrayEquals(new Throwable[]{suppressed}, failure.getSuppressed());
    EasyMock.verify(baseYielder);
  }

  @ParameterizedTest
  @MethodSource("afterFailures")
  public void testClosePreservesAfterFailure(final Throwable failure, final boolean wrapped)
  {
    final Yielder<Integer> yielder = new WrappingYielder<>(Yielders.done(1, null), new SequenceWrapper()
    {
      @Override
      public void after(final boolean isDone, final Throwable thrown) throws Exception
      {
        Assertions.assertTrue(isDone);
        Assertions.assertNull(thrown);
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw (Exception) failure;
      }
    });

    final Class<? extends Throwable> expectedType = wrapped ? RuntimeException.class : failure.getClass();
    final Throwable thrown = Assertions.assertThrows(expectedType, yielder::close);
    if (wrapped) {
      Assertions.assertEquals(RuntimeException.class, thrown.getClass());
      Assertions.assertSame(failure, thrown.getCause());
    } else {
      Assertions.assertSame(failure, thrown);
    }
  }

  static Stream<Throwable> uncheckedFailures()
  {
    return Stream.of(new IllegalStateException("runtime"), new AssertionError("error"));
  }

  static Stream<Throwable> closeFailures()
  {
    return Stream.concat(Stream.of(new IOException("io")), uncheckedFailures());
  }

  static Stream<Arguments> afterFailures()
  {
    return Stream.concat(
        closeFailures().map(failure -> Arguments.of(failure, false)),
        Stream.of(Arguments.of(new Exception("checked"), true))
    );
  }
}
