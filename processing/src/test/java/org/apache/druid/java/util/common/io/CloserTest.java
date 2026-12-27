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

package org.apache.druid.java.util.common.io;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.stream.Stream;

public class CloserTest
{
  @ParameterizedTest
  @MethodSource("failures")
  public void testRethrowPreservesFailure(
      final Throwable failure,
      final Class<? extends Throwable> expectedType,
      final boolean wrapped
  ) throws IOException
  {
    try (final Closer closer = Closer.create()) {
      final Throwable thrown = Assertions.assertThrows(expectedType, () -> closer.rethrow(failure));
      if (wrapped) {
        Assertions.assertEquals(RuntimeException.class, thrown.getClass());
        Assertions.assertSame(failure, thrown.getCause());
      } else {
        Assertions.assertSame(failure, thrown);
      }
    }
  }

  static Stream<Arguments> failures()
  {
    return Stream.of(
        Arguments.of(new IOException("io"), IOException.class, false),
        Arguments.of(new IllegalStateException("runtime"), IllegalStateException.class, false),
        Arguments.of(new AssertionError("error"), AssertionError.class, false),
        Arguments.of(new Exception("checked"), RuntimeException.class, true)
    );
  }

  @Test
  public void testClosePreservesPrimaryAndSuppressedExceptions()
  {
    final IOException primary = new IOException("primary");
    final IOException suppressed = new IOException("suppressed");
    final Closer closer = Closer.create();
    closer.register(() -> {
      throw suppressed;
    });
    closer.register(() -> {
      throw primary;
    });

    Assertions.assertSame(primary, Assertions.assertThrows(IOException.class, closer::close));
    Assertions.assertArrayEquals(new Throwable[]{suppressed}, primary.getSuppressed());
  }

  @ParameterizedTest
  @MethodSource("uncheckedFailures")
  public void testClosePreservesUncheckedFailure(final Throwable failure)
  {
    final Closer closer = Closer.create();
    closer.register(() -> {
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      throw (RuntimeException) failure;
    });

    Assertions.assertSame(failure, Assertions.assertThrows(failure.getClass(), closer::close));
  }

  static Stream<Throwable> uncheckedFailures()
  {
    return Stream.of(new IllegalStateException("runtime"), new AssertionError("error"));
  }
}
