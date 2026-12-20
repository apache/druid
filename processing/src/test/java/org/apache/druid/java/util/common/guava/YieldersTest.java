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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.stream.Stream;

public class YieldersTest
{
  @ParameterizedTest
  @MethodSource("closeFailures")
  public void testDoneYielderClosePreservesFailure(
      final Exception failure,
      final Class<? extends Exception> expectedType,
      final boolean wrapped
  )
  {
    final Yielder<Integer> yielder = Yielders.done(1, () -> {
      throw failure;
    });

    final Exception thrown = Assertions.assertThrows(expectedType, yielder::close);
    if (wrapped) {
      Assertions.assertEquals(RuntimeException.class, thrown.getClass());
      Assertions.assertSame(failure, thrown.getCause());
    } else {
      Assertions.assertSame(failure, thrown);
    }
  }

  static Stream<Arguments> closeFailures()
  {
    return Stream.of(
        Arguments.of(new IOException("io"), IOException.class, false),
        Arguments.of(new Exception("checked"), RuntimeException.class, true),
        Arguments.of(new IllegalStateException("runtime"), RuntimeException.class, true)
    );
  }
}
