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

package org.apache.druid.query.monomorphicprocessing;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.function.IntSupplier;

public class SpecializationServiceTest
{
  @Test
  public void testSpecialize()
  {
    final IntSupplier specialized = new SpecializationService.PerPrototypeClassState<>(TestAlgorithm.class)
        .specialize(ImmutableMap.of());

    Assertions.assertNotEquals(TestAlgorithm.class, specialized.getClass());
    Assertions.assertEquals(7, specialized.getAsInt());
  }

  @Test
  public void testConstructorErrorIsPreserved()
  {
    final SpecializationService.PerPrototypeClassState<ErrorThrowingAlgorithm> state =
        new SpecializationService.PerPrototypeClassState<>(ErrorThrowingAlgorithm.class);

    final AssertionError error = Assertions.assertThrows(
        AssertionError.class,
        () -> state.specialize(ImmutableMap.of())
    );
    Assertions.assertEquals("Constructor failed", error.getMessage());
  }

  public static class TestAlgorithm implements IntSupplier
  {
    @Override
    public int getAsInt()
    {
      return 7;
    }
  }

  public static class ErrorThrowingAlgorithm
  {
    public ErrorThrowingAlgorithm()
    {
      throw new AssertionError("Constructor failed");
    }
  }
}
