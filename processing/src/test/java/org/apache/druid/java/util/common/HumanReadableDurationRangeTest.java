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

import jakarta.validation.Validation;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class HumanReadableDurationRangeTest
{
  private static class DurationConfig
  {
    @HumanReadableDurationRange(min = 1, max = 1000)
    private HumanReadableDuration timeout;
  }

  @Test
  public void testInclusiveRange()
  {
    try (var factory = Validation.buildDefaultValidatorFactory()) {
      final var validator = factory.getValidator();

      Assertions.assertTrue(
          validator.validateValue(DurationConfig.class, "timeout", HumanReadableDuration.ofMillis(1)).isEmpty()
      );

      Assertions.assertTrue(
          validator.validateValue(DurationConfig.class, "timeout", HumanReadableDuration.ofMillis(1000)).isEmpty()
      );

      Assertions.assertFalse(
          validator.validateValue(DurationConfig.class, "timeout", HumanReadableDuration.ofMillis(0)).isEmpty()
      );

      Assertions.assertFalse(
          validator.validateValue(DurationConfig.class, "timeout", HumanReadableDuration.ofMillis(1001)).isEmpty()
      );

      Assertions.assertTrue(
          validator.validateValue(DurationConfig.class, "timeout", null).isEmpty()
      );
    }
  }
}
