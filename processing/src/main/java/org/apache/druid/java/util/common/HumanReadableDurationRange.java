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

import jakarta.validation.Constraint;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;
import jakarta.validation.Payload;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Validates a {@link HumanReadableDuration} against inclusive millisecond bounds.
 */
@Target({ElementType.METHOD, ElementType.FIELD, ElementType.ANNOTATION_TYPE, ElementType.CONSTRUCTOR, ElementType.PARAMETER})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Constraint(validatedBy = HumanReadableDurationRange.HumanReadableDurationRangeValidator.class)
public @interface HumanReadableDurationRange
{
  long min() default 0;

  long max() default Long.MAX_VALUE;

  Class<?>[] groups() default {};

  String message() default "value must be in the range of [{min}, {max}] milliseconds";

  Class<? extends Payload>[] payload() default {};

  class HumanReadableDurationRangeValidator
      implements ConstraintValidator<HumanReadableDurationRange, HumanReadableDuration>
  {
    private HumanReadableDurationRange range;

    @Override
    public void initialize(HumanReadableDurationRange range)
    {
      this.range = range;
    }

    @Override
    public boolean isValid(
        HumanReadableDuration value,
        ConstraintValidatorContext context
    )
    {
      if (value == null) {
        return true;
      }

      final long millis = value.getDuration().toMillis();
      return millis >= range.min() && millis <= range.max();
    }
  }
}
