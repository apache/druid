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

package org.apache.druid.query;

import org.apache.druid.query.context.QueryContextParameterValidator;
import org.apache.druid.query.context.QueryContextParameters;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;

public class QueryContextDurationTest
{
  @Test
  public void testDurationFormsAreEquivalent()
  {
    for (final Object value : new Object[]{
        30_000, 30_000L, "30000", "+30000", "30s", "PT30S", "pt30s", "  30s  "
    }) {
      final QueryContext context = QueryContext.of(Map.of("timeout", value));
      Assertions.assertEquals(30_000L, context.getTimeout(1L), String.valueOf(value));
      Assertions.assertEquals(value, context.asMap().get("timeout"), String.valueOf(value));
    }
  }

  @Test
  public void testLegacyLargeTimeoutRemainsAccepted()
  {
    for (final Object value : new Object[]{Long.MAX_VALUE, String.valueOf(Long.MAX_VALUE), Long.MAX_VALUE + "ms"}) {
      Assertions.assertEquals(Long.MAX_VALUE, QueryContext.of(Map.of("timeout", value)).getTimeout(0L));
    }
  }

  @Test
  public void testInvalidDurationsAreRejected()
  {
    for (final String value : new String[]{"not-a-duration", "PT0.000001S"}) {
      final QueryContext context = QueryContext.of(Map.of("timeout", value));
      Assertions.assertEquals(value, context.asMap().get("timeout"));
      Assertions.assertThrows(BadQueryContextException.class, () -> context.getTimeout(0L), value);
    }
  }

  @Test
  public void testValidationAndMaxTimeoutUseParsedMilliseconds()
  {
    QueryContextParameterValidator.validate(Map.of("timeout", "30s"), false);
    final QueryContext context = QueryContext.of(Map.of("timeout", "30s"));
    Assertions.assertDoesNotThrow(() -> context.verifyMaxQueryTimeout(30_000L));
    Assertions.assertThrows(BadQueryContextException.class, () -> context.verifyMaxQueryTimeout(29_999L));
  }

  @Test
  public void testNegativeTimeoutValidation()
  {
    // A Long bypasses the custom parser and must be rejected by the range constraint.
    for (final Object value : new Object[]{-1L, BigInteger.valueOf(-1)}) {
      Assertions.assertThrows(BadQueryContextException.class, () -> QueryContextParameters.TIMEOUT.parse(value));
      Assertions.assertThrows(
          BadQueryContextException.class,
          () -> QueryContextParameterValidator.validate(Map.of("timeout", value), false)
      );
      Assertions.assertThrows(
          BadQueryContextException.class,
          () -> QueryContext.of(Map.of("timeout", value)).getTimeout(0L)
      );
    }
    for (final long value : new long[]{0L, Long.MAX_VALUE}) {
      Assertions.assertEquals(value, QueryContextParameters.TIMEOUT.parse(value));
      Assertions.assertDoesNotThrow(() -> QueryContextParameterValidator.validate(Map.of("timeout", value), false));
    }
  }

  @Test
  public void testMinuteDurationUsesMinutes()
  {
    final QueryContext context = QueryContext.of(Map.of("timeout", "5m"));
    Assertions.assertEquals(300_000L, context.getTimeout(0L));
    Assertions.assertEquals("5m", context.asMap().get("timeout"));
  }

  @Test
  public void testUnsupportedNumericFormatsAreRejected()
  {
    for (final Object value : new Object[]{
        "5M",
        "10K",
        "256MiB",
        "30000.0",
        "3e4",
        30000.0,
        30000.0f,
        new BigDecimal("30000.0")
    }) {
      Assertions.assertThrows(
          BadQueryContextException.class,
          () -> QueryContext.of(Map.of("timeout", value)).getTimeout(0L),
          String.valueOf(value)
      );
    }
  }
}
