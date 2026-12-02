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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

public class HumanReadableDurationTest
{
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final ObjectMapper DRUID_MAPPER = new DefaultObjectMapper();

  @ParameterizedTest
  @CsvSource({
      "0, 0",
      "30000, 30000",
      "+30000, 30000",
      "+30s, 30000",
      "500ms, 500",
      "30s, 30000",
      "5m, 300000",
      "2h, 7200000",
      "7d, 604800000",
      "9223372036854775807, 9223372036854775807",
      "9999999999d, 863999999913600000",
      "'  2h  ', 7200000",
      "PT30S, 30000",
      "pt5m, 300000",
      "p1w, 604800000",
      "pT1m, 60000",
      "p1w2dt3h, 788400000",
      "PT1.5S, 1500",
      "P1DT12H, 129600000"
  })
  public void testValidDurations(String text, long expectedMillis)
  {
    Assertions.assertEquals(expectedMillis, HumanReadableDuration.parse(text).getDuration().toMillis());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "",
      " ",
      "-5s",
      "1.5h",
      "2h45m",
      "30 s",
      "5 m",
      "30S",
      "5M",
      "2H",
      "5min",
      "3sec",
      "1w",
      "P1M",
      "P1Y",
      "106751991168d", // Exceeds Long.MAX_VALUE milliseconds.
      "s",
      "-1",
      "250us",
      "1ns",
      "PT0.000001S",
      "PT0.0015S",
      "9223372036854775808",
      "P9223372036854775808W",
      "P1W9223372036854775808D",
      "P9223372036854775807W",
      "P1W9223372036854775807D"
  })
  public void testInvalidDurations(String text)
  {
    Assertions.assertThrows(IAE.class, () -> HumanReadableDuration.parse(text));
  }

  @Test
  public void testNullIsRejected()
  {
    Assertions.assertThrows(IAE.class, () -> HumanReadableDuration.parse(null));
  }

  @Test
  public void testIsoWeekDurationCompatibility()
  {
    Assertions.assertEquals(0L, HumanReadableDuration.parse("P0W").getDuration().toMillis());
    Assertions.assertEquals(604_800_000L, HumanReadableDuration.parse("P1W").getDuration().toMillis());
    Assertions.assertEquals(1_209_600_000L, HumanReadableDuration.parse("P2W").getDuration().toMillis());
    Assertions.assertEquals(777_600_000L, HumanReadableDuration.parse("P1W2D").getDuration().toMillis());
    Assertions.assertEquals(615_600_000L, HumanReadableDuration.parse("P1WT3H").getDuration().toMillis());
    Assertions.assertEquals(788_400_000L, HumanReadableDuration.parse("P1W2DT3H").getDuration().toMillis());

    // Negative ISO week values are not supported.
    Assertions.assertThrows(IAE.class, () -> HumanReadableDuration.parse("P-1W"));
    Assertions.assertEquals(
        Duration.ofDays(140_000),
        HumanReadableDuration.parse("P20000W").getDuration()
    );
  }

  @Test
  public void testDurationFactories()
  {
    Assertions.assertEquals(
        Duration.ofSeconds(10),
        HumanReadableDuration.ofSecond(10).getDuration()
    );
    Assertions.assertEquals(
        Duration.ofMinutes(15),
        HumanReadableDuration.ofMinute(15).getDuration()
    );
  }

  @Test
  public void testDurationAccessor()
  {
    final HumanReadableDuration value = HumanReadableDuration.parse("500ms");
    Assertions.assertEquals(Duration.ofMillis(500), value.getDuration());
    Assertions.assertSame(value.getDuration(), value.getDuration());
  }

  @Test
  public void testOverflowAndNegativeValues()
  {
    Assertions.assertEquals(
        Long.MAX_VALUE,
        HumanReadableDuration.ofMillis(Long.MAX_VALUE).getDuration().toMillis()
    );
    Assertions.assertThrows(IAE.class, () -> HumanReadableDuration.ofMillis(-1));
    Assertions.assertThrows(IAE.class, () -> HumanReadableDuration.parse("9223372036854775808ms"));
  }

  @Test
  public void testEqualityAndHashCode()
  {
    final HumanReadableDuration a = HumanReadableDuration.parse("30s");
    final HumanReadableDuration b = HumanReadableDuration.parse("30000ms");
    Assertions.assertEquals(a, b);
    Assertions.assertEquals(a.hashCode(), b.hashCode());
    Assertions.assertNotEquals(a, HumanReadableDuration.parse("31s"));
  }

  @Test
  public void testJsonDeserialization() throws JsonProcessingException
  {
    final HumanReadableDuration expected = HumanReadableDuration.parse("30s");

    Assertions.assertEquals(expected, MAPPER.readValue("30000", HumanReadableDuration.class));
    Assertions.assertEquals(expected, MAPPER.readValue("\"30000\"", HumanReadableDuration.class));
    Assertions.assertEquals(expected, MAPPER.readValue("\"+30000\"", HumanReadableDuration.class));
    Assertions.assertEquals(expected, MAPPER.readValue("\"PT30S\"", HumanReadableDuration.class));
    Assertions.assertEquals(
        HumanReadableDuration.ofMillis(Long.MAX_VALUE),
        MAPPER.readValue(String.valueOf(Long.MAX_VALUE), HumanReadableDuration.class)
    );
  }

  @ParameterizedTest
  @CsvSource({
      "1ms, 1",
      "1s, 1000",
      "1m, 60000",
      "1h, 3600000",
      "1d, 86400000"
  })
  public void testJsonDeserializationUnitSuffixes(String value, long expectedMillis)
      throws JsonProcessingException
  {
    final String json = MAPPER.writeValueAsString(value);
    Assertions.assertEquals(expectedMillis, MAPPER.readValue(json, HumanReadableDuration.class).getDuration().toMillis());
  }

  @Test
  public void testJsonSerialization() throws JsonProcessingException
  {
    Assertions.assertEquals("30000", MAPPER.writeValueAsString(HumanReadableDuration.parse("30s")));
    Assertions.assertEquals(
        String.valueOf(Long.MAX_VALUE),
        MAPPER.writeValueAsString(HumanReadableDuration.ofMillis(Long.MAX_VALUE))
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {"30000.0", "3e4", "1.5", "\"30000.0\"", "\"3e4\""})
  public void testJsonRejectsFloatingPointValues(String value)
  {
    Assertions.assertThrows(
        JsonProcessingException.class,
        () -> MAPPER.readValue(value, HumanReadableDuration.class)
    );
    Assertions.assertThrows(
        JsonProcessingException.class,
        () -> DRUID_MAPPER.readValue(value, HumanReadableDuration.class)
    );
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "\"P1M\"",
      "-1",
      "true",
      "false",
      "[]",
      "{}",
      "\"\"",
      "\"null\"",
      "9223372036854775808",
      "\"9223372036854775808\""
  })
  public void testJsonRejectsInvalidValues(String value)
  {
    Assertions.assertThrows(
        JsonProcessingException.class,
        () -> MAPPER.readValue(value, HumanReadableDuration.class)
    );
    Assertions.assertThrows(
        JsonProcessingException.class,
        () -> DRUID_MAPPER.readValue(value, HumanReadableDuration.class)
    );
  }
}
