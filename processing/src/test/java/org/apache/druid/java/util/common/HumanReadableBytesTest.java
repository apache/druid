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
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import jakarta.validation.groups.Default;
import org.apache.druid.utils.CollectionUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Set;
import java.util.function.Function;

public class HumanReadableBytesTest
{
  private static final String INVALID_FORMAT_PREFIX = "Invalid format";
  private static final String OVERFLOW_PREFIX = "Number overflow";

  @Test
  public void testNumberString()
  {
    Assertions.assertEquals(0, HumanReadableBytes.parse("0"));
    Assertions.assertEquals(1, HumanReadableBytes.parse("1"));
    Assertions.assertEquals(10000000, HumanReadableBytes.parse("10000000"));
  }

  @Test
  public void testUnitIsCaseInsensitive()
  {
    for (final String unit : new String[]{"k", "K"}) {
      Assertions.assertEquals(1000, HumanReadableBytes.parse("1" + unit));
    }
    for (final String unit : new String[]{"m", "M"}) {
      Assertions.assertEquals(1_000_000, HumanReadableBytes.parse("1" + unit));
    }
    for (final String unit : new String[]{"g", "G"}) {
      Assertions.assertEquals(1_000_000_000L, HumanReadableBytes.parse("1" + unit));
    }
    for (final String unit : new String[]{"t", "T"}) {
      Assertions.assertEquals(1_000_000_000_000L, HumanReadableBytes.parse("1" + unit));
    }
    for (final String unit : new String[]{"p", "P"}) {
      Assertions.assertEquals(1_000_000_000_000_000L, HumanReadableBytes.parse("1" + unit));
    }
    for (final String unit : new String[]{"ki", "Ki", "kI", "KI", "kib", "KiB", "KIB", "kIb", "kiB", "Kib"}) {
      Assertions.assertEquals(1024, HumanReadableBytes.parse("1" + unit), unit);
    }
    for (final String unit : new String[]{"mi", "MI", "mib", "MiB", "MIB"}) {
      Assertions.assertEquals(1024 * 1024, HumanReadableBytes.parse("1" + unit), unit);
    }
    for (final String unit : new String[]{"gi", "GI", "gib", "GiB", "GIB"}) {
      Assertions.assertEquals(1024L * 1024 * 1024, HumanReadableBytes.parse("1" + unit), unit);
    }
    for (final String unit : new String[]{"ti", "TI", "tib", "TiB", "TIB"}) {
      Assertions.assertEquals(1024L * 1024 * 1024 * 1024, HumanReadableBytes.parse("1" + unit), unit);
    }
    for (final String unit : new String[]{"pi", "PI", "pib", "PiB", "PIB"}) {
      Assertions.assertEquals(1024L * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("1" + unit), unit);
    }
  }

  @Test
  public void testNegativeWhenAllowed()
  {
    final Function<String, Long> parseNegativeValue = v -> HumanReadableBytes.parse(v, true);

    Assertions.assertEquals(-2000, parseNegativeValue.apply("-2K"));
    Assertions.assertEquals(-2 * 1024 * 1024, parseNegativeValue.apply("-2 MiB"));
    Assertions.assertEquals(-12345, parseNegativeValue.apply("-12345"));
    Assertions.assertEquals(2000, parseNegativeValue.apply("2K"));

    // A single minus sign, directly before the number
    Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply("--2K"));
    Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply("- 2K"));
    Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply(" - 2 "));
    Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply("-"));

    // Messages show the input as given, including the minus sign
    Assertions.assertEquals(
        "Invalid format of number: - 256Di",
        Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply("- 256Di")).getMessage()
    );
    Assertions.assertEquals(
        "Invalid format of number: -256Di",
        Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply("-256Di")).getMessage()
    );
    Assertions.assertEquals(
        "Invalid format of number: --1K",
        Assertions.assertThrows(IAE.class, () -> parseNegativeValue.apply("--1K")).getMessage()
    );
  }

  @Test
  public void testSignedByteLimits()
  {
    final String minimum = Long.toString(Long.MIN_VALUE);
    Assertions.assertEquals(Long.MIN_VALUE, HumanReadableBytes.parse(minimum, true));
    Assertions.assertEquals(Long.MIN_VALUE, HumanReadableBytes.parse("-8192 PiB", true));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(minimum));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("-9223372036854775809", true));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("-8193 PiB", true));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("8192 PiB", true));
  }

  @Test
  public void testNegativeWhenNotAllowed()
  {
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("-2K"));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("-2K", false));
  }

  @Test
  public void testWithWhiteSpace()
  {
    Assertions.assertEquals(12345, HumanReadableBytes.parse(" 12345 "));
    Assertions.assertEquals(12345, HumanReadableBytes.parse("\t12345\t"));

    // Between the number and the unit
    Assertions.assertEquals(1024 * 1024, HumanReadableBytes.parse("1 MiB"));
    Assertions.assertEquals(1024L * 1024 * 1024, HumanReadableBytes.parse("1   GiB"));
    Assertions.assertEquals(10_000, HumanReadableBytes.parse("10 k"));
    Assertions.assertEquals(2 * 1024, HumanReadableBytes.parse(" 2 Ki "));
    Assertions.assertEquals(4_000_000_000L, HumanReadableBytes.parse("4 g"));

    // Within the number or the unit
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("1 0K"));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("1 M iB"));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("2 k i"));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("5 Mi B"));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(" MiB"));
  }

  @Test
  public void testK()
  {
    Assertions.assertEquals(1000, HumanReadableBytes.parse("1k"));
    Assertions.assertEquals(1000, HumanReadableBytes.parse("1K"));
  }

  @Test
  public void testM()
  {
    Assertions.assertEquals(1000_000, HumanReadableBytes.parse("1m"));
    Assertions.assertEquals(1000_000, HumanReadableBytes.parse("1M"));
  }

  @Test
  public void testG()
  {
    Assertions.assertEquals(1000_000_000, HumanReadableBytes.parse("1g"));
    Assertions.assertEquals(1000_000_000, HumanReadableBytes.parse("1G"));
  }

  @Test
  public void testT()
  {
    Assertions.assertEquals(1000_000_000_000L, HumanReadableBytes.parse("1t"));
    Assertions.assertEquals(1000_000_000_000L, HumanReadableBytes.parse("1T"));
  }

  @Test
  public void testKiB()
  {
    Assertions.assertEquals(1024, HumanReadableBytes.parse("1kib"));
    Assertions.assertEquals(9 * 1024, HumanReadableBytes.parse("9KiB"));
    Assertions.assertEquals(9 * 1024, HumanReadableBytes.parse("9Kib"));
    Assertions.assertEquals(9 * 1024, HumanReadableBytes.parse("9Ki"));
  }

  @Test
  public void testMiB()
  {
    Assertions.assertEquals(1024 * 1024, HumanReadableBytes.parse("1mib"));
    Assertions.assertEquals(9 * 1024 * 1024, HumanReadableBytes.parse("9MiB"));
    Assertions.assertEquals(9 * 1024 * 1024, HumanReadableBytes.parse("9Mib"));
    Assertions.assertEquals(9 * 1024 * 1024, HumanReadableBytes.parse("9Mi"));
  }

  @Test
  public void testGiB()
  {
    Assertions.assertEquals(1024 * 1024 * 1024, HumanReadableBytes.parse("1gib"));
    Assertions.assertEquals(1024 * 1024 * 1024, HumanReadableBytes.parse("1GiB"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024, HumanReadableBytes.parse("9Gib"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024, HumanReadableBytes.parse("9Gi"));
  }

  @Test
  public void testTiB()
  {
    Assertions.assertEquals(1024L * 1024 * 1024 * 1024, HumanReadableBytes.parse("1tib"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("9TiB"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("9Tib"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("9Ti"));
  }

  @Test
  public void testPiB()
  {
    Assertions.assertEquals(1024L * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("1pib"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("9PiB"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("9Pib"));
    Assertions.assertEquals(9L * 1024 * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("9Pi"));
  }

  @Test
  public void testDefault()
  {
    Assertions.assertEquals(-123, HumanReadableBytes.parse(" ", -123));
    Assertions.assertEquals(-456, HumanReadableBytes.parse(null, -456));
    Assertions.assertEquals(-789, HumanReadableBytes.parse("\t", -789));
  }

  @Test
  public void testNull()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(null));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testEmpty()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(""));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testWhitespace()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("   "));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testNegative()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("-1"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormatOneChar()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("b"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormatOneCharK8s()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("i"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormatOneChar2()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("B"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @ParameterizedTest
  @ValueSource(strings = {"12i", "12iB", "123IB", "1024Ib"})
  public void testBinarySuffixRequiresUnit(String input)
  {
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(input));
    Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("-" + input, true));
  }

  @Test
  public void testInvalidFormatExtraSpace()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("1 b"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormat4()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("1b"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormatTiB()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("tib"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormatTi()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("ti"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }


  @Test
  public void testInvalidFormatGiB()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("gib"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidFormatPiB()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(" pib"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testInvalidCharacter()
  {
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("c"));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testExtraLargeNumber()
  {
    final String extraLarge = Long.MAX_VALUE + "1";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(extraLarge));
    Assertions.assertTrue(exception.getMessage().startsWith(INVALID_FORMAT_PREFIX));
  }

  @Test
  public void testOverflowK()
  {
    final String overflow = (Long.MAX_VALUE / 1000 + 1) + "k";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowM()
  {
    final String overflow = (Long.MAX_VALUE / 1000_000 + 1) + "m";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowG()
  {
    final String overflow = (Long.MAX_VALUE / 1000_000_000L + 1) + "g";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowT()
  {
    final String overflow = (Long.MAX_VALUE / 1000_000_000_000L + 1) + "t";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowP()
  {
    final String overflow = (Long.MAX_VALUE / 1_000_000_000_000_000L + 1) + "p";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowKiB()
  {
    final String overflow = (Long.MAX_VALUE / 1024 + 1) + "KiB";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowMiB()
  {
    final String overflow = (Long.MAX_VALUE / (1024 * 1024) + 1) + "MiB";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowGiB()
  {
    final String overflow = (Long.MAX_VALUE / (1024L * 1024 * 1024) + 1) + "GiB";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowTiB()
  {
    final String overflow = (Long.MAX_VALUE / (1024L * 1024 * 1024 * 1024) + 1) + "TiB";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  @Test
  public void testOverflowPiB()
  {
    final String overflow = (Long.MAX_VALUE / (1024L * 1024 * 1024 * 1024 * 1024) + 1) + "PiB";
    final IAE exception = Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse(overflow));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  /**
   * The overflow tests above all use the smallest multiplier that overflows, which wraps around to a negative value.
   * A large enough multiplier overflows to a positive value instead, which used to slip through the overflow check
   * and return a silently wrong result. 20000000000000000 multiplied by any unit base is well beyond Long.MAX_VALUE
   * (e.g. 20000000000000000 * 1000 = 2e19), so every suffix must report an overflow.
   */
  @ParameterizedTest
  @ValueSource(strings = {"k", "m", "g", "t", "p", "KiB", "MiB", "GiB", "TiB", "PiB"})
  public void testOverflowPositiveWrap(String suffix)
  {
    final IAE exception =
        Assertions.assertThrows(IAE.class, () -> HumanReadableBytes.parse("20000000000000000" + suffix));
    Assertions.assertTrue(exception.getMessage().startsWith(OVERFLOW_PREFIX));
  }

  /**
   * Zero with a unit suffix multiplies to 0 and must not be rejected. The previous "value < base" overflow check
   * treated 0 as an overflow and threw; after the fix it correctly returns 0.
   */
  @ParameterizedTest
  @ValueSource(strings = {"0k", "0m", "0g", "0t", "0p", "0KiB", "0MiB", "0GiB", "0TiB", "0PiB"})
  public void testZeroWithUnit(String input)
  {
    Assertions.assertEquals(0L, HumanReadableBytes.parse(input));
  }

  @Test
  public void testOverflowNegative()
  {
    // 18014398509481985 * 1024 is 2^64 + 1024, which wraps around to 1024 without an overflow check
    final IAE exception = Assertions.assertThrows(
        IAE.class,
        () -> HumanReadableBytes.parse("-18014398509481985KiB", true)
    );
    Assertions.assertEquals("Number overflow: -18014398509481985KiB", exception.getMessage());
  }

  @Test
  public void testLargestValueWithoutOverflow()
  {
    // 8192PiB overflows, see testOverflowPiB
    Assertions.assertEquals(8191L * 1024 * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("8191PiB"));
    Assertions.assertEquals(-8191L * 1024 * 1024 * 1024 * 1024 * 1024, HumanReadableBytes.parse("-8191PiB", true));
  }

  @Test
  public void testJSON() throws JsonProcessingException
  {
    ObjectMapper mapper = new ObjectMapper();
    HumanReadableBytes bytes = new HumanReadableBytes("5m");
    String serialized = mapper.writeValueAsString(bytes);
    HumanReadableBytes deserialized = mapper.readValue(serialized, HumanReadableBytes.class);
    Assertions.assertEquals(bytes, deserialized);
  }

  @Test
  public void testGetIntLowerBound()
  {
    Assertions.assertEquals(Integer.MIN_VALUE, HumanReadableBytes.valueOf(Integer.MIN_VALUE).getBytesInInt());
    final HumanReadableBytes tooSmall = HumanReadableBytes.valueOf((long) Integer.MIN_VALUE - 1);
    Assertions.assertThrows(ISE.class, tooSmall::getBytesInInt);
    Assertions.assertThrows(ISE.class, HumanReadableBytes.valueOf(Long.MIN_VALUE)::getBytesInInt);
  }

  @Test
  public void testGetInt()
  {
    final HumanReadableBytes bytes = new HumanReadableBytes("2GiB");
    final ISE exception = Assertions.assertThrows(ISE.class, bytes::getBytesInInt);
    Assertions.assertTrue(
        exception.getMessage().contains("Number [2147483648] exceeds range of Integer.MAX_VALUE")
    );
  }

  static class TestBytesRange
  {
    @HumanReadableBytesRange(min = 0, max = 5)
    HumanReadableBytes bytes;

    public TestBytesRange(HumanReadableBytes bytes)
    {
      this.bytes = bytes;
    }
  }

  @Test
  public void testBytesRange()
  {
    String message = validate(new TestBytesRange(HumanReadableBytes.valueOf(-1)));
    Assertions.assertEquals("value must be in the range of [0, 5]", message);

    message = validate(new TestBytesRange(HumanReadableBytes.valueOf(0)));
    Assertions.assertNull(message);

    message = validate(new TestBytesRange(HumanReadableBytes.valueOf(5)));
    Assertions.assertNull(message);

    message = validate(new TestBytesRange(HumanReadableBytes.valueOf(6)));
    Assertions.assertEquals("value must be in the range of [0, 5]", message);
  }

  @Test
  public void testFormatInBinaryByte()
  {
    Assertions.assertEquals("-8.00 EiB", HumanReadableBytes.format(Long.MIN_VALUE, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("-8.000 EiB", HumanReadableBytes.format(Long.MIN_VALUE, 3, HumanReadableBytes.UnitSystem.BINARY_BYTE));

    Assertions.assertEquals("-2.00 GiB", HumanReadableBytes.format(Integer.MIN_VALUE, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("-32.00 KiB", HumanReadableBytes.format(Short.MIN_VALUE, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));

    Assertions.assertEquals("-128 B", HumanReadableBytes.format(Byte.MIN_VALUE, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("-1 B", HumanReadableBytes.format(-1, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("0 B", HumanReadableBytes.format(0, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1 B", HumanReadableBytes.format(1, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));

    Assertions.assertEquals("1.00 KiB", HumanReadableBytes.format(1024L, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.00 MiB", HumanReadableBytes.format(1024L * 1024, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.00 GiB", HumanReadableBytes.format(1024L * 1024 * 1024, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.00 TiB", HumanReadableBytes.format(1024L * 1024 * 1024 * 1024, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.00 PiB", HumanReadableBytes.format(1024L * 1024 * 1024 * 1024 * 1024, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("8.00 EiB", HumanReadableBytes.format(Long.MAX_VALUE, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
  }

  @Test
  public void testPrecisionInBinaryFormat()
  {
    Assertions.assertEquals("1 KiB", HumanReadableBytes.format(1500, 0, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.5 KiB", HumanReadableBytes.format(1500, 1, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.46 KiB", HumanReadableBytes.format(1500, 2, HumanReadableBytes.UnitSystem.BINARY_BYTE));
    Assertions.assertEquals("1.465 KiB", HumanReadableBytes.format(1500, 3, HumanReadableBytes.UnitSystem.BINARY_BYTE));
  }

  @Test
  public void testPrecisionInDecimalFormat()
  {
    Assertions.assertEquals("1 KB", HumanReadableBytes.format(1456, 0, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.5 KB", HumanReadableBytes.format(1456, 1, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.46 KB", HumanReadableBytes.format(1456, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.456 KB", HumanReadableBytes.format(1456, 3, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
  }

  @Test
  public void testFormatInDecimalByte()
  {
    Assertions.assertEquals("1 B", HumanReadableBytes.format(1, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.00 KB", HumanReadableBytes.format(1000L, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.00 MB", HumanReadableBytes.format(1000L * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.00 GB", HumanReadableBytes.format(1000L * 1000 * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.00 TB", HumanReadableBytes.format(1000L * 1000 * 1000 * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("1.00 PB", HumanReadableBytes.format(1000L * 1000 * 1000 * 1000 * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("9.22 EB", HumanReadableBytes.format(Long.MAX_VALUE, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));

    Assertions.assertEquals("100.00 KB", HumanReadableBytes.format(99999, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("99.999 KB", HumanReadableBytes.format(99999, 3, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));

    Assertions.assertEquals("999.9 PB", HumanReadableBytes.format(999_949_999_999_999_999L, 1, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("999.95 PB", HumanReadableBytes.format(999_949_999_999_999_999L, 2, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
    Assertions.assertEquals("999.949 PB", HumanReadableBytes.format(999_949_999_999_999_999L, 3, HumanReadableBytes.UnitSystem.DECIMAL_BYTE));
  }

  @Test
  public void testFormatInDecimal()
  {
    Assertions.assertEquals("1", HumanReadableBytes.format(1, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("999", HumanReadableBytes.format(999, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("-999", HumanReadableBytes.format(-999, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("-1.00 K", HumanReadableBytes.format(-1000, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("1.00 K", HumanReadableBytes.format(1000L, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("1.00 M", HumanReadableBytes.format(1000L * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("1.00 G", HumanReadableBytes.format(1000L * 1000 * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("1.00 T", HumanReadableBytes.format(1000L * 1000 * 1000 * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("1.00 P", HumanReadableBytes.format(1000L * 1000 * 1000 * 1000 * 1000, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("-9.22 E", HumanReadableBytes.format(Long.MIN_VALUE, 2, HumanReadableBytes.UnitSystem.DECIMAL));
    Assertions.assertEquals("9.22 E", HumanReadableBytes.format(Long.MAX_VALUE, 2, HumanReadableBytes.UnitSystem.DECIMAL));
  }

  @Test
  public void testInvalidPrecisionArgumentLowerBound()
  {
    final IAE exception = Assertions.assertThrows(
        IAE.class,
        () -> HumanReadableBytes.format(1, -1, HumanReadableBytes.UnitSystem.DECIMAL)
    );
    Assertions.assertTrue(exception.getMessage().contains("precision [-1] must be in the range of [0,3]"));
  }

  @Test
  public void testInvalidPrecisionArgumentUpperBound()
  {
    Assertions.assertEquals("1", HumanReadableBytes.format(1, 3, HumanReadableBytes.UnitSystem.DECIMAL));
    final IAE exception = Assertions.assertThrows(
        IAE.class,
        () -> HumanReadableBytes.format(1, 4, HumanReadableBytes.UnitSystem.DECIMAL)
    );
    Assertions.assertTrue(exception.getMessage().contains("precision [4] must be in the range of [0,3]"));
  }

  private static <T> String validate(T obj)
  {
    try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
      final Validator validator = factory.getValidator();

      final Set<ConstraintViolation<T>> set = validator.validate(obj, Default.class);
      return CollectionUtils.isNullOrEmpty(set) ? null : set.stream().findFirst().get().getMessage();
    }
  }
}
