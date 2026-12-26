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

package org.apache.druid.data.input.parquet.simple;

import org.apache.druid.java.util.common.StringUtils;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.function.Consumer;

public class ParquetGroupConverterTest
{
  @ParameterizedTest
  @CsvSource({"MILLIS, 1234567", "MICROS, 1234", "NANOS, 1234567"})
  public void testTimestampConversionPreservesUnitsAndLocalTimeBehavior(
      final LogicalTypeAnnotation.TimeUnit unit,
      final long expected
  )
  {
    for (final boolean adjustedToUtc : new boolean[]{false, true}) {
      final PrimitiveType type = Types.optional(PrimitiveTypeName.INT64)
                                      .as(LogicalTypeAnnotation.timestampType(adjustedToUtc, unit)).named("v");
      Assertions.assertEquals(expected, convert(type, group -> group.append("v", 1234567L), false));
    }
  }

  @ParameterizedTest
  @EnumSource(LogicalTypeAnnotation.TimeUnit.class)
  public void testTimeConversionPreservesUnits(final LogicalTypeAnnotation.TimeUnit unit)
  {
    final PrimitiveTypeName physicalType = unit == LogicalTypeAnnotation.TimeUnit.MILLIS
                                           ? PrimitiveTypeName.INT32 : PrimitiveTypeName.INT64;
    final PrimitiveType type = Types.optional(physicalType).as(LogicalTypeAnnotation.timeType(true, unit)).named("v");
    if (physicalType == PrimitiveTypeName.INT32) {
      Assertions.assertEquals(1234567, convert(type, group -> group.append("v", 1234567), false));
    } else {
      Assertions.assertEquals(1234567L, convert(type, group -> group.append("v", 1234567L), false));
    }
  }

  @Test
  public void testDateConversion()
  {
    final PrimitiveType type = Types.optional(PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.dateType()).named("v");
    Assertions.assertEquals(86400000L, convert(type, group -> group.append("v", 1), false));
  }

  @Test
  public void testUnsignedIntegersPreserveValues()
  {
    final PrimitiveType int32 = Types.optional(PrimitiveTypeName.INT32)
                                     .as(LogicalTypeAnnotation.intType(32, false)).named("v");
    Assertions.assertEquals(4294967295L, convert(int32, group -> group.append("v", -1), false));
    final PrimitiveType int64 = Types.optional(PrimitiveTypeName.INT64)
                                     .as(LogicalTypeAnnotation.intType(64, false)).named("v");
    Assertions.assertEquals(-1L, convert(int64, group -> group.append("v", -1L), false));
  }

  @Test
  public void testDecimalConversionAcrossPhysicalTypes()
  {
    final PrimitiveType int32 = Types.optional(PrimitiveTypeName.INT32)
                                     .as(LogicalTypeAnnotation.decimalType(2, 9)).named("v");
    Assertions.assertEquals(new BigDecimal("12.34"), convert(int32, group -> group.append("v", 1234), false));
    final PrimitiveType int64 = Types.optional(PrimitiveTypeName.INT64)
                                     .as(LogicalTypeAnnotation.decimalType(2, 18)).named("v");
    Assertions.assertEquals(new BigDecimal("12.34"), convert(int64, group -> group.append("v", 1234L), false));
    final PrimitiveType binary = Types.optional(PrimitiveTypeName.BINARY)
                                      .as(LogicalTypeAnnotation.decimalType(2, 20)).named("v");
    Assertions.assertEquals(
        new BigDecimal("12.34"),
        convert(binary, group -> group.append("v", Binary.fromConstantByteArray(BigInteger.valueOf(1234).toByteArray())), false)
    );
  }

  @Test
  public void testStringLikeAnnotations()
  {
    for (final LogicalTypeAnnotation annotation : new LogicalTypeAnnotation[]{
        LogicalTypeAnnotation.stringType(), LogicalTypeAnnotation.enumType(), LogicalTypeAnnotation.jsonType()
    }) {
      final PrimitiveType type = Types.optional(PrimitiveTypeName.BINARY).as(annotation).named("v");
      Assertions.assertEquals("value", convert(type, group -> group.append("v", Binary.fromString("value")), false));
    }
  }

  @Test
  public void testBsonRemainsUnsupported()
  {
    final PrimitiveType type = Types.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.bsonType()).named("v");
    for (final boolean binaryAsString : new boolean[]{false, true}) {
      Assertions.assertNull(convert(type, group -> group.append("v", Binary.fromString("{}")), binaryAsString));
    }
  }

  @Test
  public void testUnmappedAnnotationRetainsBinaryFallback()
  {
    final PrimitiveType type = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16)
                                    .as(LogicalTypeAnnotation.uuidType()).named("v");
    final byte[] value = StringUtils.toUtf8("abcdefghijklmnop");
    Assertions.assertArrayEquals(
        value,
        (byte[]) convert(type, group -> group.append("v", Binary.fromConstantByteArray(value)), false)
    );
    Assertions.assertEquals(
        "abcdefghijklmnop",
        convert(type, group -> group.append("v", Binary.fromConstantByteArray(value)), true)
    );
  }

  private static Object convert(final PrimitiveType type, final Consumer<Group> populate, final boolean binaryAsString)
  {
    final Group group = new SimpleGroup(new MessageType("row", type));
    populate.accept(group);
    return new ParquetGroupConverter(binaryAsString, false).convertField(group, "v");
  }
}
