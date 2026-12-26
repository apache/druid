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

import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.LogicalTypeAnnotationVisitor;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.joda.time.Duration;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.IntBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public class ParquetGroupConverter
{
  private static final int JULIAN_EPOCH_OFFSET_DAYS = 2_440_588;
  private static final long MILLIS_IN_DAY = TimeUnit.DAYS.toMillis(1);
  private static final long NANOS_PER_MILLISECOND = TimeUnit.MILLISECONDS.toNanos(1);

  /**
   * https://github.com/apache/drill/blob/2ab46a9411a52f12a0f9acb1144a318059439bc4/exec/java-exec/src/main/java/org/apache/drill/exec/store/parquet/ParquetReaderUtility.java#L89
   */
  public static final long CORRECT_CORRUPT_DATE_SHIFT = 2 * JULIAN_EPOCH_OFFSET_DAYS;

  private static final LogicalTypeAnnotationVisitor<PrimitiveFieldConverter> LOGICAL_TYPE_CONVERTER_VISITOR =
      new LogicalTypeConverterVisitor();

  private final boolean binaryAsString;
  private final boolean convertCorruptDates;

  public ParquetGroupConverter(boolean binaryAsString, boolean convertCorruptDates)
  {
    this.binaryAsString = binaryAsString;
    this.convertCorruptDates = convertCorruptDates;
  }

  /**
   * Recursively converts a group into native Java Map
   *
   * @param g the group
   * @return the native Java object
   */
  public Object convertGroup(Group g)
  {
    Map<String, Object> retVal = new LinkedHashMap<>();

    for (Type field : g.getType().getFields()) {
      final String fieldName = field.getName();
      retVal.put(fieldName, convertField(g, fieldName));
    }

    return retVal;
  }

  Object unwrapListElement(Object o)
  {
    if (o instanceof Group) {
      Group g = (Group) o;
      return convertListElement(g);
    }
    return o;
  }

  /**
   * Convert a parquet group field as though it were a map. Logical types of 'list' and 'map' will be transformed
   * into java lists and maps respectively ({@link ParquetGroupConverter#convertLogicalList} and
   * {@link ParquetGroupConverter#convertLogicalMap}), repeated fields will also be translated to lists, and
   * primitive types will be extracted into an ingestion friendly state (e.g. 'int' and 'long'). Finally,
   * if a field is not present, this method will return null.
   */
  @Nullable
  Object convertField(Group g, String fieldName)
  {
    if (!g.getType().containsField(fieldName)) {
      return null;
    }

    final int fieldIndex = g.getType().getFieldIndex(fieldName);

    if (g.getFieldRepetitionCount(fieldIndex) <= 0) {
      return null;
    }

    Type fieldType = g.getType().getFields().get(fieldIndex);

    // primitive field
    if (fieldType.isPrimitive()) {
      // primitive list
      if (fieldType.getRepetition().equals(Type.Repetition.REPEATED)) {
        int repeated = g.getFieldRepetitionCount(fieldIndex);
        List<Object> vals = new ArrayList<>();
        for (int i = 0; i < repeated; i++) {
          vals.add(convertPrimitiveField(g, fieldIndex, i));
        }
        return vals;
      }
      return convertPrimitiveField(g, fieldIndex);
    } else {
      if (fieldType.isRepetition(Type.Repetition.REPEATED)) {
        return convertRepeatedFieldToList(g, fieldIndex);
      }

      if (isLogicalMapType(fieldType)) {
        return convertLogicalMap(g.getGroup(fieldIndex, 0));
      }

      if (isLogicalListType(fieldType)) {
        return convertLogicalList(g.getGroup(fieldIndex, 0));
      }

      // not a list, but not a primitive, return the nested group type
      return g.getGroup(fieldIndex, 0);
    }
  }

  /**
   * convert a repeated field into a list of primitives or groups
   */
  private List<Object> convertRepeatedFieldToList(Group g, int fieldIndex)
  {

    Type t = g.getType().getFields().get(fieldIndex);
    assert t.getRepetition().equals(Type.Repetition.REPEATED);
    int repeated = g.getFieldRepetitionCount(fieldIndex);
    List<Object> vals = new ArrayList<>();
    for (int i = 0; i < repeated; i++) {
      if (t.isPrimitive()) {
        vals.add(convertPrimitiveField(g, fieldIndex, i));
      } else {
        vals.add(g.getGroup(fieldIndex, i));
      }
    }
    return vals;
  }

  /**
   * check if a parquet type is a valid 'list' type
   */
  private static boolean isLogicalListType(Type listType)
  {
    return !listType.isPrimitive() &&
           listType.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation &&
           listType.asGroupType().getFieldCount() == 1 &&
           listType.asGroupType().getFields().get(0).isRepetition(Type.Repetition.REPEATED);
  }

  /**
   * convert a parquet 'list' logical type {@link Group} to a java list of primitives or groups
   */
  private List<Object> convertLogicalList(Group g)
  {
    /*
      // List<Integer> (nullable list, non-null elements)
      optional group my_list (LIST) {
        repeated int32 element;
      }

      // List<Tuple<String, Integer>> (nullable list, non-null elements)
      optional group my_list (LIST) {
        repeated group element {
          required binary str (UTF8);
          required int32 num;
        };
      }

      // List<OneTuple<String>> (nullable list, non-null elements)
      optional group my_list (LIST) {
        repeated group array {
          required binary str (UTF8);
        };
      }

      // List<OneTuple<String>> (nullable list, non-null elements)
      optional group my_list (LIST) {
        repeated group my_list_tuple {
          required binary str (UTF8);
        };
      }

      // List<Tuple<Long, Long>> (nullable list; nullable object elements; nullable fields)
      optional group my_list (LIST) {
        repeated group list {
          optional group element {
            optional int64 b1;
            optional int64 b2;
          }
        }
      }
     */
    assert isLogicalListType(g.getType());
    int repeated = g.getFieldRepetitionCount(0);
    boolean isListItemPrimitive = g.getType().getFields().get(0).isPrimitive();
    List<Object> vals = new ArrayList<>();

    for (int i = 0; i < repeated; i++) {
      if (isListItemPrimitive) {
        vals.add(convertPrimitiveField(g, 0, i));
      } else {
        Group listItem = g.getGroup(0, i);
        vals.add(convertListElement(listItem));
      }
    }
    return vals;
  }

  private Object convertListElement(Group listItem)
  {
    if (
        listItem.getType().isRepetition(Type.Repetition.REPEATED) &&
        listItem.getType().getFieldCount() == 1 &&
        !listItem.getType().isPrimitive() &&
        listItem.getType().getFields().get(0).isPrimitive()
    ) {
      // nullable primitive list elements can have a repeating wrapper element, peel it off
      return convertPrimitiveField(listItem, 0);
    } else if (
        listItem.getType().isRepetition(Type.Repetition.REPEATED) &&
        listItem.getType().getFieldCount() == 1 &&
        listItem.getFieldRepetitionCount(0) == 1 &&
        listItem.getType().getName().equalsIgnoreCase("list") &&
        listItem.getType().getFieldName(0).equalsIgnoreCase("element") &&
        listItem.getGroup(0, 0).getType().isRepetition(Type.Repetition.OPTIONAL)
    ) {
      // nullable list elements can be represented as a repeated wrapping an optional
      return listItem.getGroup(0, 0);
    } else {
      // else just pass it through
      return listItem;
    }
  }

  /**
   * check if a parquet type is a valid 'map' type
   */
  private static boolean isLogicalMapType(Type groupType)
  {
    final LogicalTypeAnnotation logicalType = groupType.getLogicalTypeAnnotation();
    if (groupType.isPrimitive() || groupType.isRepetition(Type.Repetition.REPEATED)) {
      return false;
    }
    if (logicalType instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation ||
        logicalType instanceof LogicalTypeAnnotation.MapKeyValueTypeAnnotation) {
      GroupType myMapType = groupType.asGroupType();
      if (myMapType.getFieldCount() != 1 || myMapType.getFields().get(0).isPrimitive()) {
        return false;
      }
      GroupType mapItemType = myMapType.getFields().get(0).asGroupType();
      return mapItemType.isRepetition(Type.Repetition.REPEATED) &&
             mapItemType.getFieldCount() == 2 &&
             mapItemType.getFields().get(0).getName().equalsIgnoreCase("key") &&
             mapItemType.getFields().get(0).isPrimitive() &&
             mapItemType.getFields().get(1).getName().equalsIgnoreCase("value");
    }
    return false;
  }

  /**
   * Convert a parquet 'map' logical type {@link Group} to a java map of string keys to groups/lists/primitive values
   */
  private Map<String, Object> convertLogicalMap(Group g)
  {
    /*
      // Map<String, Integer> (nullable map, non-null values)
      optional group my_map (MAP) {
        repeated group map {
          required binary str (UTF8);
          required int32 num;
        }
      }

      // Map<String, Integer> (nullable map, nullable values)
      optional group my_map (MAP_KEY_VALUE) {(
        repeated group map {
          required binary key (UTF8);
          optional int32 value;
        }
      }
     */
    assert isLogicalMapType(g.getType());
    int mapEntries = g.getFieldRepetitionCount(0);
    Map<String, Object> converted = new HashMap<>();
    for (int i = 0; i < mapEntries; i++) {
      Group mapEntry = g.getGroup(0, i);
      String key = convertPrimitiveField(mapEntry, 0).toString();
      Object value = convertField(mapEntry, "value");
      converted.put(key, value);
    }
    return converted;
  }

  /**
   * Convert a primitive group field to an "ingestion friendly" java object
   *
   * @return "ingestion ready" java object, or null
   */
  @Nullable
  private Object convertPrimitiveField(Group g, int fieldIndex)
  {
    final PrimitiveType pt = (PrimitiveType) g.getType().getFields().get(fieldIndex);
    if (pt.isRepetition(Type.Repetition.REPEATED) && g.getFieldRepetitionCount(fieldIndex) > 1) {
      List<Object> vals = new ArrayList<>();
      for (int i = 0; i < g.getFieldRepetitionCount(fieldIndex); i++) {
        vals.add(convertPrimitiveField(g, fieldIndex, i));
      }
      return vals;
    }
    return convertPrimitiveField(g, fieldIndex, 0);
  }

  /**
   * Convert a primitive group field to a "ingestion friendly" java object
   *
   * @return "ingestion ready" java object, or null
   */
  @Nullable
  private Object convertPrimitiveField(final Group g, final int fieldIndex, final int index)
  {
    final LogicalTypeAnnotation logicalType = g.getType().getType(fieldIndex).getLogicalTypeAnnotation();
    try {
      final PrimitiveFieldConverter converter = logicalType == null
                                                ? ParquetGroupConverter::convertRawPrimitiveField
                                                : logicalType.accept(LOGICAL_TYPE_CONVERTER_VISITOR)
                                                             .orElse(ParquetGroupConverter::convertRawPrimitiveField);
      return converter.convert(this, g, fieldIndex, index);
    }
    catch (Exception ex) {
      return null;
    }
  }

  // Preserve primitive fallback for annotations without a legacy mapping, including nanosecond times and UUIDs.
  @Nullable
  private Object convertRawPrimitiveField(final Group g, final int fieldIndex, final int index)
  {
    final PrimitiveType pt = g.getType().getType(fieldIndex).asPrimitiveType();
    switch (pt.getPrimitiveTypeName()) {
      case BOOLEAN:
        return g.getBoolean(fieldIndex, index);
      case INT32:
        return g.getInteger(fieldIndex, index);
      case INT64:
        return g.getLong(fieldIndex, index);
      case FLOAT:
        return g.getFloat(fieldIndex, index);
      case DOUBLE:
        return g.getDouble(fieldIndex, index);
      case INT96:
        final Binary tsBin = g.getInt96(fieldIndex, index);
        return convertInt96BinaryToTimestamp(tsBin);
      case FIXED_LEN_BYTE_ARRAY:
      case BINARY:
        final Binary bin = g.getBinary(fieldIndex, index);
        final byte[] bytes = bin.getBytes();
        if (binaryAsString) {
          return StringUtils.fromUtf8(bytes);
        } else {
          return bytes;
        }
      default:
        throw new RE("Unknown primitive conversion: %s", pt.getPrimitiveTypeName());
    }
  }

  @FunctionalInterface
  private interface PrimitiveFieldConverter
  {
    @Nullable
    Object convert(ParquetGroupConverter converter, Group group, int fieldIndex, int index);
  }

  /**
   * Returns converters so an empty result selects the primitive fallback, while a converter can intentionally
   * return null for an unsupported logical type. A shared visitor avoids constructing a visitor for each value.
   */
  private static final class LogicalTypeConverterVisitor implements LogicalTypeAnnotationVisitor<PrimitiveFieldConverter>
  {
    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.DateLogicalTypeAnnotation type)
    {
      return Optional.of(
          (converter, g, fieldIndex, index) -> converter.convertDateToMillis(g.getInteger(fieldIndex, index))
      );
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.TimeLogicalTypeAnnotation type)
    {
      return switch (type.getUnit()) {
        case MILLIS -> Optional.of((converter, g, fieldIndex, index) -> g.getInteger(fieldIndex, index));
        case MICROS -> Optional.of((converter, g, fieldIndex, index) -> g.getLong(fieldIndex, index));
        default -> Optional.empty();
      };
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.TimestampLogicalTypeAnnotation type)
    {
      return switch (type.getUnit()) {
        case MILLIS -> Optional.of((converter, g, fieldIndex, index) -> g.getLong(fieldIndex, index));
        case MICROS -> Optional.of(
            (converter, g, fieldIndex, index) -> TimeUnit.MILLISECONDS.convert(
                g.getLong(fieldIndex, index),
                TimeUnit.MICROSECONDS
            )
        );
        default -> Optional.empty();
      };
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.IntervalLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> {
        // INTERVAL stores independent month, day, and millisecond counts as three little-endian integers.
        final Binary intervalVal = g.getBinary(fieldIndex, index);
        final IntBuffer intBuf = intervalVal.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN).asIntBuffer();
        final int months = intBuf.get(0);
        final int days = intBuf.get(1);
        final int millis = intBuf.get(2);
        final StringBuilder periodBuilder = new StringBuilder("P");
        if (months > 0) {
          periodBuilder.append(months).append("M");
        }
        if (days > 0) {
          periodBuilder.append(days).append("D");
        }
        if (periodBuilder.length() > 1) {
          return Period.parse(periodBuilder.toString()).toStandardDuration().plus(millis);
        } else {
          return new Duration(millis);
        }
      });
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.IntLogicalTypeAnnotation type)
    {
      if (type.getBitWidth() == 64) {
        return Optional.of((converter, g, fieldIndex, index) -> g.getLong(fieldIndex, index));
      } else if (type.getBitWidth() == 32 && !type.isSigned()) {
        return Optional.of((converter, g, fieldIndex, index) -> Integer.toUnsignedLong(g.getInteger(fieldIndex, index)));
      } else {
        return Optional.of((converter, g, fieldIndex, index) -> g.getInteger(fieldIndex, index));
      }
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.DecimalLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> {
        final PrimitiveType pt = g.getType().getType(fieldIndex).asPrimitiveType();
        final int precision = type.getPrecision();
        final int scale = type.getScale();
        return switch (pt.getPrimitiveTypeName()) {
          case INT32 -> new BigDecimal(g.getInteger(fieldIndex, index)).movePointLeft(scale);
          case INT64 -> new BigDecimal(g.getLong(fieldIndex, index)).movePointLeft(scale);
          case FIXED_LEN_BYTE_ARRAY, BINARY -> convertBinaryToDecimal(g.getBinary(fieldIndex, index), precision, scale);
          default -> throw new RE("Unknown 'DECIMAL' type supplied to primitive conversion: %s", pt.getPrimitiveTypeName());
        };
      });
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.StringLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> g.getString(fieldIndex, index));
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.EnumLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> g.getString(fieldIndex, index));
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.JsonLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> g.getString(fieldIndex, index));
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.BsonLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> null);
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.ListLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> null);
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.MapLogicalTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> null);
    }

    @Override
    public Optional<PrimitiveFieldConverter> visit(final LogicalTypeAnnotation.MapKeyValueTypeAnnotation type)
    {
      return Optional.of((converter, g, fieldIndex, index) -> null);
    }
  }

  private long convertDateToMillis(int value)
  {
    if (convertCorruptDates) {
      value -= CORRECT_CORRUPT_DATE_SHIFT;
    }
    return value * MILLIS_IN_DAY;
  }

  /**
   * convert deprecated parquet int96 nanosecond timestamp to a long, based on
   * https://github.com/prestodb/presto/blob/master/presto-parquet/src/main/java/com/facebook/presto/parquet/ParquetTimestampUtils.java#L44
   */
  private static long convertInt96BinaryToTimestamp(Binary value)
  {
    // based on prestodb parquet int96 timestamp conversion
    byte[] bytes = value.getBytes();

    // little endian encoding - need to invert byte order
    long timeOfDayNanos =
        Longs.fromBytes(bytes[7], bytes[6], bytes[5], bytes[4], bytes[3], bytes[2], bytes[1], bytes[0]);
    int julianDay = Ints.fromBytes(bytes[11], bytes[10], bytes[9], bytes[8]);

    long ts = ((julianDay - JULIAN_EPOCH_OFFSET_DAYS) * MILLIS_IN_DAY) + (timeOfDayNanos / NANOS_PER_MILLISECOND);
    return ts;
  }

  /**
   * convert parquet binary decimal to BigDecimal, lifted from
   * https://github.com/apache/parquet-mr/blob/master/parquet-pig/src/main/java/org/apache/parquet/pig/convert/DecimalUtils.java#L38
   */
  private static BigDecimal convertBinaryToDecimal(Binary value, int precision, int scale)
  {
    // based on parquet-mr pig conversion which is based on spark conversion... yo dawg?
    if (precision <= 18) {
      ByteBuffer buffer = value.toByteBuffer();
      byte[] bytes = buffer.array();
      int start = buffer.arrayOffset() + buffer.position();
      int end = buffer.arrayOffset() + buffer.limit();
      long unscaled = 0L;
      int i = start;
      while (i < end) {
        unscaled = (unscaled << 8 | bytes[i] & 0xff);
        i++;
      }
      int bits = 8 * (end - start);
      long unscaledNew = (unscaled << (64 - bits)) >> (64 - bits);
      if (unscaledNew <= -Math.pow(10, 18) || unscaledNew >= Math.pow(10, 18)) {
        return new BigDecimal(unscaledNew);
      } else {
        return BigDecimal.valueOf(unscaledNew / Math.pow(10, scale));
      }
    } else {
      return new BigDecimal(new BigInteger(value.getBytes()), scale);
    }
  }
}
