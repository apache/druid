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

package org.apache.druid.msq.input.external;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.RowAdapter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.TypeStrategy;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.serde.ComplexMetrics;

import javax.annotation.Nullable;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * Reads the columns of external data that are declared with the type of complex metric, such as
 * {@code COMPLEX<HLLSketch>}.
 * <p>
 * The declared type says what the external data contains, so the values must be serialized values of that type, either
 * binary or base64 strings. They are decoded with the {@link TypeStrategy} of the type, like
 * {@code DECODE_BASE64_COMPLEX} does.
 */
class ComplexMetricRowAdapter implements RowAdapter<InputRow>
{
  private final RowAdapter<InputRow> delegate;
  private final RowSignature signature;

  ComplexMetricRowAdapter(final RowAdapter<InputRow> delegate, final RowSignature signature)
  {
    this.delegate = delegate;
    this.signature = signature;
  }

  /**
   * Whether values of this type are read by this class. Complex types that can be dimensions, such as
   * {@code COMPLEX<json>}, are not.
   */
  static boolean isComplexMetric(@Nullable final ColumnType type)
  {
    return type != null
           && type.is(ValueType.COMPLEX)
           && type.getComplexTypeName() != null
           && !DimensionHandlerUtils.DIMENSION_HANDLER_PROVIDERS.containsKey(type.getComplexTypeName())
           && ComplexMetrics.getSerdeForType(type.getComplexTypeName()) != null;
  }

  @Override
  public ToLongFunction<InputRow> timestampFunction()
  {
    return delegate.timestampFunction();
  }

  @Override
  public Function<InputRow, Object> columnFunction(final String columnName)
  {
    final ColumnType type = signature.getColumnType(columnName).orElse(null);
    if (!isComplexMetric(type)) {
      return delegate.columnFunction(columnName);
    }

    final TypeStrategy<?> typeStrategy =
        ComplexMetrics.getSerdeForType(type.getComplexTypeName()).getTypeStrategy();
    final Function<InputRow, Object> rawValueFunction = delegate.columnFunction(columnName);
    return row -> {
      try {
        return decode(rawValueFunction.apply(row), typeStrategy);
      }
      catch (RuntimeException e) {
        throw new ParseException(
            null,
            e,
            "Error reading column[%s] as type of %s: %s",
            columnName,
            type,
            e.getMessage()
        );
      }
    };
  }

  @Nullable
  private static Object decode(@Nullable final Object value, final TypeStrategy<?> typeStrategy)
  {
    return switch (value) {
      case null -> null;
      case byte[] bytes -> typeStrategy.fromBytes(bytes);
      case String s -> typeStrategy.fromBytes(StringUtils.decodeBase64String(s));
      default -> throw new IAE(
          """
          Expected a serialized value, either binary or a base64 string, but got a value of class[%s]. \
          Declare a column of raw values with the type of these values, such as BIGINT""",
          value.getClass().getName()
      );
    };
  }
}
