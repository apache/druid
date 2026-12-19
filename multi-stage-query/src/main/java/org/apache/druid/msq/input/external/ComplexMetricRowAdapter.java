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
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.RowAdapter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.ObjectStrategy;
import org.apache.druid.segment.serde.ComplexMetricExtractor;
import org.apache.druid.segment.serde.ComplexMetricSerde;
import org.apache.druid.segment.serde.ComplexMetrics;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * Reads the columns of external data that are declared with the type of a complex metric, such as
 * {@code COMPLEX<HLLSketch>}.
 * <p>
 * Values are read with the {@link ComplexMetricExtractor} of the type, which is what native ingestion does with the
 * input of a metric. So external data gives the same metric values in MSQ and in native ingestion. What the input can be
 * depends on the extractor: those of most sketches decode binary and base64 strings, the one of {@code hyperUnique}
 * hashes raw values, and those of {@code approximateHistogram} and {@code variance} only accept numbers.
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

    final ComplexMetricSerde serde = ComplexMetrics.getSerdeForType(type.getComplexTypeName());
    final ComplexMetricExtractor<?> extractor = serde.getExtractor();
    final ObjectStrategy<?> objectStrategy = serde.getObjectStrategy();
    return row -> {
      try {
        return toMetricValue(extractor.extractValue(row, columnName), objectStrategy);
      }
      catch (RuntimeException e) {
        throw new ParseException(
            null,
            e,
            "Error reading column[%s] as type[%s]: %s",
            columnName,
            type,
            e.getMessage()
        );
      }
    };
  }

  /**
   * The extractors of aggregators that build sketches return the raw input. The declared type says that the input is a
   * sketch already, so it is decoded here.
   */
  @Nullable
  private static Object toMetricValue(@Nullable final Object value, final ObjectStrategy<?> objectStrategy)
  {
    if (value == null || objectStrategy.getClazz().isInstance(value)) {
      return value;
    }

    final byte[] bytes;
    if (value instanceof byte[]) {
      bytes = (byte[]) value;
    } else if (value instanceof String) {
      bytes = StringUtils.decodeBase64String((String) value);
    } else if (value instanceof Number) {
      // Some aggregators, such as tDigestSketch, also accept numbers. But this column is declared as a sketch, and a
      // number cannot be written as one.
      throw new IllegalArgumentException(
          "expected a sketch, but got a number. Declare a column of numbers with a numeric type, such as DOUBLE"
      );
    } else {
      throw new IllegalArgumentException(
          StringUtils.format("expected binary or a base64 string, but got a value of class[%s]", value.getClass().getName())
      );
    }

    return objectStrategy.fromByteBufferSafe(ByteBuffer.wrap(bytes), bytes.length);
  }
}
