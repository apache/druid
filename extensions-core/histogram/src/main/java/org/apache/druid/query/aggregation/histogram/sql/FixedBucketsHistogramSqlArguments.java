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

package org.apache.druid.query.aggregation.histogram.sql;

import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;

import java.util.Arrays;

/**
 * Reads the literal arguments of SQL functions that build a {@link FixedBucketsHistogram}. Invalid values are
 * rejected with a user-facing error during planning, instead of surfacing as an internal error or as a failure when
 * the query runs.
 *
 * All {@link RexNode} parameters must be literals. Callers are expected to have checked this already.
 */
final class FixedBucketsHistogramSqlArguments
{
  static final String NUM_BUCKETS = "numBuckets";
  static final String LOWER_LIMIT = "lowerLimit";
  static final String UPPER_LIMIT = "upperLimit";
  static final String OUTLIER_HANDLING_MODE = "outlierHandlingMode";

  private FixedBucketsHistogramSqlArguments()
  {
    // No instantiation.
  }

  /**
   * Returns the value of a numeric literal, which must not be NULL. The operand type checker rejects a bare NULL, but
   * not a typed one such as {@code CAST(NULL AS INTEGER)}.
   */
  static Number getNumber(final String functionName, final String argumentName, final RexNode literal)
  {
    final Number value = (Number) RexLiteral.value(literal);
    if (value == null) {
      throw nullArgument(functionName, argumentName);
    }
    return value;
  }

  /**
   * Returns the number of buckets, which must be at least 1. Fractional values are truncated.
   */
  static int getNumBuckets(final String functionName, final RexNode literal)
  {
    final Number value = getNumber(functionName, NUM_BUCKETS, literal);
    final double doubleValue = value.doubleValue();
    if (!(doubleValue >= 1 && doubleValue <= Integer.MAX_VALUE)) {
      throw InvalidSqlInput.exception(
          "Function [%s] argument [%s] must be between 1 and %s, got [%s]",
          functionName,
          NUM_BUCKETS,
          Integer.MAX_VALUE,
          value
      );
    }
    return value.intValue();
  }

  /**
   * Returns the value of the lower or upper limit. Use {@link #validateLimits} once both limits are known.
   */
  static double getLimit(final String functionName, final String argumentName, final RexNode literal)
  {
    return getNumber(functionName, argumentName, literal).doubleValue();
  }

  /**
   * Verifies that the lower limit is less than the upper limit.
   */
  static void validateLimits(final String functionName, final double lowerLimit, final double upperLimit)
  {
    if (!(lowerLimit < upperLimit)) {
      throw InvalidSqlInput.exception(
          "Function [%s] argument [%s] must be less than argument [%s], got [%s] and [%s]",
          functionName,
          LOWER_LIMIT,
          UPPER_LIMIT,
          lowerLimit,
          upperLimit
      );
    }
  }

  /**
   * Returns the outlier handling mode, which is matched without regard to case.
   */
  static FixedBucketsHistogram.OutlierHandlingMode getOutlierHandlingMode(
      final String functionName,
      final RexNode literal
  )
  {
    final String value = RexLiteral.stringValue(literal);
    if (value == null) {
      throw nullArgument(functionName, OUTLIER_HANDLING_MODE);
    }

    try {
      return FixedBucketsHistogram.OutlierHandlingMode.fromString(value);
    }
    catch (IllegalArgumentException e) {
      throw InvalidSqlInput.exception(
          e,
          "Function [%s] argument [%s] must be one of %s, got [%s]",
          functionName,
          OUTLIER_HANDLING_MODE,
          Arrays.toString(FixedBucketsHistogram.OutlierHandlingMode.values()),
          value
      );
    }
  }

  private static DruidException nullArgument(final String functionName, final String argumentName)
  {
    return InvalidSqlInput.exception("Function [%s] argument [%s] must not be NULL", functionName, argumentName);
  }
}
