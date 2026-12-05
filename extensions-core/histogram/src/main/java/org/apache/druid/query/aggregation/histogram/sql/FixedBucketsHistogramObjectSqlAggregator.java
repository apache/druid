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

import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregator;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregatorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.aggregation.Aggregation;
import org.apache.druid.sql.calcite.aggregation.Aggregations;
import org.apache.druid.sql.calcite.aggregation.SqlAggregator;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.OperandType;
import org.apache.druid.sql.calcite.expression.OperatorConversions;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.InputAccessor;
import org.apache.druid.sql.calcite.rel.VirtualColumnRegistry;

import javax.annotation.Nullable;
import java.util.List;

/**
 * SQL aggregator that builds a {@link FixedBucketsHistogram} from a numeric expression, or merges a column of
 * existing fixed buckets histograms, and returns the histogram itself. Use
 * {@link FixedBucketsHistogramCountsOperatorConversion} to get the bucket counts of the result.
 */
public class FixedBucketsHistogramObjectSqlAggregator implements SqlAggregator
{
  private static final String NAME = "FIXED_BUCKETS_HISTOGRAM";
  private static final SqlAggFunction FUNCTION_INSTANCE =
      OperatorConversions.aggregatorBuilder(NAME)
                         .operandNames("column", "numBuckets", "lowerLimit", "upperLimit", "outlierHandlingMode")
                         .operandTypes(
                             OperandType.numeric()
                                        .orComplex(FixedBucketsHistogramAggregator.TYPE)
                                        .coerceStrings()
                                        .nullable(),
                             OperandType.of(SqlTypeFamily.NUMERIC),
                             OperandType.of(SqlTypeFamily.NUMERIC),
                             OperandType.of(SqlTypeFamily.NUMERIC),
                             OperandType.of(SqlTypeFamily.STRING)
                         )
                         .returnTypeInference(
                             Calcites.complexReturnTypeWithNullability(FixedBucketsHistogramAggregator.TYPE, false)
                         )
                         .requiredOperandCount(4)
                         .literalOperands(1, 2, 3, 4)
                         .functionCategory(SqlFunctionCategory.NUMERIC)
                         .build();

  @Override
  public SqlAggFunction calciteFunction()
  {
    return FUNCTION_INSTANCE;
  }

  @Nullable
  @Override
  public Aggregation toDruidAggregation(
      final PlannerContext plannerContext,
      final VirtualColumnRegistry virtualColumnRegistry,
      final String name,
      final AggregateCall aggregateCall,
      final InputAccessor inputAccessor,
      final List<Aggregation> existingAggregations,
      final boolean finalizeAggregations
  )
  {
    final List<Integer> argList = aggregateCall.getArgList();
    final DruidExpression input = Aggregations.toDruidExpressionForNumericAggregator(
        plannerContext,
        inputAccessor.getInputRowSignature(),
        inputAccessor.getField(argList.get(0))
    );
    if (input == null) {
      return null;
    }

    final RexNode numBucketsArg = inputAccessor.getField(argList.get(1));
    final RexNode lowerLimitArg = inputAccessor.getField(argList.get(2));
    final RexNode upperLimitArg = inputAccessor.getField(argList.get(3));

    if (!numBucketsArg.isA(SqlKind.LITERAL)
        || !lowerLimitArg.isA(SqlKind.LITERAL)
        || !upperLimitArg.isA(SqlKind.LITERAL)) {
      // The bucketing scheme must be made of literals in order to plan.
      return null;
    }

    final int numBuckets = ((Number) RexLiteral.value(numBucketsArg)).intValue();
    final double lowerLimit = ((Number) RexLiteral.value(lowerLimitArg)).doubleValue();
    final double upperLimit = ((Number) RexLiteral.value(upperLimitArg)).doubleValue();

    final FixedBucketsHistogram.OutlierHandlingMode outlierHandlingMode;
    if (argList.size() >= 5) {
      final RexNode outlierHandlingModeArg = inputAccessor.getField(argList.get(4));

      if (!outlierHandlingModeArg.isA(SqlKind.LITERAL)) {
        // Outlier handling mode must be a literal in order to plan.
        return null;
      }

      outlierHandlingMode = FixedBucketsHistogram.OutlierHandlingMode.fromString(
          RexLiteral.stringValue(outlierHandlingModeArg)
      );
    } else {
      outlierHandlingMode = FixedBucketsHistogram.OutlierHandlingMode.IGNORE;
    }

    final String fieldName;
    if (input.isDirectColumnAccess()) {
      fieldName = input.getDirectColumn();
    } else {
      fieldName = virtualColumnRegistry.getOrCreateVirtualColumnForExpression(input, ColumnType.FLOAT);
    }

    return Aggregation.create(
        ImmutableList.of(
            new FixedBucketsHistogramAggregatorFactory(
                name,
                fieldName,
                numBuckets,
                lowerLimit,
                upperLimit,
                outlierHandlingMode,
                // Finalize to the histogram itself, rather than its string form, to match the SQL return type.
                true
            )
        ),
        null
    );
  }
}
