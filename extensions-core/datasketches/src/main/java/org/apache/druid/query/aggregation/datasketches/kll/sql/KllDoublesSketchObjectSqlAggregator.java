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

package org.apache.druid.query.aggregation.datasketches.kll.sql;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.datasketches.kll.KllSketch;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.query.aggregation.datasketches.SketchQueryContext;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.aggregation.Aggregation;
import org.apache.druid.sql.calcite.aggregation.Aggregations;
import org.apache.druid.sql.calcite.aggregation.SqlAggregator;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.OperandType;
import org.apache.druid.sql.calcite.expression.OperatorConversions;
import org.apache.druid.sql.calcite.parser.DruidSqlParserUtils;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.InputAccessor;
import org.apache.druid.sql.calcite.rel.VirtualColumnRegistry;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.util.List;

/**
 * SQL function that builds a {@link org.apache.datasketches.kll.KllDoublesSketch} from numbers, or merges existing ones.
 */
public class KllDoublesSketchObjectSqlAggregator implements SqlAggregator
{
  private static final String NAME = "DS_KLL_DOUBLES_SKETCH";

  // The library does not expose its lower limit for k.
  private static final int MIN_K = 8;

  private static final SqlAggFunction FUNCTION_INSTANCE =
      OperatorConversions.aggregatorBuilder(NAME)
                         .operandNames("column", "k")
                         .operandTypes(
                             OperandType.numeric().orComplex(KllSketchModule.DOUBLES_TYPE).coerceStrings().nullable(),
                             OperandType.of(SqlTypeFamily.EXACT_NUMERIC)
                         )
                         .returnTypeInference(
                             Calcites.complexReturnTypeWithNullability(KllSketchModule.DOUBLES_TYPE, false)
                         )
                         .requiredOperandCount(1)
                         .literalOperands(1)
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
    final RexNode inputOperand = inputAccessor.getField(aggregateCall.getArgList().get(0));
    final DruidExpression input = Aggregations.toDruidExpressionForNumericAggregator(
        plannerContext,
        inputAccessor.getInputRowSignature(),
        inputOperand
    );
    if (input == null) {
      return null;
    }

    final Integer k;
    if (aggregateCall.getArgList().size() >= 2) {
      final RexNode resolutionArg = inputAccessor.getField(aggregateCall.getArgList().get(1));

      if (!resolutionArg.isA(SqlKind.LITERAL)) {
        // Resolution must be a literal in order to plan.
        return null;
      }

      k = validateK(DruidSqlParserUtils.getNumericLiteral(RexLiteral.value(resolutionArg), NAME, "k"));
    } else {
      k = null;
    }

    final String fieldName;
    if (input.isDirectColumnAccess()) {
      fieldName = input.getDirectColumn();
    } else {
      fieldName = virtualColumnRegistry.getOrCreateVirtualColumnForExpression(
          input,
          Aggregations.getComplexTypeOrDefault(inputOperand, ColumnType.DOUBLE)
      );
    }

    return Aggregation.create(
        ImmutableList.of(
            new KllDoublesSketchAggregatorFactory(
                name,
                fieldName,
                k,
                null,
                SketchQueryContext.isFinalizeOuterSketches(plannerContext)
            )
        ),
        null
    );
  }

  private static int validateK(final Number number)
  {
    // Check the number before converting it, because intValue() turns both 4294967496 and 200.9 into 200.
    final BigDecimal k = new BigDecimal(number.toString());
    if (k.compareTo(BigDecimal.valueOf(MIN_K)) < 0
        || k.compareTo(BigDecimal.valueOf(KllSketch.MAX_K)) > 0
        || k.stripTrailingZeros().scale() > 0) {
      throw InvalidSqlInput.exception(
          "Function[%s] requires parameter[k] to be an integer from [%d] to [%d], got[%s]",
          NAME,
          MIN_K,
          KllSketch.MAX_K,
          number
      );
    }
    return k.intValueExact();
  }
}
