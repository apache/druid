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

package org.apache.druid.sql.calcite.planner;

import com.google.common.annotations.VisibleForTesting;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutor;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.math.expr.Evals;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExprType;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.math.expr.Parser;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A Calcite {@code RexExecutor} that reduces Calcite expressions by evaluating them using Druid's own built-in
 * expressions. This ensures that constant reduction is done in a manner consistent with the query runtime.
 */
public class DruidRexExecutor implements RexExecutor
{
  private static final RowSignature EMPTY_ROW_SIGNATURE = RowSignature.builder().build();

  private final PlannerContext plannerContext;

  public DruidRexExecutor(final PlannerContext plannerContext)
  {
    this.plannerContext = plannerContext;
  }

  @Override
  public void reduce(
      final RexBuilder rexBuilder,
      final List<RexNode> constExps,
      final List<RexNode> reducedValues
  )
  {
    for (RexNode constExp : constExps) {
      final RexNode reducedArray = tryReduceLiteralArray(rexBuilder, constExp);
      if (reducedArray != null) {
        reducedValues.add(reducedArray);
        continue;
      }

      final DruidExpression druidExpression = Expressions.toDruidExpression(
          plannerContext,
          EMPTY_ROW_SIGNATURE,
          constExp
      );

      if (druidExpression == null) {
        reducedValues.add(constExp);
      } else {
        final SqlTypeName sqlTypeName = constExp.getType().getSqlTypeName();
        final Expr expr = Parser.parse(
            druidExpression.getExpression(),
            plannerContext.getPlannerToolbox().exprMacroTable()
        );

        final ExprEval exprResult = expr.eval(InputBindings.validateConstant(expr));

        final RexNode literal;

        if (sqlTypeName == SqlTypeName.BOOLEAN) {
          if (exprResult.value() == null) {
            literal = rexBuilder.makeNullLiteral(constExp.getType());
          } else {
            literal = rexBuilder.makeLiteral(exprResult.asBoolean(), constExp.getType(), true);
          }
        } else if (sqlTypeName == SqlTypeName.DATE) {
          if (exprResult.isNumericNull()) {
            if (constExp.getType().isNullable()) {
              literal = rexBuilder.makeNullLiteral(constExp.getType());
            } else {
              // There can be implicit casts of VARCHAR to TIMESTAMP where the VARCHAR is an invalid timestamp, but the
              // TIMESTAMP type is not nullable. In this case it's best to throw an error, since it likely means the
              // user's SQL query contains an invalid literal.
              throw InvalidSqlInput.exception("Illegal DATE constant [%s]", constExp);
            }
          } else {
            literal = rexBuilder.makeDateLiteral(
                Calcites.jodaToCalciteDateString(
                    DateTimes.utc(exprResult.asLong()),
                    plannerContext.getTimeZone()
                )
            );
          }
        } else if (sqlTypeName == SqlTypeName.TIMESTAMP) {
          if (exprResult.isNumericNull()) {
            if (constExp.getType().isNullable()) {
              literal = rexBuilder.makeNullLiteral(constExp.getType());
            } else {
              // There can be implicit casts of VARCHAR to TIMESTAMP where the VARCHAR is an invalid timestamp, but the
              // TIMESTAMP type is not nullable. In this case it's best to throw an error, since it likely means the
              // user's SQL query contains an invalid literal.
              throw InvalidSqlInput.exception(
                  "Invalid TIMESTAMP value [%s]",
                  getInputValueOrExpression(constExp)
              );
            }
          } else {
            try {
              literal = Calcites.jodaToCalciteTimestampLiteral(
                  rexBuilder,
                  DateTimes.utc(exprResult.asLong()),
                  plannerContext.getTimeZone(),
                  constExp.getType().getPrecision()
              );
            }
            catch (IllegalArgumentException e) {
              throw InvalidSqlInput.exception(
                  e,
                  "Invalid TIMESTAMP value [%s]",
                  getInputValueOrExpression(constExp)
              );
            }
          }
        } else if (SqlTypeName.NUMERIC_TYPES.contains(sqlTypeName)) {
          final BigDecimal bigDecimal;

          if (exprResult.isNumericNull()) {
            literal = rexBuilder.makeNullLiteral(constExp.getType());
          } else {
            if (exprResult.type().is(ExprType.LONG)) {
              bigDecimal = BigDecimal.valueOf(exprResult.asLong());

            } else {
              // if exprResult evaluates to Nan or infinity, this will throw a NumberFormatException.
              // If you find yourself in such a position, consider casting the literal to a BIGINT so that
              // the query can execute.
              double exprResultDouble = exprResult.asDouble();
              if (Double.isNaN(exprResultDouble) || Double.isInfinite(exprResultDouble)) {
                throw InvalidSqlInput.exception(
                        "Expression [%s] evaluates to an unsupported value [%s], expected something that"
                        + " can be a Double.  Consider casting with 'CAST(<col> AS BIGINT)'",
                        druidExpression.getExpression(),
                        exprResultDouble
                    );
              }
              bigDecimal = BigDecimal.valueOf(exprResult.asDouble());
            }
            literal = rexBuilder.makeLiteral(bigDecimal, constExp.getType(), true);
          }
        } else if (sqlTypeName == SqlTypeName.ARRAY) {
          assert exprResult.isArray();
          final Object[] array = exprResult.asArray();
          if (array == null) {
            literal = rexBuilder.makeNullLiteral(constExp.getType());
          } else if (isArrayOfComplex(constExp.getType())) {
            // arrays of complex constants, including nested arrays, are not reducible, so just leave them as an
            // expression
            literal = constExp;
          } else if (SqlTypeName.NUMERIC_TYPES.contains(constExp.getType().getComponentType().getSqlTypeName())) {
            if (exprResult.type().getElementType().is(ExprType.LONG)) {
              List<BigDecimal> resultAsBigDecimalList = new ArrayList<>(array.length);
              for (Object val : exprResult.castTo(ExpressionType.LONG_ARRAY).asArray()) {
                final Number longVal = (Number) val;
                if (longVal == null) {
                  resultAsBigDecimalList.add(null);
                } else {
                  resultAsBigDecimalList.add(BigDecimal.valueOf(longVal.longValue()));
                }
              }
              literal = rexBuilder.makeLiteral(resultAsBigDecimalList, constExp.getType(), true);
            } else {
              List<BigDecimal> resultAsBigDecimalList = new ArrayList<>(array.length);
              for (Object val : exprResult.castTo(ExpressionType.fromColumnType(druidExpression.getDruidType())).asArray()) {
                final Number doubleVal = (Number) val;
                if (doubleVal == null) {
                  resultAsBigDecimalList.add(null);
                } else if (Double.isNaN(doubleVal.doubleValue()) || Double.isInfinite(doubleVal.doubleValue())) {
                  throw InvalidSqlInput.exception(
                          "Expression [%s] was expected to generate values that are all Doubles,"
                          + " but entry at index[%d] was not: [%s]."
                          + "  Consider Casting values to ensure a consistent type.",
                          druidExpression.getExpression(),
                          resultAsBigDecimalList.size(),
                          doubleVal
                      );
                } else {
                  resultAsBigDecimalList.add(BigDecimal.valueOf(doubleVal.doubleValue()));
                }
              }
              literal = rexBuilder.makeLiteral(resultAsBigDecimalList, constExp.getType(), true);
            }
          } else if (constExp.getType().getComponentType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
            List<Boolean> resultAsBooleanList = new ArrayList<>(array.length);
            for (Object val : exprResult.castTo(ExpressionType.LONG_ARRAY).asArray()) {
              final Number longVal = (Number) val;
              if (longVal == null) {
                resultAsBooleanList.add(null);
              } else {
                resultAsBooleanList.add(Evals.asBoolean(longVal.longValue()));
              }
            }
            literal = rexBuilder.makeLiteral(resultAsBooleanList, constExp.getType(), true);
          } else if (constExp.getType().getComponentType().getSqlTypeName() == SqlTypeName.TIMESTAMP
                     || constExp.getType().getComponentType().getSqlTypeName() == SqlTypeName.DATE) {
            literal = makeTimeArrayLiteral(
                rexBuilder,
                constExp,
                exprResult.castTo(ExpressionType.LONG_ARRAY).asArray()
            );
          } else {
            literal = rexBuilder.makeLiteral(Arrays.asList(array), constExp.getType(), true);
          }
        } else if (sqlTypeName == SqlTypeName.OTHER) {
          // complex constant is not reducible, so just leave it as an expression
          literal = constExp;
        } else {
          if (exprResult.isArray()) {
            // just leave array expressions on multi-value strings alone, we're going to push them down into a virtual
            // column selector anyway
            literal = constExp;
          } else {
            literal = rexBuilder.makeLiteral(exprResult.value(), constExp.getType(), true);
          }
        }

        reducedValues.add(literal);
      }
    }
  }

  /**
   * Creates a literal for an array of TIMESTAMP or DATE elements.
   * Druid evaluates the elements to UTC milliseconds, but Calcite literals hold the local time in the session time zone.
   * Without the conversion the literal is a different time, and since reducing it again changes it again, the planner
   * keeps shifting it by the offset of the time zone.
   *
   * @param utcMillis elements as UTC milliseconds, which may be null
   */
  private RexNode makeTimeArrayLiteral(
      final RexBuilder rexBuilder,
      final RexNode constExp,
      final Object[] utcMillis
  )
  {
    final boolean isDate = constExp.getType().getComponentType().getSqlTypeName() == SqlTypeName.DATE;
    final DateTimeZone timeZone = plannerContext.getTimeZone();
    final List<Object> elements = new ArrayList<>(utcMillis.length);
    try {
      for (final Object millis : utcMillis) {
        if (millis == null) {
          elements.add(null);
        } else {
          final DateTime dateTime = DateTimes.utc(((Number) millis).longValue());
          elements.add(
              isDate
              ? Calcites.jodaToCalciteDateString(dateTime, timeZone)
              : Calcites.jodaToCalciteTimestampString(dateTime, timeZone)
          );
        }
      }
      return rexBuilder.makeLiteral(elements, constExp.getType(), true);
    }
    catch (IllegalArgumentException e) {
      throw InvalidSqlInput.exception(e, "Invalid %s value in [%s]", isDate ? "DATE" : "TIMESTAMP", constExp);
    }
  }

  /**
   * Whether the leaf element type of an array type, looking through any nested arrays, is a complex type.
   */
  private static boolean isArrayOfComplex(final RelDataType arrayType)
  {
    RelDataType elementType = arrayType.getComponentType();
    while (elementType != null && elementType.getSqlTypeName() == SqlTypeName.ARRAY) {
      elementType = elementType.getComponentType();
    }
    return elementType != null && elementType.getSqlTypeName() == SqlTypeName.OTHER;
  }

  private static String getInputValueOrExpression(final RexNode constExp)
  {
    if (constExp.isA(SqlKind.CAST)) {
      final RexNode operand = ((RexCall) constExp).getOperands().get(0);
      if (operand instanceof RexLiteral && SqlTypeName.STRING_TYPES.contains(operand.getType().getSqlTypeName())) {
        return RexLiteral.stringValue(operand);
      }
    }
    return constExp.toString();
  }

  /**
   * Reduces literal string and integer arrays without formatting, parsing, or evaluating a Druid expression.
   *
   * <p>Reuses the original array call when every literal's type matches the array component type, ignoring nullability.
   * These literals already have the required types and values, so rebuilding them would only add allocations.
   * Nullability differences do not require conversion: a non-null literal may belong to an array with nullable elements,
   * and reusing the call preserves both null values and the original array type.
   *
   * <p>Returns null for mismatched element types, unsupported types, or non-literal operands (including CAST calls).
   * These retain the existing Druid expression evaluation path, including any required type normalization.
   */
  @Nullable
  @VisibleForTesting
  static RexNode tryReduceLiteralArray(final RexBuilder rexBuilder, final RexNode expression)
  {
    if (!(expression instanceof RexCall)) {
      return null;
    }
    if (!((RexCall) expression).getOperator().equals(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR)) {
      return null;
    }

    final SqlTypeName elementType = expression.getType().getComponentType().getSqlTypeName();
    final boolean isString = SqlTypeName.CHAR_TYPES.contains(elementType);
    if (!isString && !SqlTypeName.INT_TYPES.contains(elementType)) {
      return null;
    }

    final List<RexNode> operands = ((RexCall) expression).getOperands();
    for (final RexNode operand : operands) {
      if (!(operand instanceof RexLiteral)
          || !SqlTypeUtil.equalSansNullability(
              rexBuilder.getTypeFactory(), expression.getType().getComponentType(), operand.getType()
          )) {
        return null;
      }
    }

    return expression;
  }
}
