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

package org.apache.druid.sql.calcite.expression.builtin;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.PeriodGranularity;
import org.apache.druid.math.expr.ExprType;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.expression.SqlOperatorConversion;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.joda.time.Period;

import java.math.BigDecimal;
import java.util.function.Function;

public class CastOperatorConversion implements SqlOperatorConversion
{
  @Override
  public SqlOperator calciteOperator()
  {
    return SqlStdOperatorTable.CAST;
  }

  @Override
  public DruidExpression toDruidExpression(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final RexNode rexNode
  )
  {
    final RexNode operand = ((RexCall) rexNode).getOperands().get(0);
    final DruidExpression operandExpression = Expressions.toDruidExpression(
        plannerContext,
        rowSignature,
        operand
    );

    if (operandExpression == null) {
      return null;
    }

    final SqlTypeName fromType = operand.getType().getSqlTypeName();
    final SqlTypeName toType = rexNode.getType().getSqlTypeName();

    if (SqlTypeName.CHAR_TYPES.contains(fromType) && SqlTypeName.DATETIME_TYPES.contains(toType)) {
      return castCharToDateTime(
          plannerContext,
          operandExpression,
          toType,
          Calcites.getColumnTypeForRelDataType(rexNode.getType())
      );
    } else if (SqlTypeName.DATETIME_TYPES.contains(fromType) && SqlTypeName.CHAR_TYPES.contains(toType)) {
      return castDateTimeToChar(plannerContext, operandExpression, fromType, Calcites.getColumnTypeForRelDataType(rexNode.getType()));
    } else if (SqlTypeName.NUMERIC_TYPES.contains(fromType) && SqlTypeName.INTERVAL_TYPES.contains(toType)) {
      return castNumericToInterval(
          operandExpression,
          Calcites.getColumnTypeForRelDataType(operand.getType()),
          rexNode.getType()
      );
    } else if (SqlTypeName.INTERVAL_TYPES.contains(fromType) && SqlTypeName.EXACT_TYPES.contains(toType)) {
      return castIntervalToExactNumeric(
          operandExpression,
          operand.getType(),
          Calcites.getColumnTypeForRelDataType(rexNode.getType())
      );
    } else {
      // Handle other casts. If either type is ANY, use the other type instead. If both are ANY, this means nulls
      // downstream, Druid will try its best
      final ColumnType fromDruidType = Calcites.getColumnTypeForRelDataType(operand.getType());
      final ColumnType toDruidType = Calcites.getColumnTypeForRelDataType(rexNode.getType());

      final ExpressionType fromExpressionType = SqlTypeName.ANY.equals(fromType)
                                                ? ExpressionType.fromColumnType(toDruidType)
                                                : ExpressionType.fromColumnType(fromDruidType);
      final ExpressionType toExpressionType = SqlTypeName.ANY.equals(toType)
                                              ? ExpressionType.fromColumnType(fromDruidType)
                                              : ExpressionType.fromColumnType(toDruidType);

      if (toExpressionType == null) {
        // We have no runtime type for to SQL type.
        return null;
      }
      if (fromExpressionType == null) {
        // Calcites.getColumnTypeForRelDataType returns null in cases of NULL, but also any type which cannot be
        // mapped to a native druid type. in the case of the former, make a null literal of the toType
        if (fromType.equals(SqlTypeName.NULL)) {
          return DruidExpression.ofLiteral(toDruidType, DruidExpression.nullLiteral());
        }
        // otherwise, we have no runtime type for from SQL type.
        return null;
      }

      final DruidExpression typeCastExpression;

      if (fromExpressionType.equals(toExpressionType)) {
        typeCastExpression = operandExpression;
      } else if (SqlTypeName.INTERVAL_TYPES.contains(fromType) && toExpressionType.is(ExprType.LONG)) {
        // intervals can be longs without an explicit cast
        typeCastExpression = operandExpression;
      } else {
        // Ignore casts for simple extractions (use Function.identity) since it is ok in many cases.
        typeCastExpression = operandExpression.map(
            Function.identity(),
            expression -> StringUtils.format("CAST(%s, '%s')", expression, toExpressionType.asTypeString()),
            toDruidType
        );
      }

      if (toType == SqlTypeName.DATE) {
        // Floor to day when casting to DATE.
        return TimeFloorOperatorConversion.applyTimestampFloor(
            typeCastExpression,
            new PeriodGranularity(Period.days(1), null, plannerContext.getTimeZone()),
            plannerContext
        );
      } else {
        return typeCastExpression;
      }
    }
  }

  private static DruidExpression castCharToDateTime(
      final PlannerContext plannerContext,
      final DruidExpression operand,
      final SqlTypeName toType,
      final ColumnType toDruidType
  )
  {
    // Cast strings to datetimes by parsing them from SQL format.
    final DruidExpression timestampExpression = DruidExpression.ofFunctionCall(
        toDruidType,
        "timestamp_parse",
        ImmutableList.of(
            operand,
            DruidExpression.ofLiteral(null, DruidExpression.nullLiteral()),
            DruidExpression.ofStringLiteral(plannerContext.getTimeZone().getID())
        )
    );

    if (toType == SqlTypeName.DATE) {
      return TimeFloorOperatorConversion.applyTimestampFloor(
          timestampExpression,
          new PeriodGranularity(Period.days(1), null, plannerContext.getTimeZone()),
          plannerContext
      );
    } else if (toType == SqlTypeName.TIMESTAMP) {
      return timestampExpression;
    } else {
      throw new ISE("Unsupported DateTime type[%s]", toType);
    }
  }

  /**
   * Returns an expression that scales a number to the representation of an interval: milliseconds for day-time
   * intervals and months for year-month intervals.
   */
  private static DruidExpression castNumericToInterval(
      final DruidExpression operand,
      final ColumnType fromDruidType,
      final RelDataType toType
  )
  {
    final SqlIntervalQualifier intervalQualifier =
        Preconditions.checkNotNull(toType.getIntervalQualifier(), "intervalQualifier");
    final BigDecimal multiplier = intervalQualifier.getUnit().multiplier;

    return DruidExpression.ofExpression(
        ColumnType.LONG,
        args -> {
          final String scaled;
          if (multiplier.compareTo(BigDecimal.ONE) != 0) {
            scaled = StringUtils.format("(%s * %s)", args.getFirst().getExpression(), multiplier.toPlainString());
          } else {
            scaled = args.getFirst().getExpression();
          }
          return ColumnType.LONG.equals(fromDruidType) ? scaled : StringUtils.format("CAST(%s, 'LONG')", scaled);
        },
        ImmutableList.of(operand)
    );
  }

  /**
   * Returns an expression that converts the representation of an interval (milliseconds for day-time intervals and months
   * for year-month intervals) to a number of the interval's end unit.
   * This is the inverse of {@link #castNumericToInterval}.
   *
   * TIMESTAMPDIFF relies on this. Prior to Calcite 1.43, Calcite did the scaling itself when it created the cast.
   */
  private static DruidExpression castIntervalToExactNumeric(
      final DruidExpression operand,
      final RelDataType fromType,
      final ColumnType toDruidType
  )
  {
    final BigDecimal divider = fromType.getSqlTypeName().getEndUnit().multiplier;
    final DruidExpression scaled;

    if (divider.compareTo(BigDecimal.ONE) != 0) {
      scaled = DruidExpression.ofFunctionCall(
          ColumnType.LONG,
          "div",
          ImmutableList.of(
              operand,
              DruidExpression.ofLiteral(ColumnType.LONG, divider.toPlainString())
          )
      );
    } else {
      scaled = operand;
    }

    if (ColumnType.LONG.equals(toDruidType)) {
      return scaled;
    } else {
      return scaled.map(
          Function.identity(),
          expression -> StringUtils.format("CAST(%s, '%s')", expression, ExpressionType.fromColumnType(toDruidType)),
          toDruidType
      );
    }
  }

  private static DruidExpression castDateTimeToChar(
      final PlannerContext plannerContext,
      final DruidExpression operand,
      final SqlTypeName fromType,
      final ColumnType toDruidType
  )
  {
    return DruidExpression.ofFunctionCall(
        toDruidType,
        "timestamp_format",
        ImmutableList.of(
            operand,
            DruidExpression.ofStringLiteral(dateTimeFormatString(fromType)),
            DruidExpression.ofStringLiteral(plannerContext.getTimeZone().getID())
        )
    );
  }

  private static String dateTimeFormatString(final SqlTypeName sqlTypeName)
  {
    if (sqlTypeName == SqlTypeName.DATE) {
      return "yyyy-MM-dd";
    } else if (sqlTypeName == SqlTypeName.TIMESTAMP) {
      return "yyyy-MM-dd HH:mm:ss";
    } else {
      throw new ISE("Unsupported DateTime type[%s]", sqlTypeName);
    }
  }
}
