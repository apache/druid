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

package org.apache.druid.query.expression;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.math.expr.Parser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * These tests are copied from examples here -
 * https://www.postgresql.org/docs/10/functions-datetime.html
 */
public class TimestampExtractExprMacroTest
{
  private TimestampExtractExprMacro target;

  @BeforeEach
  public void setUp()
  {
    target = new TimestampExtractExprMacro();
  }

  @Test
  public void testApplyExtractDecadeShouldExtractTheCorrectDecade()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.DECADE.toString()).toExpr()
        ));
    Assertions.assertEquals(200, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractCenturyShouldExtractTheCorrectCentury()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2000-12-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.CENTURY.toString()).toExpr()
        ));
    Assertions.assertEquals(20, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractCenturyShouldBeTwentyFirstCenturyIn2001()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.CENTURY.toString()).toExpr()
        ));
    Assertions.assertEquals(21, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractMilleniumShouldExtractTheCorrectMillenium()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2000-12-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.MILLENNIUM.toString()).toExpr()
        ));
    Assertions.assertEquals(2, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractMilleniumShouldBeThirdMilleniumIn2001()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.MILLENNIUM.toString()).toExpr()
        ));
    Assertions.assertEquals(3, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractDowWithTimeZoneShouldBeFriday()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2023-12-15").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.DOW.toString()).toExpr(),
            ExprEval.ofString("UTC").toExpr()
        ));
    Assertions.assertEquals(5, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractDowWithDynamicTimeZoneShouldBeFriday()
  {
    Expr expression = Parser.parse("timestamp_extract(time, 'DOW', timezone)", TestExprMacroTable.INSTANCE);
    Expr.ObjectBinding bindings = InputBindings.forInputSuppliers(
        ImmutableMap.of(
            "time", InputBindings.inputSupplier(ExpressionType.STRING, () -> "2023-12-15"),
            "timezone", InputBindings.inputSupplier(ExpressionType.STRING, () -> "UTC")
        )
    );
    Assertions.assertEquals(5, expression.eval(bindings).asInt());
  }

  @Test
  public void testApplyExtractEpochShouldExtractTheCorrectEpochSeconds()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-01-01T00:00:00Z").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.EPOCH.toString()).toExpr()
        ));
    Assertions.assertEquals(978307200, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractMillisecondShouldExtractTheCorrectMillisecond()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16T12:34:56.789Z").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.MILLISECOND.toString()).toExpr()
        ));
    Assertions.assertEquals(789, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractSecondShouldExtractTheCorrectSecond()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16T12:34:45Z").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.SECOND.toString()).toExpr()
        ));
    Assertions.assertEquals(45, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractMinuteShouldExtractTheCorrectMinute()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16T12:34:56Z").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.MINUTE.toString()).toExpr()
        ));
    Assertions.assertEquals(34, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractHourShouldExtractTheCorrectHour()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16T12:34:56Z").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.HOUR.toString()).toExpr()
        ));
    Assertions.assertEquals(12, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractDayShouldExtractTheCorrectDay()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16T12:34:56Z").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.DAY.toString()).toExpr()
        ));
    Assertions.assertEquals(16, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractIsodowShouldExtractTheCorrectIsoDayOfWeek()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2023-12-15").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.ISODOW.toString()).toExpr()
        ));
    Assertions.assertEquals(5, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractDoyShouldExtractTheCorrectDayOfYear()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.DOY.toString()).toExpr()
        ));
    Assertions.assertEquals(47, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractWeekShouldExtractTheCorrectWeek()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.WEEK.toString()).toExpr()
        ));
    Assertions.assertEquals(7, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractMonthShouldExtractTheCorrectMonth()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.MONTH.toString()).toExpr()
        ));
    Assertions.assertEquals(2, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractQuarterShouldExtractTheCorrectQuarter()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.QUARTER.toString()).toExpr()
        ));
    Assertions.assertEquals(1, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractQuarterSecondQuarterShouldExtractTheCorrectQuarter()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-05-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.QUARTER.toString()).toExpr()
        ));
    Assertions.assertEquals(2, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractYearShouldExtractTheCorrectYear()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.YEAR.toString()).toExpr()
        ));
    Assertions.assertEquals(2001, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractIsoYearShouldExtractTheCorrectIsoYear()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2001-02-16").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.ISOYEAR.toString()).toExpr()
        ));
    Assertions.assertEquals(2001, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractIsoYearShouldExtractThePreviousIsoYearInEarlyJanuary()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2023-01-01").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.ISOYEAR.toString()).toExpr()
        ));
    Assertions.assertEquals(2022, expression.eval(InputBindings.nilBindings()).asInt());
  }

  @Test
  public void testApplyExtractIsoYearShouldExtractTheNextIsoYearInLateDecember()
  {
    Expr expression = target.apply(
        ImmutableList.of(
            ExprEval.ofString("2024-12-30").toExpr(),
            ExprEval.ofString(TimestampExtractExprMacro.Unit.ISOYEAR.toString()).toExpr()
        ));
    Assertions.assertEquals(2025, expression.eval(InputBindings.nilBindings()).asInt());
  }
}
