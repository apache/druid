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

import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.math.expr.Parser;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TimestampCeilExprMacroTest
{
  @Test
  public void testEqualsContractForTimestampCeilExpr()
  {
    EqualsVerifier.forClass(TimestampCeilExprMacro.TimestampCeilExpr.class)
                  .withIgnoredFields("analyzeInputsSupplier")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testEqualsContractForTimestampCeilDynamicExpr()
  {
    EqualsVerifier.forClass(TimestampCeilExprMacro.TimestampCeilDynamicExpr.class)
                  .withIgnoredFields("analyzeInputsSupplier")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testCeilOnDayWithoutMidnight()
  {
    // 2025-09-07 starts at 01:00 in Santiago, but the next day starts at midnight.
    final DateTimeZone santiago = DateTimes.inferTzFromString("America/Santiago");
    final ExprEval<?> eval = Parser
        .parse("timestamp_ceil(t, 'P1D', null, 'America/Santiago')", TestExprMacroTable.INSTANCE)
        .eval(InputBindings.forInputSupplier(
            "t",
            ExpressionType.LONG,
            () -> new DateTime("2025-09-07T12", santiago).getMillis()
        ));
    Assertions.assertEquals(new DateTime("2025-09-08", santiago).getMillis(), eval.asLong());
  }
}
