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

package org.apache.druid.sql.calcite.rel;

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class DruidUnnestRelTest
{
  private final RexBuilder rexBuilder = new RexBuilder(new SqlTypeFactoryImpl(DruidTypeSystem.INSTANCE));
  private final RelOptCluster cluster = RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), rexBuilder);
  private final DruidUnnestRel unnestRel = DruidUnnestRel.create(
      cluster,
      cluster.traitSet(),
      rexBuilder.makeCall(
          SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
          rexBuilder.makeLiteral("a"),
          rexBuilder.makeLiteral("b")
      ),
      Mockito.mock(PlannerContext.class)
  );

  @Test
  public void test_withFilter_noExistingFilter()
  {
    final RexNode condition = compare(true, "a");
    final DruidUnnestRel filtered = unnestRel.withFilter(LogicalFilter.create(unnestRel, condition));
    Assertions.assertEquals(condition, filtered.getUnnestFilter().getCondition());
  }

  @Test
  public void test_withFilter_existingFilter_isAnded()
  {
    final RexNode first = compare(true, "a");
    final RexNode second = compare(false, "q");
    final DruidUnnestRel once = unnestRel.withFilter(LogicalFilter.create(unnestRel, first));
    final DruidUnnestRel twice = once.withFilter(LogicalFilter.create(once, second));
    // Both bounds are kept: 'a' < $0 < 'q'.
    Assertions.assertEquals(
        "SEARCH($0, Sarg[('a'..'q')]:CHAR(1))",
        twice.getUnnestFilter().getCondition().toString()
    );
  }

  /**
   * Returns {@code $0 > value} if {@code greater}, else {@code $0 < value}.
   */
  private RexNode compare(final boolean greater, final String value)
  {
    return rexBuilder.makeCall(
        greater ? SqlStdOperatorTable.GREATER_THAN : SqlStdOperatorTable.LESS_THAN,
        rexBuilder.makeInputRef(unnestRel, 0),
        rexBuilder.makeLiteral(value)
    );
  }
}
