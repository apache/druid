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

package org.apache.druid.sql.calcite.rule;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.core.Sort;
import org.apache.druid.sql.calcite.planner.OffsetLimit;
import org.apache.druid.sql.calcite.rel.DruidUnionRel;
import org.immutables.value.Value;

import java.util.Collections;

/**
 * Rule that pushes LIMIT and OFFSET into a {@link DruidUnionRel}.
 */
@Value.Enclosing
public class DruidSortUnionRule extends RelRule<DruidSortUnionRule.Config>
{

  private static final DruidSortUnionRule INSTANCE = new DruidSortUnionRule();

  private DruidSortUnionRule()
  {
    this(ImmutableDruidSortUnionRule.Config.builder().build());
  }

  private DruidSortUnionRule(final Config config)
  {
    super(config);
  }

  public static DruidSortUnionRule instance()
  {
    return INSTANCE;
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    // LIMIT, no ORDER BY
    final Sort sort = call.rel(0);
    return sort.collation.getFieldCollations().isEmpty() && sort.fetch != null;
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Sort sort = call.rel(0);
    final DruidUnionRel unionRel = call.rel(1);

    final OffsetLimit offsetLimit = OffsetLimit.fromSort(sort);
    final int limit = (int) offsetLimit.getLimit();
    final int offset = (int) offsetLimit.getOffset();

    final DruidUnionRel newUnionRel = DruidUnionRel.create(
        unionRel.getPlannerContext(),
        unionRel.getRowType(),
        unionRel.getInputs(),
        unionRel.getLimit() >= 0 ? Math.min(limit + offset, unionRel.getLimit()) : limit + offset
    );

    if (offset == 0) {
      call.transformTo(newUnionRel);
    } else {
      call.transformTo(
          call.builder()
              .push(newUnionRel)
              .sortLimit(offset, -1, Collections.emptyList())
              .build()
      );
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b0 -> b0.operand(Sort.class).oneInput(
          b1 -> b1.operand(DruidUnionRel.class).anyInputs()
      );
    }

    @Override
    default DruidSortUnionRule toRule()
    {
      return new DruidSortUnionRule(this);
    }
  }
}
