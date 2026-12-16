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
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Union;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.DruidRel;
import org.apache.druid.sql.calcite.rel.DruidUnionRel;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.immutables.value.Value;

import javax.annotation.Nullable;

import java.util.List;

/**
 * Rule that creates a {@link DruidUnionRel} from some {@link DruidRel} inputs.
 */
@Value.Enclosing
public class DruidUnionRule extends RelRule<DruidUnionRule.Config>
{
  private final PlannerContext plannerContext;

  public DruidUnionRule(PlannerContext plannerContext)
  {
    this(
        ImmutableDruidUnionRule.Config.builder()
            .plannerContext(plannerContext)
            .build()
    );
  }

  protected DruidUnionRule(final Config config)
  {
    super(config);
    this.plannerContext = config.plannerContext();
  }

  @Override
  public boolean matches(RelOptRuleCall call)
  {
    if (plannerContext != null && !plannerContext.featureAvailable(EngineFeature.ALLOW_TOP_LEVEL_UNION_ALL)) {
      plannerContext.setPlanningError("Queries cannot be planned using top level union all");
      return false;
    }
    // Make DruidUnionRule and DruidUnionDataSourceRule mutually exclusive.
    final Union unionRel = call.rel(0);
    final DruidRel<?> firstDruidRel = call.rel(1);
    final DruidRel<?> secondDruidRel = call.rel(2);
    return !DruidUnionDataSourceRule.isCompatible(unionRel, firstDruidRel, secondDruidRel, null);
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Union unionRel = call.rel(0);
    final DruidRel<?> someDruidRel = call.rel(1);
    final List<RelNode> inputs = unionRel.getInputs();

    // Can only do UNION ALL.
    if (unionRel.all) {
      call.transformTo(
          DruidUnionRel.create(
              someDruidRel.getPlannerContext(),
              unionRel.getRowType(),
              inputs,
              -1
          )
      );
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    @Nullable
    PlannerContext plannerContext();

    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b0 -> b0.operand(Union.class).inputs(
          b1 -> b1.operand(DruidRel.class).noInputs(),
          b2 -> b2.operand(DruidRel.class).noInputs()
      );
    }

    @Override
    default DruidUnionRule toRule()
    {
      return new DruidUnionRule(this);
    }
  }
}
