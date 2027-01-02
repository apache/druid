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

import org.apache.calcite.plan.RelHintsPropagator;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.rules.AggregateExpandDistinctAggregatesRule;
import org.apache.calcite.rel.rules.TransformationRule;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Pair;
import org.immutables.value.Value;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Wraps {@link AggregateExpandDistinctAggregatesRule} to expand {@code COUNT(DISTINCT x) FILTER (WHERE f)} by grouping
 * on {@code CASE WHEN f THEN x END}.
 *
 * Since Calcite 1.43, the wrapped rule groups on both {@code x} and {@code f} instead, and applies the filter afterwards.
 * The inner aggregation then has a group for each value of {@code x}, including the values that the filter rejects.
 * With CASE, all rejected rows collapse into a single null group.
 * Calcite stopped using CASE for functions that do not ignore nulls, so this rule only uses it for COUNT.
 */
@Value.Enclosing
public class DruidAggregateExpandDistinctRule extends RelRule<DruidAggregateExpandDistinctRule.Config>
    implements TransformationRule
{
  private final AggregateExpandDistinctAggregatesRule delegate;
  private final boolean usingGroupingSets;

  private DruidAggregateExpandDistinctRule(final Config config)
  {
    super(config);
    this.delegate = config.delegateConfig().toRule();
    this.usingGroupingSets = config.delegateConfig().isUsingGroupingSets();
  }

  public static DruidAggregateExpandDistinctRule create(
      final AggregateExpandDistinctAggregatesRule.Config delegateConfig
  )
  {
    return ImmutableDruidAggregateExpandDistinctRule.Config
        .builder()
        .delegateConfig(delegateConfig)
        .description(
            "DruidAggregateExpandDistinctRule:" + (delegateConfig.isUsingGroupingSets() ? "grouping-sets" : "join")
        )
        .build()
        .toRule();
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Aggregate aggregate = call.rel(0);
    if (shouldRewriteFilters(aggregate)) {
      // Expand the rewritten aggregate right away instead of registering it with the planner,
      // because DruidAggregateCaseToFilterRule would turn CASE back into FILTER.
      delegate.onMatch(new RewrittenCall(call, rewriteFilters(aggregate, call.builder())));
    } else {
      delegate.onMatch(call);
    }
  }

  private boolean shouldRewriteFilters(final Aggregate aggregate)
  {
    if (aggregate.getGroupType() != Aggregate.Group.SIMPLE) {
      return false;
    }

    final List<AggregateCall> calls = aggregate.getAggCallList();
    if (!usingGroupingSets) {
      return calls.stream().anyMatch(DruidAggregateExpandDistinctRule::isFilteredCountDistinct);
    }

    // The delegate uses grouping sets if there is more than one kind of call, and handles filters well in that case.
    return calls.stream().allMatch(DruidAggregateExpandDistinctRule::isFilteredCountDistinct)
           && calls.stream().map(c -> Pair.of(c.getArgList(), c.filterArg)).distinct().count() == 1;
  }

  private static boolean isFilteredCountDistinct(final AggregateCall call)
  {
    return call.getAggregation().getKind() == SqlKind.COUNT
           && call.isDistinct()
           && call.hasFilter()
           && call.distinctKeys == null
           && call.getCollation().getFieldCollations().isEmpty();
  }

  /**
   * Replaces the filter of each filtered COUNT DISTINCT with CASE expressions around its arguments.
   */
  private static Aggregate rewriteFilters(final Aggregate aggregate, final RelBuilder relBuilder)
  {
    final RelNode input = aggregate.getInput();
    final RexBuilder rexBuilder = aggregate.getCluster().getRexBuilder();
    final int inputFieldCount = input.getRowType().getFieldCount();
    final List<RexNode> caseExprs = new ArrayList<>();
    final Map<Pair<Integer, Integer>, Integer> caseOrdinals = new HashMap<>();
    final List<AggregateCall> newCalls = new ArrayList<>();

    for (final AggregateCall call : aggregate.getAggCallList()) {
      if (!isFilteredCountDistinct(call)) {
        newCalls.add(call);
        continue;
      }

      final List<Integer> newArgs = new ArrayList<>();
      for (final int arg : call.getArgList()) {
        newArgs.add(
            caseOrdinals.computeIfAbsent(
                Pair.of(arg, call.filterArg),
                ignored -> {
                  final RexInputRef argRef = rexBuilder.makeInputRef(input, arg);
                  caseExprs.add(
                      rexBuilder.makeCall(
                          SqlStdOperatorTable.CASE,
                          rexBuilder.makeInputRef(input, call.filterArg),
                          argRef,
                          rexBuilder.makeNullLiteral(argRef.getType())
                      )
                  );
                  return inputFieldCount + caseExprs.size() - 1;
                }
            )
        );
      }
      newCalls.add(call.withArgList(newArgs).withFilter(-1));
    }

    return aggregate.copy(
        aggregate.getTraitSet(),
        relBuilder.push(input).projectPlus(caseExprs).build(),
        aggregate.getGroupSet(),
        aggregate.getGroupSets(),
        newCalls
    );
  }

  /**
   * A call that presents a rewritten aggregate to the delegate, and sends the result to the original call.
   */
  private static class RewrittenCall extends RelOptRuleCall
  {
    private final RelOptRuleCall original;

    private RewrittenCall(final RelOptRuleCall original, final Aggregate rewritten)
    {
      super(original.getPlanner(), original.getOperand0(), new RelNode[]{rewritten}, Map.of(), original.getParents());
      this.original = original;
    }

    @Override
    public void transformTo(
        final RelNode rel,
        final Map<RelNode, RelNode> equiv,
        final RelHintsPropagator handler
    )
    {
      original.transformTo(rel, equiv, handler);
    }
  }

  /**
   * Rule configuration.
   */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    /**
     * Configuration of the wrapped rule.
     */
    AggregateExpandDistinctAggregatesRule.Config delegateConfig();

    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b -> b.operand(LogicalAggregate.class).anyInputs();
    }

    @Override
    default DruidAggregateExpandDistinctRule toRule()
    {
      return new DruidAggregateExpandDistinctRule(this);
    }
  }
}
