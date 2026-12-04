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

import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptRuleOperand;
import org.apache.calcite.plan.RelOptRuleOperandChildPolicy;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.druid.query.QueryContext;
import org.apache.druid.sql.calcite.external.ExternalTableScanRule;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.DruidQueryRel;
import org.apache.druid.sql.calcite.rel.DruidRel;
import org.apache.druid.sql.calcite.rel.PartialDruidQuery;
import org.apache.druid.sql.calcite.rule.logical.DruidAggregateRemoveRedundancyRule;
import org.apache.druid.sql.calcite.rule.logical.LogicalUnnestRule;
import org.apache.druid.sql.calcite.rule.logical.UnnestInputCleanupRule;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

import java.util.stream.Stream;

public class RuleConfigTest
{
  @ParameterizedTest
  @MethodSource("rules")
  public void testToRulePreservesConfiguration(final RelRule<?> original)
  {
    final RelOptRule copy = original.config.toRule();

    Assertions.assertNotSame(original, copy);
    Assertions.assertEquals(original.getClass(), copy.getClass());
    Assertions.assertEquals(original.toString(), copy.toString());
    Assertions.assertSame(original.relBuilderFactory, copy.relBuilderFactory);
    Assertions.assertSame(original.config, ((RelRule<?>) copy).config);
    Assertions.assertEquals(original.operands.size(), copy.operands.size());

    for (int i = 0; i < original.operands.size(); i++) {
      final RelOptRuleOperand expected = original.operands.get(i);
      final RelOptRuleOperand actual = copy.operands.get(i);
      Assertions.assertEquals(expected.getMatchedClass(), actual.getMatchedClass());
      Assertions.assertEquals(expected.childPolicy, actual.childPolicy);
      Assertions.assertEquals(expected.trait, actual.trait);
      Assertions.assertEquals(expected.ordinalInParent, actual.ordinalInParent);
      Assertions.assertEquals(expected.ordinalInRule, actual.ordinalInRule);
      Assertions.assertArrayEquals(expected.solveOrder, actual.solveOrder);

      final RelNode node = Mockito.mock(expected.getMatchedClass());
      Assertions.assertEquals(expected.matches(node), actual.matches(node));
      if (node instanceof DruidRel<?> druidRel) {
        Mockito.when(druidRel.getPartialDruidQuery()).thenReturn(Mockito.mock(PartialDruidQuery.class));
        Assertions.assertEquals(expected.matches(node), actual.matches(node));
      }
    }
  }

  @ParameterizedTest
  @MethodSource("rules")
  public void testToRuleUsesCustomizedConfiguration(final RelRule<?> original)
  {
    final String originalDescription = original.toString();
    final RelOptRuleOperand originalOperand = original.getOperand();
    final RelBuilderFactory originalFactory = original.relBuilderFactory;
    final RelBuilderFactory factory = Mockito.mock(RelBuilderFactory.class);
    final RelOptRule copy = original.config
        .withDescription("customizedRule")
        .withRelBuilderFactory(factory)
        .withOperandSupplier(b -> b.operand(RelNode.class).anyInputs())
        .toRule();

    Assertions.assertEquals(original.getClass(), copy.getClass());
    Assertions.assertEquals("customizedRule", copy.toString());
    Assertions.assertSame(factory, copy.relBuilderFactory);
    Assertions.assertEquals(1, copy.operands.size());
    Assertions.assertEquals(RelNode.class, copy.getOperand().getMatchedClass());
    Assertions.assertEquals(RelOptRuleOperandChildPolicy.ANY, copy.getOperand().childPolicy);
    Assertions.assertEquals(originalDescription, original.toString());
    Assertions.assertSame(originalOperand, original.getOperand());
    Assertions.assertSame(originalFactory, original.relBuilderFactory);
  }

  @Test
  public void testQueryRuleToRulePreservesCallbacks()
  {
    final PartialDruidQuery partialQuery = Mockito.mock(PartialDruidQuery.class);
    final DruidQueryRel input = Mockito.mock(DruidQueryRel.class);
    final DruidQueryRel output = Mockito.mock(DruidQueryRel.class);
    final Filter filter = Mockito.mock(Filter.class);
    final RelOptRuleCall call = Mockito.mock(RelOptRuleCall.class);
    Mockito.when(call.rel(0)).thenReturn(filter);
    Mockito.when(call.rel(1)).thenReturn(input);
    Mockito.when(input.getPartialDruidQuery()).thenReturn(partialQuery);
    Mockito.when(partialQuery.canAccept(PartialDruidQuery.Stage.WHERE_FILTER)).thenReturn(true);
    Mockito.when(input.withPartialQuery(partialQuery)).thenReturn(output);
    Mockito.when(output.isValidDruidQuery()).thenReturn(true);

    final DruidRules.DruidQueryRule<Filter> original = new DruidRules.DruidQueryRule<>(
        Filter.class,
        PartialDruidQuery.Stage.WHERE_FILTER,
        rel -> false,
        (query, rel) -> {
          Assertions.assertSame(partialQuery, query);
          Assertions.assertSame(filter, rel);
          return partialQuery;
        }
    );
    final DruidRules.DruidQueryRule<Filter> copy = original.config.toRule();

    Assertions.assertFalse(copy.matches(call));
    copy.onMatch(call);
    Mockito.verify(call).transformTo(output);
  }

  static Stream<RelRule<?>> rules()
  {
    final PlannerContext plannerContext = Mockito.mock(PlannerContext.class);
    Mockito.when(plannerContext.queryContext()).thenReturn(QueryContext.empty());

    return Stream.of(
        new AggregateMergeRule.WithProject(),
        new AggregateMergeRule.WithoutProject(),
        new AggregatePullUpLookupRule(plannerContext),
        new CaseToCoalesceRule(),
        new CoalesceLookupRule(),
        new DruidAggregateCaseToFilterRule(false),
        new DruidAggregateCaseToFilterRule(true),
        new DruidCorrelateUnnestRule(plannerContext),
        DruidFilterUnnestRule.instance(),
        DruidFilterUnnestRule.DruidProjectOnUnnestRule.instance(),
        DruidJoinRule.instance(plannerContext),
        new DruidLogicalValuesRule(plannerContext),
        new DruidRules.DruidQueryRule<>(
            Filter.class,
            PartialDruidQuery.Stage.WHERE_FILTER,
            PartialDruidQuery::withWhereFilter
        ),
        (RelRule<?>) DruidRules.DruidOuterQueryRule.AGGREGATE,
        (RelRule<?>) DruidRules.DruidOuterQueryRule.WHERE_FILTER,
        (RelRule<?>) DruidRules.DruidOuterQueryRule.SELECT_PROJECT,
        (RelRule<?>) DruidRules.DruidOuterQueryRule.SORT,
        (RelRule<?>) DruidRules.DruidOuterQueryRule.WINDOW,
        DruidSortUnionRule.instance(),
        new DruidTableScanRule(plannerContext),
        new DruidUnionDataSourceRule(plannerContext),
        new DruidUnionRule(plannerContext),
        new DruidUnnestRule(plannerContext),
        new FilterDecomposeCoalesceRule(),
        new FilterDecomposeConcatRule(),
        new FlattenConcatRule(),
        ProjectAggregatePruneUnusedCallRule.instance(),
        new ReverseLookupRule(plannerContext),
        new RewriteFirstValueLastValueRule(),
        new SortCollapseRule(),
        DruidAggregateRemoveRedundancyRule.instance(),
        new LogicalUnnestRule(),
        new UnnestInputCleanupRule(),
        new ExternalTableScanRule(plannerContext)
    );
  }
}
