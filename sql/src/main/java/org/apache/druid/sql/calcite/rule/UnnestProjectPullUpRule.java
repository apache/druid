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
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexUtil;
import org.apache.druid.sql.calcite.rel.DruidCorrelateUnnestRel;
import org.apache.druid.sql.calcite.rel.DruidUnnestRel;
import org.immutables.value.Value;

import java.util.ArrayList;
import java.util.List;

/**
 * Pulls a {@link Project} on the right of an inner {@link Correlate} up above the correlate:
 *
 * <pre>
 *   Correlate(inner)                     Project(left fields, exprs with $i -> $(n+i), $cor.f -> $f)
 *     Left (n fields)          =>          Correlate(inner)
 *     Project(exprs)                         Left
 *       Unnest                               Unnest
 * </pre>
 *
 * Druid can only plan a correlate whose right side is a bare unnest, so without this rule a projection such as
 * {@code SELECT CAST('zz' AS VARCHAR) FROM UNNEST(...)} in a lateral subquery either fails to plan or, before this
 * rule existed, was dropped. It applies to inner correlates only: for a left correlate the projection of a
 * NULL-padded row must stay NULL, which the pulled-up projection would not guarantee.
 */
@Value.Enclosing
public class UnnestProjectPullUpRule extends RelRule<UnnestProjectPullUpRule.Config>
{
  /**
   * For the classic planner: the projection is over a {@link DruidUnnestRel}. Projections that are an identity on the
   * unnested column are left to {@link DruidFilterUnnestRule.DruidProjectOnUnnestRule}, which removes them.
   */
  public static final UnnestProjectPullUpRule CLASSIC = ImmutableUnnestProjectPullUpRule.Config
      .builder()
      .build()
      .withOperandSupplier(
          b0 -> b0.operand(Correlate.class)
                  .predicate(c -> c.getJoinType() == JoinRelType.INNER)
                  .inputs(
                      b1 -> b1.operand(RelNode.class).anyInputs(),
                      b2 -> b2.operand(Project.class)
                              .predicate(p -> !p.getProjects().isEmpty())
                              .oneInput(b3 -> b3.operand(DruidUnnestRel.class).anyInputs())
                  )
      )
      .as(Config.class)
      .toRule();

  /**
   * For the decoupled planner, which runs it before {@link org.apache.druid.sql.calcite.rule.logical.LogicalUnnestRule}
   * on logical rels.
   */
  public static final UnnestProjectPullUpRule DECOUPLED = ImmutableUnnestProjectPullUpRule.Config
      .builder()
      .build()
      .withOperandSupplier(
          b0 -> b0.operand(Correlate.class)
                  .predicate(c -> c.getJoinType() == JoinRelType.INNER)
                  .inputs(
                      b1 -> b1.operand(RelNode.class).anyInputs(),
                      b2 -> b2.operand(Project.class)
                              .predicate(p -> !p.getProjects().isEmpty())
                              .anyInputs()
                  )
      )
      .as(Config.class)
      .toRule();

  private UnnestProjectPullUpRule(final Config config)
  {
    super(config);
  }

  @Override
  public boolean matches(final RelOptRuleCall call)
  {
    if (call.rels.length > 3) {
      final Project project = call.rel(2);
      final DruidUnnestRel unnestRel = call.rel(3);
      return !DruidFilterUnnestRule.DruidProjectOnUnnestRule.isIdentityOnUnnest(project, unnestRel);
    }
    return true;
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final Correlate correlate = call.rel(0);
    final Project project = call.rel(2);
    final RexBuilder rexBuilder = correlate.getCluster().getRexBuilder();
    final int leftFieldCount = correlate.getLeft().getRowType().getFieldCount();

    final Correlate newCorrelate = correlate.copy(
        correlate.getTraitSet(),
        correlate.getLeft(),
        project.getInput(),
        correlate.getCorrelationId(),
        correlate.getRequiredColumns(),
        correlate.getJoinType()
    );

    // Left fields pass through. In the projected expressions, the right input's fields move past the left ones, and
    // correlated accesses to left fields become plain references, since the left row is now an input.
    final RexShuttle correlatedToInputRef =
        new DruidCorrelateUnnestRel.CorrelatedFieldAccessToInputRef(correlate.getCorrelationId());
    final List<RexNode> projects = new ArrayList<>();
    for (int i = 0; i < leftFieldCount; i++) {
      projects.add(rexBuilder.makeInputRef(newCorrelate, i));
    }
    for (final RexNode expr : project.getProjects()) {
      projects.add(correlatedToInputRef.apply(RexUtil.shift(expr, leftFieldCount)));
    }

    call.transformTo(
        call.builder()
            .push(newCorrelate)
            .project(projects, correlate.getRowType().getFieldNames(), true)
            .build()
    );
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config
  {
    @Override
    default UnnestProjectPullUpRule toRule()
    {
      return new UnnestProjectPullUpRule(this);
    }
  }
}
