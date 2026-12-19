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

import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Sarg;
import org.apache.druid.sql.calcite.rel.DruidUnnestRel;
import org.immutables.value.Value;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.util.List;

@Value.Enclosing
public class DruidFilterUnnestRule extends RelRule<DruidFilterUnnestRule.Config>
{
  private static final DruidFilterUnnestRule INSTANCE = new DruidFilterUnnestRule();

  private DruidFilterUnnestRule()
  {
    this(ImmutableDruidFilterUnnestRule.Config.builder().build());
  }

  private DruidFilterUnnestRule(final Config config)
  {
    super(config);
  }

  public static DruidFilterUnnestRule instance()
  {
    return INSTANCE;
  }

  @Override
  public void onMatch(RelOptRuleCall call)
  {
    final Filter filter = call.rel(0);
    final DruidUnnestRel unnestDatasourceRel = call.rel(1);
    DruidUnnestRel newRel = unnestDatasourceRel.withFilter(filter);
    call.transformTo(newRel);
  }

  /**
   * Removes a {@link Project} over a {@link DruidUnnestRel} when the projection is an identity on the unnested
   * column, so the correlate can be planned directly. Any other projection is pulled above the correlate by
   * {@link UnnestProjectPullUpRule} instead. The two identity cases are:
   *
   * <ul>
   *   <li>a CAST of the unnested column to its own type, ignoring nullability;</li>
   *   <li>a literal L, possibly cast, when the unnest filter implies that the column equals L. Calcite produces this
   *   for {@code WHERE d3 = 'b'}:
   * <pre>
   *  LogicalCorrelate(correlation=[$cor0], joinType=[inner], requiredColumns=[{3}])
   *    LogicalTableScan(table=[[druid, numfoo]])
   *    LogicalProject(d3=[CAST('b':VARCHAR):VARCHAR])
   *      LogicalFilter(condition=[=($0, 'b')])
   *        Uncollect
   *          LogicalProject(EXPR$0=[MV_TO_ARRAY($cor0.dim3)])
   *            LogicalValues(tuples=[[{ 0 }]])
   * </pre>
   *   </li>
   * </ul>
   *
   * Extensive unit tests can be found in {@link org.apache.druid.sql.calcite.CalciteArraysQueryTest}.
   */
  static class DruidProjectOnUnnestRule extends RelRule<DruidFilterUnnestRule.ProjectOnUnnestConfig>
  {
    private static final DruidProjectOnUnnestRule INSTANCE = new DruidProjectOnUnnestRule();

    private DruidProjectOnUnnestRule()
    {
      this(ImmutableDruidFilterUnnestRule.ProjectOnUnnestConfig.builder().build());
    }

    private DruidProjectOnUnnestRule(final ProjectOnUnnestConfig config)
    {
      super(config);
    }

    public static DruidProjectOnUnnestRule instance()
    {
      return INSTANCE;
    }

    @Override
    public boolean matches(RelOptRuleCall call)
    {
      return isIdentityOnUnnest(call.rel(0), call.rel(1));
    }

    @Override
    public void onMatch(RelOptRuleCall call)
    {
      final DruidUnnestRel unnestDatasourceRel = call.rel(1);
      call.transformTo(unnestDatasourceRel);
    }

    /**
     * Whether the project, applied to the output of the unnest rel, returns that output unchanged.
     */
    static boolean isIdentityOnUnnest(final Project project, final DruidUnnestRel unnestRel)
    {
      if (project.getProjects().size() != 1) {
        return false;
      }
      final RexNode expr = project.getProjects().get(0);
      final RelDataType columnType = unnestRel.getRowType().getFieldList().get(0).getType();
      if (!SqlTypeUtil.equalSansNullability(expr.getType(), columnType)) {
        return false;
      }
      if (expr.getKind() == SqlKind.CAST && isUnnestColumn(((RexCall) expr).getOperands().get(0))) {
        return true;
      }
      final RexSimplify simplify =
          new RexSimplify(project.getCluster().getRexBuilder(), RelOptPredicateList.EMPTY, RexUtil.EXECUTOR);
      final RexNode folded = simplify.simplify(expr);
      return folded instanceof RexLiteral
             && unnestRel.getUnnestFilter() != null
             && filterImpliesEquals(unnestRel.getUnnestFilter().getCondition(), (RexLiteral) folded, simplify);
    }

    /**
     * Whether the condition has a conjunct that says the unnested column equals the literal.
     */
    private static boolean filterImpliesEquals(
        final RexNode condition,
        final RexLiteral literal,
        final RexSimplify simplify
    )
    {
      final Comparable<?> value = normalize(literal.getValue());
      if (value == null) {
        return false;
      }
      for (final RexNode conjunct : RelOptUtil.conjunctions(condition)) {
        if (conjunct.getKind() == SqlKind.EQUALS) {
          final List<RexNode> operands = ((RexCall) conjunct).getOperands();
          for (int i = 0; i < 2; i++) {
            final RexNode other = simplify.simplify(operands.get(1 - i));
            if (isUnnestColumn(operands.get(i))
                && other instanceof RexLiteral
                && value.equals(normalize(((RexLiteral) other).getValue()))) {
              return true;
            }
          }
        } else if (conjunct.getKind() == SqlKind.SEARCH) {
          final List<RexNode> operands = ((RexCall) conjunct).getOperands();
          final Sarg<?> sarg = ((RexLiteral) operands.get(1)).getValueAs(Sarg.class);
          if (isUnnestColumn(operands.get(0))
              && sarg != null
              && sarg.isPoints()
              && sarg.pointCount == 1
              && sarg.nullAs != RexUnknownAs.TRUE
              && value.equals(normalize(sarg.rangeSet.span().lowerEndpoint()))) {
            return true;
          }
        }
      }
      return false;
    }

    private static boolean isUnnestColumn(final RexNode node)
    {
      return node instanceof RexInputRef && ((RexInputRef) node).getIndex() == 0;
    }

    /**
     * Normalizes a literal value so that equal values of different SQL types compare equal.
     */
    @Nullable
    private static Comparable<?> normalize(@Nullable final Comparable<?> value)
    {
      if (value instanceof NlsString) {
        return ((NlsString) value).getValue();
      } else if (value instanceof BigDecimal) {
        final BigDecimal stripped = ((BigDecimal) value).stripTrailingZeros();
        return stripped.signum() == 0 ? BigDecimal.ZERO : stripped;
      } else {
        return value;
      }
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
      return b0 -> b0.operand(Filter.class).oneInput(
          b1 -> b1.operand(DruidUnnestRel.class).anyInputs()
      );
    }

    @Override
    default DruidFilterUnnestRule toRule()
    {
      return new DruidFilterUnnestRule(this);
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  interface ProjectOnUnnestConfig extends RelRule.Config
  {
    @Override
    @Value.Default
    default RelRule.OperandTransform operandSupplier()
    {
      return b0 -> b0.operand(Project.class).oneInput(
          b1 -> b1.operand(DruidUnnestRel.class).anyInputs()
      );
    }

    @Override
    default DruidProjectOnUnnestRule toRule()
    {
      return new DruidProjectOnUnnestRule(this);
    }
  }
}
