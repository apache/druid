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
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.DruidQueryRel;
import org.apache.druid.sql.calcite.schema.SystemSchema;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.immutables.value.Value;

import javax.annotation.Nullable;

@Value.Enclosing
public class DruidTableScanRule extends RelRule<DruidTableScanRule.Config>
{
  private final PlannerContext plannerContext;

  public DruidTableScanRule(final PlannerContext plannerContext)
  {
    this(
        ImmutableDruidTableScanRule.Config.builder()
            .plannerContext(plannerContext)
            .build()
    );
  }

  protected DruidTableScanRule(final Config config)
  {
    super(config);
    this.plannerContext = config.plannerContext();
  }

  @Override
  public void onMatch(final RelOptRuleCall call)
  {
    final LogicalTableScan scan = call.rel(0);
    final RelOptTable table = scan.getTable();
    DruidTable druidTable = table.unwrap(DruidTable.class);
    if (druidTable == null) {
      // QueryHandler has already selected native planning, so only resolve the advertised native representation here.
      druidTable = SystemSchema.getSystemTableDataSourceTable(table);
    }
    if (druidTable != null) {
      call.transformTo(
          DruidQueryRel.scanTable(scan, table, druidTable, plannerContext)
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
      return b0 -> b0.operand(LogicalTableScan.class).anyInputs();
    }

    @Override
    default DruidTableScanRule toRule()
    {
      return new DruidTableScanRule(this);
    }
  }
}
