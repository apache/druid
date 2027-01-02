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

package org.apache.druid.sql.calcite.planner;

import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql2rel.RelDecorrelator;
import org.apache.calcite.tools.RelBuilder;

import java.util.List;

/**
 * Wrapper around Calcite's {@link RelDecorrelator} that leaves UNNEST alone.
 *
 * Since Calcite 1.43 (see https://issues.apache.org/jira/browse/CALCITE-5847), {@link RelDecorrelator} merges each
 * Correlate over an {@link Uncollect} into an {@link Uncollect} with pass-through fields.
 * Druid plans UNNEST by matching the Correlate, and has no rules for the merged form.
 * The merge cannot be disabled, so each {@link Uncollect} is hidden during decorrelation and restored afterwards.
 */
public class DruidRelDecorrelator
{
  private DruidRelDecorrelator()
  {
    // No instantiation.
  }

  public static RelNode decorrelateQuery(final RelNode rel, final RelBuilder relBuilder)
  {
    final RelNode hidden = rel.accept(new HideUncollectShuttle());
    return RelDecorrelator.decorrelateQuery(hidden, relBuilder).accept(new RestoreUncollectShuttle());
  }

  private static class HideUncollectShuttle extends RelShuttleImpl
  {
    @Override
    public RelNode visit(final Uncollect uncollect)
    {
      return new HiddenUncollect((Uncollect) visitChildren(uncollect));
    }
  }

  private static class RestoreUncollectShuttle extends RelShuttleImpl
  {
    @Override
    public RelNode visit(final RelNode other)
    {
      final RelNode visited = visitChildren(other);
      return visited instanceof HiddenUncollect ? ((HiddenUncollect) visited).uncollect : visited;
    }
  }

  /**
   * Stands in for an {@link Uncollect}, without being an instance of it.
   */
  private static class HiddenUncollect extends SingleRel
  {
    private final Uncollect uncollect;

    HiddenUncollect(final Uncollect uncollect)
    {
      super(uncollect.getCluster(), uncollect.getTraitSet(), uncollect.getInput());
      this.uncollect = uncollect;
    }

    @Override
    public RelNode copy(final RelTraitSet traitSet, final List<RelNode> inputs)
    {
      return new HiddenUncollect((Uncollect) uncollect.copy(traitSet, inputs));
    }

    @Override
    public void replaceInput(final int ordinalInParent, final RelNode rel)
    {
      super.replaceInput(ordinalInParent, rel);
      uncollect.replaceInput(ordinalInParent, rel);
    }

    @Override
    protected RelDataType deriveRowType()
    {
      return uncollect.getRowType();
    }

    @Override
    public RelWriter explainTerms(final RelWriter pw)
    {
      // Include everything that distinguishes one Uncollect from another, since this is used for the digest.
      return super.explainTerms(pw)
                  .item("withOrdinality", uncollect.withOrdinality)
                  .item("itemAliases", uncollect.getItemAliases())
                  .item("passthrough", uncollect.getPassthroughFieldIndices())
                  .item("collectionFields", uncollect.getCollectionFieldIndices())
                  .item("expandStructFields", uncollect.expandStructFields)
                  .item("isOuter", uncollect.isOuter);
    }
  }
}
