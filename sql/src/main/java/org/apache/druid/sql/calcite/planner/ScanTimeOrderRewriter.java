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

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.ImmutableIntList;
import org.apache.druid.query.Order;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.sql.calcite.table.DatasourceTable;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Rewrite that makes regular tables behave as if they were naturally sorted by {@code __time}. Used for
 * implementing {@link QueryContextParameters#SQL_SCAN_TIME_ORDER}.
 */
public class ScanTimeOrderRewriter
{
  private ScanTimeOrderRewriter()
  {
    // No instantiation.
  }

  /**
   * Returns {@code root} rewritten so tables are read in a particular time order.
   *
   * @param root  root of a query
   * @param order desired time order for tables
   */
  public static RelRoot rewrite(final RelRoot root, final Order order)
  {
    if (order == Order.NONE) {
      return root;
    }

    final RelFieldCollation.Direction direction =
        order == Order.ASCENDING ? RelFieldCollation.Direction.ASCENDING : RelFieldCollation.Direction.DESCENDING;

    final RelNode retRel;
    final TimeSortableRel sortableRootRel = timeSortable(root.rel, direction);

    // The root's order is observed even without a LIMIT, so sort the whole root if we can. LimitShuttle only sorts
    // limits, since below the root, those are the only places where order is observed.
    if (sortableRootRel != null) {
      retRel = sortableRootRel.applySort(direction, null, null);
    } else {
      retRel = root.rel.accept(new LimitShuttle(direction));
    }

    //noinspection ObjectEquality
    if (retRel == root.rel) {
      return root;
    }

    final RelCollation collation =
        root.collation.getFieldCollations().isEmpty() && retRel instanceof Sort sort
        ? sort.getCollation()
        : root.collation;

    return new RelRoot(retRel, root.validatedRowType, root.kind, root.fields, collation, root.hints);
  }

  /**
   * Returns {@code node} as a {@link TimeSortableRel}, or null if it isn't time-sortable.
   */
  @Nullable
  private static TimeSortableRel timeSortable(final RelNode node, final RelFieldCollation.Direction direction)
  {
    // Follow Filter, Project, and Union (only ALL) chains down to a leaf table scan.
    switch (node) {
      case TableScan scan when scan.getTable().unwrap(DatasourceTable.class) != null -> {
        final int timeField = scan.getRowType().getFieldNames().indexOf(ColumnHolder.TIME_COLUMN_NAME);
        return timeField >= 0 ? new TimeSortableRel(scan, timeField) : null;
      }
      case Filter filter -> {
        final TimeSortableRel sortableRel = timeSortable(filter.getInput(), direction);
        if (sortableRel == null) {
          return null;
        }

        final RelNode newFilter = filter.copy(filter.getTraitSet(), sortableRel.node, filter.getCondition());
        return new TimeSortableRel(newFilter.accept(new SubQueryShuttle(direction)), sortableRel.timeField);
      }
      case Project project when !project.containsOver() -> {
        return timeSortableProject(project, direction);
      }
      case Union union when union.all -> {
        return timeSortableUnion(union, direction);
      }
      default -> {
        return null;
      }
    }
  }

  /**
   * Returns {@code project} as a {@link TimeSortableRel}, or null if its input isn't time-sortable. If the projection
   * drops {@code __time}, it is carried along as an extra field at the end.
   */
  @Nullable
  private static TimeSortableRel timeSortableProject(
      final Project project,
      final RelFieldCollation.Direction direction
  )
  {
    final TimeSortableRel sortableRel = timeSortable(project.getInput(), direction);
    if (sortableRel == null) {
      return null;
    }

    final RexInputRef timeRef = RexInputRef.of(sortableRel.timeField, sortableRel.node.getRowType());
    final int timeField = project.getProjects().indexOf(timeRef);

    if (timeField >= 0) {
      final RelNode newProject =
          project.copy(project.getTraitSet(), sortableRel.node, project.getProjects(), project.getRowType());
      return new TimeSortableRel(newProject.accept(new SubQueryShuttle(direction)), timeField);
    } else {
      // The projection drops __time, so carry it along as an extra field.
      final List<RexNode> newProjects = new ArrayList<>(project.getProjects().size() + 1);
      newProjects.addAll(project.getProjects());
      newProjects.add(timeRef);

      final List<String> fieldNames = new ArrayList<>(project.getRowType().getFieldNames().size() + 1);
      fieldNames.addAll(project.getRowType().getFieldNames());
      fieldNames.add(ColumnHolder.TIME_COLUMN_NAME);

      final RelNode newProject = LogicalProject.create(
          sortableRel.node,
          project.getHints(),
          newProjects,
          fieldNames,
          project.getVariablesSet()
      );

      return new TimeSortableRel(newProject.accept(new SubQueryShuttle(direction)), newProjects.size() - 1);
    }
  }

  /**
   * Returns {@code union} as a {@link TimeSortableRel}, or null if any input isn't time-sortable. The inputs are
   * projected so {@code __time} is in an extra field at the end of each, named {@code __time}.
   */
  @Nullable
  private static TimeSortableRel timeSortableUnion(
      final Union union,
      final RelFieldCollation.Direction direction
  )
  {
    final List<String> fieldNames = union.getRowType().getFieldNames();
    final int fieldCount = fieldNames.size();
    final List<TimeSortableRel> inputs = new ArrayList<>();

    for (final RelNode input : union.getInputs()) {
      final TimeSortableRel sortable = timeSortable(input, direction);
      if (sortable == null) {
        return null;
      }
      inputs.add(sortable);
    }

    // Name the extra field __time, renaming any other field with that name, because the native planner can only
    // time-order a union by a field named __time. Renaming is invisible to users, since ultimately RelRoot#fields
    // determines the output names.
    final List<String> namesWithTimeFirst = new ArrayList<>(fieldCount + 1);
    namesWithTimeFirst.add(ColumnHolder.TIME_COLUMN_NAME);
    namesWithTimeFirst.addAll(fieldNames);

    final List<String> newFieldNames =
        new ArrayList<>(SqlValidatorUtil.uniquify(namesWithTimeFirst, true).subList(1, fieldCount + 1));
    newFieldNames.add(ColumnHolder.TIME_COLUMN_NAME);

    final List<RelNode> newInputs = new ArrayList<>(inputs.size());
    for (final TimeSortableRel input : inputs) {
      final List<RexNode> projects = new ArrayList<>(fieldCount + 1);
      for (int i = 0; i < fieldCount; i++) {
        projects.add(RexInputRef.of(i, input.node.getRowType()));
      }
      projects.add(RexInputRef.of(input.timeField, input.node.getRowType()));
      newInputs.add(LogicalProject.create(input.node, List.of(), projects, newFieldNames, Set.of()));
    }

    return new TimeSortableRel(union.copy(union.getTraitSet(), newInputs, true), fieldCount);
  }

  /**
   * Returns {@code node} without any fields beyond those of {@code rowType}, such as the extra {@code __time} field
   * that {@link TimeSortableRel#applySort} may sort by.
   */
  private static RelNode trimExtraSortField(final RelNode node, final RelDataType rowType)
  {
    if (node.getRowType().getFieldCount() == rowType.getFieldCount()) {
      return node;
    }

    return RelOptUtil.createProject(node, ImmutableIntList.range(0, rowType.getFieldCount()));
  }

  /**
   * Rel that, if explicitly sorted by {@code __time}, would be equivalent to the same rel in a universe where its
   * tables were naturally sorted by {@code __time}. The time column is in position {@code timeField}.
   */
  private record TimeSortableRel(RelNode node, int timeField)
  {
    RelNode applySort(
        final RelFieldCollation.Direction direction,
        @Nullable final RexNode offset,
        @Nullable final RexNode fetch
    )
    {
      return LogicalSort.create(node, RelCollations.of(new RelFieldCollation(timeField, direction)), offset, fetch);
    }
  }

  /**
   * Shuttle that sorts each limit by {@code __time}, if the limit's input is time-sortable. Rewritten nodes keep their
   * row types, so parents can keep referring to fields by position.
   */
  private static class LimitShuttle extends RelHomogeneousShuttle
  {
    private final RelFieldCollation.Direction direction;

    LimitShuttle(final RelFieldCollation.Direction direction)
    {
      this.direction = direction;
    }

    @Override
    public RelNode visit(final RelNode other)
    {
      if (other instanceof Sort sort) {
        if (sort.fetch instanceof RexLiteral fetch
            && !fetch.isNull()
            && RexLiteral.bigDecimalValue(fetch).signum() == 0) {
          // This is LIMIT 0, which we can leave alone.
          return other;
        }

        if (sort.getCollation().getFieldCollations().isEmpty() && (sort.offset != null || sort.fetch != null)) {
          // This is a plain LIMIT or OFFSET with no ordering. Apply the time sort, if possible.
          final TimeSortableRel sortableRel = timeSortable(sort.getInput(), direction);
          if (sortableRel != null) {
            return trimExtraSortField(sortableRel.applySort(direction, sort.offset, sort.fetch), other.getRowType());
          }
        }
      }

      return super.visit(other).accept(new SubQueryShuttle(direction));
    }
  }

  /**
   * Shuttle that applies {@link LimitShuttle} to the subqueries in an expression.
   */
  private static class SubQueryShuttle extends RexShuttle
  {
    private final RelFieldCollation.Direction direction;

    SubQueryShuttle(final RelFieldCollation.Direction direction)
    {
      this.direction = direction;
    }

    @Override
    public RexNode visitSubQuery(final RexSubQuery subQuery)
    {
      final RexSubQuery visited = (RexSubQuery) super.visitSubQuery(subQuery);

      // The subquery's own result order is never observed, but it may contain a LIMIT that observes order.
      final RelNode rel = visited.rel.accept(new LimitShuttle(direction));

      //noinspection ObjectEquality
      return rel == visited.rel ? visited : visited.clone(rel);
    }
  }
}
