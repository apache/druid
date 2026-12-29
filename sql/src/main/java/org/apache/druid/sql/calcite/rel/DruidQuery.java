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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSortedMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.primitives.Ints;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntList;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.JodaUtils;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.Order;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.ProjectDataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.LongMaxAggregatorFactory;
import org.apache.druid.query.aggregation.LongMinAggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.SimpleLongAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.DimFilters;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.having.DimFilterHavingSpec;
import org.apache.druid.query.groupby.orderby.DefaultLimitSpec;
import org.apache.druid.query.groupby.orderby.OrderByColumnSpec;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.ColumnWithDirection.Direction;
import org.apache.druid.query.operator.NaiveSortOperatorFactory;
import org.apache.druid.query.operator.NaiveTopNOperatorFactory;
import org.apache.druid.query.operator.OperatorFactory;
import org.apache.druid.query.operator.ScanOperatorFactory;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.ordering.StringComparator;
import org.apache.druid.query.planning.ExecutionVertex;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.query.timeboundary.TimeBoundaryQuery;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.topn.DimensionTopNMetricSpec;
import org.apache.druid.query.topn.InvertedTopNMetricSpec;
import org.apache.druid.query.topn.NumericTopNMetricSpec;
import org.apache.druid.query.topn.TopNMetricSpec;
import org.apache.druid.query.topn.TopNQuery;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.JoinableFactoryWrapper;
import org.apache.druid.sql.calcite.aggregation.Aggregation;
import org.apache.druid.sql.calcite.aggregation.DimensionExpression;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.Expressions;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.filtration.RangeRefKey;
import org.apache.druid.sql.calcite.filtration.Ranges;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.OffsetLimit;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rule.GroupByRules;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.table.RowSignatures;
import org.joda.time.Interval;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A fully formed Druid query, built from a {@link PartialDruidQuery}. The work to develop this query is done
 * during construction, which may throw {@link CannotBuildQueryException}.
 */
public class DruidQuery
{
  /**
   * Maximum number of time-granular buckets that we allow for non-Druid tables.
   * <p>
   * Used by {@link #canUseQueryGranularity}.
   */
  private static final int MAX_TIME_GRAINS_NON_DRUID_TABLE = 100000;

  private final DataSource dataSource;
  private final PlannerContext plannerContext;

  @Nullable
  private final DimFilter filter;

  @Nullable
  private final Projection selectProjection;

  @Nullable
  private final Grouping grouping;

  @Nullable
  private final Sorting sorting;

  @Nullable
  private final Windowing windowing;

  private final Query<?> query;
  private final RowSignature outputRowSignature;
  private final RelDataType outputRowType;
  private final VirtualColumnRegistry virtualColumnRegistry;
  private final RowSignature sourceRowSignature;

  private DruidQuery(
      final DataSource dataSource,
      final PlannerContext plannerContext,
      @Nullable final DimFilter filter,
      @Nullable final Projection selectProjection,
      @Nullable final Grouping grouping,
      @Nullable final Sorting sorting,
      @Nullable final Windowing windowing,
      final RowSignature sourceRowSignature,
      final RelDataType outputRowType,
      final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    this.dataSource = Preconditions.checkNotNull(dataSource, "dataSource");
    this.plannerContext = Preconditions.checkNotNull(plannerContext, "plannerContext");
    this.filter = filter;
    this.selectProjection = selectProjection;
    this.grouping = grouping;
    this.sorting = sorting;
    this.windowing = windowing;
    this.sourceRowSignature = sourceRowSignature;

    this.outputRowSignature = computeOutputRowSignature(
        sourceRowSignature,
        selectProjection,
        grouping,
        sorting,
        windowing
    );
    this.outputRowType = Preconditions.checkNotNull(outputRowType, "outputRowType");
    this.virtualColumnRegistry = Preconditions.checkNotNull(virtualColumnRegistry, "virtualColumnRegistry");
    this.query = computeQuery();
  }

  public static DruidQuery fromPartialQuery(
      final PartialDruidQuery partialQuery,
      final DataSource dataSource,
      final RowSignature sourceRowSignature,
      final PlannerContext plannerContext,
      final RexBuilder rexBuilder,
      final boolean finalizeAggregations,
      final boolean applyPolicies,
      @Nullable VirtualColumnRegistry virtualColumnRegistry
  )
  {
    final RelDataType outputRowType = partialQuery.leafRel().getRowType();
    if (virtualColumnRegistry == null) {
      virtualColumnRegistry = VirtualColumnRegistry.create(
          sourceRowSignature,
          plannerContext.getExpressionParser(),
          plannerContext.getPlannerConfig().isForceExpressionVirtualColumns(),
          dataSource.getReservedColumns()
      );
    }

    // Now the fun begins.
    final DimFilter filter;
    final Projection selectProjection;
    final Grouping grouping;
    final Sorting sorting;
    final Windowing windowing;

    if (partialQuery.getWhereFilter() != null) {
      filter = Preconditions.checkNotNull(
          computeWhereFilter(
              partialQuery,
              plannerContext,
              sourceRowSignature,
              virtualColumnRegistry
          )
      );
    } else {
      filter = null;
    }

    // Only compute "selectProjection" if this is a non-aggregating query. (For aggregating queries, "grouping" will
    // reflect select-project from partialQuery on its own.)
    if (partialQuery.getSelectProject() != null && partialQuery.getAggregate() == null) {
      selectProjection = Preconditions.checkNotNull(
          computeSelectProjection(
              partialQuery,
              plannerContext,
              computeOutputRowSignature(sourceRowSignature, null, null, null, null),
              virtualColumnRegistry
          )
      );
    } else {
      selectProjection = null;
    }

    if (partialQuery.getAggregate() != null) {
      grouping = Preconditions.checkNotNull(
          computeGrouping(
              partialQuery,
              plannerContext,
              computeOutputRowSignature(sourceRowSignature, null, null, null, null),
              virtualColumnRegistry,
              finalizeAggregations
          )
      );
    } else {
      grouping = null;
    }

    if (partialQuery.getSort() != null) {
      sorting = Preconditions.checkNotNull(
          computeSorting(
              partialQuery,
              plannerContext,
              computeOutputRowSignature(sourceRowSignature, selectProjection, grouping, null, null),
              // When sorting follows grouping, virtual columns cannot be used
              partialQuery.getAggregate() != null ? null : virtualColumnRegistry
          )
      );
    } else {
      sorting = null;
    }

    if (partialQuery.getWindow() != null) {
      if (plannerContext.featureAvailable(EngineFeature.WINDOW_FUNCTIONS)) {
        windowing = Preconditions.checkNotNull(
            Windowing.fromCalciteStuff(
                partialQuery,
                plannerContext,
                sourceRowSignature, // Plans immediately after Scan, so safe to use the row signature from scan
                rexBuilder,
                virtualColumnRegistry
            )
        );
      } else {
        plannerContext.setPlanningError("Windowing not supported");
        throw new CannotBuildQueryException("Windowing not supported");
      }
    } else {
      windowing = null;
    }

    return new DruidQuery(
        applyPolicies ? dataSource.withPolicies(
            plannerContext.getAuthorizationResult().getPolicyMap(),
            plannerContext.getPlannerToolbox().getPolicyEnforcer()
        ) : dataSource,
        plannerContext,
        filter,
        selectProjection,
        grouping,
        sorting,
        windowing,
        sourceRowSignature,
        outputRowType,
        virtualColumnRegistry
    );
  }

  @Nonnull
  private static DimFilter computeWhereFilter(
      final PartialDruidQuery partialQuery,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    return getDimFilter(plannerContext, rowSignature, virtualColumnRegistry, partialQuery.getWhereFilter());
  }

  @Nullable
  private static DimFilter computeHavingFilter(
      final Filter havingFilter,
      final PlannerContext plannerContext,
      final RowSignature aggregateSignature
  )
  {
    if (havingFilter == null) {
      return null;
    }

    // null virtualColumnRegistry, since virtual columns cannot be referenced by "having" filters.
    return getDimFilter(plannerContext, aggregateSignature, null, havingFilter);
  }

  @Nonnull
  public static DimFilter getDimFilter(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      @Nullable final VirtualColumnRegistry virtualColumnRegistry,
      final Filter filter
  )
  {
    final RexNode condition = filter.getCondition();
    final DimFilter dimFilter = Expressions.toFilter(
        plannerContext,
        rowSignature,
        virtualColumnRegistry,
        condition
    );
    if (dimFilter == null) {
      throw new CannotBuildQueryException(filter, condition);
    } else {
      return dimFilter;
    }
  }

  @Nonnull
  private static Projection computeSelectProjection(
      final PartialDruidQuery partialQuery,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    final Project project = Preconditions.checkNotNull(partialQuery.getSelectProject(), "selectProject");

    if (partialQuery.getAggregate() != null) {
      throw new ISE("Cannot have both 'selectProject' and 'aggregate', how can this be?");
    } else {
      return Projection.preAggregation(project, plannerContext, rowSignature, virtualColumnRegistry);
    }
  }

  public static Grouping buildGrouping(
      final Aggregate aggregate,
      final Project selectProject,
      final Filter havingFilterRel,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final VirtualColumnRegistry virtualColumnRegistry,
      final boolean finalizeAggregations
  )
  {
    final RexBuilder rexBuilder = aggregate.getCluster().getRexBuilder();

    final List<DimensionExpression> dimensions = computeDimensions(
        aggregate,
        selectProject,
        plannerContext,
        rowSignature,
        virtualColumnRegistry,
        rexBuilder.getTypeFactory()
    );

    final Subtotals subtotals = computeSubtotals(
        aggregate,
        selectProject,
        rowSignature
    );

    final List<Aggregation> aggregations = computeAggregations(
        aggregate,
        selectProject,
        plannerContext,
        rowSignature,
        virtualColumnRegistry,
        rexBuilder,
        finalizeAggregations
    );

    final RowSignature aggregateRowSignature = RowSignatures.fromRelDataType(
        ImmutableList.copyOf(
            Iterators.concat(
                dimensions.stream().map(DimensionExpression::getOutputName).iterator(),
                aggregations.stream().map(Aggregation::getOutputName).iterator()
            )
        ),
        aggregate.getRowType()
    );

    final DimFilter havingFilter = computeHavingFilter(
        havingFilterRel,
        plannerContext,
        aggregateRowSignature
    );

    final Grouping grouping = Grouping.create(dimensions, subtotals, aggregations, havingFilter, aggregateRowSignature);
    return grouping;
  }

  @Nonnull
  private static Grouping computeGrouping(
      final PartialDruidQuery partialQuery,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final VirtualColumnRegistry virtualColumnRegistry,
      final boolean finalizeAggregations
  )
  {
    final Aggregate aggregate = Preconditions.checkNotNull(partialQuery.getAggregate(), "aggregate");
    final Project selectProject = partialQuery.getSelectProject();
    final Filter havingFilterRel = partialQuery.getHavingFilter();

    final Grouping grouping = buildGrouping(
        aggregate,
        selectProject,
        havingFilterRel,
        plannerContext,
        rowSignature,
        virtualColumnRegistry,
        finalizeAggregations
    );

    final Project aggregateProject = partialQuery.getAggregateProject();
    if (aggregateProject == null) {
      return grouping;
    } else {
      return grouping.applyProject(plannerContext, aggregateProject);
    }
  }

  /**
   * Returns dimensions corresponding to {@code aggregate.getGroupSet()}, in the same order.
   *
   * @param partialQuery          partial query
   * @param plannerContext        planner context
   * @param rowSignature          source row signature
   * @param virtualColumnRegistry re-usable virtual column references
   * @param typeFactory           factory for SQL types
   *
   * @return dimensions
   *
   * @throws CannotBuildQueryException if dimensions cannot be computed
   */
  private static List<DimensionExpression> computeDimensions(
      final Aggregate aggregate,
      final Project selectProject,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final VirtualColumnRegistry virtualColumnRegistry,
      final RelDataTypeFactory typeFactory
  )
  {
    final List<DimensionExpression> dimensions = new ArrayList<>();
    final String outputNamePrefix = Calcites.findUnusedPrefixForDigits("d", rowSignature.getColumnNames());

    int outputNameCounter = 0;

    for (int i : aggregate.getGroupSet()) {
      // Dimension might need to create virtual columns. Avoid giving it a name that would lead to colliding columns.
      final RexNode rexNode = Expressions.fromFieldAccess(
          typeFactory,
          rowSignature,
          selectProject,
          i
      );
      final DruidExpression druidExpression = Expressions.toDruidExpression(plannerContext, rowSignature, rexNode);
      if (druidExpression == null) {
        throw new CannotBuildQueryException(aggregate, rexNode);
      }

      final RelDataType dataType = rexNode.getType();
      final ColumnType outputType = Calcites.getColumnTypeForRelDataType(dataType);
      if (outputType == null) {
        // Can't group on unknown types.
        plannerContext.setPlanningError("SQL requires a group-by on a column with unknown type that is unsupported.");
        throw new CannotBuildQueryException(aggregate, rexNode);
      }
      if (!outputType.getNullableStrategy().groupable()) {
        // Can't group on 'ungroupable' types.
        plannerContext.setPlanningError("SQL requires a group-by on a column with type [%s] that is unsupported.", outputType);
        throw new CannotBuildQueryException(aggregate, rexNode);
      }
      final String dimOutputName = outputNamePrefix + outputNameCounter++;
      if (!druidExpression.isSimpleExtraction()) {
        final String virtualColumn = virtualColumnRegistry.getOrCreateVirtualColumnForExpression(
            druidExpression,
            dataType
        );
        dimensions.add(DimensionExpression.ofVirtualColumn(
            virtualColumn,
            dimOutputName,
            druidExpression,
            outputType
        ));
      } else {
        dimensions.add(DimensionExpression.ofSimpleColumn(dimOutputName, druidExpression, outputType));
      }
    }

    return dimensions;
  }

  /**
   * Builds a {@link Subtotals} object based on {@link Aggregate#getGroupSets()}.
   */
  private static Subtotals computeSubtotals(
      final Aggregate aggregate,
      final Project selectProject,
      final RowSignature rowSignature
  )
  {
    // dimBitMapping maps from input field position to group set position (dimension number).
    final int[] dimBitMapping;
    if (selectProject != null) {
      dimBitMapping = new int[selectProject.getRowType().getFieldCount()];
    } else {
      dimBitMapping = new int[rowSignature.size()];
    }

    int i = 0;
    for (int dimBit : aggregate.getGroupSet()) {
      dimBitMapping[dimBit] = i++;
    }

    // Use dimBitMapping to remap groupSets (which is input-field-position based) into subtotals (which is
    // dimension-list-position based).
    final List<IntList> subtotals = new ArrayList<>();
    for (ImmutableBitSet groupSet : aggregate.getGroupSets()) {
      final IntList subtotal = new IntArrayList();
      for (int dimBit : groupSet) {
        subtotal.add(dimBitMapping[dimBit]);
      }

      subtotals.add(subtotal);
    }

    return new Subtotals(subtotals);
  }

  /**
   * Returns aggregations corresponding to {@code aggregate.getAggCallList()}, in the same order.
   *
   * @param partialQuery          partial query
   * @param plannerContext        planner context
   * @param rowSignature          source row signature
   * @param virtualColumnRegistry re-usable virtual column references
   * @param rexBuilder            calcite RexBuilder
   * @param finalizeAggregations  true if this query should include explicit finalization for all of its
   *                              aggregators, where required. Useful for subqueries where Druid's native query layer
   *                              does not do this automatically.
   *
   * @return aggregations
   *
   * @throws CannotBuildQueryException if dimensions cannot be computed
   */
  private static List<Aggregation> computeAggregations(
      final Aggregate aggregate,
      final Project selectProject,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final VirtualColumnRegistry virtualColumnRegistry,
      final RexBuilder rexBuilder,
      final boolean finalizeAggregations
  )
  {
    final List<Aggregation> aggregations = new ArrayList<>();
    final String outputNamePrefix = Calcites.findUnusedPrefixForDigits("a", rowSignature.getColumnNames());

    for (int i = 0; i < aggregate.getAggCallList().size(); i++) {
      final String aggName = outputNamePrefix + i;
      final AggregateCall aggCall = aggregate.getAggCallList().get(i);
      final Aggregation aggregation = GroupByRules.translateAggregateCall(
          plannerContext,
          rowSignature,
          virtualColumnRegistry,
          rexBuilder,
          InputAccessor.buildFor(
              aggregate,
              selectProject,
              rowSignature),
          aggregations,
          aggName,
          aggCall,
          finalizeAggregations
      );

      if (aggregation == null) {
        if (null == plannerContext.getPlanningError()) {
          plannerContext.setPlanningError("Aggregation [%s] is not supported", aggCall);
        }
        throw new CannotBuildQueryException(aggregate, aggCall);
      }

      aggregations.add(aggregation);
    }

    return aggregations;
  }

  @Nonnull
  private static Sorting computeSorting(
      final PartialDruidQuery partialQuery,
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      @Nullable final VirtualColumnRegistry virtualColumnRegistry
  )
  {
    final Sort sort = Preconditions.checkNotNull(partialQuery.getSort(), "sort");
    final Project sortProject = partialQuery.getSortProject();

    // Extract limit and offset.
    final OffsetLimit offsetLimit = OffsetLimit.fromSort(sort);

    // Extract orderBy column specs.
    final List<OrderByColumnSpec> orderBys = buildOrderByColumnSpecs(rowSignature, sort);

    // Extract any post-sort Projection.
    final Projection projection;

    if (sortProject == null) {
      projection = null;
    } else if (partialQuery.getAggregate() == null) {
      if (virtualColumnRegistry == null) {
        throw new ISE("Must provide 'virtualColumnRegistry' for pre-aggregation Projection!");
      }

      projection = Projection.preAggregation(sortProject, plannerContext, rowSignature, virtualColumnRegistry);
    } else {
      projection = Projection.postAggregation(sortProject, plannerContext, rowSignature, "s");
    }

    return Sorting.create(orderBys, offsetLimit, projection);
  }

  public static List<OrderByColumnSpec> buildOrderByColumnSpecs(final RowSignature rowSignature, final Sort sort)
  {
    final List<OrderByColumnSpec> orderBys;
    orderBys = new ArrayList<>(sort.getSortExps().size());
    for (int sortKey = 0; sortKey < sort.getSortExps().size(); sortKey++) {
      final RexNode sortExpression = sort.getSortExps().get(sortKey);
      final RelFieldCollation collation = sort.getCollation().getFieldCollations().get(sortKey);
      final OrderByColumnSpec.Direction direction;
      final StringComparator comparator;

      if (collation.getDirection() == RelFieldCollation.Direction.ASCENDING) {
        direction = OrderByColumnSpec.Direction.ASCENDING;
      } else if (collation.getDirection() == RelFieldCollation.Direction.DESCENDING) {
        direction = OrderByColumnSpec.Direction.DESCENDING;
      } else {
        throw new ISE("Don't know what to do with direction[%s]", collation.getDirection());
      }

      comparator = Calcites.getStringComparatorForRelDataType(sortExpression.getType());

      if (sortExpression.isA(SqlKind.INPUT_REF)) {
        final RexInputRef ref = (RexInputRef) sortExpression;
        final String fieldName = rowSignature.getColumnName(ref.getIndex());
        orderBys.add(new OrderByColumnSpec(fieldName, direction, comparator));
      } else {
        // We don't support sorting by anything other than refs which actually appear in the query result.
        throw new CannotBuildQueryException(sort, sortExpression);
      }
    }
    return orderBys;
  }

  /**
   * Return the {@link RowSignature} corresponding to the output of a query with the given parameters.
   */
  private static RowSignature computeOutputRowSignature(
      final RowSignature sourceRowSignature,
      @Nullable final Projection selectProjection,
      @Nullable final Grouping grouping,
      @Nullable final Sorting sorting,
      @Nullable final Windowing windowing
  )
  {
    if (windowing != null) {
      return windowing.getSignature();
    } else if (sorting != null && sorting.getProjection() != null) {
      return sorting.getProjection().getOutputRowSignature();
    } else if (grouping != null) {
      // Sanity check: cannot have both "grouping" and "selectProjection".
      Preconditions.checkState(selectProjection == null, "Cannot have both 'grouping' and 'selectProjection'");
      return grouping.getOutputRowSignature();
    } else if (selectProjection != null) {
      return selectProjection.getOutputRowSignature();
    } else {
      return sourceRowSignature;
    }
  }

  /**
   * Returns the virtual columns required for a query. Does not necessarily return all virtual columns from
   * {@link #sourceRowSignature}, only the ones actually referenced  (and any that they depend on).
   *
   * @param includeDimensions whether to include virtual columns refered by {@link Grouping#getDimensions()}
   */
  VirtualColumns computeVirtualColumns(final boolean includeDimensions)
  {
    final Set<VirtualColumn> virtualColumns = new HashSet<>();

    // we always want to add any virtual columns used by the query level DimFilter
    if (filter != null) {
      for (String columnName : filter.getRequiredColumns()) {
        if (virtualColumnRegistry.isVirtualColumnDefined(columnName)) {
          virtualColumns.add(virtualColumnRegistry.getVirtualColumn(columnName));
        }
      }
    }

    if (selectProjection != null) {
      for (String columnName : selectProjection.getVirtualColumns()) {
        if (virtualColumnRegistry.isVirtualColumnDefined(columnName)) {
          virtualColumns.add(virtualColumnRegistry.getVirtualColumn(columnName));
        }
      }
    }

    if (grouping != null) {
      if (includeDimensions) {
        for (DimensionExpression expression : grouping.getDimensions()) {
          if (virtualColumnRegistry.isVirtualColumnDefined(expression.getVirtualColumn())) {
            virtualColumns.add(virtualColumnRegistry.getVirtualColumn(expression.getVirtualColumn()));
          }
        }
      }

      for (Aggregation aggregation : grouping.getAggregations()) {
        virtualColumns.addAll(virtualColumnRegistry.getAllVirtualColumns(aggregation.getRequiredColumns()));
      }
    }

    if (sorting != null && sorting.getProjection() != null && grouping == null) {
      // Sorting without grouping means we might have some post-sort Projection virtual columns.

      for (String columnName : sorting.getProjection().getVirtualColumns()) {
        if (virtualColumnRegistry.isVirtualColumnDefined(columnName)) {
          virtualColumns.add(virtualColumnRegistry.getVirtualColumn(columnName));
        }
      }
    }

    if (dataSource instanceof JoinDataSource) {
      for (String expression : ((JoinDataSource) dataSource).getVirtualColumnCandidates()) {
        if (virtualColumnRegistry.isVirtualColumnDefined(expression)) {
          virtualColumns.add(virtualColumnRegistry.getVirtualColumn(expression));
        }
      }
    }

    // Include any specialized virtual columns that we need for the top-level virtualColumns.
    final Set<VirtualColumn> checkVirtualColumns = new HashSet<>(virtualColumns);
    while (!checkVirtualColumns.isEmpty()) {
      final ImmutableSet<VirtualColumn> checkVirtualColumnsCopy = ImmutableSet.copyOf(checkVirtualColumns);
      checkVirtualColumns.clear();

      // Check all virtual columns that were in checkVirtualColumns to ensure we have their dependencies.
      // If other virtual columns are encountered, add them to checkVirtualColumns so we check them recursively.
      for (final VirtualColumn virtualColumn : checkVirtualColumnsCopy) {
        for (final String requiredColumnName : virtualColumn.requiredColumns()) {
          if (virtualColumnRegistry.isVirtualColumnDefined(requiredColumnName)) {
            final VirtualColumn requiredVirtualColumn = virtualColumnRegistry.getVirtualColumn(requiredColumnName);
            if (virtualColumns.add(requiredVirtualColumn)) {
              checkVirtualColumns.add(requiredVirtualColumn);
            }
          }
        }
      }
    }

    // sort for predictable output
    List<VirtualColumn> columns = new ArrayList<>(virtualColumns);
    columns.sort(Comparator.comparing(VirtualColumn::getOutputName));
    return VirtualColumns.create(columns);
  }

  /**
   * Returns a pair of DataSource and Filtration object created on the query filter. In case the data source is
   * a join datasource, the datasource may be altered and left filter of join datasource may
   * be rid of time filters.
   */
  @VisibleForTesting
  static Pair<DataSource, Filtration> getFiltration(
      DataSource dataSource,
      DimFilter filter,
      VirtualColumnRegistry virtualColumnRegistry,
      JoinableFactoryWrapper joinableFactoryWrapper
  )
  {
    final RowSignature rowSignature = virtualColumnRegistry.getFullRowSignature();

    if (!canUseIntervalFiltering(dataSource)) {
      return Pair.of(dataSource, Filtration.create(filter).optimizeFilterOnly(rowSignature));
    }

    // Time filters within the datasource narrow the query intervals too, which lets the broker prune segments.
    final Filtration queryFiltration =
        Filtration.create(filter, getBaseIntervals(dataSource, rowSignature)).optimize(rowSignature);

    if (dataSource instanceof JoinDataSource join && join.getLeftFilter() != null) {
      // Strip the time filters from the left filter, since the query intervals now carry them.
      final JoinDataSource newDataSource = JoinDataSource.create(
          join.getLeft(),
          join.getRight(),
          join.getRightPrefix(),
          join.getConditionAnalysis(),
          join.getJoinType(),
          Filtration.create(join.getLeftFilter()).optimize(rowSignature).getDimFilter(),
          joinableFactoryWrapper,
          join.getJoinAlgorithm()
      );
      return Pair.of(newDataSource, queryFiltration);
    } else {
      return Pair.of(dataSource, queryFiltration);
    }
  }

  /**
   * Returns the intervals that time filters within the given datasource restrict its {@code __time} to, or eternity
   * if there are none. Filters along a single path are intersected, and the arms of a union are combined. Relies on
   * every layer passing {@code __time} through unchanged, as the datasources we plan do.
   */
  private static List<Interval> getBaseIntervals(final DataSource dataSource, final RowSignature rowSignature)
  {
    if (dataSource instanceof FilteredDataSource filtered) {
      // Filtration intersects the filter's time bounds with the intervals it is created with.
      return Filtration.create(filtered.getFilter(), getBaseIntervals(filtered.getBase(), rowSignature))
                       .optimize(rowSignature)
                       .getIntervals();
    } else if (dataSource instanceof JoinDataSource join) {
      // Right-hand columns are prefixed, so __time is the left-hand side's.
      return Filtration.create(join.getLeftFilter(), getBaseIntervals(join.getLeft(), rowSignature))
                       .optimize(rowSignature)
                       .getIntervals();
    } else if (dataSource instanceof UnionDataSource) {
      final List<Interval> intervals = new ArrayList<>();
      for (final DataSource arm : dataSource.getChildren()) {
        intervals.addAll(getBaseIntervals(arm, rowSignature));
      }
      return JodaUtils.condenseIntervals(intervals);
    } else if (dataSource instanceof UnnestDataSource unnest) {
      return getBaseIntervals(unnest.getBase(), rowSignature);
    } else if (dataSource instanceof ProjectDataSource project) {
      return getBaseIntervals(project.getBase(), rowSignature);
    } else {
      return Intervals.ONLY_ETERNITY;
    }
  }

  /**
   * Returns the filter ANDed with a filter on {@code __time} matching the time condition, if the datasource is
   * table-based.
   */
  @Nullable
  @VisibleForTesting
  static DimFilter withTimeCondition(
      final DataSource dataSource,
      @Nullable final DimFilter filter,
      @Nullable final List<Interval> timeCondition
  )
  {
    if (timeCondition == null || !canUseIntervalFiltering(dataSource)) {
      return filter;
    }

    final RangeRefKey timeKey = new RangeRefKey(ColumnHolder.TIME_COLUMN_NAME, ColumnType.LONG);
    final List<DimFilter> timeFilters = new ArrayList<>();
    for (final Interval interval : timeCondition) {
      timeFilters.add(Ranges.interval(timeKey, interval));
    }
    return DimFilters.conjunction(
        filter,
        timeFilters.size() == 1 ? timeFilters.getFirst() : DimFilters.or(timeFilters)
    );
  }

  /**
   * Whether the given datasource can make use of "intervals" based filtering. The is true for anything based on
   * regular tables ({@link TableDataSource}).
   */
  private static boolean canUseIntervalFiltering(final DataSource dataSource)
  {
    ExecutionVertex ev = ExecutionVertex.ofDataSource(dataSource);
    return ev.isTableBased();
  }

  /**
   * Whether the provided combination of dataSource, filtration, and queryGranularity is safe to use in queries.
   * <p>
   * Necessary because some combinations are unsafe, mainly because they would lead to the creation of too many
   * time-granular buckets during query processing.
   */
  private static boolean canUseQueryGranularity(
      final DataSource dataSource,
      final Filtration filtration,
      final Granularity queryGranularity
  )
  {
    if (Granularities.ALL.equals(queryGranularity)) {
      // Always OK: no cursor factory has problem with ALL.
      return true;
    }

    ExecutionVertex ev = ExecutionVertex.ofDataSource(dataSource);
    if (ev.isProcessable() && ev.isTableBased()) {
      // Always OK: queries on concrete tables (regular Druid datasources) use segment-based cursors
      // (IncrementalIndex or QueryableIndex). These clip query interval to data interval, making wide query
      // intervals safer. They do not have special checks for granularity and interval safety.
      return true;
    }

    // Query is against something other than a regular Druid table. Apply additional checks, because we can't
    // count on interval-clipping to save us.

    for (final Interval filtrationInterval : filtration.getIntervals()) {
      // Query may be using RowBasedCursorFactory. We don't know for sure, so check if the interval is too big

      if (Intervals.ETERNITY.equals(filtrationInterval)) {
        return false;
      }

      // Validate the interval against MAX_TIME_GRAINS_NON_DRUID_TABLE.
      // Estimate based on the size of the first bucket, to avoid computing them all. (That's what we're
      // trying to avoid!)
      final Interval firstBucket = queryGranularity.bucket(filtrationInterval.getStart());
      final long estimatedNumBuckets = filtrationInterval.toDurationMillis() / firstBucket.toDurationMillis();
      if (estimatedNumBuckets > MAX_TIME_GRAINS_NON_DRUID_TABLE) {
        return false;
      }
    }

    return true;
  }

  public DataSource getDataSource()
  {
    return dataSource;
  }

  /**
   * Returns the context this query was planned using.
   */
  public PlannerContext getPlannerContext()
  {
    return plannerContext;
  }

  @Nullable
  public Grouping getGrouping()
  {
    return grouping;
  }

  public RelDataType getOutputRowType()
  {
    return outputRowType;
  }

  public RowSignature getOutputRowSignature()
  {
    return outputRowSignature;
  }

  public Query<?> getQuery()
  {
    return query;
  }

  /**
   * Return this query as some kind of Druid query. The returned query will either be {@link TopNQuery},
   * {@link TimeseriesQuery}, {@link GroupByQuery}, {@link ScanQuery}
   *
   * @return Druid query
   */
  private Query<?> computeQuery()
  {
    if (dataSource instanceof QueryDataSource) {
      // If there is a subquery, then we prefer the outer query to be a groupBy if possible, since this potentially
      // enables more efficient execution. (The groupBy query toolchest can handle some subqueries by itself, without
      // requiring the Broker to inline results.)
      final GroupByQuery outerQuery = toGroupByQuery();

      if (outerQuery != null) {
        return outerQuery;
      }
    }

    final WindowOperatorQuery operatorQuery = toWindowQuery();
    if (operatorQuery != null) {
      return operatorQuery;
    }

    final TimeBoundaryQuery timeBoundaryQuery = toTimeBoundaryQuery();
    if (timeBoundaryQuery != null) {
      return timeBoundaryQuery;
    }

    final TimeseriesQuery tsQuery = toTimeseriesQuery();
    if (tsQuery != null) {
      return tsQuery;
    }

    final TopNQuery topNQuery = toTopNQuery();
    if (topNQuery != null) {
      return topNQuery;
    }

    final GroupByQuery groupByQuery = toGroupByQuery();
    if (groupByQuery != null) {
      return groupByQuery;
    }

    final ScanQuery scanQuery = toScanQuery(true);
    if (scanQuery != null) {
      return scanQuery;
    }

    final WindowOperatorQuery scanAndSortQuery = toScanAndSortQuery();
    if (scanAndSortQuery != null) {
      return scanAndSortQuery;
    }

    throw new CannotBuildQueryException("Cannot convert query parts into an actual query");
  }

  /**
   * Return this query as a TimeBoundary query, or null if this query is not compatible with Timeseries.
   *
   * @return a TimeBoundaryQuery if possible. null if it is not possible to construct one.
   */
  @Nullable
  private TimeBoundaryQuery toTimeBoundaryQuery()
  {
    if (!plannerContext.featureAvailable(EngineFeature.TIME_BOUNDARY_QUERY)
        || grouping == null
        || grouping.getSubtotals().hasEffect(grouping.getDimensionSpecs())
        || grouping.getHavingFilter() != null
        || selectProjection != null
        || windowing != null) {
      return null;
    }

    if (sorting != null && sorting.getOffsetLimit().hasOffset()) {
      // Timeboundary cannot handle offsets.
      return null;
    }

    if (grouping.getDimensions().isEmpty() &&
        grouping.getPostAggregators().isEmpty() &&
        grouping.getAggregatorFactories().size() == 1) { // currently only handles max(__time) or min(__time) not both
      boolean minTime;
      AggregatorFactory aggregatorFactory = Iterables.getOnlyElement(grouping.getAggregatorFactories());
      if (aggregatorFactory instanceof LongMaxAggregatorFactory ||
          aggregatorFactory instanceof LongMinAggregatorFactory) {
        SimpleLongAggregatorFactory minMaxFactory = (SimpleLongAggregatorFactory) aggregatorFactory;
        String fieldName = minMaxFactory.getFieldName();
        if (fieldName == null ||
            !fieldName.equals(ColumnHolder.TIME_COLUMN_NAME) ||
            (minMaxFactory.getExpression() != null && !minMaxFactory.getExpression().isEmpty())) {
          return null;
        }
        minTime = aggregatorFactory instanceof LongMinAggregatorFactory;
      } else {
        return null;
      }
      final Pair<DataSource, Filtration> dataSourceFiltrationPair = getFiltration(
          dataSource,
          withTimeCondition(dataSource, filter, plannerContext.getTimeCondition()),
          virtualColumnRegistry,
          plannerContext.getJoinableFactoryWrapper()
      );

      if (!computeVirtualColumns(true).isEmpty()) {
        // timeBoundary query does not support virtual columns.
        return null;
      }

      final DataSource newDataSource = dataSourceFiltrationPair.lhs;
      final Filtration filtration = dataSourceFiltrationPair.rhs;
      String bound = minTime ? TimeBoundaryQuery.MIN_TIME : TimeBoundaryQuery.MAX_TIME;
      final Map<String, Object> context = plannerContext.queryContext().override(
          minTime ? QueryContextParameters.MIN_TIME_ARRAY_OUTPUT_NAME : QueryContextParameters.MAX_TIME_ARRAY_OUTPUT_NAME,
          aggregatorFactory.getName()
      ).asMap();
      return new TimeBoundaryQuery(
          newDataSource,
          filtration.getQuerySegmentSpec(),
          bound,
          filtration.getDimFilter(),
          context
      );
    }
    return null;
  }

  /**
   * Return this query as a Timeseries query, or null if this query is not compatible with Timeseries.
   *
   * @return query
   */
  @Nullable
  private TimeseriesQuery toTimeseriesQuery()
  {
    if (!plannerContext.featureAvailable(EngineFeature.TIMESERIES_QUERY)
        || grouping == null
        || grouping.getSubtotals().hasEffect(grouping.getDimensionSpecs())
        || grouping.getHavingFilter() != null
        || windowing != null) {
      return null;
    }

    if (sorting != null && sorting.getOffsetLimit().hasOffset()) {
      // Timeseries cannot handle offsets.
      return null;
    }

    final Granularity queryGranularity;
    final boolean descending;
    int timeseriesLimit = 0;
    final Map<String, Object> theContext = new HashMap<>();
    if (grouping.getDimensions().isEmpty()) {
      queryGranularity = Granularities.ALL;
      descending = false;
    } else if (grouping.getDimensions().size() == 1) {
      final DimensionExpression dimensionExpression = Iterables.getOnlyElement(grouping.getDimensions());
      queryGranularity = Expressions.toQueryGranularity(
          dimensionExpression.getDruidExpression(),
          plannerContext.getExpressionParser()
      );

      if (queryGranularity == null) {
        // Timeseries only applies if the single dimension is granular __time.
        return null;
      }

      if (!plannerContext.isUseGranularity() && !Granularities.ALL.equals(queryGranularity)) {
        return null;
      }

      QueryContextParameters.TIMESTAMP_RESULT_FIELD.set(
          theContext,
          Iterables.getOnlyElement(grouping.getDimensions()).toDimensionSpec().getOutputName()
      );
      if (sorting != null) {
        if (sorting.getOffsetLimit().hasLimit()) {
          final long limit = sorting.getOffsetLimit().getLimit();

          if (limit == 0) {
            // Can't handle zero limit (the Timeseries query engine would treat it as unlimited).
            return null;
          }

          timeseriesLimit = Ints.checkedCast(limit);
        }

        switch (sorting.getTimeSortKind(dimensionExpression.getOutputName())) {
          case UNORDERED:
          case TIME_ASCENDING:
            descending = false;
            break;
          case TIME_DESCENDING:
            descending = true;
            break;
          default:
            // Sorting on a metric, maybe. Timeseries cannot handle.
            return null;
        }
      } else {
        // No limitSpec.
        descending = false;
      }
    } else {
      // More than one dimension, timeseries cannot handle.
      return null;
    }

    // An aggregation query should return one row per group, with no grouping (e.g. ALL granularity), the entire table
    // is the group, so we should not skip empty buckets. When there are no results, this means we return the
    // initialized state for given aggregators instead of nothing.
    // Alternatively, the timeseries query should return empty buckets, even with ALL granularity when timeseries query
    // was originally a groupBy query, but with the grouping dimensions removed away in Grouping#applyProject
    if (!Granularities.ALL.equals(queryGranularity) || grouping.hasGroupingDimensionsDropped()) {
      QueryContextParameters.SKIP_EMPTY_BUCKETS.set(theContext, true);
    }
    theContext.putAll(plannerContext.queryContext().asMap());

    final VirtualColumns virtualColumns = computeVirtualColumns(false);
    final Pair<DataSource, Filtration> dataSourceFiltrationPair = getFiltration(
        dataSource,
        withTimeCondition(dataSource, filter, plannerContext.getTimeCondition()),
        virtualColumnRegistry,
        plannerContext.getJoinableFactoryWrapper()
    );
    final DataSource newDataSource = dataSourceFiltrationPair.lhs;
    final Filtration filtration = dataSourceFiltrationPair.rhs;

    if (!canUseQueryGranularity(dataSource, filtration, queryGranularity)) {
      return null;
    }

    final List<PostAggregator> postAggregators = new ArrayList<>(grouping.getPostAggregators());
    if (sorting != null && sorting.getProjection() != null) {
      postAggregators.addAll(sorting.getProjection().getPostAggregators());
    }

    return new TimeseriesQuery(
        newDataSource,
        filtration.getQuerySegmentSpec(),
        descending,
        virtualColumns,
        filtration.getDimFilter(),
        queryGranularity,
        grouping.getAggregatorFactories(),
        postAggregators,
        timeseriesLimit,
        ImmutableSortedMap.copyOf(theContext)
    );
  }

  /**
   * Return this query as a TopN query, or null if this query is not compatible with TopN.
   *
   * @return query or null
   */
  @Nullable
  private TopNQuery toTopNQuery()
  {
    // Must be allowed by the QueryMaker.
    if (!plannerContext.featureAvailable(EngineFeature.TOPN_QUERY)) {
      return null;
    }

    // Must have GROUP BY one column, no GROUPING SETS, ORDER BY ≤ 1 column, LIMIT > 0 and ≤ maxTopNLimit,
    // no OFFSET, no HAVING, no windowing.
    final boolean topNOk = grouping != null
                           && grouping.getDimensions().size() == 1
                           && !grouping.getSubtotals().hasEffect(grouping.getDimensionSpecs())
                           && sorting != null
                           && (sorting.getOrderBys().size() <= 1
                               && sorting.getOffsetLimit().hasLimit()
                               && sorting.getOffsetLimit().getLimit() > 0
                               && sorting.getOffsetLimit().getLimit() <= plannerContext.getPlannerConfig()
                                                                                       .getMaxTopNLimit()
                               && !sorting.getOffsetLimit().hasOffset())
                           && grouping.getHavingFilter() == null
                           && windowing == null;

    if (!topNOk) {
      return null;
    }

    final DimensionSpec dimensionSpec = Iterables.getOnlyElement(grouping.getDimensions()).toDimensionSpec();
    // TopN queries can't handle arrays or complex dimensions. Return's null so that they get planned as a group by query
    // which does support complex and array dimensions
    if (!dimensionSpec.getOutputType().isPrimitive()) {
      return null;
    }
    final OrderByColumnSpec limitColumn;
    if (sorting.getOrderBys().isEmpty()) {
      limitColumn = new OrderByColumnSpec(
          dimensionSpec.getOutputName(),
          OrderByColumnSpec.Direction.ASCENDING,
          Calcites.getStringComparatorForValueType(dimensionSpec.getOutputType())
      );
    } else {
      limitColumn = Iterables.getOnlyElement(sorting.getOrderBys());
    }
    final TopNMetricSpec topNMetricSpec;

    if (limitColumn.getDimension().equals(dimensionSpec.getOutputName())) {
      // ORDER BY dimension. Gives exact results, so no need to check useApproximateTopN.
      // However, we only go down this path if useLexicographicTopN is true.
      if (!plannerContext.getPlannerConfig().isUseLexicographicTopN()) {
        return null;
      }
      final DimensionTopNMetricSpec baseMetricSpec = new DimensionTopNMetricSpec(
          null,
          limitColumn.getDimensionComparator()
      );
      topNMetricSpec = limitColumn.getDirection() == OrderByColumnSpec.Direction.ASCENDING
                       ? baseMetricSpec
                       : new InvertedTopNMetricSpec(baseMetricSpec);
    } else if (plannerContext.getPlannerConfig().isUseApproximateTopN()) {
      // ORDER BY metric
      final NumericTopNMetricSpec baseMetricSpec = new NumericTopNMetricSpec(limitColumn.getDimension());
      topNMetricSpec = limitColumn.getDirection() == OrderByColumnSpec.Direction.ASCENDING
                       ? new InvertedTopNMetricSpec(baseMetricSpec)
                       : baseMetricSpec;
    } else {
      return null;
    }

    final VirtualColumns virtualColumns = computeVirtualColumns(true);
    final Pair<DataSource, Filtration> dataSourceFiltrationPair = getFiltration(
        dataSource,
        withTimeCondition(dataSource, filter, plannerContext.getTimeCondition()),
        virtualColumnRegistry,
        plannerContext.getJoinableFactoryWrapper()
    );
    final DataSource newDataSource = dataSourceFiltrationPair.lhs;
    final Filtration filtration = dataSourceFiltrationPair.rhs;

    final List<PostAggregator> postAggregators = new ArrayList<>(grouping.getPostAggregators());
    if (sorting.getProjection() != null) {
      postAggregators.addAll(sorting.getProjection().getPostAggregators());
    }

    return new TopNQuery(
        newDataSource,
        virtualColumns,
        dimensionSpec,
        topNMetricSpec,
        Ints.checkedCast(sorting.getOffsetLimit().getLimit()),
        filtration.getQuerySegmentSpec(),
        filtration.getDimFilter(),
        Granularities.ALL,
        grouping.getAggregatorFactories(),
        postAggregators,
        ImmutableSortedMap.copyOf(plannerContext.queryContext().asMap())
    );
  }

  /**
   * Return this query as a GroupBy query, or null if this query is not compatible with GroupBy.
   *
   * @return query or null
   */
  @Nullable
  private GroupByQuery toGroupByQuery()
  {
    if (grouping == null || windowing != null) {
      return null;
    }

    if (sorting != null && sorting.getOffsetLimit().hasLimit() && sorting.getOffsetLimit().getLimit() <= 0) {
      // Cannot handle zero or negative limits.
      return null;
    }

    final VirtualColumns virtualColumns = computeVirtualColumns(true);
    final Pair<DataSource, Filtration> dataSourceFiltrationPair = getFiltration(
        dataSource,
        withTimeCondition(dataSource, filter, plannerContext.getTimeCondition()),
        virtualColumnRegistry,
        plannerContext.getJoinableFactoryWrapper()
    );
    final DataSource newDataSource = dataSourceFiltrationPair.lhs;
    final Filtration filtration = dataSourceFiltrationPair.rhs;

    final DimFilterHavingSpec havingSpec;
    if (grouping.getHavingFilter() != null) {
      havingSpec = new DimFilterHavingSpec(
          Filtration.create(grouping.getHavingFilter())
                    .optimizeFilterOnly(grouping.getOutputRowSignature())
                    .getDimFilter(),
          true
      );
    } else {
      havingSpec = null;
    }
    final List<PostAggregator> postAggregators = new ArrayList<>(grouping.getPostAggregators());
    if (sorting != null && sorting.getProjection() != null) {
      postAggregators.addAll(sorting.getProjection().getPostAggregators());
    }

    GroupByQuery query = new GroupByQuery(
        newDataSource,
        filtration.getQuerySegmentSpec(),
        virtualColumns,
        filtration.getDimFilter(),
        Granularities.ALL,
        grouping.getDimensionSpecs(),
        grouping.getAggregatorFactories(),
        postAggregators,
        havingSpec,
        Optional.ofNullable(sorting).orElse(Sorting.none()).limitSpec(),
        grouping.getSubtotals().toSubtotalsSpec(grouping.getDimensionSpecs()),
        ImmutableSortedMap.copyOf(plannerContext.queryContext().asMap())
    );
    // We don't apply timestamp computation optimization yet when limit is pushed down. Maybe someday.
    if (query.getLimitSpec() instanceof DefaultLimitSpec && query.isApplyLimitPushDown()) {
      return query;
    }
    Map<String, Object> theContext = new HashMap<>();

    Granularity queryGranularity = null;

    // sql like "group by city_id,time_floor(__time to day)",
    // the original translated query is granularity=all and dimensions:[d0, d1]
    // the better plan is granularity=day and dimensions:[d0]
    // but the ResultRow structure is changed from [d0, d1] to [__time, d0]
    // this structure should be fixed as [d0, d1] (actually it is [d0, __time]) before postAggs are called.
    //
    // the above is the general idea of this optimization.
    // but from coding perspective, the granularity=all and "d0" dimension are referenced by many places,
    // eg: subtotals, having, grouping set, post agg,
    // there would be many many places need to be fixed if "d0" dimension is removed from query.dimensions
    // and the same to the granularity change.
    // so from easier coding perspective, this optimization is coded as groupby engine-level inner process change.
    // the most part of codes are in GroupByStrategyV2 about the process change between broker and compute node.
    // the basic logic like nested queries and subtotals are kept unchanged,
    // they will still see the granularity=all and the "d0" dimension.
    //
    // the tradeoff is that GroupByStrategyV2 behaviors differently according to the below query contexts.
    // in another word,
    // the query generated by "explain plan for select ..." doesn't match to the native query ACTUALLY being executed,
    // the granularity and dimensions are slightly different.
    // now, part of the query plan logic is handled in GroupByStrategyV2.
    if (!grouping.getDimensions().isEmpty() && plannerContext.isUseGranularity()) {
      for (DimensionExpression dimensionExpression : grouping.getDimensions()) {
        Granularity granularity = Expressions.toQueryGranularity(
            dimensionExpression.getDruidExpression(),
            plannerContext.getExpressionParser()
        );
        if (granularity == null || !canUseQueryGranularity(dataSource, filtration, granularity)) {
          // Can't, or won't, convert this dimension to a query granularity.
          continue;
        }
        if (queryGranularity != null) {
          // group by more than one timestamp_floor
          // eg: group by timestamp_floor(__time to DAY),timestamp_floor(__time, to HOUR)
          theContext.clear();
          break;
        }
        queryGranularity = granularity;
        int timestampDimensionIndexInDimensions = grouping.getDimensions().indexOf(dimensionExpression);

        // these settings will only affect the most inner query sent to the down streaming compute nodes
        QueryContextParameters.TIMESTAMP_RESULT_FIELD.set(theContext, dimensionExpression.getOutputName());
        QueryContextParameters.TIMESTAMP_RESULT_FIELD_IN_ORIGINAL_DIMENSIONS.set(
            theContext,
            timestampDimensionIndexInDimensions
        );

        try {
          QueryContextParameters.TIMESTAMP_RESULT_FIELD_GRANULARITY.set(
              theContext,
              plannerContext.getJsonMapper().writeValueAsString(queryGranularity)
          );
        }
        catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
    }

    if (grouping.getDimensions().isEmpty() && grouping.hasGroupingDimensionsDropped()) {
      // GROUP BY ().
      QueryContextParameters.HAS_DROPPED_DIMENSIONS.set(theContext, grouping.hasGroupingDimensionsDropped());
    }

    if (theContext.isEmpty()) {
      return query;
    }
    return query.withOverriddenContext(theContext);
  }

  /**
   * Return this query as a {@link WindowOperatorQuery}, or null if this query cannot be run that way.
   *
   * @return query or null
   */
  @Nullable
  private WindowOperatorQuery toWindowQuery()
  {
    if (windowing == null) {
      return null;
    }

    // This is not yet supported
    if (dataSource.isProcessable()) {
      return null;
    }
    if (dataSource instanceof TableDataSource) {
      // We need a scan query to pull the results up for us before applying the window
      // Returning null here to ensure that the planner generates that alternative
      return null;
    }

    // all virtual cols are needed - these columns are only referenced from the aggregates
    VirtualColumns virtualColumns = virtualColumnRegistry.build(Collections.emptySet());
    final List<OperatorFactory> operators;

    if (virtualColumns.isEmpty()) {
      operators = windowing.getOperators();
    } else {
      operators = ImmutableList.<OperatorFactory>builder()
          .add(new ScanOperatorFactory(
              null,
              null,
              null,
              null,
              virtualColumns,
              null))
          .addAll(windowing.getOperators())
          .build();
    }
    // if planning in native set to null
    // if planning in MSQ set to empty list
    // This would cause MSQ queries to plan as
    // Window over an inner scan and avoid
    // leaf operators
    boolean pushLeafOperator =
        plannerContext.queryContext().getOrDefault(QueryContextParameters.ENABLE_RAC_OVER_WIRE)
        && !plannerContext.featureAvailable(EngineFeature.WINDOW_LEAF_OPERATOR);

    final Pair<DataSource, Filtration> dataSourceFiltrationPair = getFiltration(
        dataSource,
        withTimeCondition(dataSource, filter, plannerContext.getTimeCondition()),
        virtualColumnRegistry,
        plannerContext.getJoinableFactoryWrapper()
    );

    return new WindowOperatorQuery(
        dataSourceFiltrationPair.lhs,
        new LegacySegmentSpec(dataSourceFiltrationPair.rhs.getIntervals()),
        plannerContext.queryContext().asMap(),
        windowing.getSignature(),
        operators,
        pushLeafOperator ? null : ImmutableList.of()
    );
  }

  /**
   * Create an OperatorQuery which runs an order on top of a scan.
   */
  @Nullable
  private WindowOperatorQuery toScanAndSortQuery()
  {
    if (sorting == null || sorting.getOrderBys().isEmpty()) {
      return null;
    }

    // The scan computes the virtual columns of the projection after the sort too, so that the sort and the projection
    // after it read them as columns of the scanned rows.
    ScanQuery scan = toScanQuery(false);
    if (scan == null) {
      return null;
    }

    if (dataSource.isProcessable()) {
      // Currently only non-time orderings of subqueries are allowed.
      setPlanningErrorOrderByNonTimeIsUnsupported();
      return null;
    }

    QueryDataSource newDataSource = new QueryDataSource(scan);
    List<ColumnWithDirection> sortColumns = getColumnWithDirectionsFromOrderBys(sorting.getOrderBys());
    RowSignature signature = getOutputRowSignature();
    List<OperatorFactory> operators = new ArrayList<>();

    // With an offset or a limit, the top-N sort returns only those rows, and needn't sort the others.
    if (sorting.getOffsetLimit().isNone()) {
      operators.add(new NaiveSortOperatorFactory(sortColumns));
    } else {
      operators.add(new NaiveTopNOperatorFactory(sortColumns, sorting.getOffsetLimit().toOperatorOffsetLimit()));
    }

    final Projection projection = sorting.getProjection();

    // Project the output columns if the scan returns more, such as sort columns that the query drops.
    final List<String> projectedColumns = projection == null && scan.getColumns().equals(signature.getColumnNames())
        ? null
        : signature.getColumnNames();

    if (projectedColumns != null) {
      operators.add(
          new ScanOperatorFactory(
              null,
              null,
              null,
              projectedColumns,
              null,
              null
          )
      );
    }

    return new WindowOperatorQuery(
        newDataSource,
        new LegacySegmentSpec(scan.getIntervals()),
        plannerContext.queryContext().asMap(),
        signature,
        operators,
        null
    );
  }

  private void setPlanningErrorOrderByNonTimeIsUnsupported()
  {
    List<String> orderByColumnNames = sorting.getOrderBys()
        .stream().map(OrderByColumnSpec::getDimension)
        .collect(Collectors.toList());
    plannerContext.setPlanningError(
        "SQL query requires ordering a table by non-time column [%s], which is not supported.",
        orderByColumnNames
    );
  }

  private ArrayList<ColumnWithDirection> getColumnWithDirectionsFromOrderBys(List<OrderByColumnSpec> orderBys)
  {
    ArrayList<ColumnWithDirection> ordering = new ArrayList<>();
    for (OrderByColumnSpec orderBySpec : orderBys) {
      Direction direction = orderBySpec.getDirection() == OrderByColumnSpec.Direction.ASCENDING
          ? ColumnWithDirection.Direction.ASC
          : ColumnWithDirection.Direction.DESC;
      ordering.add(new ColumnWithDirection(orderBySpec.getDimension(), direction));
    }
    return ordering;
  }

  /**
   * Return this query as a Scan query, or null if this query is not compatible with Scan.
   * @param considerSorting can be used to ignore the current sorting requirements {@link #toScanAndSortQuery()} uses it to produce the non-sorted part
   *                        and then the scan also returns the sort columns, which the sort after it reads
   * @return query or null
   */
  @Nullable
  private ScanQuery toScanQuery(final boolean considerSorting)
  {
    if (grouping != null || windowing != null) {
      // Scan cannot GROUP BY or do windows.
      return null;
    }

    final RowSignature scanSignature;
    final VirtualColumns virtualColumns;

    if (outputRowSignature.size() == 0) {
      // Rather than generating a Scan query with an empty column set (which would return *all* columns),
      // we generate a query that scans a constant virtual column.
      final String constantColumnName = virtualColumnRegistry.getOrCreateVirtualColumnForExpression(
          DruidExpression.ofLiteral(ColumnType.LONG, DruidExpression.longLiteral(0)),
          ColumnType.LONG
      );
      scanSignature = RowSignature.builder().add(constantColumnName, ColumnType.LONG).build();
      virtualColumns = VirtualColumns.create(
          ImmutableList.<VirtualColumn>builder()
                       .add(computeVirtualColumns(true).getVirtualColumns())
                       .add(virtualColumnRegistry.getVirtualColumn(constantColumnName))
                       .build()
      );
    } else {
      scanSignature = outputRowSignature;
      virtualColumns = computeVirtualColumns(true);
    }

    final Pair<DataSource, Filtration> dataSourceFiltrationPair = getFiltration(
        dataSource,
        withTimeCondition(dataSource, filter, plannerContext.getTimeCondition()),
        virtualColumnRegistry,
        plannerContext.getJoinableFactoryWrapper()
    );
    final DataSource newDataSource = dataSourceFiltrationPair.lhs;
    final Filtration filtration = dataSourceFiltrationPair.rhs;

    final List<OrderBy> orderByColumns;
    long scanOffset = 0L;
    long scanLimit = 0L;

    if (considerSorting && sorting != null) {
      scanOffset = sorting.getOffsetLimit().getOffset();

      if (sorting.getOffsetLimit().hasLimit()) {
        final long limit = sorting.getOffsetLimit().getLimit();

        if (limit == 0) {
          // Can't handle zero limit (the Scan query engine would treat it as unlimited).
          return null;
        }

        scanLimit = limit;
      }

      orderByColumns = sorting.getOrderBys().stream().map(
          orderBy ->
              new OrderBy(
                  orderBy.getDimension(),
                  orderBy.getDirection() == OrderByColumnSpec.Direction.DESCENDING
                  ? Order.DESCENDING
                  : Order.ASCENDING
              )
      ).collect(Collectors.toList());

    } else {
      orderByColumns = Collections.emptyList();
    }

    if (!plannerContext.featureAvailable(EngineFeature.SCAN_ORDER_BY_NON_TIME) && !orderByColumns.isEmpty()) {
      if (orderByColumns.size() > 1
          || orderByColumns.stream().anyMatch(orderBy -> !orderBy.getColumnName().equals(ColumnHolder.TIME_COLUMN_NAME))) {
        if (!plannerContext.queryContext().isDecoupledMode()) {
          // We cannot handle this ordering, but we encounter this ordering as part of the exploration of the volcano
          // planner, which means that the query that we are looking right now might only be doing this as one of the
          // potential branches of exploration rather than being a semantic requirement of the query itself.  So, it is
          // not safe to send an error message telling the end-user exactly what is happening, instead we need to set the
          // planning error and hope.
          setPlanningErrorOrderByNonTimeIsUnsupported();
        }
        return null;

      }
    }

    // Deduplicate column list
    final Set<String> scanColumns = new LinkedHashSet<>(scanSignature.getColumnNames());
    orderByColumns.forEach(column -> scanColumns.add(column.getColumnName()));
    if (!considerSorting && sorting != null) {
      // toScanAndSortQuery sorts the scanned rows, so they must hold the sort columns even if the query drops them.
      sorting.getOrderBys().forEach(orderBy -> scanColumns.add(orderBy.getDimension()));
    }

    final ImmutableList<String> scanColumnsList = ImmutableList.copyOf(scanColumns);

    // Type each scan column from the output signature, falling back to the sort's input signature, since we may
    // ORDER BY a column that is not in the projected output.
    final RowSignature sortInputSignature =
        computeOutputRowSignature(sourceRowSignature, selectProjection, null, null, null);
    final List<ColumnType> scanColumnTypes = new ArrayList<>(scanColumnsList.size());
    for (final String column : scanColumnsList) {
      final RowSignature signature = scanSignature.contains(column) ? scanSignature : sortInputSignature;
      scanColumnTypes.add(signature.getColumnType(column).orElse(ColumnType.STRING));
    }

    return new ScanQuery(
        newDataSource,
        filtration.getQuerySegmentSpec(),
        virtualColumns,
        ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST,
        0,
        scanOffset,
        scanLimit,
        null,
        orderByColumns,
        filtration.getDimFilter(),
        scanColumnsList,
        plannerContext.queryContext().asMap(),
        scanColumnTypes
    );
  }

  public DimFilter getFilter()
  {
    return filter;
  }

  /**
   * Returns the virtual columns held by this query, which must be a Scan.
   */
  public VirtualColumns getScanVirtualColumns()
  {
    if (query instanceof ScanQuery scanQuery) {
      return scanQuery.getVirtualColumns();
    } else {
      throw DruidException.defensive("Expected a scan query, but got type[%s]", query.getType());
    }
  }

  /**
   * Wraps a datasource in a {@link FilteredDataSource} and a {@link ProjectDataSource}, so a filter and a projection
   * can be applied without a subquery. The filter goes underneath the projection, unless it reads one of the
   * projection's virtual columns, in which case it goes on top.
   *
   * @param dataSource     datasource to wrap
   * @param rowSignature   signature of {@code dataSource}
   * @param filter         filter to apply, or null for none
   * @param virtualColumns virtual columns to project, or empty for none
   */
  public static DataSource makeFilteredProjectedDataSource(
      final DataSource dataSource,
      final RowSignature rowSignature,
      @Nullable final DimFilter filter,
      final VirtualColumns virtualColumns
  )
  {
    final boolean filterOnTop = filterReadsVirtualColumns(filter, virtualColumns);

    DataSource retVal = dataSource;

    if (filter != null && !filterOnTop) {
      retVal = makeFilteredDataSource(retVal, rowSignature, filter);
    }

    if (!virtualColumns.isEmpty()) {
      retVal = new ProjectDataSource(retVal, virtualColumns);
    }

    if (filterOnTop) {
      retVal = makeFilteredDataSource(retVal, virtualColumns.wrappedSignature(rowSignature, rowSignature), filter);
    }

    return retVal;
  }

  /**
   * Whether the given filter reads any of the given virtual columns.
   */
  public static boolean filterReadsVirtualColumns(
      @Nullable final DimFilter filter,
      final VirtualColumns virtualColumns
  )
  {
    return filter != null && filter.getRequiredColumns().stream().anyMatch(virtualColumns::exists);
  }

  /**
   * Wraps a datasource in a {@link FilteredDataSource}. The filter is optimized, but time filters are left in place
   * rather than being moved into query intervals, since the datasource has no intervals of its own.
   *
   * @param dataSource   datasource to wrap
   * @param rowSignature signature of {@code dataSource}
   * @param filter       filter to apply
   */
  public static FilteredDataSource makeFilteredDataSource(
      final DataSource dataSource,
      final RowSignature rowSignature,
      final DimFilter filter
  )
  {
    return FilteredDataSource.create(
        dataSource,
        Filtration.create(filter).optimizeFilterOnly(rowSignature).getDimFilter()
    );
  }
}
