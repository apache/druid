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

package org.apache.druid.query.filter;

import com.google.common.collect.BoundType;
import com.google.common.collect.Iterables;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprEval;
import org.apache.druid.math.expr.ExprType;
import org.apache.druid.math.expr.ExpressionType;
import org.apache.druid.math.expr.InputBindings;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.timeline.ClusterGroupTuples;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentDetail;
import org.apache.druid.timeline.partition.ShardSpec;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Uses a {@link DimFilter} to check the {@link DimFilter#getDimensionRangeSet(String)} against
 * {@link ShardSpec#possibleInDomain(Map)} in order to 'prune' a set of segments whose rows would never match a filter
 * and avoid processing those segments in the first place.
 */
public class FilterSegmentPruner implements SegmentPruner
{
  private final DimFilter filter;
  private final Set<String> filterFields;
  private final VirtualColumns virtualColumns;
  private final Map<String, Optional<RangeSet<String>>> rangeCache;
  private final Map<VirtualColumns.Node, Optional<VirtualColumn>> virtualColumnEquivalenceCache;
  private final Map<VirtualColumns.Node, Optional<RangeSet<String>>> derivedRangeSetCache;

  public FilterSegmentPruner(
      DimFilter filter,
      @Nullable Set<String> filterFields,
      @Nullable VirtualColumns virtualColumns
  )
  {
    this.filter = InvalidInput.notNull(filter, "filter");
    this.filterFields = filterFields == null ? filter.getRequiredColumns() : filterFields;
    this.virtualColumns = virtualColumns == null ? VirtualColumns.EMPTY : virtualColumns;
    this.rangeCache = new HashMap<>();
    this.virtualColumnEquivalenceCache = new HashMap<>();
    this.derivedRangeSetCache = new HashMap<>();
  }

  /**
   * Returns false if the {@link DataSegment} does not fit in {@link DimFilter#getDimensionRangeSet(String)}.
   * <p>
   * {@link #rangeCache} stores the RangeSets of different dimensions for the filter, so it can be re-used between
   * calls to save redundant evaluation of {@link DimFilter#getDimensionRangeSet(String)} on the same columns.
   */
  @Override
  public boolean include(DataSegment segment)
  {
    final ShardSpec shard = segment.getShardSpec();

    if (shard != null) {
      final Map<String, RangeSet<String>> filterDomain = new HashMap<>();
      for (String dimension : shard.getDomainDimensions()) {
        addToFilterDomain(dimension, shard.getDomainVirtualColumns(), filterDomain, false);
      }
      if (!filterDomain.isEmpty() && !shard.possibleInDomain(filterDomain)) {
        return false;
      }
    }

    final ClusterGroupTuples clusterGroups = segment.getClusterGroups();
    if (clusterGroups != null && !possibleInClusterGroups(clusterGroups)) {
      return false;
    }

    return true;
  }

  private boolean possibleInClusterGroups(ClusterGroupTuples clusterGroups)
  {
    final RowSignature clusteringColumns = clusterGroups.clusteringColumns();
    final int numColumns = clusteringColumns.size();

    final Map<String, RangeSet<String>> filterDomain = new HashMap<>();
    for (int i = 0; i < numColumns; i++) {
      final String column = clusteringColumns.getColumnName(i);
      if (!ColumnType.STRING.equals(clusteringColumns.getColumnType(i).orElse(null))) {
        continue;
      }
      // Cluster group virtual columns are wired into real query execution (they're merged into the segment's
      // live VirtualColumns at cursor construction time), so "column" is directly queryable by that exact name
      // as long as the query doesn't shadow it with a differently-defined virtual column of its own.
      addToFilterDomain(column, clusterGroups.virtualColumns(), filterDomain, true);
    }

    if (filterDomain.isEmpty()) {
      // Filter doesn't constrain any string clustering column.
      return true;
    }

    for (final List<Object> tuple : clusterGroups.tuples()) {
      if (tupleMatchesDomain(clusteringColumns, tuple, filterDomain)) {
        return true;
      }
    }

    return false;
  }

  @Override
  public EnumSet<SegmentDetail> getRequiredSegmentDetails()
  {
    // Shard specs are always present; cluster groups are optional and read by possibleInClusterGroups.
    return EnumSet.of(SegmentDetail.CLUSTER_GROUPS);
  }

  @Override
  public SegmentPruner combine(SegmentPruner other)
  {
    if (other instanceof FilterSegmentPruner pruner) {
      final List<VirtualColumn> combinedVirtualColumns = new ArrayList<>();
      combinedVirtualColumns.addAll(List.of(virtualColumns.getVirtualColumns()));
      combinedVirtualColumns.addAll(List.of(pruner.virtualColumns.getVirtualColumns()));

      final Set<String> combinedFields = new LinkedHashSet<>();
      combinedFields.addAll(filterFields);
      combinedFields.addAll(pruner.filterFields);

      final DimFilter combinedFilter = new AndDimFilter(filter, pruner.filter);

      return new FilterSegmentPruner(
          combinedFilter,
          combinedFields,
          VirtualColumns.create(combinedVirtualColumns)
      );
    } else if (other instanceof CompositeSegmentPruner composite) {
      // composite pruner can combine a filter pruner with any filter pruners it already has, so call it
      return composite.combine(this);
    }
    return new CompositeSegmentPruner(
        Set.of(this, other)
    );
  }

  @Override
  public boolean equals(Object o)
  {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    FilterSegmentPruner that = (FilterSegmentPruner) o;
    return Objects.equals(filter, that.filter) &&
           Objects.equals(filterFields, that.filterFields) &&
           Objects.equals(virtualColumns, that.virtualColumns);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(filter, filterFields, virtualColumns);
  }

  @Override
  public String toString()
  {
    return "FilterSegmentPruner{" +
           "filter=" + filter +
           ", filterFields=" + filterFields +
           ", virtualColumns=" + virtualColumns +
           '}';
  }

  /**
   * Adds the filter's {@link RangeSet} for {@code column} to {@code filterDomain}, if the filter constrains it.
   */
  private void addToFilterDomain(
      String column,
      VirtualColumns domainVirtualColumns,
      Map<String, RangeSet<String>> filterDomain,
      boolean allowDirectAccess
  )
  {
    final VirtualColumns.Node domainNode = domainVirtualColumns.getNode(column);
    if (domainNode != null) {
      final VirtualColumn queryEquivalent = getQueryEquivalent(domainNode);
      if (queryEquivalent != null) {
        addRangeSetIfPresent(queryEquivalent.getOutputName(), column, filterDomain);
      } else if (allowDirectAccess && virtualColumns.getNode(column) == null) {
        // The domain virtual column is queryable by its own name (as in cluster groups), and the query doesn't
        // shadow it.
        addRangeSetIfPresent(column, column, filterDomain);
      }
      if (!filterDomain.containsKey(column)) {
        // The filter doesn't constrain the column itself, but may constrain the input of its expression.
        getDerivedRangeSet(domainNode).ifPresent(rangeSet -> filterDomain.put(column, rangeSet));
      }
    } else if (virtualColumns.getNode(column) == null) {
      // Query doesn't shadow the materialized column with its own virtual column of the same name.
      addRangeSetIfPresent(column, column, filterDomain);
    }
  }

  private void addRangeSetIfPresent(String filterField, String domainColumn, Map<String, RangeSet<String>> filterDomain)
  {
    final RangeSet<String> rangeSet = getFilterRangeSet(filterField);
    if (rangeSet != null) {
      filterDomain.put(domainColumn, rangeSet);
    }
  }

  /**
   * Returns {@link DimFilter#getDimensionRangeSet} for {@code filterField}, possibly cached.
   */
  @Nullable
  private RangeSet<String> getFilterRangeSet(String filterField)
  {
    if (!filterFields.contains(filterField)) {
      return null;
    }
    return rangeCache.computeIfAbsent(filterField, d -> Optional.ofNullable(filter.getDimensionRangeSet(d)))
                     .orElse(null);
  }

  private Optional<RangeSet<String>> getDerivedRangeSet(VirtualColumns.Node node)
  {
    return derivedRangeSetCache.computeIfAbsent(
        node,
        n -> Optional.ofNullable(deriveRangeSetFromExpressionInput(n))
    );
  }

  @Nullable
  private VirtualColumn getQueryEquivalent(VirtualColumns.Node node)
  {
    final Optional<VirtualColumn> cached = virtualColumnEquivalenceCache.computeIfAbsent(
        node,
        n -> Optional.ofNullable(virtualColumns.findEquivalent(n))
    );
    return cached.orElse(null);
  }

  /**
   * Whether every value in {@code tuple} falls within its column's range set in {@code filterDomain}, if it has one.
   */
  private static boolean tupleMatchesDomain(
      RowSignature clusteringColumns,
      List<Object> tuple,
      Map<String, RangeSet<String>> filterDomain
  )
  {
    for (int i = 0; i < clusteringColumns.size(); i++) {
      final RangeSet<String> domainRangeSet = filterDomain.get(clusteringColumns.getColumnName(i));
      if (domainRangeSet == null) {
        continue;
      }
      final Object rawValue = tuple.get(i);
      // Nulls are less than empty String in segments
      final Range<String> valueRange = rawValue == null ? Range.lessThan("") : Range.singleton((String) rawValue);
      if (domainRangeSet.subRangeSet(valueRange).isEmpty()) {
        return false;
      }
    }
    return true;
  }

  /**
   * Returns a range set for the expression virtual column of {@code node}, computed by applying its expression to the
   * values that the filter allows for the expression's input. For example, if the expression is {@code lower(dim)}
   * and the filter is {@code dim IN ('A', 'b')}, returns {@code {'a', 'b'}}. Returns null if this isn't possible.
   */
  @Nullable
  private RangeSet<String> deriveRangeSetFromExpressionInput(VirtualColumns.Node node)
  {
    if (!(node.getVirtualColumn() instanceof ExpressionVirtualColumn expressionColumn)) {
      return null;
    }
    final Expr expr = expressionColumn.getParsedExpression().get();
    final Expr.BindingAnalysis analysis = expr.analyzeInputs();
    // Array use of the input sees all values of a multi-value row at once, while the filter matches any one of them.
    if (analysis.getRequiredBindings().size() != 1
        || analysis.hasInputArrays()
        || !analysis.getArrayBindings().isEmpty()
        || analysis.isNonDeterministic()) {
      return null;
    }

    final String input = Iterables.getOnlyElement(analysis.getRequiredBindings());
    final String queryInput = resolveQueryInput(node, input);
    final RangeSet<String> inputRangeSet = queryInput == null ? null : getFilterRangeSet(queryInput);
    if (inputRangeSet == null) {
      return null;
    }
    // Only points can be mapped through the expression, since it need not be monotonic.
    final List<String> inputPoints = toPoints(inputRangeSet);
    if (inputPoints == null) {
      return null;
    }

    final RangeSet<String> derived = TreeRangeSet.create();
    for (final String inputPoint : inputPoints) {
      final ExprEval<?> eval;
      try {
        eval = expr.eval(InputBindings.forInputSupplier(input, ExpressionType.STRING, () -> inputPoint));
      }
      catch (RuntimeException e) {
        // An expression that fails on some input value can't be used to prune.
        return null;
      }
      if (eval.value() == null) {
        derived.add(Range.lessThan(""));
      } else if (eval.type().is(ExprType.STRING)) {
        derived.add(Range.singleton(eval.asString()));
      } else {
        return null;
      }
    }
    return derived;
  }

  /**
   * Returns the values in {@code rangeSet}, or null if it contains a non-point range or a point that may match
   * numeric values.
   */
  @Nullable
  private static List<String> toPoints(RangeSet<String> rangeSet)
  {
    final Set<Range<String>> ranges = rangeSet.asRanges();
    final List<String> points = new ArrayList<>(ranges.size());
    for (final Range<String> range : ranges) {
      if (!range.hasLowerBound()) {
        // Only null is less than "", and a set containing both null and "" coalesces into atMost("").
        if (!range.hasUpperBound() || !range.upperEndpoint().isEmpty()) {
          return null;
        }
        points.add(null);
        if (range.upperBoundType() == BoundType.CLOSED) {
          points.add("");
        }
      } else if (range.hasUpperBound()
                 && range.lowerBoundType() == BoundType.CLOSED
                 && range.upperBoundType() == BoundType.CLOSED
                 && range.lowerEndpoint().equals(range.upperEndpoint())) {
        // Don't allow numeric input, because if x is a LONG column, x = '01' should match rows where x is 1, and on
        // those rows lower(x) is '1', not '01'. Accepting numeric input would lead to over-pruning.
        if (mayMatchNumber(range.lowerEndpoint())) {
          return null;
        }
        points.add(range.lowerEndpoint());
      } else {
        return null;
      }
    }
    return points;
  }

  private static boolean mayMatchNumber(String value)
  {
    return ExprEval.computeNumber(value) != null || DimensionHandlerUtils.convertObjectToLong(value) != null;
  }

  /**
   * Returns the name by which the query reads {@code input} of the virtual column of {@code node}, or null if the
   * query has no way to read the same values.
   */
  @Nullable
  private String resolveQueryInput(VirtualColumns.Node node, String input)
  {
    final List<VirtualColumns.Node> dependencies = node.getDependencies();
    if (dependencies.isEmpty()) {
      // Physical input: usable by name unless a query virtual column shadows it.
      return virtualColumns.exists(input) ? null : input;
    }
    final VirtualColumns.Node dependency = Iterables.getOnlyElement(dependencies);
    if (!dependency.getVirtualColumn().getOutputName().equals(input)) {
      // Dot-notation reference to a subfield of the dependency; we deliberately don't resolve those.
      return null;
    }
    final VirtualColumn queryEquivalent = getQueryEquivalent(dependency);
    return queryEquivalent == null ? null : queryEquivalent.getOutputName();
  }
}
