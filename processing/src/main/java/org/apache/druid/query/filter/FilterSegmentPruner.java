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

import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.timeline.ClusterGroupTuples;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.apache.druid.timeline.SegmentDetail;
import org.apache.druid.timeline.partition.ShardSpec;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.IdentityHashMap;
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
  // Hash each literal once. Give the cheaper bit probes a separate budget across predicates and segments.
  private static final int MAX_BLOOM_HASH_WORK = 1 << 16;
  private static final int MAX_BLOOM_PROBE_WORK = 1 << 22;
  private static final long[] NO_BLOOM_HASHES = new long[0];

  private final DimFilter filter;
  private final Set<String> filterFields;
  private final VirtualColumns virtualColumns;
  private final Map<String, Optional<RangeSet<String>>> rangeCache;
  private final Map<VirtualColumns.Node, Optional<VirtualColumn>> virtualColumnEquivalenceCache;
  @Nullable
  private Map<DimFilter, long[]> bloomValueHashesCache;
  private int remainingBloomHashWork = MAX_BLOOM_HASH_WORK;
  private int remainingBloomProbeWork = MAX_BLOOM_PROBE_WORK;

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
  }


  /**
   * Returns false if shard ranges or cluster groups exclude the segment.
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

  /** Whether a query can make use of any Bloom summaries. Called once before choosing segments. */
  public boolean hasBloomFilterPredicate()
  {
    return hasBloomFilterPredicate(filter, null);
  }

  /** Checks coverage and list sizes before fetching a summary. Shares the query's work budget with Bloom probes. */
  public boolean canUseBloomSummary(Map<String, Integer> limits)
  {
    return !limits.isEmpty() && hasBloomFilterPredicate(filter, limits);
  }

  private boolean hasBloomFilterPredicate(DimFilter candidate, @Nullable Map<String, Integer> limits)
  {
    if (limits != null) {
      if (remainingBloomProbeWork == 0) {
        return false;
      }
      remainingBloomProbeWork--;
    }
    return switch (candidate) {
      case InDimFilter in -> in.getExtractionFn() == null
                             && canUseBloomFilter(in.getDimension(), in.getValues().size(), limits);
      case TypedInFilter in -> ColumnType.STRING.equals(in.getMatchValueType())
                               && canUseBloomFilter(in.getColumn(), in.getValueCountUpperBound(), limits);
      case AndDimFilter and -> and.getFields().stream().anyMatch(field -> hasBloomFilterPredicate(field, limits));
      case OrDimFilter or -> !or.getFields().isEmpty()
                             && or.getFields().stream().allMatch(field -> hasBloomFilterPredicate(field, limits));
      default -> false;
    };
  }

  private boolean canUseBloomFilter(String column, int valueCount, @Nullable Map<String, Integer> limits)
  {
    return valueCount > 0
           && valueCount <= MAX_BLOOM_HASH_WORK
           && (limits == null || valueCount <= limits.getOrDefault(column, 0))
           && filterFields.contains(column)
           && virtualColumns.getNode(column) == null;
  }

  /** Returns whether the query can match rows in the index that supplied these summaries. */
  public boolean includeBloomFilters(Map<String, SegmentBloomFilter> bloomFilters)
  {
    return remainingBloomProbeWork == 0
           || bloomFilters.isEmpty()
           || !isDefinitelyExcludedByBloom(filter, bloomFilters);
  }

  /**
   * Uses positive string IN predicates. For AND, one definitely absent conjunct excludes the
   * segment. For OR, every branch must be definitely absent. Unsupported shapes and missing summaries fail open.
   */
  private boolean isDefinitelyExcludedByBloom(
      DimFilter candidate,
      Map<String, SegmentBloomFilter> bloomFilters
  )
  {
    if (remainingBloomProbeWork == 0) {
      return false;
    }
    remainingBloomProbeWork--;
    if (candidate instanceof InDimFilter in && in.getExtractionFn() == null) {
      return isDefinitelyExcludedByBloomValues(candidate, in.getDimension(), bloomFilters);
    }
    if (candidate instanceof TypedInFilter in && ColumnType.STRING.equals(in.getMatchValueType())) {
      return isDefinitelyExcludedByBloomValues(candidate, in.getColumn(), bloomFilters);
    }

    if (candidate instanceof AndDimFilter) {
      for (DimFilter field : ((AndDimFilter) candidate).getFields()) {
        if (isDefinitelyExcludedByBloom(field, bloomFilters)) {
          return true;
        }
        if (remainingBloomProbeWork == 0) {
          break;
        }
      }
      return false;
    }

    if (candidate instanceof OrDimFilter) {
      final List<DimFilter> fields = ((OrDimFilter) candidate).getFields();
      if (fields.isEmpty()) {
        return false;
      }
      for (DimFilter field : fields) {
        if (!isDefinitelyExcludedByBloom(field, bloomFilters)) {
          return false;
        }
      }
      return true;
    }

    return false;
  }

  private boolean isDefinitelyExcludedByBloomValues(
      DimFilter candidate,
      String column,
      Map<String, SegmentBloomFilter> bloomFilters
  )
  {
    final SegmentBloomFilter bloomFilter = bloomFilters.get(column);
    if (remainingBloomProbeWork == 0
        || bloomFilter == null
        || !bloomFilter.isUsableForColumn(column)
        || !filterFields.contains(column)
        || virtualColumns.getNode(column) != null) {
      return false;
    }
    final int valueCount = switch (candidate) {
      case InDimFilter in -> in.getValues().size();
      case TypedInFilter in -> in.getValueCountUpperBound();
      default -> 0;
    };
    if (!bloomFilter.isUsefulForInValues(valueCount)) {
      return false;
    }
    if (bloomValueHashesCache == null) {
      bloomValueHashesCache = new IdentityHashMap<>();
    }
    final long[] valueHashes = bloomValueHashesCache.computeIfAbsent(candidate, this::hashBloomValues);
    for (int i = 1; i < valueHashes.length; i += 2) {
      if (remainingBloomProbeWork == 0) {
        return false;
      }
      remainingBloomProbeWork--;
      if (bloomFilter.mightContainHashes(valueHashes[i - 1], valueHashes[i])) {
        return false;
      }
    }
    return valueHashes.length >= 2;
  }

  private long[] hashBloomValues(DimFilter candidate)
  {
    final int maxValues = Math.min(remainingBloomHashWork, remainingBloomProbeWork);
    final Collection<?> values = switch (candidate) {
      case InDimFilter in -> in.getValues();
      case TypedInFilter in -> in.getValueCountUpperBound() <= maxValues ? in.getSortedValues() : List.of();
      default -> List.of();
    };
    if (values.isEmpty() || values.size() > maxValues) {
      return NO_BLOOM_HASHES;
    }
    final long[] hashes = new long[values.size() * 2];
    int offset = 0;
    for (Object value : values) {
      // Typed IN values normally arrive normalized. An unexpected literal representation must fail open.
      if (value != null && !(value instanceof String)) {
        return NO_BLOOM_HASHES;
      }
      final String stringValue = (String) value;
      final int work = 1 + (stringValue == null ? 0 : stringValue.length() / 64);
      if (work > remainingBloomHashWork) {
        return NO_BLOOM_HASHES;
      }
      remainingBloomHashWork -= work;
      final long[] valueHash = SegmentBloomFilter.hashValue(stringValue);
      hashes[offset++] = valueHash[0];
      hashes[offset++] = valueHash[1];
    }
    return hashes;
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
   * Adds the filter's {@link RangeSet} for {@code column} to {@code filterDomain}, if the filter constrains it and
   * {@code column} can be safely matched: as a query virtual column with an equivalent expression, directly by name
   * when {@code allowDirectAccess} (only valid for domain virtual columns that are themselves directly queryable,
   * e.g. clustering groups), or as an unshadowed physical column. Otherwise, nothing is added.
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
        addRangeSetIfPresent(column, column, filterDomain);
      }
    } else if (virtualColumns.getNode(column) == null) {
      // Query doesn't shadow the materialized column with its own virtual column of the same name.
      addRangeSetIfPresent(column, column, filterDomain);
    }
  }

  private void addRangeSetIfPresent(String filterField, String domainColumn, Map<String, RangeSet<String>> filterDomain)
  {
    if (!filterFields.contains(filterField)) {
      return;
    }
    final Optional<RangeSet<String>> optFilterRangeSet =
        rangeCache.computeIfAbsent(filterField, d -> Optional.ofNullable(filter.getDimensionRangeSet(d)));
    optFilterRangeSet.ifPresent(rangeSet -> filterDomain.put(domainColumn, rangeSet));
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
}
