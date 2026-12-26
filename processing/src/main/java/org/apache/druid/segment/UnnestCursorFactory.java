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

package org.apache.druid.segment;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.Order;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.filter.BooleanFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.column.TypeSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.filter.AndFilter;
import org.apache.druid.segment.filter.BoundFilter;
import org.apache.druid.segment.filter.Filters;
import org.apache.druid.segment.filter.LikeFilter;
import org.apache.druid.segment.filter.NotFilter;
import org.apache.druid.segment.filter.OrFilter;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.segment.join.PostJoinCursor;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

public class UnnestCursorFactory implements CursorFactory
{
  private final CursorFactory baseCursorFactory;
  private final VirtualColumn unnestColumn;
  @Nullable
  private final DimFilter filter;

  public UnnestCursorFactory(
      CursorFactory baseCursorFactory,
      VirtualColumn unnestColumn,
      @Nullable DimFilter filter
  )
  {
    this.baseCursorFactory = baseCursorFactory;
    this.unnestColumn = unnestColumn;
    this.filter = filter;
  }

  @Override
  public CursorHolder makeCursorHolder(CursorBuildSpec spec)
  {
    final UnnestFilterSplit filterSplit = computeFilterSplit(spec);
    final CursorBuildSpec unnestBuildSpec = delegateSpec(spec, filterSplit);

    final Closer closer = Closer.create();
    // base holder is built lazily on first asCursor()/getOrdering() and registered for close at that point
    final Supplier<CursorHolder> baseHolderSupplier = Suppliers.memoize(
        () -> closer.register(baseCursorFactory.makeCursorHolder(unnestBuildSpec))
    );
    return unnestCursorHolder(spec, filterSplit, closer, baseHolderSupplier);
  }

  @Override
  public AsyncCursorHolder makeCursorHolderAsync(CursorBuildSpec spec)
  {
    final UnnestFilterSplit filterSplit = computeFilterSplit(spec);
    final CursorBuildSpec unnestBuildSpec = delegateSpec(spec, filterSplit);

    // Build the base-table holder asynchronously (a partial base segment downloads its required columns here), then
    // wrap the ready holder in the unnest holder, which owns closing it.
    return baseCursorFactory
        .makeCursorHolderAsync(unnestBuildSpec)
        .transform(baseHolder -> unnestCursorHolder(spec, filterSplit, baseHolder, Suppliers.ofInstance(baseHolder)));
  }

  @Override
  public CursorPrefetch prefetch(CursorBuildSpec spec)
  {
    // the base table is the only part that loads on demand, so warm it up with exactly the spec the async build uses
    return baseCursorFactory.prefetch(delegateSpec(spec));
  }

  private CursorBuildSpec delegateSpec(CursorBuildSpec spec)
  {
    return delegateSpec(spec, computeFilterSplit(spec));
  }

  private CursorBuildSpec delegateSpec(CursorBuildSpec spec, UnnestFilterSplit filterSplit)
  {
    return transformCursorBuildSpec(spec, unnestColumn, filterSplit.getBaseTableFilter());
  }

  /**
   * Split the spec's filters into base-table and post-unnest filters (see
   * {@link #computeBaseAndPostUnnestFilters}). Cheap and metadata-only; shared by the sync and async holder paths.
   */
  private UnnestFilterSplit computeFilterSplit(CursorBuildSpec spec)
  {
    final String input = getUnnestInputIfDirectAccess(unnestColumn);
    return computeBaseAndPostUnnestFilters(
        spec.getFilter(),
        filter != null ? filter.toFilter() : null,
        spec.getVirtualColumns(),
        unnestColumn,
        input,
        input == null ? null : spec.getVirtualColumns().getColumnCapabilitiesWithFallback(baseCursorFactory, input)
    );
  }

  /**
   * Build the unnest {@link CursorHolder} on top of a base-table holder. {@code baseHolderSupplier} provides the base
   * holder and closing {@code closeable} releases it: the sync path builds it lazily on first use and registers it with
   * a {@link Closer}, while the async path supplies an already-materialized holder and passes it as {@code closeable}.
   */
  private CursorHolder unnestCursorHolder(
      CursorBuildSpec spec,
      UnnestFilterSplit filterSplit,
      Closeable closeable,
      Supplier<CursorHolder> baseHolderSupplier
  )
  {
    return new CursorHolder()
    {
      @Override
      public Cursor asCursor()
      {
        final Cursor cursor = baseHolderSupplier.get().asCursor();
        if (cursor == null) {
          return null;
        }
        final ColumnSelectorFactory baseSelectorFactory = cursor.getColumnSelectorFactory();
        final ColumnCapabilities capabilities = unnestColumn.capabilities(baseSelectorFactory, unnestColumn.getOutputName());
        final Cursor unnestCursor;

        if (useDimensionCursor(capabilities)) {
          unnestCursor = new UnnestDimensionCursor(cursor, baseSelectorFactory, unnestColumn);
        } else {
          final String input = getUnnestInputIfDirectAccess(unnestColumn);
          final ColumnCapabilities inputCapabilities = input == null
                                                       ? null
                                                       : baseSelectorFactory.getColumnCapabilities(input);
          // Match the dimension cursor for existing string inputs. The virtual column can report STRING even
          // when the input column is absent.
          final boolean preserveNullOrEmptyRows = capabilities != null
                                                  && capabilities.is(ValueType.STRING)
                                                  && inputCapabilities != null
                                                  && inputCapabilities.is(ValueType.STRING);
          unnestCursor = new UnnestColumnValueSelectorCursor(
              cursor,
              baseSelectorFactory,
              unnestColumn,
              preserveNullOrEmptyRows
          );
        }
        return PostJoinCursor.wrap(
            unnestCursor,
            spec.getVirtualColumns(),
            filterSplit.getPostUnnestFilter()
        );
      }

      @Override
      public List<OrderBy> getOrdering()
      {
        return computeOrdering(baseHolderSupplier.get().getOrdering(), spec.getVirtualColumns());
      }

      @Override
      public void close()
      {
        CloseableUtils.closeAndWrapExceptions(closeable);
      }
    };
  }

  @Override
  public RowSignature getRowSignature()
  {
    final RowSignature.Builder builder = RowSignature.builder();

    final RowSignature baseSignature = baseCursorFactory.getRowSignature();
    for (int i = 0; i < baseSignature.size(); i++) {
      final String column = baseSignature.getColumnName(i);
      if (!unnestColumn.getOutputName().equals(column)) {
        builder.add(column, ColumnType.fromCapabilities(getColumnCapabilities(column)));
      }
    }

    return builder.add(
        unnestColumn.getOutputName(),
        ColumnType.fromCapabilities(getColumnCapabilities(unnestColumn.getOutputName()))
    ).build();
  }


  @Nullable
  @Override
  public ColumnCapabilities getColumnCapabilities(String column)
  {
    if (unnestColumn.getOutputName().equals(column)) {
      return computeOutputColumnCapabilities(baseCursorFactory, unnestColumn);
    }

    return baseCursorFactory.getColumnCapabilities(column);
  }

  @VisibleForTesting
  public VirtualColumn getUnnestColumn()
  {
    return unnestColumn;
  }

  /**
   * Returns the input of {@link #unnestColumn}, if it's a direct access; otherwise returns null.
   */
  @VisibleForTesting
  @Nullable
  public String getUnnestInputIfDirectAccess(VirtualColumn unnestColumn)
  {
    if (unnestColumn instanceof ExpressionVirtualColumn) {
      return ((ExpressionVirtualColumn) unnestColumn).getParsedExpression().get().getBindingIfIdentifier();
    } else {
      return null;
    }
  }

  /**
   * Split queryFilter into pre- and post-correlate filters.
   *
   * @param queryFilter            query filter from {@link CursorBuildSpec}
   * @param unnestFilter           filter on unnested column passed to PostUnnestCursor
   * @param queryVirtualColumns    query virtual columns from {@link CursorBuildSpec}
   * @param inputColumn            input column to unnest if it's a direct access; otherwise null
   * @param inputColumnCapabilites input column capabilities if known; otherwise null
   * @return pair of pre- and post-unnest filters
   */
  @VisibleForTesting
  static UnnestFilterSplit computeBaseAndPostUnnestFilters(
      @Nullable final Filter queryFilter,
      @Nullable final Filter unnestFilter,
      final VirtualColumns queryVirtualColumns,
      final VirtualColumn unnestColumn,
      @Nullable final String inputColumn,
      @Nullable final ColumnCapabilities inputColumnCapabilites
  )
  {
    /*
    The goal of this function is to take a filter from the top of Correlate (queryFilter)
    and a filter from the top of Uncollect (here unnest filter) and then do a rewrite
    to generate filters to be passed to base cursor (filtersPushedDownToBaseCursor) and unnest cursor (filtersForPostUnnestCursor)
    based on the following scenarios:

    1. If there is an AND filter between unnested column and left e.g. select * from foo, UNNEST(dim3) as u(d3) where d3 IN (a,b) and m1 < 10
       query filter -> m1 < 10
       unnest filter -> d3 IN (a,b)

       Output should be:
       filtersPushedDownToBaseCursor -> dim3 IN (a,b) AND m1 < 10
       filtersForPostUnnestCursor -> d3 IN (a,b)

    2. There is an AND filter between unnested column and left e.g. select * from foo, UNNEST(ARRAY[dim1,dim2]) as u(d12) where d12 IN (a,b) and m1 < 10
       query filter -> m1 < 10
       unnest filter -> d12 IN (a,b)

       Output should be:
       filtersPushedDownToBaseCursor -> m1 < 10 (as unnest is on a virtual column it cannot be added to the pre-filter)
       filtersForPostUnnestCursor -> d12 IN (a,b)

    3. There is an OR filter involving unnested and left column e.g.  select * from foo, UNNEST(dim3) as u(d3) where d3 IN (a,b) or m1 < 10
       query filter -> d3 IN (a,b) or m1 < 10
       unnest filter -> null

       Output should be:
       filtersPushedDownToBaseCursor -> dim3 IN (a,b) or m1 < 10
       filtersForPostUnnestCursor -> d3 IN (a,b) or m1 < 10

     4. There is an OR filter involving unnested and left column e.g. select * from foo, UNNEST(ARRAY[dim1,dim2]) as u(d12) where d12 IN (a,b) or m1 < 10
       query filter -> d12 IN (a,b) or m1 < 10
       unnest filter -> null

       Output should be:
       filtersPushedDownToBaseCursor -> null (as the filter cannot be re-written due to presence of virtual columns)
       filtersForPostUnnestCursor -> d12 IN (a,b) or m1 < 10
     */
    final BaseFilterRewriter rewriter =
        new BaseFilterRewriter(unnestColumn, inputColumn, inputColumnCapabilites, queryVirtualColumns);
    final List<Filter> filtersPushedDownToBaseCursor = new ArrayList<>();
    final List<Filter> filtersForPostUnnestCursor = new ArrayList<>();

    if (queryFilter != null) {
      final Filter baseFilter = rewriter.toBaseFilter(queryFilter);
      if (baseFilter != null) {
        filtersPushedDownToBaseCursor.add(baseFilter);
      }
      // Unless the base filter is the whole query filter, the query filter must also run after the unnest.
      if (!rewriter.isBaseOnly(queryFilter)) {
        filtersForPostUnnestCursor.add(queryFilter);
      }
    }
    if (unnestFilter != null) {
      final Filter baseFilter = rewriter.toBaseFilter(unnestFilter);
      if (baseFilter != null) {
        // Pre-unnest, so we get the benefit of any indexes, and so we avoid unnesting rows that cannot match at all.
        filtersPushedDownToBaseCursor.add(baseFilter);
      }
      // Post-unnest no matter what: we need to filter out any extraneous unnested values.
      filtersForPostUnnestCursor.add(unnestFilter);
    }

    return new UnnestFilterSplit(
        Filters.maybeAnd(filtersPushedDownToBaseCursor).orElse(null),
        Filters.maybeAnd(filtersForPostUnnestCursor).orElse(null)
    );
  }

  /**
   * Computes ordering of a join {@link CursorHolder} based on the ordering of an underlying {@link CursorHolder}.
   * {@code postUnnestVirtualColumns} are those applied on top of the unnest, which the base cannot account for.
   */
  private List<OrderBy> computeOrdering(
      final List<OrderBy> baseOrdering,
      final VirtualColumns postUnnestVirtualColumns
  )
  {
    // Sorted the same way as the base segment, unless the unnested column or a post-unnest virtual column shadows
    // one of the base columns.
    int limit = 0;
    for (; limit < baseOrdering.size(); limit++) {
      final String columnName = baseOrdering.get(limit).getColumnName();
      if (columnName.equals(unnestColumn.getOutputName()) || postUnnestVirtualColumns.exists(columnName)) {
        break;
      }
    }

    return limit == baseOrdering.size() ? baseOrdering : baseOrdering.subList(0, limit);
  }

  /**
   * Rewrites a filter on {@link #unnestColumn} to operate on the input column from
   * if possible.
   */
  @Nullable
  private static Filter rewriteFilterOnUnnestColumnIfPossible(
      final Filter filter,
      final VirtualColumn unnestColumn,
      @Nullable final String inputColumn,
      @Nullable final ColumnCapabilities inputColumnCapabilities
  )
  {
    // Only doing this for multi-value strings (not array types) at the moment.
    if (inputColumn == null
        || inputColumnCapabilities == null
        || inputColumnCapabilities.getType() != ValueType.STRING) {
      return null;
    }

    if (filterMapsOverMultiValueStrings(filter)) {
      return filter.rewriteRequiredColumns(ImmutableMap.of(unnestColumn.getOutputName(), inputColumn));
    } else {
      return null;
    }
  }

  /**
   * Computes the capabilities of {@link #unnestColumn}, after unnesting.
   */
  @Nullable
  static ColumnCapabilities computeOutputColumnCapabilities(
      final ColumnInspector baseColumnInspector,
      final VirtualColumn unnestColumn
  )
  {
    final ColumnCapabilities capabilities = unnestColumn.capabilities(
        baseColumnInspector,
        unnestColumn.getOutputName()
    );

    if (capabilities == null) {
      return null;
    } else {
      // Arrays are unnested as their element type. Anything else is unnested as the same type.
      final TypeSignature<ValueType> outputType =
          capabilities.isArray() ? capabilities.getElementType() : capabilities.toColumnType();

      final boolean useDimensionCursor = useDimensionCursor(capabilities);
      return ColumnCapabilitiesImpl.createDefault()
                                   .setType(outputType)
                                   .setHasMultipleValues(false)
                                   .setDictionaryEncoded(useDimensionCursor)
                                   .setDictionaryValuesUnique(useDimensionCursor);
    }
  }

  /**
   * Converts a {@link CursorBuildSpec} to the base table {@link CursorBuildSpec}, ensuring that all required columns
   * of the original spec are added to {@link CursorBuildSpec#getPhysicalColumns()} and the unnest column is added to
   * {@link CursorBuildSpec#getVirtualColumns()}
   */
  @VisibleForTesting
  static CursorBuildSpec transformCursorBuildSpec(
      CursorBuildSpec spec,
      VirtualColumn unnestColumn,
      @Nullable Filter baseTableFilter
  )
  {
    final Set<String> physicalColumns;
    if (spec.getPhysicalColumns() == null) {
      physicalColumns = null;
    } else {
      physicalColumns = new HashSet<>();

      // add all physical columns, skip unnest column if specified as a physical column, we'll deal with it next
      for (String column : spec.getPhysicalColumns()) {
        if (!column.equals(unnestColumn.getOutputName())) {
          physicalColumns.add(column);
        }
      }

      // add all unnest input physical columns
      for (String input : unnestColumn.requiredColumns()) {
        if (!spec.getVirtualColumns().exists(input)) {
          physicalColumns.add(input);
        }
      }

      // add all the base table filter columns. this is probably unecessary - while part of the filter might have been
      // on the unnest rather than the query and so its required columns missing from the physical column list, it is
      // likely the unnest filter is only referencing the unnest column, which is already covered by the physical
      // column substitution... however just in case something wild happened on the spec we add all these too
      if (baseTableFilter != null) {
        for (String column : baseTableFilter.getRequiredColumns()) {
          if (!spec.getVirtualColumns().exists(column)) {
            physicalColumns.add(column);
          }
        }
      }
    }

    // trim off the grouping, aggregators, and ordering (other than time) to turn this into a plain scan cursor build
    // spec this could be improved in the future to be able to match projections. in some cases, we could push this
    // through as a grouping, but would need to push in all the query virtual columns, and ensure that aggregators do
    // not refer to the unnest column (the filter has already been preprocessed and passed in as a separate argument to
    // this method)
    Order timeOrder = Cursors.getTimeOrdering(spec.getPreferredOrdering());
    List<OrderBy> maybeOrderByTime = List.of();
    if (timeOrder == Order.DESCENDING) {
      maybeOrderByTime = Cursors.descendingTimeOrder();
    } else if (timeOrder == Order.ASCENDING) {
      maybeOrderByTime = Cursors.ascendingTimeOrder();
    }
    return CursorBuildSpec.builder()
                          .setInterval(spec.getInterval())
                          .setFilter(baseTableFilter)
                          .setPhysicalColumns(physicalColumns)
                          .setVirtualColumns(VirtualColumns.create(unnestColumn))
                          .setPreferredOrdering(maybeOrderByTime)
                          .setQueryContext(spec.getQueryContext())
                          .setQueryMetrics(spec.getQueryMetrics())
                          .build();
  }

  /**
   * Requirement for {@link #rewriteFilterOnUnnestColumnIfPossible}: filter must support rewrites and also must map
   * over multi-value strings. (Rather than treat them as arrays.) There isn't a method on the Filter interface that
   * tells us this, so resort to instanceof.
   */
  private static boolean filterMapsOverMultiValueStrings(final Filter filter)
  {
    if (filter instanceof BooleanFilter) {
      for (Filter child : ((BooleanFilter) filter).getFilters()) {
        if (!filterMapsOverMultiValueStrings(child)) {
          return false;
        }
      }
      return true;
    } else if (filter instanceof NotFilter) {
      return false;
    } else {
      return filter instanceof SelectorFilter
             || filter instanceof InDimFilter
             || filter instanceof LikeFilter
             || filter instanceof BoundFilter
             || filter instanceof NullFilter
             || filter instanceof EqualityFilter
             || filter instanceof RangeFilter;
    }
  }

  /**
   * Array and nested array columns are dictionary encoded, but not correctly for {@link UnnestDimensionCursor} which
   * is tailored for scalar logical type values that are {@link ColumnCapabilities#isDictionaryEncoded()} and possibly
   * with {@link ColumnCapabilities#hasMultipleValues()} (specifically {@link ValueType#STRING}), so we don't want to
   * use this cursor if the capabilities are unknown or if the column type is {@link ValueType#ARRAY}.
   */
  private static boolean useDimensionCursor(@Nullable ColumnCapabilities capabilities)
  {
    if (capabilities == null) {
      // capabilities being null here should be indicative of the column not existing or being a virtual column with
      // no type information, chances are it is not going to be using a very cool dimension selector and so wont work
      // with this, which requires real dictionary ids for the value matcher to work correctly
      return false;
    }
    // the column needs real, unique value dictionary so that the value matcher id lookup works correctly, otherwise
    // we must not use the dimension selector
    if (capabilities.isDictionaryEncoded().and(capabilities.areDictionaryValuesUnique()).isTrue()) {
      // if we got here, we only actually want to do this for dictionary encoded strings, since no other dictionary
      // encoded column type should ever have multiple values set. nested and array columns are also dictionary encoded,
      // but for arrays, the row is always a single dictionary id which maps to the entire array instead of an array
      // of ids for each element, so we don't want to ever use the dimension selector cursor for that
      return capabilities.is(ValueType.STRING);
    }
    // wasn't a dictionary encoded string, use the value selector
    return false;
  }

  /**
   * Computes, for a filter that runs after the unnest, a filter on the base table that it implies: a row of the base
   * table that fails the base filter unnests only to rows that fail the original filter. The base filter can then run
   * before the unnest, as a pre-filter, while the original filter still runs after it.
   *
   * The base filter is built node by node, and a node that implies no base filter gives null:
   * <ul>
   *   <li>a filter that reads neither the unnested column nor a query virtual column: itself, since unnesting does
   *   not change the columns it reads;</li>
   *   <li>a filter on the unnested column: its rewrite onto the input column, when
   *   {@link #rewriteFilterOnUnnestColumnIfPossible} can make one, otherwise null. A NOT on the unnested column is
   *   never rewritten: a row whose input holds {@code [a, b]} fails {@code NOT(input = a)}, yet unnests to {@code b},
   *   which passes {@code NOT(u = a)};</li>
   *   <li>an AND: the AND of the base filters of its children, leaving out the children that have none, or null if
   *   none has one. Leaving out a conjunct only lets more rows through;</li>
   *   <li>an OR: the OR of the base filters of its children if every child has one, otherwise null. Leaving out an
   *   alternative would drop the rows that only it matches.</li>
   * </ul>
   */
  private static class BaseFilterRewriter
  {
    private final VirtualColumn unnestColumn;
    @Nullable
    private final String inputColumn;
    @Nullable
    private final ColumnCapabilities inputColumnCapabilities;
    private final VirtualColumns queryVirtualColumns;

    BaseFilterRewriter(
        VirtualColumn unnestColumn,
        @Nullable String inputColumn,
        @Nullable ColumnCapabilities inputColumnCapabilities,
        VirtualColumns queryVirtualColumns
    )
    {
      this.unnestColumn = unnestColumn;
      this.inputColumn = inputColumn;
      this.inputColumnCapabilities = inputColumnCapabilities;
      this.queryVirtualColumns = queryVirtualColumns;
    }

    /**
     * Whether the filter reads only columns of the base table, so that it can run before the unnest in place of after
     * it. Query virtual columns are computed after the unnest and may read the unnested column, so a filter that reads
     * one is not base-only. Running such filters after the unnest is a conservative choice, which may forgo an index;
     * a VirtualColumnDatasource holding the query virtual columns would let them be pushed down too.
     */
    boolean isBaseOnly(Filter filter)
    {
      for (String column : filter.getRequiredColumns()) {
        if (column.equals(unnestColumn.getOutputName()) || queryVirtualColumns.exists(column)) {
          return false;
        }
      }
      return true;
    }

    @Nullable
    Filter toBaseFilter(Filter filter)
    {
      if (isBaseOnly(filter)) {
        return filter;
      } else if (filter instanceof AndFilter) {
        final List<Filter> children = new ArrayList<>();
        for (Filter child : ((AndFilter) filter).getFilters()) {
          final Filter baseChild = toBaseFilter(child);
          if (baseChild != null) {
            children.add(baseChild);
          }
        }
        return Filters.maybeAnd(children).orElse(null);
      } else if (filter instanceof OrFilter) {
        final List<Filter> children = new ArrayList<>();
        for (Filter child : ((OrFilter) filter).getFilters()) {
          final Filter baseChild = toBaseFilter(child);
          if (baseChild == null) {
            return null;
          }
          children.add(baseChild);
        }
        return Filters.maybeOr(children).orElse(null);
      } else if (filter.getRequiredColumns().contains(unnestColumn.getOutputName())) {
        // A filter that also reads a query virtual column is not rewritten: the rewrite renames only the unnested
        // column, and the query virtual columns do not exist on the base table.
        for (String column : filter.getRequiredColumns()) {
          if (queryVirtualColumns.exists(column)) {
            return null;
          }
        }
        return rewriteFilterOnUnnestColumnIfPossible(filter, unnestColumn, inputColumn, inputColumnCapabilities);
      } else {
        // Reads a query virtual column.
        return null;
      }
    }
  }

  @VisibleForTesting
  static final class UnnestFilterSplit
  {
    @Nullable
    private final Filter baseTableFilter;
    @Nullable
    private final Filter postUnnestFilter;

    private UnnestFilterSplit(@Nullable Filter baseTableFilter, @Nullable Filter postUnnestFilter)
    {
      this.baseTableFilter = baseTableFilter;
      this.postUnnestFilter = postUnnestFilter;
    }

    @Nullable
    public Filter getBaseTableFilter()
    {
      return baseTableFilter;
    }

    @Nullable
    public Filter getPostUnnestFilter()
    {
      return postUnnestFilter;
    }
  }
}
