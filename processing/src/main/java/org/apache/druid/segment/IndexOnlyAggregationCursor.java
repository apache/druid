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

import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.BitmapResultFactory;
import org.apache.druid.query.DefaultBitmapResultFactory;
import org.apache.druid.query.Order;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.extraction.ExtractionFn;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.FilterBundle;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.IndexedInts;
import org.apache.druid.segment.data.SingleIndexedInt;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.index.semantic.DictionaryEncodedStringValueIndex;
import org.apache.druid.utils.CloseableUtils;
import org.roaringbitmap.PeekableIntIterator;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Creates pre-aggregated cursors shared by the native aggregation engines. This runs inside the cursor factory,
 * after policy filters have been added to the build spec. Never obtain a raw segment from a query engine to bypass
 * that filtering boundary.
 */
final class IndexOnlyAggregationCursor
{
  // Bound the planning arrays independently of the cost heuristic: two primitive arrays, at most 1.2 MB total.
  private static final int MAX_DICTIONARY_CARDINALITY = 100_000;

  private IndexOnlyAggregationCursor()
  {
  }

  /**
   * Returns null to retain the ordinary cursor. Aggregate projections and clustered/partial segment layouts are
   * handled by the caller before this method. Intervals excluding segment rows and multivalue columns fall back.
   */
  @Nullable
  static CursorHolder tryCreate(
      final QueryableIndex index,
      @Nullable final TimeBoundaryInspector timeBoundaryInspector,
      final CursorBuildSpec spec
  )
  {
    if (!spec.getQueryContext().get(QueryContextParameters.INDEX_ONLY_AGGREGATION)) {
      return null;
    }
    if (!spec.isAggregate()
        || !spec.getVirtualColumns().isEmpty()
        || !spec.getPreferredOrdering().isEmpty()
        || index instanceof PartialQueryableIndex
        || Cursors.getTimeOrdering(index.getOrdering()) == Order.DESCENDING
        || spec.getQueryContext().getVectorize() == QueryContexts.Vectorize.FORCE) {
      return null;
    }

    final List<String> groupingColumns = spec.getGroupingColumns() == null
                                         ? Collections.emptyList()
                                         : spec.getGroupingColumns();
    final List<AggregatorFactory> aggregators = spec.getAggregators() == null
                                                ? Collections.emptyList()
                                                : spec.getAggregators();
    if (groupingColumns.size() > 1) {
      return null;
    }

    String column = groupingColumns.isEmpty() ? null : groupingColumns.getFirst();
    boolean countRows = false;
    for (final AggregatorFactory aggregator : aggregators) {
      if (aggregator.getClass() == CountAggregatorFactory.class) {
        countRows = true;
        continue;
      }
      final List<String> fields = aggregator.requiredFields();
      if (fields.size() != 1 || (column != null && !column.equals(fields.getFirst()))) {
        return null;
      }
      column = fields.getFirst();
    }
    if (column == null) {
      return null;
    }

    final ColumnHolder holder = index.getColumnHolder(column);
    if (holder == null) {
      return null;
    }
    final ColumnCapabilities capabilities = holder.getCapabilities();
    if (!capabilities.is(ValueType.STRING)
        || !capabilities.hasMultipleValues().isFalse()
        || !capabilities.isDictionaryEncoded().isTrue()) {
      return null;
    }
    for (final AggregatorFactory aggregator : aggregators) {
      if (aggregator.getClass() != CountAggregatorFactory.class && !aggregator.supportsDictionaryOnly(capabilities)) {
        return null;
      }
    }

    final ColumnIndexSupplier supplier = holder.getIndexSupplier();
    final DictionaryEncodedStringValueIndex dictionary = supplier == null
                                                        ? null
                                                        : supplier.as(DictionaryEncodedStringValueIndex.class);
    if (!(dictionary instanceof IdLookup)) {
      return null;
    }
    final int cardinality = dictionary.getCardinality();
    final int costRatio = spec.getQueryContext().get(QueryContextParameters.INDEX_ONLY_COST_RATIO);
    if (cardinality > MAX_DICTIONARY_CARDINALITY || (long) cardinality * costRatio > index.getNumRows()) {
      return null;
    }

    // The persisted interval can be wider than the actual timestamps (for example after merging). Reuse exact,
    // cached endpoints to recognize full row coverage; this does not enable partially covered data.
    if (!spec.getInterval().contains(index.getDataInterval())
        && (timeBoundaryInspector == null
            || !timeBoundaryInspector.isMinMaxExact()
            || !spec.getInterval().contains(timeBoundaryInspector.getMinTime())
            || !spec.getInterval().contains(timeBoundaryInspector.getMaxTime()))) {
      return null;
    }

    final QueryMetrics<?> metrics = spec.getQueryMetrics();
    final Closer closer = Closer.create();
    boolean transferred = false;
    try {
      ImmutableBitmap matchingRows;
      final FilterBundle.IndexBundleInfo filterInfo;
      final Filter filter = spec.getFilter();
      if (filter == null) {
        matchingRows = null;
        filterInfo = null;
      } else {
        final long bitmapConstructionStartNs = metrics == null ? 0 : System.nanoTime();
        final ColumnCache selector = new ColumnCache(index, VirtualColumns.EMPTY, closer);
        final BitmapColumnIndex filterIndex = filter.getBitmapColumnIndex(selector);
        if (filterIndex == null || !filterIndex.getIndexCapabilities().isExact()) {
          return null;
        }
        final BitmapResultFactory<?> bitmapResultFactory = metrics == null
                                                          ? new DefaultBitmapResultFactory(index.getBitmapFactoryForDimensions())
                                                          : metrics.makeBitmapResultFactory(index.getBitmapFactoryForDimensions());
        matchingRows = computeMatchingRows(filterIndex, bitmapResultFactory, index.getNumRows());
        final long bitmapConstructionTimeNs = metrics == null ? 0 : System.nanoTime() - bitmapConstructionStartNs;
        if (matchingRows == null || matchingRows.isEmpty()) {
          return null;
        }
        // Sparse filters make repeated intersections relatively expensive even for small dictionaries. Scale
        // their estimated work by inverse selectivity, keeping arithmetic within the range of a long.
        if (cardinality > (long) matchingRows.size() * matchingRows.size() / index.getNumRows() / costRatio) {
          return null;
        }
        final int numMatchingRows = matchingRows.size();
        if (numMatchingRows == index.getNumRows()) {
          matchingRows = null;
        } else if (countRows) {
          // Counting intersections can lose to vectorized scans even for small dictionaries. Until selection
          // accounts for bitmap layout, keep filtered COUNT on the ordinary path. Presence-only queries avoid it.
          return null;
        }
        filterInfo = metrics == null
                     ? null
                     : new FilterBundle.IndexBundleInfo(filter::toString, numMatchingRows, bitmapConstructionTimeNs, null);
      }

      final long[] order = new long[cardinality];
      final int[] counts = new int[cardinality];
      int size = 0;
      for (int id = 0; id < cardinality; id++) {
        BaseQuery.checkInterrupted();
        final ImmutableBitmap valueRows = dictionary.getBitmap(id);
        final int count;
        final int firstRow;
        if (matchingRows == null) {
          count = valueRows.size();
          firstRow = count > 0 ? valueRows.iterator().next() : 0;
        } else {
          // DISTINCT and HLL need presence, not an allocated intersection or its cardinality.
          firstRow = firstMatchingRow(valueRows, matchingRows);
          count = firstRow < 0 ? 0 : 1;
        }
        if (count > 0) {
          counts[id] = count;
          // Preserve first-occurrence order so HLL HIP estimates and intermediate state match the row path.
          order[size++] = ((long) firstRow << Integer.SIZE) | id;
        }
      }
      Arrays.sort(order, 0, size);

      final String inputColumn = column;
      final String countColumn = "__indexOnlyCount".equals(column) ? "__indexOnlyCount0" : "__indexOnlyCount";
      final List<AggregatorFactory> replacements = new ArrayList<>(aggregators.size());
      for (final AggregatorFactory aggregator : aggregators) {
        replacements.add(
            aggregator.getClass() == CountAggregatorFactory.class
            ? new LongSumAggregatorFactory(aggregator.getName(), countColumn, null, ExprMacroTable.nil(), true)
            : aggregator
        );
      }
      final int numValues = size;
      final CursorHolder result = new CursorHolder()
      {
        @Override
        public Cursor asCursor()
        {
          if (spec.getQueryMetrics() != null) {
            spec.getQueryMetrics().vectorized(false);
          }
          return makeCursor(dictionary, capabilities, inputColumn, countColumn, order, counts, numValues);
        }

        @Override
        public boolean isPreAggregated()
        {
          return true;
        }

        @Override
        public List<AggregatorFactory> getAggregatorsForPreAggregated()
        {
          return replacements;
        }

        @Override
        public void close()
        {
          CloseableUtils.closeAndWrapExceptions(closer);
        }
      };
      if (metrics != null) {
        metrics.reportSegmentRows(index.getNumRows());
        if (filterInfo != null) {
          metrics.reportBitmapConstructionTime(filterInfo.getBuildTimeNs());
          metrics.reportPreFilteredRows(filterInfo.getSelectionSize());
          metrics.filterBundle(new FilterBundle.BundleInfo(filterInfo, null));
        }
      }
      transferred = true;
      return result;
    }
    finally {
      if (!transferred) {
        CloseableUtils.closeAndWrapExceptions(closer);
      }
    }
  }

  @Nullable
  private static <T> ImmutableBitmap computeMatchingRows(
      final BitmapColumnIndex filterIndex,
      final BitmapResultFactory<T> bitmapResultFactory,
      final int numRows
  )
  {
    final T result = filterIndex.computeBitmapResult(bitmapResultFactory, numRows, numRows, false);
    return result == null ? null : bitmapResultFactory.toImmutableBitmap(result);
  }

  private static int firstMatchingRow(final ImmutableBitmap values, final ImmutableBitmap matches)
  {
    final PeekableIntIterator v = values.peekableIterator();
    final PeekableIntIterator m = matches.peekableIterator();
    while (v.hasNext() && m.hasNext()) {
      BaseQuery.checkInterrupted();
      m.advanceIfNeeded(v.peekNext());
      if (!m.hasNext()) {
        break;
      }
      if (v.peekNext() == m.peekNext()) {
        return v.peekNext();
      }
      v.advanceIfNeeded(m.peekNext());
    }
    return -1;
  }

  private static Cursor makeCursor(
      final DictionaryEncodedStringValueIndex dictionary,
      final ColumnCapabilities capabilities,
      final String inputColumn,
      final String countColumn,
      final long[] order,
      final int[] counts,
      final int numValues
  )
  {
    return new Cursor()
    {
      private int position;
      private final ColumnSelectorFactory selectors = new ColumnSelectorFactory()
      {
        @Override
        public DimensionSelector makeDimensionSelector(final DimensionSpec dimensionSpec)
        {
          // ExtractionDimensionSpec.decorate() is still a no-op, so extraction requires the legacy getter.
          // codeql[java/deprecated-call]
          final ExtractionFn extractionFn = dimensionSpec.getExtractionFn();
          if (!inputColumn.equals(dimensionSpec.getDimension())) {
            return dimensionSpec.decorate(DimensionSelector.constant(null, extractionFn));
          }
          return dimensionSpec.decorate(new BaseSingleValueDimensionSelector()
          {
            private final SingleIndexedInt row = new SingleIndexedInt();

            @Override
            protected String getValue()
            {
              return lookupName((int) order[position]);
            }

            @Override
            public IndexedInts getRow()
            {
              row.setValue((int) order[position]);
              return row;
            }

            @Override
            public int getValueCardinality()
            {
              return dictionary.getCardinality();
            }

            @Override
            public String lookupName(final int id)
            {
              final String value = dictionary.getValue(id);
              return extractionFn == null ? value : extractionFn.apply(value);
            }

            @Nullable
            @Override
            public IdLookup idLookup()
            {
              return extractionFn == null ? (IdLookup) dictionary : null;
            }

            @Override
            public boolean nameLookupPossibleInAdvance()
            {
              return true;
            }

            @Override
            public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
            {
              inspector.visit("dictionary", dictionary);
            }
          });
        }

        @Override
        public ColumnValueSelector<?> makeColumnValueSelector(final String columnName)
        {
          if (inputColumn.equals(columnName)) {
            return makeDimensionSelector(DefaultDimensionSpec.of(inputColumn));
          }
          if (countColumn.equals(columnName)) {
            return new LongColumnSelector()
            {
              @Override
              public long getLong()
              {
                return counts[(int) order[position]];
              }

              @Override
              public boolean isNull()
              {
                return false;
              }

              @Override
              public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
              {
                // No polymorphic calls.
              }
            };
          }
          return NilColumnValueSelector.instance();
        }

        @Nullable
        @Override
        public ColumnCapabilities getColumnCapabilities(final String columnName)
        {
          if (inputColumn.equals(columnName)) {
            return capabilities;
          }
          return countColumn.equals(columnName)
                 ? ColumnCapabilitiesImpl.createSimpleNumericColumnCapabilities(ColumnType.LONG)
                 : null;
        }
      };

      @Override
      public ColumnSelectorFactory getColumnSelectorFactory()
      {
        return selectors;
      }

      @Override
      public void advance()
      {
        advanceUninterruptibly();
        BaseQuery.checkInterrupted();
      }

      @Override
      public void advanceUninterruptibly()
      {
        position++;
      }

      @Override
      public boolean isDone()
      {
        return position >= numValues;
      }

      @Override
      public boolean isDoneOrInterrupted()
      {
        return isDone() || Thread.currentThread().isInterrupted();
      }

      @Override
      public void reset()
      {
        position = 0;
      }
    };
  }
}
