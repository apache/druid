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

package org.apache.druid.server.system.table;

import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.BaseQuery;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.segment.ColumnInspector;
import org.apache.druid.segment.ColumnSelector;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.IdLookup;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.vector.MultiValueDimensionVectorSelector;
import org.apache.druid.segment.vector.NilVectorSelector;
import org.apache.druid.segment.vector.ReadableVectorInspector;
import org.apache.druid.segment.vector.ReadableVectorOffset;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Reads the rows of a system table in batches of the query's vector size, as columns, so that vectorized query engines
 * can process them.
 *
 * <p>Each batch is a {@link SystemTableRowGroup} of the provider, which the query reads directly, after removing the
 * rows the caller may not read.
 * Queries with a filter aren't vectorized: their filter is applied row by row.</p>
 */
class SystemTableVectorCursor implements VectorCursor, Closeable
{
  private final BatchOffset offset;
  private final VectorColumnSelectorFactory selectorFactory;

  /**
   * @param rowGroups            starts a pass over the provider's row groups, of at most the query's vector size
   * @param access               the rows the caller may read; masked values are read through the build spec's virtual columns
   * @param authorizationColumns the columns the caller's access reads
   * @param columns              the columns the provider fills
   */
  SystemTableVectorCursor(
      final Supplier<Iterator<SystemTableRowGroup>> rowGroups,
      final SystemTableAccess access,
      final Set<String> authorizationColumns,
      final SystemTableColumnSelection columns,
      final CursorBuildSpec spec
  )
  {
    final RowSignature signature = columns.getRowSignature();
    this.offset = new BatchOffset(
        rowGroups,
        access,
        authorizationColumns.stream().mapToInt(signature::indexOf).toArray(),
        columns,
        spec.getQueryContext().getVectorSize()
    );
    this.selectorFactory = new BatchVectorColumnSelectorFactory(offset, columns, spec.getVirtualColumns());
  }

  /**
   * Whether the query can read the table through this cursor: it has no filter, reads the whole table's interval, and
   * every column of the table, virtual column and aggregator it reads can be vectorized.
   */
  static boolean canVectorize(final CursorBuildSpec spec, final RowSignature signature)
  {
    if (spec.getFilter() != null || !Intervals.ETERNITY.equals(spec.getInterval())) {
      return false;
    }
    for (int column = 0; column < signature.size(); column++) {
      final ColumnType type = signature.getColumnType(column).orElse(null);
      if (!ColumnType.LONG.equals(type) && !ColumnType.STRING.equals(type)) {
        return false;
      }
    }
    final ColumnInspector inspector = new CapabilitiesInspector(signature);
    final VirtualColumns virtualColumns = spec.getVirtualColumns();
    if (!virtualColumns.isEmpty() && !virtualColumns.canVectorize(inspector)) {
      return false;
    }
    final List<AggregatorFactory> aggregators = spec.getAggregators();
    if (aggregators != null) {
      for (final AggregatorFactory aggregator : aggregators) {
        if (!aggregator.canVectorize(virtualColumns.wrapInspector(inspector))) {
          return false;
        }
      }
    }
    return true;
  }

  @Override
  public VectorColumnSelectorFactory getColumnSelectorFactory()
  {
    return selectorFactory;
  }

  @Override
  public void advance()
  {
    offset.advance();
    BaseQuery.checkInterrupted();
  }

  @Override
  public boolean isDone()
  {
    return offset.isDone();
  }

  @Override
  public void reset()
  {
    offset.reset();
  }

  @Override
  public int getMaxVectorSize()
  {
    return offset.getMaxVectorSize();
  }

  @Override
  public int getCurrentVectorSize()
  {
    return offset.getCurrentVectorSize();
  }

  @Override
  public void close()
  {
    offset.close();
  }

  /**
   * Returns the capabilities that the cursor's selectors have for the given column of the table.
   */
  @Nullable
  private static ColumnCapabilities getCapabilities(final RowSignature signature, final String column)
  {
    final ColumnType type = signature.getColumnType(column).orElse(null);
    if (ColumnType.STRING.equals(type)) {
      // The cursor's dimension selectors assign ids to values as they read them.
      return ColumnCapabilitiesImpl.createDefault()
                                   .setType(ColumnType.STRING)
                                   .setDictionaryEncoded(true)
                                   .setDictionaryValuesSorted(false)
                                   .setDictionaryValuesUnique(true)
                                   .setHasMultipleValues(false)
                                   .setHasNulls(true);
    } else if (ColumnType.LONG.equals(type)) {
      return ColumnCapabilitiesImpl.createSimpleNumericColumnCapabilities(type).setHasNulls(true);
    }
    return null;
  }

  /**
   * Holds the current batch of rows: a row group of the provider, without the rows the caller may not read.
   */
  private static class BatchOffset implements ReadableVectorOffset, Closeable
  {
    private final Supplier<Iterator<SystemTableRowGroup>> rowGroups;
    @Nullable
    private final Predicate<Object[]> rowPredicate;
    /**
     * Columns the caller's access reads, which are the only columns of a row that it's given.
     */
    private final int[] authorizationColumns;
    /**
     * Columns the provider fills, which are moved when rows are removed.
     */
    private final int[] filledColumns;
    /**
     * A row of the current batch, as the caller's access reads it.
     */
    private final Object[] accessRow;
    private final int maxVectorSize;
    /**
     * Read once no batch is left, or if the table has no rows.
     */
    private final SystemTableRowGroup emptyBatch;

    @Nullable
    private Iterator<SystemTableRowGroup> rowGroupIterator;
    private SystemTableRowGroup batch;
    private int id;
    private boolean advanced;

    BatchOffset(
        final Supplier<Iterator<SystemTableRowGroup>> rowGroups,
        final SystemTableAccess access,
        final int[] authorizationColumns,
        final SystemTableColumnSelection columns,
        final int maxVectorSize
    )
    {
      this.rowGroups = rowGroups;
      this.rowPredicate = access.rowPredicate();
      this.authorizationColumns = authorizationColumns;
      this.filledColumns = SystemTableRowGroup.selectedColumns(columns);
      this.accessRow = new Object[columns.getRowSignature().size()];
      this.maxVectorSize = maxVectorSize;
      this.emptyBatch = new SystemTableRowGroup(columns.getRowSignature(), 0);
      this.batch = emptyBatch;
      this.rowGroupIterator = rowGroups.get();
      try {
        loadBatch();
      }
      catch (Throwable t) {
        throw CloseableUtils.closeAndWrapInCatch(t, this);
      }
    }

    long[] getLongColumn(final int column)
    {
      return batch.getLongColumn(column);
    }

    Object[] getStringColumn(final int column)
    {
      final Object[] values = batch.getObjectColumn(column);
      for (int row = 0; row < batch.size(); row++) {
        SystemTableCursorFactory.readString(values, row);
      }
      return values;
    }

    boolean[] getNullColumn(final int column)
    {
      return batch.getNullColumn(column);
    }

    void advance()
    {
      advanced = true;
      loadBatch();
    }

    boolean isDone()
    {
      return batch.size() == 0;
    }

    /**
     * Rewinds to the first batch. Reading the rows again can be expensive, for example when they come from a remote
     * response, so they are read again only if the offset has moved past the first batch, which it still holds
     * otherwise.
     */
    void reset()
    {
      if (advanced) {
        advanced = false;
        close();
        rowGroupIterator = rowGroups.get();
        loadBatch();
      }
    }

    @Override
    public void close()
    {
      final Iterator<SystemTableRowGroup> currentIterator = rowGroupIterator;
      rowGroupIterator = null;
      if (currentIterator instanceof Closeable closeable) {
        CloseableUtils.closeAndWrapExceptions(closeable);
      }
    }

    private void loadBatch()
    {
      id++;
      while (rowGroupIterator != null && rowGroupIterator.hasNext()) {
        final SystemTableRowGroup rowGroup = rowGroupIterator.next();
        if (rowGroup.size() > maxVectorSize) {
          throw DruidException.defensive(
              "Row group has [%d] rows, more than the vector size[%d]",
              rowGroup.size(),
              maxVectorSize
          );
        }
        removeUnauthorizedRows(rowGroup);
        // A batch without rows ends the cursor, so row groups whose rows were all removed are skipped.
        if (rowGroup.size() > 0) {
          batch = rowGroup;
          return;
        }
      }
      batch = emptyBatch;
      // Closing the row groups as soon as they're exhausted releases what they hold, such as a remote response.
      close();
    }

    /**
     * Removes the rows the caller isn't authorized to read, by moving the remaining rows to the front of the group.
     * Only the authorization columns are read to decide, and only the filled columns are moved.
     */
    private void removeUnauthorizedRows(final SystemTableRowGroup rowGroup)
    {
      if (rowPredicate == null) {
        return;
      }
      int keptRowCount = 0;
      for (int row = 0; row < rowGroup.size(); row++) {
        for (final int column : authorizationColumns) {
          accessRow[column] = rowGroup.get(column, row);
        }
        if (rowPredicate.test(accessRow)) {
          if (keptRowCount != row) {
            rowGroup.copyRow(row, keptRowCount, filledColumns);
          }
          keptRowCount++;
        }
      }
      rowGroup.setSize(keptRowCount);
    }

    @Override
    public int getId()
    {
      return id;
    }

    @Override
    public boolean isContiguous()
    {
      return true;
    }

    @Override
    public int getMaxVectorSize()
    {
      return maxVectorSize;
    }

    @Override
    public int getCurrentVectorSize()
    {
      return batch.size();
    }

    @Override
    public int getStartOffset()
    {
      return 0;
    }

    @Override
    public int[] getOffsets()
    {
      throw DruidException.defensive("A contiguous batch has no offsets");
    }
  }

  private static class BatchVectorColumnSelectorFactory implements VectorColumnSelectorFactory
  {
    /**
     * System table rows have no column holders.
     * Virtual columns read their inputs through this factory instead.
     */
    private static final ColumnSelector NO_COLUMN_HOLDERS = _ -> null;

    private final BatchOffset offset;
    private final RowSignature signature;
    private final SystemTableColumnSelection columns;
    private final VirtualColumns virtualColumns;
    private final Map<DimensionSpec, SingleValueDimensionVectorSelector> dimensionSelectors = new HashMap<>();
    private final Map<String, VectorValueSelector> valueSelectors = new HashMap<>();
    private final Map<String, VectorObjectSelector> objectSelectors = new HashMap<>();

    BatchVectorColumnSelectorFactory(
        final BatchOffset offset,
        final SystemTableColumnSelection columns,
        final VirtualColumns virtualColumns
    )
    {
      this.offset = offset;
      this.signature = columns.getRowSignature();
      this.columns = columns;
      this.virtualColumns = virtualColumns;
    }

    @Override
    public ReadableVectorInspector getReadableVectorInspector()
    {
      return offset;
    }

    @Override
    public SingleValueDimensionVectorSelector makeSingleValueDimensionSelector(final DimensionSpec dimensionSpec)
    {
      SingleValueDimensionVectorSelector selector = dimensionSelectors.get(dimensionSpec);
      if (selector == null) {
        if (virtualColumns.exists(dimensionSpec.getDimension())) {
          selector = virtualColumns.makeSingleValueDimensionVectorSelector(dimensionSpec, this, NO_COLUMN_HOLDERS, offset);
        } else {
          final int column = readColumn(dimensionSpec.getDimension());
          if (column < 0) {
            selector = NilVectorSelector.create(offset);
          } else if (!isString(column)) {
            throw DruidException.defensive(
                "Column[%s] is a LONG column and has no dimension selector",
                dimensionSpec.getDimension()
            );
          } else {
            selector = dimensionSpec.decorate(new BatchStringDimensionSelector(offset, column));
          }
        }
        dimensionSelectors.put(dimensionSpec, selector);
      }
      return selector;
    }

    @Override
    public MultiValueDimensionVectorSelector makeMultiValueDimensionSelector(final DimensionSpec dimensionSpec)
    {
      throw DruidException.defensive("System table columns don't have multiple values");
    }

    @Override
    public VectorValueSelector makeValueSelector(final String column)
    {
      VectorValueSelector selector = valueSelectors.get(column);
      if (selector == null) {
        if (virtualColumns.exists(column)) {
          selector = virtualColumns.makeVectorValueSelector(column, this, NO_COLUMN_HOLDERS, offset);
        } else {
          final int columnNumber = readColumn(column);
          if (columnNumber < 0) {
            selector = NilVectorSelector.create(offset);
          } else if (isString(columnNumber)) {
            throw DruidException.defensive("Column[%s] is not a LONG column and has no value selector", column);
          } else {
            selector = new BatchLongVectorValueSelector(offset, columnNumber);
          }
        }
        valueSelectors.put(column, selector);
      }
      return selector;
    }

    @Override
    public VectorObjectSelector makeObjectSelector(final String column)
    {
      VectorObjectSelector selector = objectSelectors.get(column);
      if (selector == null) {
        if (virtualColumns.exists(column)) {
          selector = virtualColumns.makeVectorObjectSelector(column, this, NO_COLUMN_HOLDERS, offset);
        } else {
          final int columnNumber = readColumn(column);
          if (columnNumber < 0) {
            selector = NilVectorSelector.create(offset);
          } else if (!isString(columnNumber)) {
            throw DruidException.defensive("Column[%s] is a LONG column and has no object selector", column);
          } else {
            selector = new BatchObjectVectorSelector(offset, columnNumber);
          }
        }
        objectSelectors.put(column, selector);
      }
      return selector;
    }

    @Nullable
    @Override
    public ColumnCapabilities getColumnCapabilities(final String column)
    {
      return virtualColumns.getColumnCapabilitiesWithFallback(new CapabilitiesInspector(signature), column);
    }

    /**
     * Returns the position of a column the provider fills, or -1 for any other column, which reads as null.
     * Only the filled columns stay aligned with the rows that are kept when unauthorized rows are removed, so a column
     * the provider happens to fill without being asked must not be read.
     */
    private int readColumn(final String column)
    {
      final int position = signature.indexOf(column);
      return position >= 0 && columns.isRead(position) ? position : -1;
    }

    private boolean isString(final int column)
    {
      return ColumnType.STRING.equals(signature.getColumnType(column).orElse(null));
    }
  }

  private static class BatchLongVectorValueSelector implements VectorValueSelector
  {
    private final BatchOffset offset;
    private final int column;
    private final float[] floats;
    private final double[] doubles;
    private int floatId = ReadableVectorInspector.NULL_ID;
    private int doubleId = ReadableVectorInspector.NULL_ID;

    BatchLongVectorValueSelector(final BatchOffset offset, final int column)
    {
      this.offset = offset;
      this.column = column;
      this.floats = new float[offset.getMaxVectorSize()];
      this.doubles = new double[offset.getMaxVectorSize()];
    }

    @Override
    public long[] getLongVector()
    {
      return offset.getLongColumn(column);
    }

    @Override
    public float[] getFloatVector()
    {
      if (floatId != offset.getId()) {
        final long[] longs = offset.getLongColumn(column);
        for (int i = 0; i < offset.getCurrentVectorSize(); i++) {
          floats[i] = longs[i];
        }
        floatId = offset.getId();
      }
      return floats;
    }

    @Override
    public double[] getDoubleVector()
    {
      if (doubleId != offset.getId()) {
        final long[] longs = offset.getLongColumn(column);
        for (int i = 0; i < offset.getCurrentVectorSize(); i++) {
          doubles[i] = longs[i];
        }
        doubleId = offset.getId();
      }
      return doubles;
    }

    @Override
    public boolean[] getNullVector()
    {
      return offset.getNullColumn(column);
    }

    @Override
    public int getMaxVectorSize()
    {
      return offset.getMaxVectorSize();
    }

    @Override
    public int getCurrentVectorSize()
    {
      return offset.getCurrentVectorSize();
    }
  }

  private record BatchObjectVectorSelector(BatchOffset offset, int column) implements VectorObjectSelector
  {
    @Override
    public Object[] getObjectVector()
    {
      return offset.getStringColumn(column);
    }

    @Override
    public int getMaxVectorSize()
    {
      return offset.getMaxVectorSize();
    }

    @Override
    public int getCurrentVectorSize()
    {
      return offset.getCurrentVectorSize();
    }
  }

  /**
   * A string selector that assigns ids to values in the order it first reads them.
   */
  private static class BatchStringDimensionSelector implements SingleValueDimensionVectorSelector
  {
    private final BatchOffset offset;
    private final int column;
    private final int[] ids;
    private final Map<String, Integer> valueToId = new HashMap<>();
    private final List<String> idToValue = new ArrayList<>();
    private int vectorId = ReadableVectorInspector.NULL_ID;

    BatchStringDimensionSelector(final BatchOffset offset, final int column)
    {
      this.offset = offset;
      this.column = column;
      this.ids = new int[offset.getMaxVectorSize()];
    }

    @Override
    public int[] getRowVector()
    {
      if (vectorId != offset.getId()) {
        final Object[] objects = offset.getStringColumn(column);
        for (int i = 0; i < offset.getCurrentVectorSize(); i++) {
          final String value = (String) objects[i];
          ids[i] = valueToId.computeIfAbsent(
              value,
              ignored -> {
                idToValue.add(value);
                return idToValue.size() - 1;
              }
          );
        }
        vectorId = offset.getId();
      }
      return ids;
    }

    @Override
    public int getValueCardinality()
    {
      return CARDINALITY_UNKNOWN;
    }

    @Nullable
    @Override
    public String lookupName(final int id)
    {
      return idToValue.get(id);
    }

    @Override
    public boolean nameLookupPossibleInAdvance()
    {
      return false;
    }

    @Nullable
    @Override
    public IdLookup idLookup()
    {
      return null;
    }

    @Override
    public int getMaxVectorSize()
    {
      return offset.getMaxVectorSize();
    }

    @Override
    public int getCurrentVectorSize()
    {
      return offset.getCurrentVectorSize();
    }
  }

  private record CapabilitiesInspector(RowSignature signature) implements ColumnInspector
  {
    @Nullable
    @Override
    public ColumnCapabilities getColumnCapabilities(final String column)
    {
      return getCapabilities(signature, column);
    }
  }
}
