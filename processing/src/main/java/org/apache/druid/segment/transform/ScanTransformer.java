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

package org.apache.druid.segment.transform;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.ListBasedInputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.filter.Filters;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.utils.CollectionUtils;
import org.joda.time.Interval;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A {@link BaseTransformer} that processes input rows through a reusable scan query cursor pipeline.
 *
 * <p>The pipeline is built once at construction: a {@link SettableRowCursorFactory} is wrapped by the
 * scan query's {@link SegmentMapFunction} (e.g., unnest, filter). For each input row, the row is set
 * on the factory and the cursor is {@link Cursor#reset reset} — no per-row segment or cursor allocation.
 * Column selectors and the resolved output schema are also reused while the input field names stay the
 * same. Selectors read the cursor's current row, and the row id advances on every {@code set}, so a
 * reused expression selector still evaluates the new row. A schema change rebuilds both.
 *
 * <p>When the scan query produces zero output rows (e.g., null/missing arrays, or filter rejection),
 * the input row is dropped. This matches native Druid UNNEST / CROSS JOIN semantics where
 * null or empty arrays produce zero rows.
 *
 * <p>This class is not thread-safe. Each reader thread should have its own instance.
 */
public class ScanTransformer implements BaseTransformer
{
  private final ScanQuery query;
  // Field names that must never be promoted to a dimension, regardless of whether they show up in this
  // scan query's result columns. See resolveDimensionColumns() for why this can't be derived locally.
  private final Set<String> dimensionExclusions;
  // Virtual-column and unnest output names. These come from the query, not the input row.
  private final List<String> queryDerivedColumns;
  private final long scanRowsOffset;
  private final long scanRowsLimit;
  private final SettableRowCursorFactory baseCursorFactory;
  private final CursorHolder cursorHolder;
  private Cursor cursor;
  // Schema and selectors from the previous input row. Reused until field names change.
  private List<String> cachedDimensions;
  private Set<String> cachedEventFields;
  private List<String> cachedColumns;
  private List<String> cachedDimensionColumns;
  private ColumnValueSelector<?>[] cachedSelectors;

  ScanTransformer(final ScanQuery scanQuery, final Set<String> dimensionExclusions)
  {
    // Offset and limit walk natural cursor order, so a non-time orderBy is rejected.
    ScanQuery.verifyOrderByForNativeExecution(scanQuery);
    this.query = scanQuery.withOverriddenContext(
        Map.of(QueryContexts.TIMEOUT_KEY, 0)
    );
    this.dimensionExclusions = dimensionExclusions;
    this.queryDerivedColumns = queryDerivedColumnNames(query);
    this.scanRowsOffset = query.getScanRowsOffset();
    this.scanRowsLimit = query.getScanRowsLimit();

    final RowSignature broadSignature = RowSignature.builder()
                                                     .add(ColumnHolder.TIME_COLUMN_NAME, ColumnType.LONG)
                                                     .build();

    final CursorBuildSpec cursorBuildSpec = CursorBuildSpec.builder()
                                                           .setInterval(query.getSingleInterval())
                                                           .setFilter(Filters.toFilter(query.getFilter()))
                                                           .setVirtualColumns(query.getVirtualColumns())
                                                           .build();

    this.baseCursorFactory = new SettableRowCursorFactory(broadSignature);
    final SegmentMapFunction segmentMapFunction = query.getDataSource().createSegmentMapFunction(query);
    final Segment mappedSegment = segmentMapFunction.apply(Optional.of(new CursorFactorySegment(baseCursorFactory)))
                                                    .orElseThrow(() -> new ISE("SegmentMapFunction returned empty"));
    final CursorFactory mappedCursorFactory = mappedSegment.as(CursorFactory.class);
    this.cursorHolder = mappedCursorFactory.makeCursorHolder(cursorBuildSpec);
  }

  @Override
  public boolean hasMultiRowTransform()
  {
    return true;
  }

  @Override
  @Nullable
  public InputRow transform(@Nullable final InputRow row)
  {
    throw new UnsupportedOperationException(
        "ScanTransformer does not support single-row transform; use transformToList()"
    );
  }

  @Override
  public List<InputRow> transformToList(@Nullable final InputRow row)
  {
    if (row == null) {
      return List.of();
    }

    return process(row);
  }

  @Override
  @Nullable
  public InputRowListPlusRawValues transform(@Nullable final InputRowListPlusRawValues row)
  {
    if (row == null || row.getInputRows() == null) {
      return row;
    }

    final List<InputRow> inputRows = row.getInputRows();
    final List<Map<String, Object>> inputRawValues = row.getRawValuesList();
    final List<InputRow> outputRows = new ArrayList<>();
    final List<Map<String, Object>> outputRawValues = inputRawValues == null ? null : new ArrayList<>();

    for (int i = 0; i < inputRows.size(); i++) {
      final List<InputRow> expandedRows = transformToList(inputRows.get(i));
      outputRows.addAll(expandedRows);
      if (outputRawValues != null) {
        for (int j = 0; j < expandedRows.size(); j++) {
          outputRawValues.add(inputRawValues.get(i));
        }
      }
    }

    return InputRowListPlusRawValues.ofList(outputRawValues, outputRows, row.getParseException());
  }

  @Override
  public void close() throws IOException
  {
    cursorHolder.close();
  }

  private List<InputRow> process(final InputRow inputRow)
  {
    baseCursorFactory.set(inputRow);

    if (cursor == null) {
      cursor = cursorHolder.asCursor();
    } else {
      cursor.reset();
    }

    if (cursor == null || cursor.isDone()) {
      return List.of();
    }

    bindSchema(inputRow);

    // The query re-executes fresh for each input row (cursor reset above), so this row's own unnested
    // expansion is the query's entire result set for this execution — offset/limit bound that set,
    // the same way they'd bound any other scan query's result set. This is necessarily per input row
    // rather than global across the ingestion job: there is no single ordered stream spanning rows
    // (let alone across the parallel/rolling readers of a real ingestion job) for them to paginate.
    long skipped = 0;
    long emitted = 0;

    final List<InputRow> result = new ArrayList<>();
    final int columnCount = cachedColumns.size();
    while (!cursor.isDone() && emitted < scanRowsLimit) {
      if (skipped < scanRowsOffset) {
        skipped++;
        cursor.advance();
        continue;
      }
      final Map<String, Object> event = CollectionUtils.newLinkedHashMapWithExpectedSize(columnCount);
      for (int i = 0; i < columnCount; i++) {
        event.put(cachedColumns.get(i), cachedSelectors[i].getObject());
      }
      result.add(new MapBasedInputRow(inputRow.getTimestampFromEpoch(), cachedDimensionColumns, event));
      emitted++;
      cursor.advance();
    }

    return result;
  }

  /**
   * Keeps the output column list, dimension list, and column selectors when this row has the same
   * field names as the previous one. Selectors are views of the cursor: {@code getObject()} reads
   * whatever row is current, including later unnest positions of this same input row.
   */
  private void bindSchema(final InputRow inputRow)
  {
    final List<String> dimensions = inputRow.getDimensions();
    if (sameSchema(inputRow, dimensions)) {
      return;
    }

    final Set<String> eventFields = copyEventFieldNames(inputRow);
    final Set<String> nonDimensionEventFields = new LinkedHashSet<>(eventFields);
    nonDimensionEventFields.removeAll(dimensions);
    final List<String> columns = resolveColumns(dimensions, nonDimensionEventFields);
    final List<String> dimensionColumns = List.copyOf(
        resolveDimensionColumns(dimensions, columns, nonDimensionEventFields)
    );
    final ColumnSelectorFactory selectorFactory = cursor.getColumnSelectorFactory();
    final ColumnValueSelector<?>[] selectors = new ColumnValueSelector<?>[columns.size()];
    for (int i = 0; i < columns.size(); i++) {
      selectors[i] = selectorFactory.makeColumnValueSelector(columns.get(i));
    }
    // Publish after the selectors exist. The dimension list is copied so a row cannot mutate the cache.
    cachedDimensionColumns = dimensionColumns;
    cachedColumns = columns;
    cachedSelectors = selectors;
    cachedDimensions = List.copyOf(dimensions);
    cachedEventFields = eventFields;
  }

  private boolean sameSchema(final InputRow inputRow, final List<String> dimensions)
  {
    if (cachedColumns == null || !dimensions.equals(cachedDimensions)) {
      return false;
    }
    if (inputRow instanceof MapBasedInputRow) {
      final Set<String> eventFields = ((MapBasedInputRow) inputRow).getEvent().keySet();
      return eventFields.size() == cachedEventFields.size() && eventFields.equals(cachedEventFields);
    } else if (inputRow instanceof ListBasedInputRow) {
      final List<String> columnNames = ((ListBasedInputRow) inputRow).getColumnNames();
      if (columnNames.size() != cachedEventFields.size()) {
        return false;
      }
      for (int i = 0; i < columnNames.size(); i++) {
        if (!cachedEventFields.contains(columnNames.get(i))) {
          return false;
        }
      }
      return true;
    } else {
      throw unsupportedInputRow(inputRow);
    }
  }

  /**
   * Field names present on the raw input row. Metric inputs that {@code DataSchema} put in dimension
   * exclusions are in this set and not in {@link InputRow#getDimensions()}; they must still be copied
   * into the output event, but must not be promoted to dimensions.
   *
   * <p>Only {@link MapBasedInputRow} (JSON/Kafka) and {@link ListBasedInputRow} (CSV/TSV/delimited) can
   * enumerate their raw fields. Any other {@link InputRow} throws, rather than silently dropping metrics.
   */
  private static Set<String> copyEventFieldNames(final InputRow inputRow)
  {
    final Set<String> eventFields = new LinkedHashSet<>();
    if (inputRow instanceof MapBasedInputRow) {
      eventFields.addAll(((MapBasedInputRow) inputRow).getEvent().keySet());
    } else if (inputRow instanceof ListBasedInputRow) {
      eventFields.addAll(((ListBasedInputRow) inputRow).getColumnNames());
    } else {
      throw unsupportedInputRow(inputRow);
    }
    return eventFields;
  }

  private static DruidException unsupportedInputRow(final InputRow inputRow)
  {
    return DruidException.defensive(
        "ScanTransformer does not support input rows of type[%s]; only MapBasedInputRow and "
        + "ListBasedInputRow are supported",
        inputRow.getClass().getName()
    );
  }

  private List<String> resolveColumns(
      final List<String> dimensions,
      final Set<String> nonDimensionEventFields
  )
  {
    final Set<String> columns = new LinkedHashSet<>();
    columns.add(ColumnHolder.TIME_COLUMN_NAME);
    columns.addAll(dimensions);
    columns.addAll(nonDimensionEventFields);
    columns.addAll(queryDerivedColumns);
    return new ArrayList<>(columns);
  }

  private static List<String> queryDerivedColumnNames(final ScanQuery query)
  {
    final Set<String> names = new LinkedHashSet<>();
    for (final VirtualColumn virtualColumn : query.getVirtualColumns().getVirtualColumns()) {
      names.add(virtualColumn.getOutputName());
    }
    collectOutputColumnNames(query.getDataSource(), names);
    return List.copyOf(names);
  }

  private static void collectOutputColumnNames(final DataSource dataSource, final Set<String> columns)
  {
    if (dataSource instanceof UnnestDataSource) {
      final UnnestDataSource unnest = (UnnestDataSource) dataSource;
      columns.add(unnest.getVirtualColumn().getOutputName());
    }
    for (final DataSource child : dataSource.getChildren()) {
      collectOutputColumnNames(child, columns);
    }
  }

  /**
   * Resolves the dimension list for an expanded row: the input row's declared dimensions, plus any
   * scan-generated result column (virtual column or unnest output) that isn't a raw non-dimension event
   * field and isn't in {@link #dimensionExclusions} — e.g. a virtual column consumed only by an
   * aggregator must stay out of the dimension list even though it's a "generated" column with no
   * corresponding pre-scan event field to match against {@code nonDimensionEventFields}.
   */
  private List<String> resolveDimensionColumns(
      final List<String> dimensions,
      @Nullable final List<String> resultColumns,
      final Set<String> nonDimensionEventFields
  )
  {
    final LinkedHashSet<String> dims = new LinkedHashSet<>(dimensions);
    if (resultColumns != null) {
      for (final String col : resultColumns) {
        if (!ColumnHolder.TIME_COLUMN_NAME.equals(col)
            && !nonDimensionEventFields.contains(col)
            && !dimensionExclusions.contains(col)) {
          dims.add(col);
        }
      }
    }
    return new ArrayList<>(dims);
  }

  private static class CursorFactorySegment implements Segment
  {
    private final CursorFactory cursorFactory;

    CursorFactorySegment(final CursorFactory cursorFactory)
    {
      this.cursorFactory = cursorFactory;
    }

    @Nullable
    @Override
    public SegmentId getId()
    {
      return null;
    }

    @Nonnull
    @Override
    public Interval getDataInterval()
    {
      return Intervals.ETERNITY;
    }

    @Nullable
    @Override
    public <T> T as(final Class<T> clazz)
    {
      if (CursorFactory.class.equals(clazz)) {
        return (T) cursorFactory;
      }
      return null;
    }

    @Override
    public void close()
    {
    }
  }
}
