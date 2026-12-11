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

package org.apache.druid.query.rowsandcols;

import com.google.common.collect.ImmutableList;
import org.apache.druid.common.semantic.SemanticCreator;
import org.apache.druid.common.semantic.SemanticUtils;
import org.apache.druid.frame.key.KeyColumn;
import org.apache.druid.frame.key.KeyOrder;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.UOE;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.ValueMatcher;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.OffsetLimit;
import org.apache.druid.query.rowsandcols.column.Column;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.rowsandcols.concrete.ColumnBasedFrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.concrete.FrameRowsAndColumns;
import org.apache.druid.query.rowsandcols.semantic.ColumnSelectorFactoryMaker;
import org.apache.druid.query.rowsandcols.semantic.DefaultRowsAndColumnsDecorator;
import org.apache.druid.query.rowsandcols.semantic.RowsAndColumnsDecorator;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.RowSignature;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

public class LazilyDecoratedRowsAndColumns implements RowsAndColumns
{
  private static final Map<Class<?>, Function<LazilyDecoratedRowsAndColumns, ?>> AS_MAP = SemanticUtils
      .makeAsMap(LazilyDecoratedRowsAndColumns.class);

  private RowsAndColumns base;
  private Interval interval;
  private Filter filter;
  private VirtualColumns virtualColumns;
  private OffsetLimit limit;
  private LinkedHashSet<String> viewableColumns;
  private List<ColumnWithDirection> ordering;
  /**
   * The most bytes that one frame of the materialized rows takes.
   * Rows that don't fit in one frame are written into several.
   */
  private final Integer allocatorCapacity;
  /**
   * The most bytes that all the frames of the materialized rows take.
   */
  private final long maxMaterializedBytes;
  /**
   * The frames that hold the materialized rows, once the rows are materialized into frames.
   */
  @Nullable
  private List<ColumnBasedFrameRowsAndColumns> frames;

  public LazilyDecoratedRowsAndColumns(
      RowsAndColumns base,
      Interval interval,
      Filter filter,
      VirtualColumns virtualColumns,
      OffsetLimit limit,
      List<ColumnWithDirection> ordering,
      LinkedHashSet<String> viewableColumns,
      Long allocatorCapacity
  )
  {
    this(base, interval, filter, virtualColumns, limit, ordering, viewableColumns, allocatorCapacity, Long.MAX_VALUE);
  }

  /**
   * @param allocatorCapacity    the most bytes that one frame of the materialized rows takes, or null for 200 MiB
   * @param maxMaterializedBytes the most bytes that all the frames of the materialized rows take
   */
  public LazilyDecoratedRowsAndColumns(
      RowsAndColumns base,
      Interval interval,
      Filter filter,
      VirtualColumns virtualColumns,
      OffsetLimit limit,
      List<ColumnWithDirection> ordering,
      LinkedHashSet<String> viewableColumns,
      Long allocatorCapacity,
      long maxMaterializedBytes
  )
  {
    this.base = base;
    this.interval = interval;
    this.filter = filter;
    this.virtualColumns = virtualColumns;
    this.limit = limit;
    this.ordering = ordering;
    this.viewableColumns = viewableColumns;
    this.allocatorCapacity = allocatorCapacity != null ? allocatorCapacity.intValue() : 200 << 20;
    this.maxMaterializedBytes = maxMaterializedBytes;
  }

  @Override
  public Collection<String> getColumnNames()
  {
    return viewableColumns == null ? base.getColumnNames() : viewableColumns;
  }

  public RowsAndColumns getBase()
  {
    return base;
  }

  @Override
  public int numRows()
  {
    maybeMaterialize();
    return base.numRows();
  }

  @Nullable
  @Override
  public Column findColumn(String name)
  {
    if (viewableColumns != null && !viewableColumns.contains(name)) {
      return null;
    }
    maybeMaterialize();
    return base.findColumn(name);
  }

  @SuppressWarnings("unchecked")
  @Nullable
  @Override
  public <T> T as(Class<T> clazz)
  {
    //noinspection ReturnOfNull
    return (T) AS_MAP.getOrDefault(clazz, arg -> null).apply(this);
  }

  @SuppressWarnings("unused")
  @SemanticCreator
  public RowsAndColumnsDecorator toRowsAndColumnsDecorator()
  {
    // If we don't have a projection defined, then it's safe to continue collecting more decorations as we
    // can meaningfully merge them together.
    final RowsAndColumnsDecorator decorator;
    if (viewableColumns == null || viewableColumns.isEmpty()) {
      decorator = new DefaultRowsAndColumnsDecorator(base, interval, filter, virtualColumns, limit, ordering);
    } else {
      decorator = new DefaultRowsAndColumnsDecorator(this);
    }
    decorator.setMaxMaterializedBytes(maxMaterializedBytes);
    return decorator;
  }

  /**
   * Returns the rows as a single frame, or null if they aren't in one frame, such as when they don't fit in one.
   * Use {@link #toFrames()} to get the rows as frames whatever their size.
   */
  @SuppressWarnings("unused")
  @SemanticCreator
  public FrameRowsAndColumns toFrameRowsAndColumns()
  {
    maybeMaterialize();
    return base.as(FrameRowsAndColumns.class);
  }

  /**
   * Returns the rows as frames, of which there is more than one if the rows don't fit in one, or as the single
   * {@link RowsAndColumns} that {@link #toFrameRowsAndColumns()} returns if they weren't written into frames.
   */
  public List<RowsAndColumns> toFrames()
  {
    maybeMaterialize();
    if (frames != null && frames.size() > 1) {
      return List.copyOf(frames);
    }
    if (frames == null && base instanceof LazilyDecoratedRowsAndColumns decorated) {
      // These rows only restrict the columns of rows decorated before, which may be materialized into several frames.
      return decorated.toFrames();
    }
    return Collections.singletonList(base.as(FrameRowsAndColumns.class));
  }

  private void maybeMaterialize()
  {
    if (needsMaterialization()) {
      frames = materialize();
      reset(frames == null ? new EmptyRowsAndColumns() : MultipleFrameWriter.concat(frames));
    }
  }

  private boolean needsMaterialization()
  {
    return interval != null || filter != null || limit.isPresent() || ordering != null || virtualColumns != null;
  }

  @Nullable
  private List<ColumnBasedFrameRowsAndColumns> materialize()
  {
    if (ordering != null) {
      throw new ISE("Cannot reorder[%s] scan data right now", ordering);
    }

    final CursorFactory as = base.as(CursorFactory.class);
    if (as == null) {
      return naiveMaterialize(base);
    } else {
      return materializeCursorFactory(as);
    }
  }

  private void reset(RowsAndColumns rac)
  {
    base = rac;
    interval = null;
    filter = null;
    virtualColumns = null;
    limit = OffsetLimit.NONE;
    viewableColumns = null;
    ordering = null;
  }

  @Nullable
  private List<ColumnBasedFrameRowsAndColumns> materializeCursorFactory(CursorFactory cursorFactory)
  {
    final Collection<String> cols;
    if (viewableColumns != null) {
      cols = viewableColumns;
    } else {
      if (virtualColumns == null) {
        cols = base.getColumnNames();
      } else {
        cols = ImmutableList.<String>builder()
                            .addAll(base.getColumnNames())
                            .addAll(virtualColumns.getColumnNames())
                            .build();
      }
    }
    final CursorBuildSpec.CursorBuildSpecBuilder builder = CursorBuildSpec.builder()
                                                                          .setFilter(filter);
    if (interval != null) {
      builder.setInterval(interval);
    }
    if (virtualColumns != null) {
      builder.setVirtualColumns(virtualColumns);
    }
    try (final CursorHolder cursorHolder = cursorFactory.makeCursorHolder(builder.build())) {
      final Cursor cursor = cursorHolder.asCursor();

      if (cursor == null) {
        return null;
      }

      long remainingRowsToSkip = limit.getOffset();
      long remainingRowsToFetch = limit.getLimitOrMax();

      final ColumnSelectorFactory columnSelectorFactory = cursor.getColumnSelectorFactory();
      final RowSignature.Builder sigBob = RowSignature.builder();

      for (String col : cols) {
        final ColumnCapabilities capabilities;
        if (virtualColumns != null) {
          capabilities = virtualColumns.getColumnCapabilitiesWithFallback(columnSelectorFactory, col);
        } else {
          capabilities = columnSelectorFactory.getColumnCapabilities(col);
        }

        if (capabilities != null) {
          sigBob.add(col, capabilities.toColumnType());
        }
      }
      final RowSignature signature = sigBob.build();

      // Each frame would be sorted on its own, so rows in several frames wouldn't be sorted as a whole.
      // materialize() rejects an ordering, so there are no sort columns for now.
      List<KeyColumn> sortColumns = new ArrayList<>();
      if (ordering != null) {
        for (ColumnWithDirection columnWithDirection : ordering) {
          final KeyOrder order;

          if (columnWithDirection.getDirection() == ColumnWithDirection.Direction.DESC) {
            order = KeyOrder.DESCENDING;
          } else {
            order = KeyOrder.ASCENDING;
          }

          sortColumns.add(new KeyColumn(columnWithDirection.getColumn(), order));
        }
      }

      try (final MultipleFrameWriter writer =
               new MultipleFrameWriter(columnSelectorFactory, signature, sortColumns, allocatorCapacity, maxMaterializedBytes)) {
        for (; !cursor.isDoneOrInterrupted() && remainingRowsToSkip > 0; remainingRowsToSkip--) {
          cursor.advance();
        }
        for (; !cursor.isDoneOrInterrupted() && remainingRowsToFetch > 0; remainingRowsToFetch--) {
          writer.addSelection();
          cursor.advance();
        }

        return writer.finish();
      }
    }
  }

  @Nullable
  private List<ColumnBasedFrameRowsAndColumns> naiveMaterialize(RowsAndColumns rac)
  {
    final int numRows = rac.numRows();

    BitSet rowsToSkip = null;

    if (interval != null) {
      rowsToSkip = new BitSet(numRows);

      final Column racColumn = rac.findColumn("__time");
      if (racColumn == null) {
        // The time column doesn't exist, this means that we have a null column.  A null column when coerced into a
        // long as is required by the time filter produces all 0s, so either 0 is included and matches all rows or
        // it's not and we skip all rows.
        if (!interval.contains(0)) {
          return null;
        }
      } else {
        final ColumnAccessor accessor = racColumn.toAccessor();
        for (int i = 0; i < accessor.numRows(); ++i) {
          rowsToSkip.set(i, !interval.contains(accessor.getLong(i)));
        }
      }
    }

    AtomicInteger rowId = new AtomicInteger(0);
    final ColumnSelectorFactoryMaker csfm = ColumnSelectorFactoryMaker.fromRAC(rac);
    final ColumnSelectorFactory selectorFactory = csfm.make(rowId);

    if (filter != null) {
      if (rowsToSkip == null) {
        rowsToSkip = new BitSet(numRows);
      }

      final ValueMatcher matcher = filter.makeMatcher(selectorFactory);

      for (; rowId.get() < numRows; rowId.incrementAndGet()) {
        final int theId = rowId.get();
        if (rowsToSkip.get(theId)) {
          continue;
        }

        if (!matcher.matches(false)) {
          rowsToSkip.set(theId);
        }
      }
    }

    if (virtualColumns != null) {
      throw new UOE("Cannot apply virtual columns [%s] with naive apply.", virtualColumns);
    }

    ArrayList<String> columnsToGenerate = new ArrayList<>();
    if (viewableColumns != null) {
      columnsToGenerate.addAll(viewableColumns);
    } else {
      columnsToGenerate.addAll(rac.getColumnNames());
      // When/if we support virtual columns from here, we should auto-add them to the list here as well as they expand
      // the implicit project when no projection is defined
    }

    // The rows are written into column-based frames, starting a new frame each time one is full.
    // Column-based frames must hold all their rows before they can be read, so the rows can't be read as they're
    // written.

    final RowSignature.Builder sigBob = RowSignature.builder();

    for (String column : columnsToGenerate) {
      final Column racColumn = rac.findColumn(column);
      if (racColumn == null) {
        continue;
      }
      sigBob.add(column, racColumn.toAccessor().getType());
    }

    long remainingRowsToSkip = limit.getOffset();
    long remainingRowsToFetch = limit.getLimitOrMax();

    try (
        final MultipleFrameWriter frameWriter =
            new MultipleFrameWriter(
                selectorFactory,
                sigBob.build(),
                Collections.emptyList(),
                allocatorCapacity,
                maxMaterializedBytes
            )
    ) {
      rowId.set(0);
      for (; rowId.get() < numRows && remainingRowsToFetch > 0; rowId.incrementAndGet()) {
        final int theId = rowId.get();
        if (rowsToSkip != null && rowsToSkip.get(theId)) {
          continue;
        }
        if (remainingRowsToSkip > 0) {
          remainingRowsToSkip--;
          continue;
        }
        remainingRowsToFetch--;
        frameWriter.addSelection();
      }

      return frameWriter.finish();
    }
  }
}
