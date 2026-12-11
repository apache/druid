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

package org.apache.druid.query.operator;

import it.unimi.dsi.fastutil.ints.IntComparator;
import it.unimi.dsi.fastutil.ints.IntHeapPriorityQueue;
import org.apache.druid.query.rowsandcols.ConcatRowsAndColumns;
import org.apache.druid.query.rowsandcols.LimitedRowsAndColumns;
import org.apache.druid.query.rowsandcols.RearrangedRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.Column;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.rowsandcols.semantic.NaiveSortMaker;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;

/**
 * Sorts a stream of data like {@link NaiveSortOperator}, and returns only the rows of the sorted data that an offset and a limit select.
 * It has to accumulate all of the data of its child operator first, but it needn't sort the rows it doesn't return.
 * When the rows up to the end of the limit are a small part of the data, it finds them with a bounded heap rather than sorting every row.
 */
public class NaiveTopNOperator extends AbstractSortOperator
{
  private final OffsetLimit offsetLimit;

  public NaiveTopNOperator(
      final Operator child,
      final List<ColumnWithDirection> sortColumns,
      final OffsetLimit offsetLimit
  )
  {
    super(child, sortColumns);
    this.offsetLimit = offsetLimit;
  }

  @Override
  public Closeable goOrContinue(final Closeable continuation, final Receiver receiver)
  {
    return child.goOrContinue(
        continuation,
        new Receiver()
        {
          private final ArrayList<RowsAndColumns> racs = new ArrayList<>();

          @Override
          public Signal push(final RowsAndColumns rac)
          {
            racs.add(rac);
            return Signal.GO;
          }

          @Override
          public void completed()
          {
            if (!racs.isEmpty()) {
              receiver.push(sortAndLimit(racs));
            }
            receiver.completed();
          }
        }
    );
  }

  /**
   * Returns the rows of a stable sort of the given rows that the offset and the limit select.
   */
  private RowsAndColumns sortAndLimit(final ArrayList<RowsAndColumns> racs)
  {
    final int numRows = racs.stream().mapToInt(RowsAndColumns::numRows).sum();
    final int fromIndex = fromIndex(offsetLimit, numRows);
    final int toIndex = toIndex(offsetLimit, numRows);
    if (fromIndex == toIndex) {
      return new LimitedRowsAndColumns(racs.getFirst(), 0, 0);
    }

    // The heap is faster than a sort of every row only while it holds a small part of the rows.
    // Based on a benchmark, on a million rows, it's about twice as fast at an eighth of them, and as fast at a quarter.
    // It can be defined as an externalized property or query context parameter if needed in future.
    if (toIndex <= numRows / 8) {
      final RowsAndColumns rac = racs.size() == 1 ? racs.getFirst() : new ConcatRowsAndColumns(racs);
      return new RearrangedRowsAndColumns(sortTopRows(rac, toIndex), fromIndex, toIndex, rac);
    }

    // Fall back to a full sort as NaiveSortOperator does, then leave out the rows that aren't selected.
    final NaiveSortMaker.NaiveSorter sorter = NaiveSortMaker.fromRAC(racs.getFirst()).make(new ArrayList<>(sortColumns));
    for (int i = 1; i < racs.size(); i++) {
      sorter.moreData(racs.get(i));
    }
    final RowsAndColumns sorted = sorter.complete();
    return fromIndex == 0 && toIndex == numRows ? sorted : new LimitedRowsAndColumns(sorted, fromIndex, toIndex);
  }

  private static int fromIndex(final OffsetLimit offsetLimit, final int numRows)
  {
    return (int) Math.min(offsetLimit.getOffset(), numRows);
  }

  private static int toIndex(final OffsetLimit offsetLimit, final int numRows)
  {
    final int fromIndex = fromIndex(offsetLimit, numRows);
    // Adding the limit to the offset could overflow, so the limit is compared with the rows after the offset instead.
    return offsetLimit.hasLimit() && offsetLimit.getLimit() < numRows - fromIndex
           ? fromIndex + (int) offsetLimit.getLimit()
           : numRows;
  }

  /**
   * Returns the positions of the first {@code numTopRows} rows of a stable sort of the given rows, in sorted order.
   * A bounded heap holds the rows that are first so far, so this takes O(n log numTopRows) comparisons rather than O(n log n).
   */
  private int[] sortTopRows(final RowsAndColumns rac, final int numTopRows)
  {
    final ColumnAccessor[] accessors = new ColumnAccessor[sortColumns.size()];
    final int[] directions = new int[sortColumns.size()];
    int numSortColumns = 0;
    for (final ColumnWithDirection sortColumn : sortColumns) {
      final Column column = rac.findColumn(sortColumn.getColumn());
      // A column that doesn't exist is null in every row, so it doesn't change the order.
      if (column != null) {
        accessors[numSortColumns] = column.toAccessor();
        directions[numSortColumns] = sortColumn.getDirection().getDirectionInt();
        numSortColumns++;
      }
    }
    final int numColumnsToCompare = numSortColumns;

    // Rows that are equal on the sort columns keep their order, as in a stable sort.
    final IntComparator rowOrder = (row1, row2) -> {
      for (int i = 0; i < numColumnsToCompare; i++) {
        final int comparison = accessors[i].compareRows(row1, row2);
        if (comparison != 0) {
          return comparison * directions[i];
        }
      }
      return Integer.compare(row1, row2);
    };

    final int numRows = rac.numRows();

    // The head of the heap is the last of the rows kept so far, which the next row replaces if it comes before it.
    final IntHeapPriorityQueue lastRowFirst = new IntHeapPriorityQueue(numTopRows, (row1, row2) -> rowOrder.compare(row2, row1));
    for (int row = 0; row < numRows; row++) {
      if (lastRowFirst.size() < numTopRows) {
        lastRowFirst.enqueue(row);
      } else if (rowOrder.compare(row, lastRowFirst.firstInt()) < 0) {
        lastRowFirst.dequeueInt();
        lastRowFirst.enqueue(row);
      }
    }

    // Dequeuing returns the rows last first, so filling the array from the end leaves it sorted.
    final int[] topRows = new int[lastRowFirst.size()];
    for (int i = topRows.length - 1; i >= 0; i--) {
      topRows[i] = lastRowFirst.dequeueInt();
    }
    return topRows;
  }
}
