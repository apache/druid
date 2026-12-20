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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.query.operator.Operator.Signal;
import org.apache.druid.query.operator.window.RowsAndColumnsHelper;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.rowsandcols.column.IntArrayColumn;
import org.apache.druid.query.rowsandcols.column.ObjectArrayColumn;
import org.apache.druid.segment.column.ColumnType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

public class NaiveTopNOperatorTest
{
  @Test
  public void testNoInputIsHandledCorrectly()
  {
    final NaiveTopNOperator op = new NaiveTopNOperator(
        InlineScanOperator.make(),
        ImmutableList.of(ColumnWithDirection.ascending("c")),
        OffsetLimit.limit(2)
    );

    new OperatorTestHelper()
        .withPushFn(() -> rac -> {
          throw new AssertionError("Nothing should be pushed without input");
        })
        .runToCompletion(op);
  }

  /**
   * When the offset and the limit select no rows, the result has no rows.
   */
  @Test
  public void testSortWithNoRowsSelected()
  {
    for (final OffsetLimit offsetLimit : new OffsetLimit[]{OffsetLimit.limit(0), new OffsetLimit(3, 2)}) {
      final NaiveTopNOperator op = new NaiveTopNOperator(
          InlineScanOperator.make(racForArrayColumn("c", new int[]{5, 3, 1})),
          ImmutableList.of(ColumnWithDirection.ascending("c")),
          offsetLimit
      );

      new OperatorTestHelper()
          .expectAndStopAfter(new RowsAndColumnsHelper().expectColumn("c", new int[]{}))
          .runToCompletion(op);
    }
  }

  @Test
  public void testSortWithOffsetAndNoLimit()
  {
    final NaiveTopNOperator op = new NaiveTopNOperator(
        InlineScanOperator.make(racForArrayColumn("c", new int[]{5, 3, 1}), racForArrayColumn("c", new int[]{2, 6, 4})),
        ImmutableList.of(ColumnWithDirection.ascending("c")),
        new OffsetLimit(4, -1)
    );

    new OperatorTestHelper()
        .expectAndStopAfter(new RowsAndColumnsHelper().expectColumn("c", new int[]{5, 6}))
        .runToCompletion(op);
  }

  /**
   * For any limit, the rows returned are the first rows of a stable sort of all the rows.
   * The two sort columns have many equal values.
   */
  @Test
  public void testSortWithLimitMatchesSortWithoutLimit()
  {
    final Random random = new Random(42);
    final int numRows = 500;
    final int[] k1 = IntStream.range(0, numRows).map(i -> random.nextInt(5)).toArray();
    final int[] k2 = IntStream.range(0, numRows).map(i -> random.nextInt(20)).toArray();
    final int[] ids = IntStream.range(0, numRows).toArray();
    final Integer[] sortedIds = Arrays.stream(ids).boxed().toArray(Integer[]::new);
    // A stable sort by k1 ascending, then k2 descending.
    Arrays.sort(
        sortedIds,
        Comparator.<Integer>comparingInt(id -> k1[id]).thenComparing(id -> k2[id], Comparator.reverseOrder())
    );

    for (final int limit : new int[]{1, 7, 100, 499, 500}) {
      final RowsAndColumns rac = MapOfColumnsRowsAndColumns.fromMap(
          ImmutableMap.of(
              "k1", new IntArrayColumn(k1),
              "k2", new IntArrayColumn(k2),
              "id", new IntArrayColumn(ids)
          )
      );
      final NaiveTopNOperator op = new NaiveTopNOperator(
          InlineScanOperator.make(rac),
          ImmutableList.of(ColumnWithDirection.ascending("k1"), ColumnWithDirection.descending("k2")),
          OffsetLimit.limit(limit)
      );
      final int[] expectedIds = Arrays.stream(sortedIds).limit(limit).mapToInt(Integer::intValue).toArray();

      new OperatorTestHelper()
          .expectAndStopAfter(new RowsAndColumnsHelper().expectColumn("id", expectedIds))
          .runToCompletion(op);
    }
  }

  /**
   * The offset plus a limit near Long.MAX_VALUE doesn't fit in a long, but every row after the offset is returned.
   */
  @Test
  public void testSortWithOffsetAndMaximumLimit()
  {
    final NaiveTopNOperator op = new NaiveTopNOperator(
        InlineScanOperator.make(racForArrayColumn("c", new int[]{5, 3, 1}), racForArrayColumn("c", new int[]{2, 6, 4})),
        ImmutableList.of(ColumnWithDirection.ascending("c")),
        new OffsetLimit(1, Long.MAX_VALUE)
    );

    new OperatorTestHelper()
        .expectAndStopAfter(new RowsAndColumnsHelper().expectColumn("c", new int[]{2, 3, 4, 5, 6}))
        .runToCompletion(op);
  }

  /**
   * The rows returned are those of a sort without a limit, with nulls and a sort column that doesn't exist.
   * Some rows in different batches are equal on the sort column.
   * That holds both when the rows are kept in a heap and when every row is sorted.
   */
  @Test
  public void testSortWithLimitMatchesSortWithoutLimitWithNullsAndMissingColumn()
  {
    final List<ColumnWithDirection> sortColumns = ImmutableList.of(
        ColumnWithDirection.descending("s"),
        ColumnWithDirection.ascending("missing")
    );
    final Object[] expected = sortedValues(new NaiveSortOperator(stringsWithNulls(), sortColumns), "id");

    final OffsetLimit[] offsetLimits = {OffsetLimit.limit(3), new OffsetLimit(2, 2), new OffsetLimit(10, 60)};
    for (final OffsetLimit offsetLimit : offsetLimits) {
      final Object[] actual = sortedValues(new NaiveTopNOperator(stringsWithNulls(), sortColumns, offsetLimit), "id");
      Assertions.assertArrayEquals(
          Arrays.copyOfRange(expected, (int) offsetLimit.getOffset(), (int) offsetLimit.getToIndex(expected.length)),
          actual,
          offsetLimit.toString()
      );
    }
  }

  /**
   * Returns two batches of 50 rows, with a string column of a few values and nulls, and the row's position as its id.
   */
  private static Operator stringsWithNulls()
  {
    final String[] values = {"b", null, "a", "c", "b"};
    final List<RowsAndColumns> batches = new ArrayList<>();
    for (int batch = 0; batch < 2; batch++) {
      final int start = batch * 50;
      batches.add(
          MapOfColumnsRowsAndColumns.fromMap(
              ImmutableMap.of(
                  "s",
                  new ObjectArrayColumn(
                      IntStream.range(start, start + 50).mapToObj(i -> values[i * 7 % values.length]).toArray(),
                      ColumnType.STRING
                  ),
                  "id",
                  new IntArrayColumn(IntStream.range(start, start + 50).toArray())
              )
          )
      );
    }
    return InlineScanOperator.make(batches);
  }

  private static Object[] sortedValues(final Operator op, final String column)
  {
    final ColumnAccessor accessor = runToSingleResult(op).findColumn(column).toAccessor();
    final Object[] values = new Object[accessor.numRows()];
    for (int i = 0; i < values.length; i++) {
      values[i] = accessor.getObject(i);
    }
    return values;
  }

  private static RowsAndColumns runToSingleResult(final Operator op)
  {
    final List<RowsAndColumns> results = new ArrayList<>();
    Operator.go(
        op,
        new Operator.Receiver()
        {
          @Override
          public Signal push(final RowsAndColumns rac)
          {
            results.add(rac);
            return Signal.GO;
          }

          @Override
          public void completed()
          {
          }
        }
    );
    Assertions.assertEquals(1, results.size());
    return results.get(0);
  }

  private static RowsAndColumns racForArrayColumn(final String column, final int[] values)
  {
    return MapOfColumnsRowsAndColumns.fromMap(ImmutableMap.of(column, new IntArrayColumn(values)));
  }
}
