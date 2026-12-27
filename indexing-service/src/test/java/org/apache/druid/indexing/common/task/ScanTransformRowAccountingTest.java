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

package org.apache.druid.indexing.common.task;

import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.Druids;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.InputRowFilterResult;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.druid.segment.transform.ScanTransformSpec;
import org.apache.druid.segment.transform.TransformingInputEntityReader;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class ScanTransformRowAccountingTest extends InitializedNullHandlingTest
{
  private static final long TIMESTAMP = DateTimes.of("2024-01-01").getMillis();

  @Test
  public void testEmptyArrayIsThrownAway() throws IOException
  {
    final List<InputRow> accepted = drain(List.of(), null, InputRowFilterResult.NULL_OR_EMPTY_RECORD);
    Assertions.assertTrue(accepted.isEmpty());
  }

  @Test
  public void testFullyFilteredRecordIsThrownAway() throws IOException
  {
    final List<InputRow> accepted = drain(List.of("a", "b"), "missing", InputRowFilterResult.NULL_OR_EMPTY_RECORD);
    Assertions.assertTrue(accepted.isEmpty());
  }

  @Test
  public void testPartialUnnestCountsOnlyEmittedRows() throws IOException
  {
    final SimpleRowIngestionMeters meters = new SimpleRowIngestionMeters();
    final List<InputRow> accepted = drain(meters, List.of("a", "b"), "a", null);
    Assertions.assertEquals(0, meters.getThrownAway());
    Assertions.assertEquals(1, accepted.size());
    Assertions.assertEquals("a", accepted.get(0).getRaw("tag"));
  }

  @Test
  public void testBatchFilterCountsEmptyArrayAsCustomFilter() throws IOException
  {
    final List<InputRow> accepted = drain(List.of(), null, InputRowFilterResult.CUSTOM_FILTER);
    Assertions.assertTrue(accepted.isEmpty());
  }

  private static List<InputRow> drain(
      final List<String> tags,
      final String keepTag,
      final InputRowFilterResult emptyReason
  ) throws IOException
  {
    final SimpleRowIngestionMeters meters = new SimpleRowIngestionMeters();
    final List<InputRow> accepted = drain(meters, tags, keepTag, emptyReason);
    Assertions.assertEquals(1, meters.getThrownAway());
    Assertions.assertEquals(1L, meters.getThrownAwayByReason().get(emptyReason.getReason()));
    return accepted;
  }

  private static List<InputRow> drain(
      final SimpleRowIngestionMeters meters,
      final List<String> tags,
      final String keepTag,
      final InputRowFilterResult emptyReason
  ) throws IOException
  {
    final InputRow input = new MapBasedInputRow(
        TIMESTAMP,
        List.of("user", "tags"),
        Map.of("user", "alice", "tags", tags)
    );
    final TransformingInputEntityReader reader = new TransformingInputEntityReader(
        new SingleRowEntityReader(input),
        new ScanTransformSpec(unnestQuery(keepTag)).toTransformer()
    );
    final InputRowFilter filter = emptyReason == InputRowFilterResult.CUSTOM_FILTER
                                   ? InputRowFilter.fromPredicate(row -> row != null)
                                   : row -> row == null ? InputRowFilterResult.NULL_OR_EMPTY_RECORD : InputRowFilterResult.ACCEPTED;
    final List<InputRow> accepted = new ArrayList<>();
    try (FilteringCloseableInputRowIterator iterator = new FilteringCloseableInputRowIterator(
        reader.read(),
        filter,
        meters,
        new ParseExceptionHandler(meters, false, Integer.MAX_VALUE, 0)
    )) {
      while (iterator.hasNext()) {
        accepted.add(iterator.next());
      }
    }
    return accepted;
  }

  private static ScanQuery unnestQuery(final String keepTag)
  {
    return Druids.newScanQueryBuilder()
                 .dataSource(UnnestDataSource.create(
                     new TableDataSource("__input__"),
                     new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                     keepTag == null ? null : new SelectorDimFilter("tag", keepTag, null)
                 ))
                 .eternityInterval()
                 .columns((List<String>) null)
                 .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
                 .build();
  }

  private static class SingleRowEntityReader implements InputEntityReader
  {
    private final InputRow row;

    private SingleRowEntityReader(final InputRow row)
    {
      this.row = row;
    }

    @Override
    public CloseableIterator<InputRow> read()
    {
      return CloseableIterators.withEmptyBaggage(List.of(row).iterator());
    }

    @Override
    public CloseableIterator<InputRowListPlusRawValues> sample()
    {
      return CloseableIterators.withEmptyBaggage(List.<InputRowListPlusRawValues>of().iterator());
    }
  }
}
