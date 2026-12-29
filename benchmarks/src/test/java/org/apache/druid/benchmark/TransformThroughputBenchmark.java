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

package org.apache.druid.benchmark;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.Druids;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.transform.BaseTransformer;
import org.apache.druid.segment.transform.ExpressionTransform;
import org.apache.druid.segment.transform.ScanTransformSpec;
import org.apache.druid.segment.transform.Transform;
import org.apache.druid.segment.transform.TransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Batch time for one pass over {@code numRows}. Divide by {@code numRows} for nanoseconds per row.
 * One output row per input record. {@code *_UPPER} evaluates one {@code upper()}. {@code *_MULTI}
 * evaluates one {@code upper()} per input column.
 */
@State(Scope.Thread)
@BenchmarkMode(org.openjdk.jmh.annotations.Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 3)
@Measurement(iterations = 5, time = 3)
@Fork(1)
public class TransformThroughputBenchmark extends InitializedNullHandlingTest
{
  private static final long TIMESTAMP = DateTimes.of("2024-01-01").getMillis();

  public enum TransformMode
  {
    EXPR_UPPER,
    SCAN_PASSTHROUGH,
    SCAN_UPPER,
    EXPR_MULTI,
    SCAN_MULTI
  }

  @Param({"EXPR_UPPER", "SCAN_PASSTHROUGH", "SCAN_UPPER", "EXPR_MULTI", "SCAN_MULTI"})
  private TransformMode mode;

  @Param({"1", "100"})
  private int numColumns;

  @Param({"10000", "100000", "300000"})
  private int numRows;

  private BaseTransformer transformer;
  private List<InputRow> rows;
  private String[] readNames;
  private boolean scan;

  @Setup
  public void setUp()
  {
    final String[] inputNames = new String[numColumns];
    final List<String> dimensions = new ArrayList<>(numColumns);
    for (int c = 0; c < numColumns; c++) {
      inputNames[c] = "c" + c;
      dimensions.add(inputNames[c]);
    }
    final int expressionCount = mode == TransformMode.EXPR_MULTI || mode == TransformMode.SCAN_MULTI
                                 ? numColumns
                                 : (mode == TransformMode.SCAN_UPPER || mode == TransformMode.EXPR_UPPER ? 1 : 0);
    readNames = new String[Math.max(expressionCount, 1)];
    if (expressionCount == 0) {
      readNames[0] = inputNames[0];
    } else {
      for (int c = 0; c < expressionCount; c++) {
        readNames[c] = "u" + c;
      }
    }
    scan = mode == TransformMode.SCAN_PASSTHROUGH
           || mode == TransformMode.SCAN_UPPER
           || mode == TransformMode.SCAN_MULTI;
    transformer = makeTransformer(inputNames, expressionCount);
    rows = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      final Map<String, Object> event = new LinkedHashMap<>();
      final String value = "User" + (i % 1000);
      for (int c = 0; c < numColumns; c++) {
        event.put(inputNames[c], value);
      }
      rows.add(new MapBasedInputRow(TIMESTAMP, dimensions, event));
    }
  }

  @TearDown
  public void tearDown() throws IOException
  {
    transformer.close();
  }

  @Benchmark
  public void transformRows(final Blackhole blackhole)
  {
    if (scan) {
      for (int i = 0; i < numRows; i++) {
        final InputRow out = transformer.transformToList(rows.get(i)).get(0);
        for (int c = 0; c < readNames.length; c++) {
          blackhole.consume(out.getRaw(readNames[c]));
        }
      }
    } else {
      for (int i = 0; i < numRows; i++) {
        final InputRow out = transformer.transform(rows.get(i));
        for (int c = 0; c < readNames.length; c++) {
          blackhole.consume(out.getRaw(readNames[c]));
        }
      }
    }
  }

  private BaseTransformer makeTransformer(final String[] inputNames, final int expressionCount)
  {
    if (mode == TransformMode.EXPR_UPPER || mode == TransformMode.EXPR_MULTI) {
      final List<Transform> transforms = new ArrayList<>(expressionCount);
      for (int c = 0; c < expressionCount; c++) {
        transforms.add(new ExpressionTransform(
            "u" + c,
            "upper(\"" + inputNames[c] + "\")",
            TestExprMacroTable.INSTANCE
        ));
      }
      return new TransformSpec(null, transforms).toTransformer();
    }
    final ExpressionVirtualColumn[] virtualColumns = new ExpressionVirtualColumn[expressionCount];
    for (int c = 0; c < expressionCount; c++) {
      virtualColumns[c] = new ExpressionVirtualColumn(
          "u" + c,
          "upper(\"" + inputNames[c] + "\")",
          ColumnType.STRING,
          TestExprMacroTable.INSTANCE
      );
    }
    return new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(new TableDataSource("__input__"))
              .virtualColumns(virtualColumns)
              .eternityInterval()
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer();
  }
}
