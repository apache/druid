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

package org.apache.druid.msq.input.external;

import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.kll.KllDoublesSketch;
import org.apache.datasketches.kll.KllFloatsSketch;
import org.apache.datasketches.quantiles.DoublesSketch;
import org.apache.datasketches.quantiles.UpdateDoublesSketch;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.hll.HyperLogLogHash;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchHolder;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.datasketches.theta.SketchModule;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesSerde;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.serde.ComplexMetrics;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class ComplexMetricRowAdapterTest
{
  private static final String COLUMN = "c";

  @BeforeAll
  public static void registerSerdes()
  {
    HllSketchModule.registerSerde();
    SketchModule.registerSerde();
    DoublesSketchModule.registerSerde();
    KllSketchModule.registerSerde();
    ArrayOfDoublesSketchModule.registerSerde();
    ComplexMetrics.registerSerde(HyperUniquesSerde.TYPE_NAME, new HyperUniquesSerde());
  }

  @Test
  public void testDecodesSketchFromBinaryAndBase64()
  {
    final HllSketch sketch = new HllSketch(12);
    sketch.update(1);
    sketch.update(2);
    final byte[] bytes = sketch.toCompactByteArray();

    // The extractor of HLLSketchBuild returns the raw input, the other two decode it.
    for (String type : List.of("HLLSketch", "HLLSketchMerge", "HLLSketchBuild")) {
      for (Object value : new Object[]{bytes, StringUtils.encodeBase64String(bytes)}) {
        final Object read = read(ColumnType.ofComplex(type), value);
        Assertions.assertTrue(read instanceof HllSketchHolder, type);
        Assertions.assertEquals(2, ((HllSketchHolder) read).getEstimate(), 0.01, type);
      }

      Assertions.assertNull(read(ColumnType.ofComplex(type), null), type);
    }
  }

  /**
   * The other types of the DataSketches extension that the documentation of EXTERN lists.
   */
  @Test
  public void testDecodesOtherDataSketchesTypes()
  {
    final UpdateSketch theta = UpdateSketch.builder().build();
    theta.update(1);
    final ArrayOfDoublesUpdatableSketch tuple = new ArrayOfDoublesUpdatableSketchBuilder().build();
    tuple.update(1, new double[]{1.0});
    final UpdateDoublesSketch quantiles = DoublesSketch.builder().build();
    quantiles.update(1.0);
    final KllDoublesSketch kllDoubles = KllDoublesSketch.newHeapInstance();
    kllDoubles.update(1.0);
    final KllFloatsSketch kllFloats = KllFloatsSketch.newHeapInstance();
    kllFloats.update(1.0f);

    final Map<String, byte[]> sketches = Map.of(
        "thetaSketch", theta.compact().toByteArray(),
        "arrayOfDoublesSketch", tuple.compact().toByteArray(),
        "quantilesDoublesSketch", quantiles.toByteArray(),
        "KllDoublesSketch", kllDoubles.toByteArray(),
        "KllFloatsSketch", kllFloats.toByteArray()
    );
    sketches.forEach((type, bytes) -> {
      final Class<?> clazz = ComplexMetrics.getSerdeForType(type).getObjectStrategy().getClazz();
      for (Object value : new Object[]{bytes, StringUtils.encodeBase64String(bytes)}) {
        Assertions.assertTrue(clazz.isInstance(read(ColumnType.ofComplex(type), value)), type);
      }
    });
  }

  @Test
  public void testHyperUniqueHashesRawValuesLikeNativeIngestion()
  {
    final HyperLogLogCollector expected = HyperLogLogCollector.makeLatestCollector();
    expected.add(HyperLogLogHash.getDefault().hash("123"));

    Assertions.assertEquals(expected, read(ColumnType.ofComplex("hyperUnique"), "123"));
    Assertions.assertEquals(expected, read(ColumnType.ofComplex("hyperUnique"), 123L));
  }

  @Test
  public void testUnreadableValueIsParseException()
  {
    for (Object value : new Object[]{123L, "not base64!"}) {
      final ParseException e =
          Assertions.assertThrows(ParseException.class, () -> read(ColumnType.ofComplex("HLLSketchBuild"), value));
      Assertions.assertTrue(
          e.getMessage().startsWith("Error reading column[c] as type[COMPLEX<HLLSketchBuild>]"),
          e.getMessage()
      );
    }
  }

  @Test
  public void testNumberInSketchColumnSaysToDeclareNumericType()
  {
    final ParseException e =
        Assertions.assertThrows(ParseException.class, () -> read(ColumnType.ofComplex("HLLSketchBuild"), 1.5));
    Assertions.assertTrue(e.getMessage().contains("Declare a column of numbers with a numeric type"), e.getMessage());
  }

  @Test
  public void testOtherTypesAreNotChanged()
  {
    Assertions.assertFalse(ComplexMetricRowAdapter.isComplexMetric(null));
    Assertions.assertFalse(ComplexMetricRowAdapter.isComplexMetric(ColumnType.NESTED_DATA));
    Assertions.assertFalse(ComplexMetricRowAdapter.isComplexMetric(ColumnType.UNKNOWN_COMPLEX));
    Assertions.assertFalse(ComplexMetricRowAdapter.isComplexMetric(ColumnType.ofComplex("unregistered")));

    final byte[] bytes = new byte[]{1, 2};
    Assertions.assertSame(bytes, read(ColumnType.STRING, bytes));
    Assertions.assertSame(bytes, read(ColumnType.NESTED_DATA, bytes));
    Assertions.assertEquals(5L, read(ColumnType.LONG, 5L));
  }

  @Nullable
  private static Object read(final ColumnType type, @Nullable final Object value)
  {
    final InputRow row = new MapBasedInputRow(0L, List.of(COLUMN), Collections.singletonMap(COLUMN, value));
    return new ComplexMetricRowAdapter(
        column -> inputRow -> inputRow.getRaw(column),
        RowSignature.builder().add(COLUMN, type).build()
    ).columnFunction(COLUMN).apply(row);
  }
}
