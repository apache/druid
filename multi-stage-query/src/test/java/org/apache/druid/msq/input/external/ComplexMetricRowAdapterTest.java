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
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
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
import org.apache.druid.query.aggregation.datasketches.theta.SketchHolder;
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
   * The other types of the DataSketches extension.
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

    verifyDecodes("thetaSketch", theta.compact().toByteArray(), SketchHolder.class);
    verifyDecodes("arrayOfDoublesSketch", tuple.compact().toByteArray(), ArrayOfDoublesSketch.class);
    verifyDecodes("quantilesDoublesSketch", quantiles.toByteArray(), DoublesSketch.class);
    verifyDecodes("KllDoublesSketch", kllDoubles.toByteArray(), KllDoublesSketch.class);
    verifyDecodes("KllFloatsSketch", kllFloats.toByteArray(), KllFloatsSketch.class);
  }

  /**
   * The extractor of this type hashes raw values. Here, it is decoded like all other types.
   */
  @Test
  public void testDecodesHyperUnique()
  {
    final HyperLogLogCollector collector = HyperLogLogCollector.makeLatestCollector();
    collector.add(HyperLogLogHash.getDefault().hash("123"));
    final byte[] bytes = collector.toByteArray();

    for (Object value : new Object[]{bytes, StringUtils.encodeBase64String(bytes)}) {
      Assertions.assertEquals(collector, read(ColumnType.ofComplex("hyperUnique"), value));
    }
  }

  @Test
  public void testRawNumberIsParseException()
  {
    for (String type : List.of("HLLSketchBuild", "quantilesDoublesSketch", "hyperUnique")) {
      for (Object value : new Object[]{123L, 1.5}) {
        final ParseException e =
            Assertions.assertThrows(ParseException.class, () -> read(ColumnType.ofComplex(type), value));
        Assertions.assertEquals(
            StringUtils.format(
                """
                Error reading column[c] as type of COMPLEX<%s>: Expected a serialized value, either binary or a base64 \
                string, but got a value of class[%s]. Declare a column of raw values with the type of these values, \
                such as BIGINT""",
                type,
                value.getClass().getName()
            ),
            e.getMessage()
        );
      }
    }
  }

  @Test
  public void testTextThatIsNotBase64IsParseException()
  {
    final ParseException e =
        Assertions.assertThrows(ParseException.class, () -> read(ColumnType.ofComplex("HLLSketch"), "not base64!"));
    Assertions.assertEquals(
        "Error reading column[c] as type of COMPLEX<HLLSketch>: Illegal base64 character 20",
        e.getMessage()
    );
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

  private static void verifyDecodes(final String type, final byte[] bytes, final Class<?> clazz)
  {
    for (Object value : new Object[]{bytes, StringUtils.encodeBase64String(bytes)}) {
      Assertions.assertInstanceOf(clazz, read(ColumnType.ofComplex(type), value), type);
    }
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
