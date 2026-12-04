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

package org.apache.druid.query.filter;

import com.google.common.base.Function;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.guice.BloomFilterSerializersModule;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.query.extraction.MapLookupExtractor;
import org.apache.druid.query.extraction.TimeDimExtractionFn;
import org.apache.druid.query.lookup.LookupExtractionFn;
import org.apache.druid.query.lookup.LookupExtractor;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.filter.BaseFilterTest;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

@ParameterizedClass
@MethodSource("constructors")
public class BloomDimFilterTest extends BaseFilterTest
{
  public static Stream<Object[]> constructors()
  {
    return BaseFilterTest.makeConstructors().stream();
  }

  private static final String TIMESTAMP_COLUMN = "timestamp";
  private static final InputRowSchema SCHEMA = new InputRowSchema(
      new TimestampSpec(TIMESTAMP_COLUMN, "iso", DateTimes.of("2000")),
      new DimensionsSpec(
          DimensionsSpec.getDefaultSchemas(List.of("dim0", "dim1", "dim2", "dim3", "dim6"))
      ),
      ColumnsFilter.all()
  );

  private static final RowSignature ROW_SIGNATURE = RowSignature.builder()
                                                                .add("dim0", ColumnType.STRING)
                                                                .add("dim1", ColumnType.STRING)
                                                                .add("dim2", ColumnType.STRING)
                                                                .add("dim6", ColumnType.STRING)
                                                                .build();

  private static final List<InputRow> ROWS = List.of(
      BaseFilterTest.makeSchemaRow(SCHEMA, ROW_SIGNATURE, "0", "", List.of("a", "b"), "2017-07-25"),
      BaseFilterTest.makeSchemaRow(SCHEMA, ROW_SIGNATURE, "1", "10", List.of(), "2017-07-25"),
      BaseFilterTest.makeSchemaRow(SCHEMA, ROW_SIGNATURE, "2", "2", List.of(""), "2017-05-25"),
      BaseFilterTest.makeSchemaRow(SCHEMA, ROW_SIGNATURE, "3", "1", List.of("a")),
      BaseFilterTest.makeSchemaRow(SCHEMA, ROW_SIGNATURE, "4", "def", List.of("c")),
      BaseFilterTest.makeSchemaRow(SCHEMA, ROW_SIGNATURE, "5", "abc")
  );

  private static final DefaultObjectMapper MAPPER = new DefaultObjectMapper();

  public BloomDimFilterTest(
      String testName,
      IndexBuilder indexBuilder,
      Function<IndexBuilder, Pair<CursorFactory, Closeable>> finisher,
      boolean cnf,
      boolean optimize
  )
  {
    super(
        testName,
        ROWS,
        indexBuilder.schema(
            new IncrementalIndexSchema.Builder()
                .withDimensionsSpec(SCHEMA.getDimensionsSpec()).build()
        ),
        finisher,
        cnf,
        optimize
    );
  }

  @BeforeAll
  public static void beforeClass()
  {
    MAPPER.registerModule(new BloomFilterSerializersModule());
  }

  @AfterAll
  public static void tearDown() throws Exception
  {
    BaseFilterTest.tearDown(BloomDimFilterTest.class.getName());
  }

  @Test
  public void testSerde() throws IOException
  {
    BloomKFilter bloomFilter = new BloomKFilter(1500);
    bloomFilter.addString("myTestString");
    BloomKFilterHolder holder = new BloomKFilterHolder(bloomFilter, null);
    BloomDimFilter bloomDimFilter = new BloomDimFilter(
        "abc",
        holder,
        new TimeDimExtractionFn("yyyy-MM-dd", "yyyy-MM", true)
    );
    DimFilter filter = MAPPER.readValue(MAPPER.writeValueAsBytes(bloomDimFilter), DimFilter.class);
    Assertions.assertTrue(filter instanceof BloomDimFilter);
    BloomDimFilter serde = (BloomDimFilter) filter;
    Assertions.assertEquals(bloomDimFilter.getDimension(), serde.getDimension());
    Assertions.assertEquals(bloomDimFilter.getExtractionFn(), serde.getExtractionFn());
    Assertions.assertTrue(bloomDimFilter.getBloomKFilter().testString("myTestString"));
    Assertions.assertFalse(bloomDimFilter.getBloomKFilter().testString("not_match"));
  }

  @Test
  public void testWithTimeExtractionFnNull() throws IOException
  {
    assertFilterMatches(new BloomDimFilter(
        "dim0",
        bloomKFilter(1000, null, ""),
        new TimeDimExtractionFn("yyyy-MM-dd", "yyyy-MM", true)
    ), List.of());
    assertFilterMatches(new BloomDimFilter(
        "dim6",
        bloomKFilter(1000, null, ""),
        new TimeDimExtractionFn("yyyy-MM-dd", "yyyy-MM", true)
    ), List.of("3", "4", "5"));
    assertFilterMatches(new BloomDimFilter(
        "dim6",
        bloomKFilter(1000, "2017-07"),
        new TimeDimExtractionFn("yyyy-MM-dd", "yyyy-MM", true)
    ), List.of("0", "1"));
    assertFilterMatches(new BloomDimFilter(
        "dim6",
        bloomKFilter(1000, "2017-05"),
        new TimeDimExtractionFn("yyyy-MM-dd", "yyyy-MM", true)
    ), List.of("2"));
  }

  @Test
  public void testSingleValueStringColumnWithoutNulls() throws IOException
  {
    assertFilterMatches(new BloomDimFilter("dim0", bloomKFilter(1000, (String) null), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim0", bloomKFilter(1000, ""), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim0", bloomKFilter(1000, "0"), null), List.of("0"));
    assertFilterMatches(new BloomDimFilter("dim0", bloomKFilter(1000, "1"), null), List.of("1"));
  }

  @Test
  public void testSingleValueStringColumnWithNulls() throws IOException
  {
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, (String) null), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, ""), null), List.of("0"));
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "10"), null), List.of("1"));
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "2"), null), List.of("2"));
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "1"), null), List.of("3"));
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "def"), null), List.of("4"));
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "abc"), null), List.of("5"));
    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "ab"), null), List.of());
  }

  @Test
  public void testMultiValueStringColumn() throws IOException
  {
    assertFilterMatchesSkipArrays(
        new BloomDimFilter("dim2", bloomKFilter(1000, (String) null), null),
        List.of("1", "5")
    );
    assertFilterMatchesSkipArrays(
        new BloomDimFilter("dim2", bloomKFilter(1000, ""), null),
        List.of("2")
    );
    assertFilterMatchesSkipArrays(new BloomDimFilter("dim2", bloomKFilter(1000, "a"), null), List.of("0", "3"));
    assertFilterMatchesSkipArrays(new BloomDimFilter("dim2", bloomKFilter(1000, "b"), null), List.of("0"));
    assertFilterMatchesSkipArrays(new BloomDimFilter("dim2", bloomKFilter(1000, "c"), null), List.of("4"));
    assertFilterMatchesSkipArrays(new BloomDimFilter("dim2", bloomKFilter(1000, "d"), null), List.of());
  }

  @Test
  public void testMissingColumnSpecifiedInDimensionList() throws IOException
  {
    assertFilterMatches(
        new BloomDimFilter("dim3", bloomKFilter(1000, (String) null), null),
        List.of("0", "1", "2", "3", "4", "5")
    );
    assertFilterMatches(new BloomDimFilter("dim3", bloomKFilter(1000, ""), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim3", bloomKFilter(1000, "a"), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim3", bloomKFilter(1000, "b"), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim3", bloomKFilter(1000, "c"), null), List.of());
  }

  @Test
  public void testMissingColumnNotSpecifiedInDimensionList() throws IOException
  {
    assertFilterMatches(
        new BloomDimFilter("dim4", bloomKFilter(1000, (String) null), null),
        List.of("0", "1", "2", "3", "4", "5")
    );
    assertFilterMatches(new BloomDimFilter("dim4", bloomKFilter(1000, ""), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim4", bloomKFilter(1000, "a"), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim4", bloomKFilter(1000, "b"), null), List.of());
    assertFilterMatches(new BloomDimFilter("dim4", bloomKFilter(1000, "c"), null), List.of());
  }

  @Test
  public void testExpressionVirtualColumn() throws IOException
  {
    assertFilterMatches(
        new BloomDimFilter("expr", bloomKFilter(1000, 1.1F), null),
        List.of("0", "1", "2", "3", "4", "5")
    );
    assertFilterMatches(new BloomDimFilter("expr", bloomKFilter(1000, 1.2F), null), List.of());
    assertFilterMatches(
        new BloomDimFilter("exprDouble", bloomKFilter(1000, 2.1D), null),
        List.of("0", "1", "2", "3", "4", "5")
    );
    assertFilterMatches(
        new BloomDimFilter("exprDouble", bloomKFilter(1000, 2.2D), null),
        List.of()
    );
    assertFilterMatches(
        new BloomDimFilter("exprLong", bloomKFilter(1000, 3L), null),
        List.of("0", "1", "2", "3", "4", "5")
    );
    assertFilterMatches(new BloomDimFilter("exprLong", bloomKFilter(1000, 4L), null), List.of());
  }

  @Test
  public void testSelectorWithLookupExtractionFn() throws IOException
  {
    final Map<String, String> stringMap = Map.of(
        "1", "HELLO",
        "a", "HELLO",
        "def", "HELLO",
        "abc", "UNKNOWN"
    );
    LookupExtractor mapExtractor = new MapLookupExtractor(stringMap, false);
    LookupExtractionFn lookupFn = new LookupExtractionFn(mapExtractor, false, "UNKNOWN", false, true);

    assertFilterMatches(new BloomDimFilter("dim0", bloomKFilter(1000, "HELLO"), lookupFn), List.of("1"));
    assertFilterMatches(
        new BloomDimFilter("dim0", bloomKFilter(1000, "UNKNOWN"), lookupFn),
        List.of("0", "2", "3", "4", "5")
    );

    assertFilterMatches(new BloomDimFilter("dim1", bloomKFilter(1000, "HELLO"), lookupFn), List.of("3", "4"));
    assertFilterMatches(
        new BloomDimFilter("dim1", bloomKFilter(1000, "UNKNOWN"), lookupFn),
        List.of("0", "1", "2", "5")
    );

    assertFilterMatchesSkipArrays(new BloomDimFilter("dim2", bloomKFilter(1000, "HELLO"), lookupFn), List.of("0", "3"));
    assertFilterMatchesSkipArrays(
        new BloomDimFilter("dim2", bloomKFilter(1000, "UNKNOWN"), lookupFn),
        List.of("0", "1", "2", "4", "5")
    );

    assertFilterMatches(new BloomDimFilter("dim3", bloomKFilter(1000, "HELLO"), lookupFn), List.of());
    assertFilterMatches(
        new BloomDimFilter("dim3", bloomKFilter(1000, "UNKNOWN"), lookupFn),
        List.of("0", "1", "2", "3", "4", "5")
    );

    assertFilterMatches(new BloomDimFilter("dim4", bloomKFilter(1000, "HELLO"), lookupFn), List.of());
    assertFilterMatches(
        new BloomDimFilter("dim4", bloomKFilter(1000, "UNKNOWN"), lookupFn),
        List.of("0", "1", "2", "3", "4", "5")
    );

    final Map<String, String> stringMap2 = Map.of(
        "2", "5"
    );
    LookupExtractor mapExtractor2 = new MapLookupExtractor(stringMap2, false);
    LookupExtractionFn lookupFn2 = new LookupExtractionFn(mapExtractor2, true, null, false, true);
    assertFilterMatches(new BloomDimFilter("dim0", bloomKFilter(1000, "5"), lookupFn2), List.of("2", "5"));

    final Map<String, String> stringMap3 = Map.of(
        "1", ""
    );
    LookupExtractor mapExtractor3 = new MapLookupExtractor(stringMap3, false);
    LookupExtractionFn lookupFn3 = new LookupExtractionFn(mapExtractor3, false, null, false, true);
    assertFilterMatches(
        new BloomDimFilter("dim0", bloomKFilter(1000, (String) null), lookupFn3),
        List.of("0", "2", "3", "4", "5")
    );
    assertFilterMatches(
        new BloomDimFilter("dim0", bloomKFilter(1000, ""), lookupFn3),
        List.of("1")
    );
  }

  @Test
  public void testCacheKeyIsNotGiantIfFilterIsGiant() throws IOException
  {
    BloomKFilter bloomFilter = new BloomKFilter(10_000_000);
    // FILL IT UP!
    bloomFilter.addString("myTestString");

    BloomKFilterHolder holder = BloomKFilterHolder.fromBloomKFilter(bloomFilter);

    BloomDimFilter bloomDimFilter = new BloomDimFilter(
        "abc",
        holder,
        new TimeDimExtractionFn("yyyy-MM-dd", "yyyy-MM", true)
    );

    byte[] bloomFilterBytes = BloomFilterSerializersModule.bloomKFilterToBytes(bloomFilter);

    // serialized filter can be quite large for high capacity bloom filters...
    Assertions.assertTrue(bloomFilterBytes.length > 7794000);

    // actual size is 129 bytes instead of 7794075 bytes of old key format
    final int actualSize = bloomDimFilter.getCacheKey().length;
    Assertions.assertTrue(actualSize < 150);
  }

  @Test
  public void testStringHiveCompat() throws IOException
  {
    org.apache.hive.common.util.BloomKFilter hiveFilter =
        org.apache.hive.common.util.BloomKFilter.build(1500);
    hiveFilter.addString("myTestString");
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    org.apache.hive.common.util.BloomKFilter.serialize(byteArrayOutputStream, hiveFilter);
    byte[] bytes = byteArrayOutputStream.toByteArray();

    BloomKFilter druidFilter = BloomFilterSerializersModule.bloomKFilterFromBytes(bytes);

    Assertions.assertTrue(druidFilter.testString("myTestString"));
    Assertions.assertFalse(druidFilter.testString("not_match"));
  }

  @Disabled
  @Test
  public void testFloatHiveCompat() throws IOException
  {
    org.apache.hive.common.util.BloomKFilter hiveFilter =
        org.apache.hive.common.util.BloomKFilter.build(1500);
    hiveFilter.addFloat(32.0F);
    hiveFilter.addFloat(66.4F);
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    org.apache.hive.common.util.BloomKFilter.serialize(byteArrayOutputStream, hiveFilter);
    byte[] bytes = byteArrayOutputStream.toByteArray();

    BloomKFilter druidFilter = BloomFilterSerializersModule.bloomKFilterFromBytes(bytes);

    Assertions.assertTrue(druidFilter.testFloat(32.0F));
    Assertions.assertTrue(druidFilter.testFloat(66.4F));
    Assertions.assertFalse(druidFilter.testFloat(0.3F));
  }


  @Test
  public void testDoubleHiveCompat() throws IOException
  {
    org.apache.hive.common.util.BloomKFilter hiveFilter =
        org.apache.hive.common.util.BloomKFilter.build(1500);
    hiveFilter.addDouble(32.0D);
    hiveFilter.addDouble(66.4D);
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    org.apache.hive.common.util.BloomKFilter.serialize(byteArrayOutputStream, hiveFilter);
    byte[] bytes = byteArrayOutputStream.toByteArray();

    BloomKFilter druidFilter = BloomFilterSerializersModule.bloomKFilterFromBytes(bytes);

    Assertions.assertTrue(druidFilter.testDouble(32.0D));
    Assertions.assertTrue(druidFilter.testDouble(66.4D));
    Assertions.assertFalse(druidFilter.testDouble(0.3D));
  }

  @Test
  public void testLongHiveCompat() throws IOException
  {
    org.apache.hive.common.util.BloomKFilter hiveFilter =
        org.apache.hive.common.util.BloomKFilter.build(1500);
    hiveFilter.addLong(32L);
    hiveFilter.addLong(664L);
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    org.apache.hive.common.util.BloomKFilter.serialize(byteArrayOutputStream, hiveFilter);
    byte[] bytes = byteArrayOutputStream.toByteArray();

    BloomKFilter druidFilter = BloomFilterSerializersModule.bloomKFilterFromBytes(bytes);

    Assertions.assertTrue(druidFilter.testLong(32L));
    Assertions.assertTrue(druidFilter.testLong(664L));
    Assertions.assertFalse(druidFilter.testLong(3L));
  }

  private static BloomKFilterHolder bloomKFilter(int expectedEntries, String... values) throws IOException
  {
    BloomKFilter filter = new BloomKFilter(expectedEntries);
    for (String value : values) {
      if (value == null) {
        filter.addBytes(null, 0, 0);
      } else {
        filter.addString(value);
      }
    }

    return BloomKFilterHolder.fromBloomKFilter(filter);
  }

  private static BloomKFilterHolder bloomKFilter(int expectedEntries, Float... values) throws IOException
  {
    BloomKFilter filter = new BloomKFilter(expectedEntries);
    for (Float value : values) {
      if (value == null) {
        filter.addBytes(null, 0, 0);
      } else {
        filter.addFloat(value);
      }
    }
    return BloomKFilterHolder.fromBloomKFilter(filter);
  }

  private static BloomKFilterHolder bloomKFilter(int expectedEntries, Double... values) throws IOException
  {
    BloomKFilter filter = new BloomKFilter(expectedEntries);
    for (Double value : values) {
      if (value == null) {
        filter.addBytes(null, 0, 0);
      } else {
        filter.addDouble(value);
      }
    }
    return BloomKFilterHolder.fromBloomKFilter(filter);
  }

  private static BloomKFilterHolder bloomKFilter(int expectedEntries, Long... values) throws IOException
  {
    BloomKFilter filter = new BloomKFilter(expectedEntries);
    for (Long value : values) {
      if (value == null) {
        filter.addBytes(null, 0, 0);
      } else {
        filter.addLong(value);
      }
    }
    return BloomKFilterHolder.fromBloomKFilter(filter);
  }

  private static BloomKFilterHolder bloomKFilter(int expectedEntries, byte[]... values) throws IOException
  {
    BloomKFilter filter = new BloomKFilter(expectedEntries);
    for (byte[] value : values) {
      if (value == null) {
        filter.addBytes(null, 0, 0);
      } else {
        filter.addBytes(value);
      }
    }
    return BloomKFilterHolder.fromBloomKFilter(filter);
  }
}
