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

package org.apache.druid.query.aggregation;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.BaseObjectColumnValueSelector;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.NilColumnValueSelector;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class StringMaxAggregationTest extends InitializedNullHandlingTest
{
  private final ObjectMapper jsonMapper = TestHelper.makeJsonMapper();

  @Test
  public void testFactorySerdeAndProperties() throws Exception
  {
    final String json = "{\"type\":\"stringMax\",\"name\":\"maxStr\",\"fieldName\":\"col\",\"maxStringBytes\":128}";
    final AggregatorFactory deserialized = jsonMapper.readValue(json, AggregatorFactory.class);
    Assertions.assertInstanceOf(StringMaxAggregatorFactory.class, deserialized);

    final StringMaxAggregatorFactory factory = (StringMaxAggregatorFactory) deserialized;
    Assertions.assertEquals("maxStr", factory.getName());
    Assertions.assertEquals("col", factory.getFieldName());
    Assertions.assertNull(factory.getExpression());
    Assertions.assertEquals(128, factory.getMaxStringBytes());
    Assertions.assertEquals(ColumnType.STRING, factory.getIntermediateType());
    Assertions.assertEquals(ColumnType.STRING, factory.getResultType());
    Assertions.assertEquals(Integer.BYTES + 128, factory.getMaxIntermediateSize());
    Assertions.assertEquals(Collections.singletonList("col"), factory.requiredFields());

    final String roundTrip = jsonMapper.writeValueAsString(factory);
    final AggregatorFactory roundTripped = jsonMapper.readValue(roundTrip, AggregatorFactory.class);
    Assertions.assertEquals(factory, roundTripped);
    Assertions.assertEquals(factory.hashCode(), roundTripped.hashCode());
    Assertions.assertArrayEquals(factory.getCacheKey(), roundTripped.getCacheKey());
  }

  @Test
  public void testFactoryExpressionSerde() throws Exception
  {
    final String json = "{\"type\":\"stringMax\",\"name\":\"maxExpr\",\"expression\":\"lower(col)\"}";
    final StringMaxAggregatorFactory factory = jsonMapper.readValue(json, StringMaxAggregatorFactory.class);
    Assertions.assertEquals("maxExpr", factory.getName());
    Assertions.assertNull(factory.getFieldName());
    Assertions.assertEquals("lower(col)", factory.getExpression());
    Assertions.assertEquals(SimpleStringAggregatorFactory.DEFAULT_MAX_STRING_SIZE, factory.getMaxStringBytes());
    Assertions.assertEquals(Collections.singletonList("col"), factory.requiredFields());

    final StringMaxAggregatorFactory fromCtor = new StringMaxAggregatorFactory(
        "maxExpr",
        null,
        "lower(col)",
        null,
        TestExprMacroTable.INSTANCE
    );
    Assertions.assertEquals(factory, fromCtor);
    Assertions.assertArrayEquals(factory.getCacheKey(), fromCtor.getCacheKey());
  }

  @Test
  @SuppressWarnings("DataFlowIssue")
  public void testFactoryValidation()
  {
    Assertions.assertThrows(
        NullPointerException.class,
        () -> new StringMaxAggregatorFactory(null, "col")
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new StringMaxAggregatorFactory("name", null, null, null, ExprMacroTable.nil())
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new StringMaxAggregatorFactory("name", "col", "col", null, ExprMacroTable.nil())
    );
    Assertions.assertThrows(
        IAE.class,
        () -> new StringMaxAggregatorFactory("name", "col", -1)
    );
  }

  @Test
  public void testFactoryEqualityAndCacheKey()
  {
    final StringMaxAggregatorFactory f1 = new StringMaxAggregatorFactory("n1", "f1", 64);
    final StringMaxAggregatorFactory f1Copy = new StringMaxAggregatorFactory("n1", "f1", 64);
    final StringMaxAggregatorFactory f2 = new StringMaxAggregatorFactory("n2", "f1", 64);
    final StringMaxAggregatorFactory f3 = new StringMaxAggregatorFactory("n1", "f2", 64);
    final StringMaxAggregatorFactory f4 = new StringMaxAggregatorFactory("n1", "f1", 128);
    final AggregatorFactory stringMin = new StringMinAggregatorFactory("n1", "f1", 64);
    final AggregatorFactory longMax = new LongMaxAggregatorFactory("n1", "f1");

    Assertions.assertEquals(f1, f1Copy);
    Assertions.assertEquals(f1.hashCode(), f1Copy.hashCode());
    Assertions.assertNotEquals(f1, f2);
    Assertions.assertNotEquals(f1, f3);
    Assertions.assertNotEquals(f1, f4);
    Assertions.assertNotEquals(f1, stringMin);
    Assertions.assertNotEquals(f1, longMax);

    Assertions.assertArrayEquals(f1.getCacheKey(), f1Copy.getCacheKey());
    Assertions.assertFalse(Arrays.equals(f1.getCacheKey(), f3.getCacheKey()));
    Assertions.assertFalse(Arrays.equals(f1.getCacheKey(), f4.getCacheKey()));
    Assertions.assertFalse(Arrays.equals(f1.getCacheKey(), stringMin.getCacheKey()));
    Assertions.assertFalse(Arrays.equals(f1.getCacheKey(), longMax.getCacheKey()));
  }

  @Test
  public void testWithNameCombiningAndMerging() throws Exception
  {
    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col", 64);

    final AggregatorFactory renamed = factory.withName("renamed");
    Assertions.assertEquals(new StringMaxAggregatorFactory("renamed", "col", 64), renamed);

    final AggregatorFactory combining = factory.getCombiningFactory();
    Assertions.assertEquals(new StringMaxAggregatorFactory("maxCol", "maxCol", 64), combining);

    final AggregatorFactory merging = factory.getMergingFactory(new StringMaxAggregatorFactory("maxCol", "other", 64));
    Assertions.assertEquals(combining, merging);

    // Default maxStringBytes (1024) and explicitly configured 1024 must be mergeable and equal
    final StringMaxAggregatorFactory defaultMaxBytesFactory = new StringMaxAggregatorFactory("maxCol", "col");
    final StringMaxAggregatorFactory explicitDefaultMaxBytesFactory = new StringMaxAggregatorFactory(
        "maxCol",
        "col",
        SimpleStringAggregatorFactory.DEFAULT_MAX_STRING_SIZE
    );
    Assertions.assertEquals(defaultMaxBytesFactory, explicitDefaultMaxBytesFactory);
    Assertions.assertEquals(defaultMaxBytesFactory.hashCode(), explicitDefaultMaxBytesFactory.hashCode());
    Assertions.assertEquals(
        defaultMaxBytesFactory.getCombiningFactory(),
        defaultMaxBytesFactory.getMergingFactory(explicitDefaultMaxBytesFactory)
    );

    // Different maxStringBytes must be rejected
    Assertions.assertThrows(
        AggregatorFactoryNotMergeableException.class,
        () -> factory.getMergingFactory(new StringMaxAggregatorFactory("maxCol", "col", 128))
    );
    Assertions.assertThrows(
        AggregatorFactoryNotMergeableException.class,
        () -> defaultMaxBytesFactory.getMergingFactory(factory)
    );

    // Different aggregator names must be rejected
    Assertions.assertThrows(
        AggregatorFactoryNotMergeableException.class,
        () -> factory.getMergingFactory(new StringMaxAggregatorFactory("otherName", "col", 64))
    );
    // Different concrete aggregator classes must be rejected
    Assertions.assertThrows(
        AggregatorFactoryNotMergeableException.class,
        () -> factory.getMergingFactory(new StringMinAggregatorFactory("maxCol", "col", 64))
    );
    Assertions.assertThrows(
        AggregatorFactoryNotMergeableException.class,
        () -> factory.getMergingFactory(new LongMaxAggregatorFactory("maxCol", "col"))
    );

    Assertions.assertNull(factory.combine(null, null));
    Assertions.assertEquals("a", factory.combine("a", null));
    Assertions.assertEquals("a", factory.combine(null, "a"));
    Assertions.assertEquals("b", factory.combine("b", "a"));
    Assertions.assertEquals("b", factory.combine("a", "b"));
    Assertions.assertEquals("a", factory.combine("", "a"));

    Assertions.assertEquals("abc", factory.finalizeComputation("abc"));
    Assertions.assertNull(factory.finalizeComputation(null));
  }

  @Test
  public void testDeserializeNullAndNonNull()
  {
    final StringMaxAggregatorFactory stringMax = new StringMaxAggregatorFactory("maxCol", "col");
    Assertions.assertNull(stringMax.deserialize(null));
    Assertions.assertEquals("abc", stringMax.deserialize("abc"));
    Assertions.assertEquals("", stringMax.deserialize(""));
    Assertions.assertEquals("123", stringMax.deserialize(123));
  }

  @Test
  public void testAggregateCombiner()
  {
    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col");
    final AggregateCombiner<String> combiner = factory.makeAggregateCombiner();

    final TestObjectColumnSelector<String> selector = new TestObjectColumnSelector<>(
        new String[]{null, "apple", "zebra", "zebra", null, "mango"}
    );
    combiner.reset(selector);
    Assertions.assertNull(combiner.getObject());
    selector.increment();
    combiner.fold(selector);
    Assertions.assertEquals("apple", combiner.getObject());
    selector.increment();
    combiner.fold(selector);
    Assertions.assertEquals("zebra", combiner.getObject());
    selector.increment();
    combiner.fold(selector);
    Assertions.assertEquals("zebra", combiner.getObject());
    selector.increment();
    combiner.fold(selector);
    Assertions.assertEquals("zebra", combiner.getObject());
    selector.increment();
    combiner.fold(selector);
    Assertions.assertEquals("zebra", combiner.getObject());
    Assertions.assertEquals(String.class, combiner.classOfObject());
  }

  @Test
  public void testHeapAggregatorAscendingDescendingAndDuplicates()
  {
    final String[] ascending = {"10", "2", "apple", "banana", "cherry", "cherry"};
    final Aggregator ascAgg = createHeapAggregator(ascending, 1024);
    for (int i = 0; i < ascending.length; i++) {
      ascAgg.aggregate();
      incrementLastSelector();
    }
    Assertions.assertEquals("cherry", ascAgg.get());
    Assertions.assertThrows(UnsupportedOperationException.class, ascAgg::getFloat);
    Assertions.assertThrows(UnsupportedOperationException.class, ascAgg::getLong);
    Assertions.assertThrows(UnsupportedOperationException.class, ascAgg::getDouble);
    ascAgg.close();

    final String[] descending = {"zebra", "mango", "banana", "apple", "2", "10"};
    final Aggregator descAgg = createHeapAggregator(descending, 1024);
    for (int i = 0; i < descending.length; i++) {
      descAgg.aggregate();
      incrementLastSelector();
    }
    Assertions.assertEquals("zebra", descAgg.get());
    descAgg.close();
  }

  @Test
  public void testHeapAggregatorNullsAndEmptyString()
  {
    final String[] allNulls = {null, null, null};
    final Aggregator nullAgg = createHeapAggregator(allNulls, 1024);
    for (int i = 0; i < allNulls.length; i++) {
      nullAgg.aggregate();
      incrementLastSelector();
    }
    Assertions.assertNull(nullAgg.get());

    final String[] onlyEmptyAndNulls = {null, "", null};
    final Aggregator emptyOnlyAgg = createHeapAggregator(onlyEmptyAndNulls, 1024);
    for (int i = 0; i < onlyEmptyAndNulls.length; i++) {
      emptyOnlyAgg.aggregate();
      incrementLastSelector();
    }
    Assertions.assertEquals("", emptyOnlyAgg.get());

    final String[] withEmpty = {null, "", "a", "b", null};
    final Aggregator emptyAgg = createHeapAggregator(withEmpty, 1024);
    for (int i = 0; i < withEmpty.length; i++) {
      emptyAgg.aggregate();
      incrementLastSelector();
    }
    Assertions.assertEquals("b", emptyAgg.get());
  }

  @Test
  public void testHeapAggregatorMultiValueAndTruncation()
  {
    final Object[] multiValues = {
        Collections.emptyList(),
        Collections.singletonList("a"),
        Arrays.asList("b", "c"),
        Arrays.asList("a", "b")
    };
    final Aggregator agg = createHeapAggregator(multiValues, 1024);
    for (int i = 0; i < multiValues.length; i++) {
      agg.aggregate();
      incrementLastSelector();
    }
    // "a" > "[b, c]" > "[a, b]"
    Assertions.assertEquals("a", agg.get());

    final Aggregator truncatedAgg = createHeapAggregator(new String[]{"abczzz", "abcdef"}, 3);
    truncatedAgg.aggregate();
    incrementLastSelector();
    truncatedAgg.aggregate();
    Assertions.assertEquals("abc", truncatedAgg.get());
  }

  @Test
  public void testHeapAggregatorWithExpression()
  {
    final TestObjectColumnSelector<String> selector = new TestObjectColumnSelector<>(
        new String[]{"APPLE", "ZEBRA", null, "MANGO"}
    );
    final ColumnSelectorFactory colSelectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(colSelectorFactory.makeColumnValueSelector("col")).andReturn(selector).anyTimes();
    EasyMock.expect(colSelectorFactory.getRowIdSupplier()).andReturn(null).anyTimes();
    EasyMock.expect(colSelectorFactory.canVectorize(EasyMock.<List<Expr>>anyObject())).andReturn(false).anyTimes();
    EasyMock.expect(colSelectorFactory.getColumnCapabilities("col"))
            .andReturn(null)
            .anyTimes();
    EasyMock.replay(colSelectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory(
        "maxExpr",
        null,
        "lower(col)",
        null,
        TestExprMacroTable.INSTANCE
    );
    final Aggregator agg = factory.factorize(colSelectorFactory);
    for (int i = 0; i < 4; i++) {
      agg.aggregate();
      selector.increment();
    }
    Assertions.assertEquals("zebra", agg.get());
  }

  @Test
  public void testBufferAggregatorMultiplePositionsAndNulls()
  {
    final String[] values = {null, "apple", "banana", null, "", "cherry"};
    final TestObjectColumnSelector<String> selector = new TestObjectColumnSelector<>(values);
    final ColumnSelectorFactory colSelectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(colSelectorFactory.makeColumnValueSelector("col")).andReturn(selector);
    EasyMock.replay(colSelectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col", 16);
    final BufferAggregator agg = factory.factorizeBuffered(colSelectorFactory);

    final RuntimeShapeInspector inspector = Mockito.mock(RuntimeShapeInspector.class);
    agg.inspectRuntimeShape(inspector);
    Mockito.verify(inspector).visit("valueSelector", (BaseObjectColumnValueSelector<?>) selector);

    final int pos2 = factory.getMaxIntermediateSize();
    final ByteBuffer buffer = ByteBuffer.allocate(pos2 * 2);
    final int pos1 = 0;

    agg.init(buffer, pos1);
    agg.init(buffer, pos2);
    Assertions.assertNull(agg.get(buffer, pos1));
    Assertions.assertNull(agg.get(buffer, pos2));

    // Aggregate first 3 values into pos1: null, "apple", "banana"
    for (int i = 0; i < 3; i++) {
      agg.aggregate(buffer, pos1);
      selector.increment();
    }
    Assertions.assertEquals("banana", agg.get(buffer, pos1));
    Assertions.assertNull(agg.get(buffer, pos2));

    // Aggregate remaining values into pos2: null, "", "cherry"
    for (int i = 3; i < values.length; i++) {
      agg.aggregate(buffer, pos2);
      selector.increment();
    }
    Assertions.assertEquals("banana", agg.get(buffer, pos1));
    Assertions.assertEquals("cherry", agg.get(buffer, pos2));

    Assertions.assertThrows(UnsupportedOperationException.class, () -> agg.getFloat(buffer, pos1));
    Assertions.assertThrows(UnsupportedOperationException.class, () -> agg.getLong(buffer, pos1));
    Assertions.assertThrows(UnsupportedOperationException.class, () -> agg.getDouble(buffer, pos1));
    agg.close();
  }

  @Test
  public void testBufferAggregatorMultiValueAndTruncation()
  {
    final Object[] values = {
        Arrays.asList("c", "d"),
        Collections.emptyList(),
        Collections.singletonList("a"),
        "longstringvalue"
    };
    final TestObjectColumnSelector<Object> selector = new TestObjectColumnSelector<>(values);
    final ColumnSelectorFactory colSelectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(colSelectorFactory.makeColumnValueSelector("col")).andReturn(selector);
    EasyMock.replay(colSelectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col", 4);
    final BufferAggregator agg = factory.factorizeBuffered(colSelectorFactory);
    final ByteBuffer buffer = ByteBuffer.allocate(factory.getMaxIntermediateSize());
    agg.init(buffer, 0);

    for (int i = 0; i < values.length; i++) {
      agg.aggregate(buffer, 0);
      selector.increment();
    }
    // "long" > "a" > "[c, "
    Assertions.assertEquals("long", agg.get(buffer, 0));
  }

  @Test
  public void testNilColumnValueSelector()
  {
    final ColumnSelectorFactory colSelectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(colSelectorFactory.makeColumnValueSelector("missing"))
            .andReturn(NilColumnValueSelector.instance())
            .anyTimes();
    EasyMock.replay(colSelectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxMissing", "missing");
    final Aggregator agg = factory.factorize(colSelectorFactory);
    agg.aggregate();
    Assertions.assertNull(agg.get());

    final BufferAggregator bufAgg = factory.factorizeBuffered(colSelectorFactory);
    final ByteBuffer buffer = ByteBuffer.allocate(factory.getMaxIntermediateSize());
    bufAgg.init(buffer, 0);
    bufAgg.aggregate(buffer, 0);
    Assertions.assertNull(bufAgg.get(buffer, 0));
  }

  @Nullable
  private TestObjectColumnSelector<Object> lastSelector;

  private Aggregator createHeapAggregator(final Object[] values, final int maxStringBytes)
  {
    lastSelector = new TestObjectColumnSelector<>(values);
    final ColumnSelectorFactory colSelectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(colSelectorFactory.makeColumnValueSelector("col")).andReturn(lastSelector);
    EasyMock.replay(colSelectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col", maxStringBytes);
    return factory.factorize(colSelectorFactory);
  }

  private void incrementLastSelector()
  {
    Objects.requireNonNull(lastSelector).increment();
  }
}
