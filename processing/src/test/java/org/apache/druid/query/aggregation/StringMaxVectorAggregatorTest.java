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

import org.apache.druid.math.expr.Expr;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.segment.column.ColumnCapabilitiesImpl;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class StringMaxVectorAggregatorTest extends InitializedNullHandlingTest
{
  private static final int MAX_STRING_BYTES = 16;

  @Test
  public void testCanVectorize()
  {
    final VectorColumnSelectorFactory selectorFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.getColumnCapabilities("strCol"))
            .andReturn(
                new ColumnCapabilitiesImpl().setType(ColumnType.STRING)
                                            .setDictionaryEncoded(true)
                                            .setHasMultipleValues(false)
            )
            .anyTimes();
    EasyMock.expect(selectorFactory.canVectorize(EasyMock.<List<Expr>>anyObject())).andReturn(true).anyTimes();
    EasyMock.replay(selectorFactory);

    final StringMaxAggregatorFactory fieldFactory = new StringMaxAggregatorFactory("maxStr", "strCol");
    Assertions.assertTrue(fieldFactory.canVectorize(selectorFactory));

    final StringMaxAggregatorFactory exprFactory = new StringMaxAggregatorFactory(
        "maxExpr",
        null,
        "lower(strCol)",
        null,
        TestExprMacroTable.INSTANCE
    );
    Assertions.assertTrue(exprFactory.canVectorize(selectorFactory));

    // Multi-value string expression is not vectorizable
    final VectorColumnSelectorFactory mvFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
    EasyMock.expect(mvFactory.getColumnCapabilities("mvCol"))
            .andReturn(
                new ColumnCapabilitiesImpl().setType(ColumnType.STRING)
                                            .setDictionaryEncoded(true)
                                            .setHasMultipleValues(true)
            )
            .anyTimes();
    EasyMock.expect(mvFactory.canVectorize(EasyMock.<List<Expr>>anyObject())).andReturn(true).anyTimes();
    EasyMock.replay(mvFactory);

    final StringMaxAggregatorFactory mvExprFactory = new StringMaxAggregatorFactory(
        "maxMvExpr",
        null,
        "lower(mvCol)",
        null,
        TestExprMacroTable.INSTANCE
    );
    Assertions.assertFalse(mvExprFactory.canVectorize(mvFactory));
  }

  @Test
  public void testObjectVectorAggregatorRangeAndBatch()
  {
    final Object[] vector = new Object[]{
        null,
        "apple",
        "zebra",
        "",
        Arrays.asList("b", "c"),
        Collections.emptyList()
    };
    final VectorObjectSelector objectSelector = EasyMock.createMock(VectorObjectSelector.class);
    EasyMock.expect(objectSelector.getObjectVector()).andReturn(vector).anyTimes();
    EasyMock.replay(objectSelector);

    final VectorColumnSelectorFactory selectorFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.getColumnCapabilities("col"))
            .andReturn(new ColumnCapabilitiesImpl().setType(ColumnType.STRING).setHasMultipleValues(true))
            .anyTimes();
    EasyMock.expect(selectorFactory.makeObjectSelector("col")).andReturn(objectSelector).anyTimes();
    EasyMock.replay(selectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col", MAX_STRING_BYTES);
    final VectorAggregator aggregator = factory.factorizeVector(selectorFactory);
    Assertions.assertInstanceOf(StringMaxVectorAggregator.class, aggregator);

    final int stride = factory.getMaxIntermediateSize();
    final ByteBuffer buf = ByteBuffer.allocate(stride * 3);
    aggregator.init(buf, 0);
    aggregator.init(buf, stride);
    aggregator.init(buf, stride * 2);

    // Range [0, 1) -> all null
    aggregator.aggregate(buf, 0, 0, 1);
    Assertions.assertNull(aggregator.get(buf, 0));

    // Range [1, 3) -> "apple", "zebra"
    aggregator.aggregate(buf, 0, 1, 3);
    Assertions.assertEquals("zebra", aggregator.get(buf, 0));

    // Range [3, 6) -> "", ["b", "c"], []
    aggregator.aggregate(buf, 0, 3, 6);
    Assertions.assertEquals("zebra", aggregator.get(buf, 0));

    // Batch aggregate with positions and rows
    final int[] positions = new int[]{stride, stride * 2, stride};
    final int[] rows = new int[]{1, 4, 2};
    aggregator.aggregate(buf, 3, positions, rows, 0);
    // stride received row 1 ("apple") and row 2 ("zebra") -> "zebra"
    Assertions.assertEquals("zebra", aggregator.get(buf, stride));
    // stride * 2 received row 4 (["b", "c"]) -> "[b, c]"
    Assertions.assertEquals("[b, c]", aggregator.get(buf, stride * 2));

    aggregator.close();
  }

  @Test
  public void testSingleDimensionVectorAggregator()
  {
    final String[] dict = new String[]{null, "apple", "zebra", ""};
    final int[] rowVector = new int[]{0, 1, 1, 2, 0, 3};

    final SingleValueDimensionVectorSelector dimSelector = EasyMock.createMock(SingleValueDimensionVectorSelector.class);
    EasyMock.expect(dimSelector.nameLookupPossibleInAdvance()).andReturn(true).anyTimes();
    EasyMock.expect(dimSelector.getRowVector()).andReturn(rowVector).anyTimes();
    for (int i = 0; i < dict.length; i++) {
      EasyMock.expect(dimSelector.lookupName(i)).andReturn(dict[i]).anyTimes();
    }
    EasyMock.replay(dimSelector);

    final VectorColumnSelectorFactory selectorFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.getColumnCapabilities("col"))
            .andReturn(
                new ColumnCapabilitiesImpl().setType(ColumnType.STRING)
                                            .setDictionaryEncoded(true)
                                            .setHasMultipleValues(false)
            )
            .anyTimes();
    EasyMock.expect(selectorFactory.makeSingleValueDimensionSelector(EasyMock.anyObject(DimensionSpec.class)))
            .andReturn(dimSelector)
            .anyTimes();
    EasyMock.replay(selectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxCol", "col", MAX_STRING_BYTES);
    final VectorAggregator aggregator = factory.factorizeVector(selectorFactory);
    Assertions.assertInstanceOf(SingleStringMaxDimensionVectorAggregator.class, aggregator);

    final int stride = factory.getMaxIntermediateSize();
    final ByteBuffer buf = ByteBuffer.allocate(stride * 3);
    aggregator.init(buf, 0);
    aggregator.init(buf, stride);
    aggregator.init(buf, stride * 2);

    // Range [0, 1) -> null (dict id 0)
    aggregator.aggregate(buf, 0, 0, 1);
    Assertions.assertNull(aggregator.get(buf, 0));

    // Range [1, 5) -> "apple", "apple", "zebra", null
    aggregator.aggregate(buf, 0, 1, 5);
    Assertions.assertEquals("zebra", aggregator.get(buf, 0));

    // Range [5, 6) -> ""
    aggregator.aggregate(buf, 0, 5, 6);
    Assertions.assertEquals("zebra", aggregator.get(buf, 0));

    // Batch aggregate with null rows array (rows 0, 1, 2 -> null, "apple", "apple")
    final int[] positions = new int[]{stride, stride * 2, stride * 2};
    aggregator.aggregate(buf, 3, positions, null, 0);
    Assertions.assertNull(aggregator.get(buf, stride));
    Assertions.assertEquals("apple", aggregator.get(buf, stride * 2));

    aggregator.close();
  }

  @Test
  public void testNilVectorAggregator()
  {
    final VectorColumnSelectorFactory selectorFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.getColumnCapabilities("missing")).andReturn(null).anyTimes();
    EasyMock.replay(selectorFactory);

    final StringMaxAggregatorFactory factory = new StringMaxAggregatorFactory("maxMissing", "missing");
    final VectorAggregator aggregator = factory.factorizeVector(selectorFactory);
    final ByteBuffer buf = ByteBuffer.allocate(factory.getMaxIntermediateSize());
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 0, 5);
    aggregator.aggregate(buf, 2, new int[]{0, 0}, null, 0);
    Assertions.assertNull(aggregator.get(buf, 0));
    aggregator.close();
  }
}
