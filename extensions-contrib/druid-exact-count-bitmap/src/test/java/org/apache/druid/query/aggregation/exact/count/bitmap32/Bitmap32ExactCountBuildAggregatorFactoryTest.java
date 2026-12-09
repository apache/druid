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

package org.apache.druid.query.aggregation.exact.count.bitmap32;

import org.apache.druid.java.util.common.IAE;
import org.apache.druid.query.aggregation.AggregatorUtil;
import org.apache.druid.query.aggregation.TestObjectColumnSelector;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class Bitmap32ExactCountBuildAggregatorFactoryTest
{
  private static final String NAME = "exactCountBuildTestName";
  private static final String FIELD_NAME = "exactCountBuildTestFieldName";

  private Bitmap32ExactCountBuildAggregatorFactory factory;

  @BeforeEach
  public void setUp()
  {
    factory = new Bitmap32ExactCountBuildAggregatorFactory(NAME, FIELD_NAME);
  }

  @Test
  public void testConstructor()
  {
    Assertions.assertEquals(NAME, factory.getName());
    Assertions.assertEquals(FIELD_NAME, factory.getFieldName());
  }

  @Test
  public void testGetCacheTypeId()
  {
    Assertions.assertEquals(AggregatorUtil.BITMAP32_EXACT_COUNT_BUILD_CACHE_TYPE_ID, factory.getCacheTypeId());
  }

  @Test
  public void testFactorize()
  {
    ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(null);
    EasyMock.expect(selectorFactory.makeColumnValueSelector(FIELD_NAME))
            .andReturn(new TestObjectColumnSelector<>(null)); // Return a dummy selector
    EasyMock.replay(selectorFactory);

    Assertions.assertInstanceOf(Bitmap32ExactCountBuildAggregator.class, factory.factorize(selectorFactory));
    EasyMock.verify(selectorFactory);
  }

  @Test
  public void testFactorizeWithNonNumericColumnThrowsIAE()
  {
    ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    ColumnCapabilities capabilities = EasyMock.createMock(ColumnCapabilities.class);

    EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(capabilities);
    EasyMock.expect(capabilities.getType()).andReturn(ValueType.STRING);

    EasyMock.replay(selectorFactory, capabilities);

    Assertions.assertThrows(
        IAE.class,
        () -> factory.factorize(selectorFactory)
    );

    EasyMock.verify(selectorFactory, capabilities);
  }

  @Test
  public void testFactorizeWithFloatingPointColumns()
  {
    for (final ValueType type : new ValueType[]{ValueType.FLOAT, ValueType.DOUBLE}) {
      final ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
      final ColumnCapabilities capabilities = EasyMock.createMock(ColumnCapabilities.class);

      EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(capabilities).anyTimes();
      EasyMock.expect(capabilities.getType()).andReturn(type).anyTimes();
      EasyMock.expect(selectorFactory.makeColumnValueSelector(FIELD_NAME))
              .andReturn(new TestObjectColumnSelector<>(null)).anyTimes();
      EasyMock.replay(selectorFactory, capabilities);

      Assertions.assertInstanceOf(Bitmap32ExactCountBuildAggregator.class, factory.factorize(selectorFactory));
      Assertions.assertInstanceOf(
          Bitmap32ExactCountBuildBufferAggregator.class,
          factory.factorizeBuffered(selectorFactory)
      );
    }
  }

  @Test
  public void testFactorizeWithLongColumn()
  {
    ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    ColumnCapabilities capabilities = EasyMock.createMock(ColumnCapabilities.class);

    EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(capabilities).anyTimes();
    EasyMock.expect(capabilities.getType()).andReturn(ValueType.LONG).anyTimes();
    EasyMock.expect(selectorFactory.makeColumnValueSelector(FIELD_NAME))
            .andReturn(new TestObjectColumnSelector<>(null)).anyTimes();
    EasyMock.replay(selectorFactory, capabilities);

    Assertions.assertInstanceOf(Bitmap32ExactCountBuildAggregator.class, factory.factorize(selectorFactory));
  }

  @Test
  public void testFactorizeBuffered()
  {
    ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(null);
    EasyMock.expect(selectorFactory.makeColumnValueSelector(FIELD_NAME))
            .andReturn(new TestObjectColumnSelector<>(null)); // Return a dummy selector
    EasyMock.replay(selectorFactory);

    Assertions.assertInstanceOf(
        Bitmap32ExactCountBuildBufferAggregator.class,
        factory.factorizeBuffered(selectorFactory)
    );
    EasyMock.verify(selectorFactory);
  }

  @Test
  public void testGetIntermediateType()
  {
    Assertions.assertEquals(Bitmap32ExactCountBuildAggregatorFactory.TYPE, factory.getIntermediateType());
  }

  @Test
  public void testGetResultType()
  {
    Assertions.assertEquals(ColumnType.LONG, factory.getResultType());
  }

  @Test
  public void testEqualsAndHashCode()
  {
    Bitmap32ExactCountBuildAggregatorFactory factory1 = new Bitmap32ExactCountBuildAggregatorFactory(
        NAME,
        FIELD_NAME
    );
    Bitmap32ExactCountBuildAggregatorFactory factory2 = new Bitmap32ExactCountBuildAggregatorFactory(
        NAME,
        FIELD_NAME
    );
    Bitmap32ExactCountBuildAggregatorFactory factoryDiffName = new Bitmap32ExactCountBuildAggregatorFactory(
        NAME + "_diff",
        FIELD_NAME
    );
    Bitmap32ExactCountBuildAggregatorFactory factoryDiffFieldName = new Bitmap32ExactCountBuildAggregatorFactory(
        NAME,
        FIELD_NAME + "_diff"
    );

    Assertions.assertEquals(factory1, factory2);
    Assertions.assertEquals(factory1.hashCode(), factory2.hashCode());

    Assertions.assertNotEquals(factory1, factoryDiffName);
    Assertions.assertNotEquals(factory1.hashCode(), factoryDiffName.hashCode());

    Assertions.assertNotEquals(factory1, factoryDiffFieldName);
    Assertions.assertNotEquals(factory1.hashCode(), factoryDiffFieldName.hashCode());
  }

  @Test
  public void testToString()
  {
    String expected = "Bitmap32ExactCountBuildAggregatorFactory { name=" + NAME + ", fieldName=" + FIELD_NAME + " }";
    Assertions.assertEquals(expected, factory.toString());
  }

  /**
   * MSQ rollup ingestion, compaction and projection matching rename aggregators, and the default implementation of
   * withName throws.
   */
  @Test
  public void testWithName()
  {
    final Bitmap32ExactCountBuildAggregatorFactory original =
        new Bitmap32ExactCountBuildAggregatorFactory("original", "field");

    Assertions.assertEquals(
        new Bitmap32ExactCountBuildAggregatorFactory("renamed", "field"),
        original.withName("renamed")
    );
    Assertions.assertEquals(
        new Bitmap32ExactCountMergeAggregatorFactory("renamed", "renamed"),
        original.withName("renamed").getCombiningFactory()
    );
    // projection matching: this factory can be answered from the same aggregator stored under another name
    Assertions.assertEquals(
        new Bitmap32ExactCountMergeAggregatorFactory("original", "original"),
        original.substituteCombiningFactory(original.withName("stored"))
    );
  }

  @Test
  public void testCanVectorize()
  {
    Assertions.assertTrue(factory.canVectorize(EasyMock.createMock(ColumnSelectorFactory.class)));
  }

  @Test
  public void testFactorizeVectorWithNumericOrMissingColumn()
  {
    for (final ValueType type : new ValueType[]{ValueType.LONG, ValueType.FLOAT, ValueType.DOUBLE, null}) {
      final VectorColumnSelectorFactory selectorFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
      final ColumnCapabilities capabilities = EasyMock.createMock(ColumnCapabilities.class);
      EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(type == null ? null : capabilities);
      EasyMock.expect(capabilities.getType()).andReturn(type).anyTimes();
      EasyMock.expect(selectorFactory.makeValueSelector(FIELD_NAME))
              .andReturn(EasyMock.createMock(VectorValueSelector.class));
      EasyMock.replay(selectorFactory, capabilities);

      Assertions.assertInstanceOf(
          Bitmap32ExactCountBuildVectorAggregator.class,
          factory.factorizeVector(selectorFactory)
      );
      EasyMock.verify(selectorFactory);
    }
  }

  @Test
  public void testFactorizeVectorWithNonNumericColumnThrowsIAE()
  {
    for (final ValueType type : new ValueType[]{ValueType.STRING, ValueType.COMPLEX}) {
      final VectorColumnSelectorFactory selectorFactory = EasyMock.createMock(VectorColumnSelectorFactory.class);
      final ColumnCapabilities capabilities = EasyMock.createMock(ColumnCapabilities.class);
      EasyMock.expect(selectorFactory.getColumnCapabilities(FIELD_NAME)).andReturn(capabilities).anyTimes();
      EasyMock.expect(capabilities.getType()).andReturn(type).anyTimes();
      EasyMock.replay(selectorFactory, capabilities);

      Assertions.assertThrows(IAE.class, () -> factory.factorizeVector(selectorFactory));
    }
  }
}
