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

package org.apache.druid.query.aggregation.exact.count.bitmap64;

import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.Row;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.AggregatorUtil;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.TestObjectColumnSelector;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

public class Bitmap64ExactCountMergeAggregatorFactoryTest extends InitializedNullHandlingTest
{
  private static final String NAME = "exactCountMergeTestName";
  private static final String FIELD_NAME = "exactCountMergeTestFieldName";

  private Bitmap64ExactCountMergeAggregatorFactory factory;

  @BeforeEach
  public void setUp()
  {
    factory = new Bitmap64ExactCountMergeAggregatorFactory(NAME, FIELD_NAME);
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
    Assertions.assertEquals(AggregatorUtil.BITMAP64_EXACT_COUNT_MERGE_CACHE_TYPE_ID, factory.getCacheTypeId());
  }

  @Test
  public void testFactorize()
  {
    ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.makeColumnValueSelector(FIELD_NAME))
            .andReturn(new TestObjectColumnSelector<Bitmap64>(null)); // Return a dummy selector
    EasyMock.replay(selectorFactory);

    Assertions.assertInstanceOf(Bitmap64ExactCountMergeAggregator.class, factory.factorize(selectorFactory));
    EasyMock.verify(selectorFactory);
  }

  @Test
  public void testFactorizeBuffered()
  {
    ColumnSelectorFactory selectorFactory = EasyMock.createMock(ColumnSelectorFactory.class);
    EasyMock.expect(selectorFactory.makeColumnValueSelector(FIELD_NAME))
            .andReturn(new TestObjectColumnSelector<Bitmap64>(null)); // Return a dummy selector
    EasyMock.replay(selectorFactory);

    Assertions.assertInstanceOf(
        Bitmap64ExactCountMergeBufferAggregator.class,
        factory.factorizeBuffered(selectorFactory)
    );
    EasyMock.verify(selectorFactory);
  }

  @Test
  public void testGetIntermediateType()
  {
    Assertions.assertEquals(Bitmap64ExactCountMergeAggregatorFactory.TYPE, factory.getIntermediateType());
  }

  @Test
  public void testGetResultType()
  {
    Assertions.assertEquals(ColumnType.LONG, factory.getResultType());
  }

  @Test
  public void testEqualsAndHashCode()
  {
    Bitmap64ExactCountMergeAggregatorFactory factory1 = new Bitmap64ExactCountMergeAggregatorFactory(
        NAME,
        FIELD_NAME
    );
    Bitmap64ExactCountMergeAggregatorFactory factory2 = new Bitmap64ExactCountMergeAggregatorFactory(
        NAME,
        FIELD_NAME
    );
    Bitmap64ExactCountMergeAggregatorFactory factoryDiffName = new Bitmap64ExactCountMergeAggregatorFactory(
        NAME + "_diff",
        FIELD_NAME
    );
    Bitmap64ExactCountMergeAggregatorFactory factoryDiffFieldName = new Bitmap64ExactCountMergeAggregatorFactory(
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
    String expected = "Bitmap64ExactCountMergeAggregatorFactory { name="
                      + NAME
                      + ", fieldName="
                      + FIELD_NAME
                      + " }";
    Assertions.assertEquals(expected, factory.toString());
  }

  /**
   * MSQ rollup ingestion, compaction and projection matching rename aggregators, and the default implementation of
   * withName throws.
   */
  @Test
  public void testWithName()
  {
    final Bitmap64ExactCountMergeAggregatorFactory original =
        new Bitmap64ExactCountMergeAggregatorFactory("original", "field");

    Assertions.assertEquals(
        new Bitmap64ExactCountMergeAggregatorFactory("renamed", "field"),
        original.withName("renamed")
    );
    Assertions.assertEquals(
        new Bitmap64ExactCountMergeAggregatorFactory("renamed", "renamed"),
        original.withName("renamed").getCombiningFactory()
    );
    // projection matching: this factory can be answered from the same aggregator stored under another name
    Assertions.assertEquals(
        new Bitmap64ExactCountMergeAggregatorFactory("original", "original"),
        original.substituteCombiningFactory(original.withName("stored"))
    );
  }

  @Test
  public void testFilteredIngestion() throws Exception
  {
    Bitmap64ExactCountModule.registerSerde();
    // Serialized bitmap holding 4 distinct values.
    final String validBitmap = "AAAAAAIAAAAAOjAAAAEAAAAAAAIAEAAAAAEAAgADAAAAAAE6MAAAAQAAAAUqAAAQAAAAAPI=";
    final AggregatorFactory filteredByDim = new FilteredAggregatorFactory(
        new Bitmap64ExactCountMergeAggregatorFactory("m_dim", "bitmap"),
        new SelectorDimFilter("dim", "a", null),
        "m_dim"
    );
    final AggregatorFactory filteredBySameCol = new FilteredAggregatorFactory(
        new Bitmap64ExactCountMergeAggregatorFactory("m_same", "bitmap"),
        new NotDimFilter(new SelectorDimFilter("bitmap", "not-a-bitmap", null)),
        "m_same"
    );

    try (
        IncrementalIndex index = new OnheapIncrementalIndex.Builder()
            .setIndexSchema(
                new IncrementalIndexSchema.Builder()
                    .withDimensionsSpec(DimensionsSpec.EMPTY)
                    .withMetrics(filteredByDim, filteredBySameCol)
                    .withRollup(true)
                    .build()
            )
            .setMaxRowCount(10)
            .build()
    ) {
      index.add(new MapBasedInputRow(0L, List.of(), ImmutableMap.of("dim", "a", "bitmap", validBitmap)));
      index.add(new MapBasedInputRow(0L, List.of(), ImmutableMap.of("dim", "b", "bitmap", "not-a-bitmap")));

      final Row row = index.iterator().next();
      Assertions.assertEquals(4L, filteredByDim.finalizeComputation(row.getRaw("m_dim")));
      Assertions.assertEquals(4L, filteredBySameCol.finalizeComputation(row.getRaw("m_same")));
    }
  }
}
