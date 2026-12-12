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

import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

public class Bitmap32ExactCountVectorAggregatorTest
{
  private static RoaringBitmap32Counter counterOf(final int... values)
  {
    final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
    for (final int value : values) {
      counter.add(value);
    }
    return counter;
  }

  private static VectorValueSelector longSelector(final long[] values, final boolean[] nulls)
  {
    final VectorValueSelector selector = EasyMock.createMock(VectorValueSelector.class);
    EasyMock.expect(selector.getLongVector()).andReturn(values).anyTimes();
    EasyMock.expect(selector.getNullVector()).andReturn(nulls).anyTimes();
    EasyMock.expect(selector.getMaxVectorSize()).andReturn(values.length).anyTimes();
    EasyMock.replay(selector);
    return selector;
  }

  private static VectorObjectSelector objectSelector(final Object[] values)
  {
    final VectorObjectSelector selector = EasyMock.createMock(VectorObjectSelector.class);
    EasyMock.expect(selector.getObjectVector()).andReturn(values).anyTimes();
    EasyMock.replay(selector);
    return selector;
  }

  @Test
  public void testBuildWithoutNullVector()
  {
    final Bitmap32ExactCountBuildVectorAggregator aggregator = new Bitmap32ExactCountBuildVectorAggregator(
        longSelector(new long[]{5, 6, 7}, null)
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 1, 3);

    Assertions.assertEquals(2, ((Bitmap32) aggregator.get(buf, 0)).getCardinality());
  }

  @Test
  public void testBuildRowsAndPositionsWithOffset()
  {
    final Bitmap32ExactCountBuildVectorAggregator aggregator = new Bitmap32ExactCountBuildVectorAggregator(
        longSelector(new long[]{10, 20, 30, 40}, new boolean[]{false, false, true, false})
    );
    final ByteBuffer buf = ByteBuffer.allocate(64);
    aggregator.init(buf, 8);
    aggregator.init(buf, 24);

    // rows 3, 2 (null), 0, 1 land in positions 8 + 0, 8 + 0, 8 + 16, 8 + 16
    aggregator.aggregate(buf, 4, new int[]{0, 0, 16, 16}, new int[]{3, 2, 0, 1}, 8);

    // only 40 reaches position 8, because row 2 is null
    Assertions.assertEquals(1, ((Bitmap32) aggregator.get(buf, 8)).getCardinality());
    Assertions.assertEquals(2, ((Bitmap32) aggregator.get(buf, 24)).getCardinality());
  }

  @Test
  public void testBuildRejectsValueOutside32Bit()
  {
    final Bitmap32ExactCountBuildVectorAggregator aggregator = new Bitmap32ExactCountBuildVectorAggregator(
        longSelector(new long[]{1L << 40}, null)
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    Assertions.assertThrows(IllegalArgumentException.class, () -> aggregator.aggregate(buf, 0, 0, 1));
  }

  @Test
  public void testMergeContiguousRangeSkipsNulls()
  {
    final Bitmap32ExactCountMergeVectorAggregator aggregator = new Bitmap32ExactCountMergeVectorAggregator(
        objectSelector(new Object[]{counterOf(1, 2), null, counterOf(2, 3), counterOf(100)})
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 0, 3);

    Assertions.assertEquals(3, ((Bitmap32) aggregator.get(buf, 0)).getCardinality());
  }

  @Test
  public void testMergeRowsAndPositionsWithOffset()
  {
    final Bitmap32ExactCountMergeVectorAggregator aggregator = new Bitmap32ExactCountMergeVectorAggregator(
        objectSelector(new Object[]{counterOf(1), counterOf(2), null, counterOf(5, 6, 7)})
    );
    final ByteBuffer buf = ByteBuffer.allocate(64);
    aggregator.init(buf, 8);
    aggregator.init(buf, 24);

    // rows 3, 2 (null), 0 land in positions 8 + 0, 8 + 0, 8 + 16
    aggregator.aggregate(buf, 3, new int[]{0, 0, 16}, new int[]{3, 2, 0}, 8);

    Assertions.assertEquals(3, ((Bitmap32) aggregator.get(buf, 8)).getCardinality());
    Assertions.assertEquals(1, ((Bitmap32) aggregator.get(buf, 24)).getCardinality());
  }
}
