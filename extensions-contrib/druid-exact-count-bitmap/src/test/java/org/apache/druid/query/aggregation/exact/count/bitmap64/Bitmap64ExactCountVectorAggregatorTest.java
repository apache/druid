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

import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

public class Bitmap64ExactCountVectorAggregatorTest
{
  private static RoaringBitmap64Counter counterOf(final long... values)
  {
    final RoaringBitmap64Counter counter = new RoaringBitmap64Counter();
    for (final long value : values) {
      counter.add(value);
    }
    return counter;
  }

  private static VectorValueSelector longSelector(final long[] values, final boolean[] nulls)
  {
    final VectorValueSelector selector = EasyMock.createMock(VectorValueSelector.class);
    EasyMock.expect(selector.getLongVector()).andReturn(values).anyTimes();
    EasyMock.expect(selector.getNullVector()).andReturn(nulls).anyTimes();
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
  public void testBuildContiguousRangeSkipsNulls()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{1, 2, 2, 0, 99}, new boolean[]{false, false, false, false, true})
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 0, 5);

    // 99 is null and ignored, 0 is a real value and counted
    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
    aggregator.close();
  }

  @Test
  public void testBuildWithoutNullVector()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{5, 6, 7}, null)
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 1, 3);

    Assertions.assertEquals(2, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
  }

  @Test
  public void testBuildRowsAndPositionsWithOffset()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{10, 20, 30, 40}, new boolean[]{false, false, true, false})
    );
    final ByteBuffer buf = ByteBuffer.allocate(64);
    aggregator.init(buf, 8);
    aggregator.init(buf, 24);

    // rows 3, 2 (null), 0, 1 land in positions 8 + 0, 8 + 0, 8 + 16, 8 + 16
    aggregator.aggregate(buf, 4, new int[]{0, 0, 16, 16}, new int[]{3, 2, 0, 1}, 8);

    // only 40 reaches position 8, because row 2 is null
    Assertions.assertEquals(1, ((Bitmap64) aggregator.get(buf, 8)).getCardinality());
    Assertions.assertEquals(2, ((Bitmap64) aggregator.get(buf, 24)).getCardinality());
  }

  @Test
  public void testBuildRelocateKeepsState()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{1, 2, 3}, null)
    );
    final ByteBuffer oldBuf = ByteBuffer.allocate(16);
    final ByteBuffer newBuf = ByteBuffer.allocate(16);
    aggregator.init(oldBuf, 0);
    aggregator.aggregate(oldBuf, 0, 0, 3);
    aggregator.relocate(0, 4, oldBuf, newBuf);

    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(newBuf, 4)).getCardinality());
    // the old position no longer has state, and a new group at the old position starts empty
    aggregator.init(oldBuf, 0);
    Assertions.assertEquals(0, ((Bitmap64) aggregator.get(oldBuf, 0)).getCardinality());
    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(newBuf, 4)).getCardinality());
  }

  @Test
  public void testBuildAcceptsValuesOutside32Bit()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{1L << 40, -1L, Long.MAX_VALUE, 1L << 40}, null)
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 0, 4);

    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
  }

  @Test
  public void testMergeContiguousRangeSkipsNulls()
  {
    final Bitmap64ExactCountMergeVectorAggregator aggregator = new Bitmap64ExactCountMergeVectorAggregator(
        objectSelector(new Object[]{counterOf(1, 2), null, counterOf(2, 3), counterOf(100)})
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 0, 3);

    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
  }

  @Test
  public void testMergeRowsAndPositions()
  {
    final Bitmap64ExactCountMergeVectorAggregator aggregator = new Bitmap64ExactCountMergeVectorAggregator(
        objectSelector(new Object[]{counterOf(1), counterOf(2), null, counterOf(2, 3)})
    );
    final ByteBuffer buf = ByteBuffer.allocate(64);
    aggregator.init(buf, 0);
    aggregator.init(buf, 16);

    aggregator.aggregate(buf, 4, new int[]{0, 16, 0, 16}, null, 0);
    Assertions.assertEquals(1, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
    Assertions.assertEquals(2, ((Bitmap64) aggregator.get(buf, 16)).getCardinality());

    aggregator.aggregate(buf, 2, new int[]{0, 0}, new int[]{3, 1}, 0);
    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
  }

  @Test
  public void testMergeRelocateKeepsState()
  {
    final Bitmap64ExactCountMergeVectorAggregator aggregator = new Bitmap64ExactCountMergeVectorAggregator(
        objectSelector(new Object[]{counterOf(1, 2, 3)})
    );
    final ByteBuffer oldBuf = ByteBuffer.allocate(16);
    final ByteBuffer newBuf = ByteBuffer.allocate(16);
    aggregator.init(oldBuf, 0);
    aggregator.aggregate(oldBuf, 0, 0, 1);
    aggregator.relocate(0, 8, oldBuf, newBuf);

    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(newBuf, 8)).getCardinality());
  }

  /**
   * No vector grouper relocates within one buffer today: a growing hash table moves groups into a new buffer object.
   * This guards the state against such a move anyway, since the {@code relocate} contract allows it.
   * The moved group keeps its state, and a group that was not moved keeps its own.
   */
  @Test
  public void testRelocateWithinSameBuffer()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{1, 2, 3}, null)
    );
    final ByteBuffer buf = ByteBuffer.allocate(64);
    aggregator.init(buf, 0);
    aggregator.init(buf, 16);
    aggregator.aggregate(buf, 0, 0, 3);
    aggregator.aggregate(buf, 16, 0, 1);

    aggregator.relocate(0, 32, buf, buf);
    Assertions.assertEquals(3, ((Bitmap64) aggregator.get(buf, 32)).getCardinality());
    Assertions.assertEquals(1, ((Bitmap64) aggregator.get(buf, 16)).getCardinality());

    // relocating a group onto its own position keeps it
    aggregator.relocate(16, 16, buf, buf);
    Assertions.assertEquals(1, ((Bitmap64) aggregator.get(buf, 16)).getCardinality());
  }

  @Test
  public void testCloseDropsState()
  {
    final Bitmap64ExactCountMergeVectorAggregator aggregator = new Bitmap64ExactCountMergeVectorAggregator(
        objectSelector(new Object[]{counterOf(1)})
    );
    final ByteBuffer buf = ByteBuffer.allocate(16);
    aggregator.init(buf, 0);
    aggregator.aggregate(buf, 0, 0, 1);
    final Bitmap64 beforeClose = (Bitmap64) aggregator.get(buf, 0);
    aggregator.close();

    // a group initialized at the same position after close starts empty, and the cached lookup does not leak the old one
    aggregator.init(buf, 0);
    final Bitmap64 afterClose = (Bitmap64) aggregator.get(buf, 0);
    Assertions.assertNotSame(beforeClose, afterClose);
    Assertions.assertEquals(0, afterClose.getCardinality());
  }

  /**
   * The engines always call {@code init} before using a position, so this fakes a caller that does not.
   * Like the non vectorized build aggregator, an unknown position gets an empty counter instead of failing.
   */
  @Test
  public void testUninitializedPositionGetsEmptyCounter()
  {
    final Bitmap64ExactCountBuildVectorAggregator aggregator = new Bitmap64ExactCountBuildVectorAggregator(
        longSelector(new long[]{1, 2}, null)
    );
    final ByteBuffer buf = ByteBuffer.allocate(64);
    final ByteBuffer otherBuf = ByteBuffer.allocate(64);

    Assertions.assertEquals(0, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
    aggregator.aggregate(buf, 8, 0, 2);
    Assertions.assertEquals(2, ((Bitmap64) aggregator.get(buf, 8)).getCardinality());

    aggregator.relocate(16, 0, otherBuf, buf);
    Assertions.assertEquals(0, ((Bitmap64) aggregator.get(buf, 0)).getCardinality());
  }
}
