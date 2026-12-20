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

import org.apache.druid.query.aggregation.VectorAggregator;
import org.apache.druid.query.aggregation.exact.count.ExactCountVectorState;
import org.apache.druid.segment.vector.VectorObjectSelector;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * Vectorized counterpart of {@link Bitmap32ExactCountMergeBufferAggregator}.
 * It folds the bitmaps of a complex column into a per-group bitmap.
 * Null values are ignored.
 */
public class Bitmap32ExactCountMergeVectorAggregator implements VectorAggregator
{
  private final VectorObjectSelector selector;
  private final ExactCountVectorState<Bitmap32> state = new ExactCountVectorState<>(RoaringBitmap32Counter::new);

  public Bitmap32ExactCountMergeVectorAggregator(final VectorObjectSelector selector)
  {
    this.selector = selector;
  }

  @Override
  public void init(final ByteBuffer buf, final int position)
  {
    state.init(buf, position);
  }

  @Override
  public void aggregate(final ByteBuffer buf, final int position, final int startRow, final int endRow)
  {
    final Object[] vector = selector.getObjectVector();
    final Bitmap32 counter = state.get(buf, position);

    for (int i = startRow; i < endRow; i++) {
      if (vector[i] != null) {
        counter.fold((RoaringBitmap32Counter) vector[i]);
      }
    }
  }

  @Override
  public void aggregate(
      final ByteBuffer buf,
      final int numRows,
      final int[] positions,
      @Nullable final int[] rows,
      final int positionOffset
  )
  {
    final Object[] vector = selector.getObjectVector();

    for (int i = 0; i < numRows; i++) {
      final Object value = vector[rows != null ? rows[i] : i];
      if (value != null) {
        state.get(buf, positions[i] + positionOffset).fold((RoaringBitmap32Counter) value);
      }
    }
  }

  @Override
  public Object get(final ByteBuffer buf, final int position)
  {
    return state.get(buf, position);
  }

  @Override
  public void relocate(
      final int oldPosition,
      final int newPosition,
      final ByteBuffer oldBuffer,
      final ByteBuffer newBuffer
  )
  {
    state.relocate(oldPosition, newPosition, oldBuffer, newBuffer);
  }

  @Override
  public void close()
  {
    state.close();
  }
}
