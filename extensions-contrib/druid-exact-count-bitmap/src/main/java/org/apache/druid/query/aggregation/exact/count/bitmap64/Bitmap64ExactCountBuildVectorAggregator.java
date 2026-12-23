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

import org.apache.druid.query.aggregation.VectorAggregator;
import org.apache.druid.query.aggregation.exact.count.ExactCountVectorState;
import org.apache.druid.segment.vector.VectorValueSelector;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * Vectorized counterpart of {@link Bitmap64ExactCountBuildBufferAggregator}.
 * It adds the values of a numeric column, read as longs, to a per-group bitmap.
 * Null values are ignored.
 */
public class Bitmap64ExactCountBuildVectorAggregator implements VectorAggregator
{
  private final VectorValueSelector selector;
  private final ExactCountVectorState<Bitmap64> state = new ExactCountVectorState<>(RoaringBitmap64Counter::new);

  public Bitmap64ExactCountBuildVectorAggregator(final VectorValueSelector selector)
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
    final long[] vector = selector.getLongVector();
    final boolean[] nulls = selector.getNullVector();
    final Bitmap64 counter = state.get(buf, position);

    if (nulls == null) {
      for (int i = startRow; i < endRow; i++) {
        counter.add(vector[i]);
      }
    } else {
      for (int i = startRow; i < endRow; i++) {
        if (!nulls[i]) {
          counter.add(vector[i]);
        }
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
    final long[] vector = selector.getLongVector();
    final boolean[] nulls = selector.getNullVector();

    if (nulls == null) {
      for (int i = 0; i < numRows; i++) {
        final int row = rows != null ? rows[i] : i;
        state.get(buf, positions[i] + positionOffset).add(vector[row]);
      }
    } else {
      for (int i = 0; i < numRows; i++) {
        final int row = rows != null ? rows[i] : i;
        if (!nulls[row]) {
          state.get(buf, positions[i] + positionOffset).add(vector[row]);
        }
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
