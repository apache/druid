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

import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * {@link VectorAggregator} for {@link StringMinAggregatorFactory} backed by a dictionary-encoded
 * {@link SingleValueDimensionVectorSelector} where dictionary lookups are valid across batches.
 */
public class SingleStringMinDimensionVectorAggregator implements VectorAggregator
{
  private final SingleValueDimensionVectorSelector singleValueSelector;
  private final int maxStringBytes;

  public SingleStringMinDimensionVectorAggregator(
      final SingleValueDimensionVectorSelector singleValueSelector,
      final int maxStringBytes
  )
  {
    this.singleValueSelector = singleValueSelector;
    this.maxStringBytes = maxStringBytes;
  }

  @Override
  public void init(final ByteBuffer buf, final int position)
  {
    buf.putInt(position, StringMinBufferAggregator.NULL_FLAG);
  }

  @Override
  public void aggregate(final ByteBuffer buf, final int position, final int startRow, final int endRow)
  {
    final int[] vector = singleValueSelector.getRowVector();
    final int initialId = buf.getInt(position);
    int minId = initialId;
    String minStr = initialId == StringMinBufferAggregator.NULL_FLAG
                    ? null
                    : StringMinAggregator.chopIfNeeded(singleValueSelector.lookupName(initialId), maxStringBytes);

    for (int i = startRow; i < endRow; i++) {
      final int id = vector[i];
      if (id == minId) {
        continue;
      }
      final String candidate = StringMinAggregator.chopIfNeeded(singleValueSelector.lookupName(id), maxStringBytes);
      if (candidate != null && (minStr == null || candidate.compareTo(minStr) < 0)) {
        minId = id;
        minStr = candidate;
      }
    }

    if (minId != initialId) {
      buf.putInt(position, minId);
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
    final int[] vector = singleValueSelector.getRowVector();
    for (int i = 0; i < numRows; i++) {
      final int row = rows == null ? i : rows[i];
      final int id = vector[row];
      final int position = positions[i] + positionOffset;
      final int currentId = buf.getInt(position);
      if (id == currentId) {
        continue;
      }
      final String candidate = StringMinAggregator.chopIfNeeded(singleValueSelector.lookupName(id), maxStringBytes);
      if (candidate == null) {
        continue;
      }
      if (currentId == StringMinBufferAggregator.NULL_FLAG) {
        buf.putInt(position, id);
      } else {
        final String currentStr = StringMinAggregator.chopIfNeeded(
            singleValueSelector.lookupName(currentId),
            maxStringBytes
        );
        if (currentStr == null || candidate.compareTo(currentStr) < 0) {
          buf.putInt(position, id);
        }
      }
    }
  }

  @Nullable
  @Override
  public Object get(final ByteBuffer buf, final int position)
  {
    final int id = buf.getInt(position);
    if (id == StringMinBufferAggregator.NULL_FLAG) {
      return null;
    }
    return StringMinAggregator.chopIfNeeded(singleValueSelector.lookupName(id), maxStringBytes);
  }

  @Override
  public void close()
  {
    // no resources to clean up
  }
}
