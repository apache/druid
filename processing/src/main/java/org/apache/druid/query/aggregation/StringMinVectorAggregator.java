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

import org.apache.druid.segment.vector.VectorObjectSelector;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * {@link VectorAggregator} for {@link StringMinAggregatorFactory} backed by a {@link VectorObjectSelector}.
 */
public class StringMinVectorAggregator implements VectorAggregator
{
  private final VectorObjectSelector objectSelector;
  private final int maxStringBytes;

  public StringMinVectorAggregator(
      final VectorObjectSelector objectSelector,
      final int maxStringBytes
  )
  {
    this.objectSelector = objectSelector;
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
    final Object[] vector = objectSelector.getObjectVector();
    String currentMin = StringMinBufferAggregator.readString(buf, position);
    boolean updated = false;

    for (int i = startRow; i < endRow; i++) {
      final String candidate = StringMinAggregator.readStringValue(vector[i], maxStringBytes);
      if (candidate != null && (currentMin == null || candidate.compareTo(currentMin) < 0)) {
        currentMin = candidate;
        updated = true;
      }
    }

    if (updated) {
      StringMinBufferAggregator.writeString(buf, position, currentMin, maxStringBytes);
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
    final Object[] vector = objectSelector.getObjectVector();
    for (int i = 0; i < numRows; i++) {
      final int row = rows == null ? i : rows[i];
      final String candidate = StringMinAggregator.readStringValue(vector[row], maxStringBytes);
      if (candidate == null) {
        continue;
      }

      final int position = positions[i] + positionOffset;
      final String currentMin = StringMinBufferAggregator.readString(buf, position);
      if (currentMin == null || candidate.compareTo(currentMin) < 0) {
        StringMinBufferAggregator.writeString(buf, position, candidate, maxStringBytes);
      }
    }
  }

  @Nullable
  @Override
  public Object get(final ByteBuffer buf, final int position)
  {
    return StringMinBufferAggregator.readString(buf, position);
  }

  @Override
  public void close()
  {
    // no resources to clean up
  }
}
