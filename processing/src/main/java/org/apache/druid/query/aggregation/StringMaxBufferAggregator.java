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

import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.BaseObjectColumnValueSelector;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * {@link BufferAggregator} that computes the lexicographical maximum of string values in a {@link ByteBuffer},
 * ignoring nulls.
 */
public class StringMaxBufferAggregator implements BufferAggregator
{
  private final BaseObjectColumnValueSelector<?> valueSelector;
  private final int maxStringBytes;

  public StringMaxBufferAggregator(
      final BaseObjectColumnValueSelector<?> valueSelector,
      final int maxStringBytes
  )
  {
    this.valueSelector = valueSelector;
    this.maxStringBytes = maxStringBytes;
  }

  @Override
  public void init(final ByteBuffer buf, final int position)
  {
    buf.putInt(position, StringMinBufferAggregator.NULL_FLAG);
  }

  @Override
  public void aggregate(final ByteBuffer buf, final int position)
  {
    final String candidate = StringMinAggregator.readStringValue(valueSelector.getObject(), maxStringBytes);
    if (candidate == null) {
      return;
    }

    final String currentMax = StringMinBufferAggregator.readString(buf, position);
    if (currentMax == null || candidate.compareTo(currentMax) > 0) {
      StringMinBufferAggregator.writeString(buf, position, candidate, maxStringBytes);
    }
  }

  @Override
  @Nullable
  public Object get(final ByteBuffer buf, final int position)
  {
    return StringMinBufferAggregator.readString(buf, position);
  }

  @Override
  public float getFloat(final ByteBuffer buf, final int position)
  {
    throw new UnsupportedOperationException("StringMaxBufferAggregator does not support getFloat()");
  }

  @Override
  public long getLong(final ByteBuffer buf, final int position)
  {
    throw new UnsupportedOperationException("StringMaxBufferAggregator does not support getLong()");
  }

  @Override
  public double getDouble(final ByteBuffer buf, final int position)
  {
    throw new UnsupportedOperationException("StringMaxBufferAggregator does not support getDouble()");
  }

  @Override
  public void close()
  {
    // no resources to clean up
  }

  @Override
  public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
  {
    inspector.visit("valueSelector", valueSelector);
  }
}
