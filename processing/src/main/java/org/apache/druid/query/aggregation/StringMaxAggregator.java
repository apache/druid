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

import org.apache.druid.segment.BaseObjectColumnValueSelector;
import org.apache.druid.segment.DimensionHandlerUtils;

import javax.annotation.Nullable;

/**
 * Heap {@link Aggregator} that computes the lexicographical maximum of string values, ignoring nulls.
 */
public class StringMaxAggregator implements Aggregator
{
  private final BaseObjectColumnValueSelector<?> valueSelector;
  private final int maxStringBytes;

  @Nullable
  private String max;

  public StringMaxAggregator(
      final BaseObjectColumnValueSelector<?> valueSelector,
      final int maxStringBytes
  )
  {
    this.valueSelector = valueSelector;
    this.maxStringBytes = maxStringBytes;
    this.max = null;
  }

  @Override
  public void aggregate()
  {
    final String candidate = StringMinAggregator.readStringValue(valueSelector.getObject(), maxStringBytes);
    if (candidate != null && (max == null || candidate.compareTo(max) > 0)) {
      max = candidate;
    }
  }

  @Override
  @Nullable
  public Object get()
  {
    return max;
  }

  @Override
  public float getFloat()
  {
    throw new UnsupportedOperationException("StringMaxAggregator does not support getFloat()");
  }

  @Override
  public long getLong()
  {
    throw new UnsupportedOperationException("StringMaxAggregator does not support getLong()");
  }

  @Override
  public double getDouble()
  {
    throw new UnsupportedOperationException("StringMaxAggregator does not support getDouble()");
  }

  @Override
  public void close()
  {
    // no resources to clean up
  }

  @Nullable
  static String combineValues(@Nullable final Object lhs, @Nullable final Object rhs)
  {
    final String lhsStr = DimensionHandlerUtils.convertObjectToString(lhs);
    final String rhsStr = DimensionHandlerUtils.convertObjectToString(rhs);
    if (lhsStr == null) {
      return rhsStr;
    }
    if (rhsStr == null) {
      return lhsStr;
    }
    return lhsStr.compareTo(rhsStr) >= 0 ? lhsStr : rhsStr;
  }
}
