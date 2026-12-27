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

import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.BaseObjectColumnValueSelector;
import org.apache.druid.segment.DimensionHandlerUtils;

import javax.annotation.Nullable;
import java.util.List;

/**
 * Heap {@link Aggregator} that computes the lexicographical minimum of string values, ignoring nulls.
 */
public class StringMinAggregator implements Aggregator
{
  private final BaseObjectColumnValueSelector<?> valueSelector;
  private final int maxStringBytes;

  @Nullable
  private String min;

  public StringMinAggregator(
      final BaseObjectColumnValueSelector<?> valueSelector,
      final int maxStringBytes
  )
  {
    this.valueSelector = valueSelector;
    this.maxStringBytes = maxStringBytes;
    this.min = null;
  }

  @Override
  public void aggregate()
  {
    final String candidate = readStringValue(valueSelector.getObject(), maxStringBytes);
    if (candidate != null && (min == null || candidate.compareTo(min) < 0)) {
      min = candidate;
    }
  }

  @Override
  @Nullable
  public Object get()
  {
    return min;
  }

  @Override
  public float getFloat()
  {
    throw new UnsupportedOperationException("StringMinAggregator does not support getFloat()");
  }

  @Override
  public long getLong()
  {
    throw new UnsupportedOperationException("StringMinAggregator does not support getLong()");
  }

  @Override
  public double getDouble()
  {
    throw new UnsupportedOperationException("StringMinAggregator does not support getDouble()");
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
    return lhsStr.compareTo(rhsStr) <= 0 ? lhsStr : rhsStr;
  }

  @Nullable
  static String readStringValue(@Nullable final Object object, final int maxStringBytes)
  {
    if (object == null) {
      return null;
    }
    final String str;
    if (object instanceof List<?> objectList) {
      if (objectList.isEmpty()) {
        return null;
      } else if (objectList.size() == 1) {
        str = DimensionHandlerUtils.convertObjectToString(objectList.getFirst());
      } else {
        str = DimensionHandlerUtils.convertObjectToString(objectList);
      }
    } else {
      str = DimensionHandlerUtils.convertObjectToString(object);
    }
    return chopIfNeeded(str, maxStringBytes);
  }

  @Nullable
  static String chopIfNeeded(@Nullable final String str, final int maxStringBytes)
  {
    if (str == null) {
      return null;
    }
    // Each UTF-16 char encodes to at most 3 UTF-8 bytes (4 for surrogate pairs, which are 2 chars).
    if ((long) str.length() * 3L <= maxStringBytes) {
      return str;
    }
    return StringUtils.chop(str, maxStringBytes);
  }
}
