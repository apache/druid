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

package org.apache.druid.query.aggregation.histogram;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.google.common.collect.Sets;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.post.PostAggregatorIds;
import org.apache.druid.query.cache.CacheKeyBuilder;
import org.apache.druid.segment.ColumnInspector;
import org.apache.druid.segment.column.ColumnType;

import javax.annotation.Nullable;
import java.util.Comparator;
import java.util.Map;
import java.util.Set;

/**
 * Returns the per-bucket counts of a {@link FixedBucketsHistogram} as an array of longs, ordered from the lowest
 * bucket to the highest. Outlier and missing value counts are not included.
 */
@JsonTypeName(FixedBucketsHistogramCountsPostAggregator.TYPE_NAME)
public class FixedBucketsHistogramCountsPostAggregator extends ApproximateHistogramPostAggregator
{
  public static final String TYPE_NAME = "fixedBucketsHistogramCounts";

  @JsonCreator
  public FixedBucketsHistogramCountsPostAggregator(
      @JsonProperty("name") String name,
      @JsonProperty("fieldName") String fieldName
  )
  {
    super(name, fieldName);
  }

  @Override
  public Comparator getComparator()
  {
    return ColumnType.LONG_ARRAY.getNullableStrategy();
  }

  @Override
  public Set<String> getDependentFields()
  {
    return Sets.newHashSet(fieldName);
  }

  @Nullable
  @Override
  public Object compute(Map<String, Object> values)
  {
    final Object value = values.get(fieldName);
    if (value == null) {
      return null;
    }
    if (!(value instanceof FixedBucketsHistogram)) {
      throw new IAE(
          "Field[%s] must be a fixed buckets histogram, but was of type[%s]",
          fieldName,
          value.getClass().getName()
      );
    }

    final FixedBucketsHistogram fbh = (FixedBucketsHistogram) value;
    final Object[] counts = new Object[fbh.getNumBuckets()];

    fbh.getReadWriteLock().readLock().lock();
    try {
      final long[] histogram = fbh.getHistogram();
      for (int i = 0; i < counts.length; i++) {
        counts[i] = histogram[i];
      }
    }
    finally {
      fbh.getReadWriteLock().readLock().unlock();
    }

    return counts;
  }

  @Override
  public ColumnType getType(ColumnInspector signature)
  {
    return ColumnType.LONG_ARRAY;
  }

  @Override
  public PostAggregator decorate(Map<String, AggregatorFactory> aggregators)
  {
    return this;
  }

  @Override
  public String toString()
  {
    return "FixedBucketsHistogramCountsPostAggregator{" +
           "fieldName='" + fieldName + '\'' +
           '}';
  }

  @Override
  public byte[] getCacheKey()
  {
    return new CacheKeyBuilder(PostAggregatorIds.HISTOGRAM_FIXED_BUCKETS_COUNTS)
        .appendString(fieldName)
        .build();
  }
}
