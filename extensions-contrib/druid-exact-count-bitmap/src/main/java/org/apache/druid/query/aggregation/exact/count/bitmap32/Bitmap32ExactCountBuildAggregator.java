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

import org.apache.druid.query.aggregation.Aggregator;
import org.apache.druid.segment.BaseLongColumnValueSelector;

import javax.annotation.Nullable;

public class Bitmap32ExactCountBuildAggregator implements Aggregator
{
  private final BaseLongColumnValueSelector selector;
  private Bitmap32 bitmap;

  public Bitmap32ExactCountBuildAggregator(BaseLongColumnValueSelector selector)
  {
    this.selector = selector;
    this.bitmap = new RoaringBitmap32Counter();
  }

  @Override
  public void aggregate()
  {
    if (!selector.isNull()) {
      bitmap.add(RoaringBitmap32Counter.toInt(selector.getLong()));
    }
  }

  @Nullable
  @Override
  public Object get()
  {
    return bitmap;
  }

  @Override
  public float getFloat()
  {
    throw new UnsupportedOperationException("Not implemented");
  }

  @Override
  public long getLong()
  {
    throw new UnsupportedOperationException("Not implemented");
  }

  @Override
  public void close()
  {
    bitmap = null;
  }
}
