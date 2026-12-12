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

package org.apache.druid.segment.transform;

import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputSourceReader;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.parsers.CloseableIterator;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class TransformingInputSourceReader implements InputSourceReader
{
  private final InputSourceReader delegate;
  private final BaseTransformer transformer;

  TransformingInputSourceReader(InputSourceReader delegate, BaseTransformer transformer)
  {
    this.delegate = delegate;
    this.transformer = transformer;
  }

  @Override
  public CloseableIterator<InputRow> read(InputStats inputStats) throws IOException
  {
    if (transformer.hasMultiRowTransform()) {
      return delegate.read(inputStats).flatMap(row -> {
        final List<InputRow> rows = transformer.transformToList(row);
        // One null row so the ingestion filter counts a fully dropped record as thrown away.
        final List<InputRow> emitted = rows.isEmpty() ? Collections.singletonList(null) : rows;
        return CloseableIterators.withEmptyBaggage(emitted.iterator());
      });
    }
    return delegate.read(inputStats).map(transformer::transform);
  }

  @Override
  public CloseableIterator<InputRowListPlusRawValues> sample() throws IOException
  {
    return delegate.sample().map(transformer::transform);
  }
}
