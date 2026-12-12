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

import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.parsers.CloseableIterator;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class TransformingInputEntityReader implements InputEntityReader
{
  private final InputEntityReader delegate;
  private final BaseTransformer transformer;
  private final boolean applyFilter;

  public TransformingInputEntityReader(final InputEntityReader delegate, final BaseTransformer transformer)
  {
    this(delegate, transformer, true);
  }

  public static TransformingInputEntityReader withoutFilter(
      final InputEntityReader delegate,
      final BaseTransformer transformer
  )
  {
    return new TransformingInputEntityReader(delegate, transformer, false);
  }

  private TransformingInputEntityReader(
      final InputEntityReader delegate,
      final BaseTransformer transformer,
      final boolean applyFilter
  )
  {
    this.delegate = delegate;
    this.transformer = transformer;
    this.applyFilter = applyFilter;
  }

  @Override
  public CloseableIterator<InputRow> read() throws IOException
  {
    if (transformer.hasMultiRowTransform()) {
      return delegate.read().flatMap(row -> {
        final List<InputRow> rows = transformer.transformToList(row);
        // One null row so the ingestion filter counts a fully dropped record as thrown away.
        final List<InputRow> emitted = rows.isEmpty() ? Collections.singletonList(null) : rows;
        return CloseableIterators.withEmptyBaggage(emitted.iterator());
      });
    }
    if (applyFilter) {
      return delegate.read().map(transformer::transform);
    } else {
      return delegate.read().map(transformer::transformWithoutFilter);
    }
  }


  @Override
  public CloseableIterator<InputRowListPlusRawValues> sample() throws IOException
  {
    return delegate.sample().map(transformer::transform);
  }
}
