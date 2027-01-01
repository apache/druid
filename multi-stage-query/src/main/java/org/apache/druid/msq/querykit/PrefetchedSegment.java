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

package org.apache.druid.msq.querykit;

import org.apache.druid.segment.CursorPrefetch;
import org.apache.druid.segment.ReferenceCountedSegmentProvider;
import org.apache.druid.segment.Segment;
import org.apache.druid.utils.CloseableUtils;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A {@link ReferenceCountedSegmentProvider.LeafReference} along with a {@link CursorPrefetch} started for it by a
 * {@link SegmentPrefetcher}. Closing it closes the prefetch, which releases what the prefetch pinned (or cancels it,
 * if it is not done), and then the segment, so a processor that closes the segment it was handed releases everything
 * in one go.
 */
final class PrefetchedSegment extends ReferenceCountedSegmentProvider.BaseLeafReference
{
  private final CursorPrefetch prefetch;
  private final AtomicBoolean closed = new AtomicBoolean(false);

  PrefetchedSegment(final Segment segment, final CursorPrefetch prefetch)
  {
    super(segment);
    this.prefetch = prefetch;
  }

  Segment getSegment()
  {
    return baseSegment;
  }

  CursorPrefetch getPrefetch()
  {
    return prefetch;
  }

  @Nullable
  @Override
  public <T> T as(@Nonnull final Class<T> clazz)
  {
    return baseSegment.as(clazz);
  }

  @Override
  public void close() throws IOException
  {
    if (closed.compareAndSet(false, true)) {
      // close the prefetch first, as it pins parts of the segment
      CloseableUtils.closeAll(prefetch, baseSegment);
    }
  }
}
