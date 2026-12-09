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

import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.segment.CursorPrefetch;
import org.apache.druid.segment.Segment;

import javax.annotation.Nullable;

/**
 * Starts loading the parts of a partially loaded segment that its processor will read, so they are resident by the
 * time the segment is processed. {@link ReadableInputQueue} consults it once for each segment it has loaded ahead of
 * being needed (see {@link ReadableInputQueue#start(SegmentPrefetcher)}), hands the segment out once the returned
 * {@link CursorPrefetch} is done, and folds the prefetch into the segment, so that closing the segment closes it.
 * Processors need not know about any of this: a segment whose prefetch failed is processed like any other, loading
 * what it reads on demand. A segment that is acquired on demand, because a processor is waiting for it, is never
 * prefetched.
 * <p>
 * Consulted lazily, when the prefetch of a segment starts rather than when the segment is acquired, so a stateful
 * implementation may decide what to load based on what processing has found out so far.
 */
@FunctionalInterface
public interface SegmentPrefetcher
{
  /**
   * Starts loading what the processor of {@code segment} will read, or returns null if there is nothing to load ahead
   * for it. Must not block: the load it starts runs in the background, and the returned handle reports when it is
   * done. Throwing has the same effect as returning null, except that the failure is logged.
   *
   * @param inputNumber input number of the segment's slice
   * @param segment     the segment as acquired, before any {@link org.apache.druid.segment.SegmentMapFunction} is
   *                    applied to it. The prefetcher must not close it, and the handle it returns must not depend on
   *                    anything the prefetcher creates and closes before returning, such as a mapping of the segment:
   *                    the handle outlives the call.
   * @param descriptor  descriptor the segment is processed with; its interval bounds what the processor reads
   */
  @Nullable
  CursorPrefetch prefetch(int inputNumber, Segment segment, SegmentDescriptor descriptor);
}
