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

package org.apache.druid.client;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Interner;
import com.google.common.collect.Interners;
import org.apache.druid.timeline.DataSegment;

import java.lang.ref.WeakReference;
import java.util.Objects;

/**
 * Interns the DataSegment object in order to share the reference for same DataSegment.
 * It uses two separate interners for realtime and historical segments to prevent
 * overwriting the size of a segment which was served by a historical and later served
 * by another realtime server, since realtime server always publishes with size 0.
 */
public class DataSegmentInterner
{
  private static final Interner<DataSegment> REALTIME_INTERNER = Interners.newWeakInterner();
  private static final Interner<DataSegment> HISTORICAL_INTERNER = Interners.newWeakInterner();

  private static final Cache<BloomSegmentKey, DataSegment> BLOOM_INTERNER = CacheBuilder.newBuilder()
      .weakValues()
      .build();

  private DataSegmentInterner()
  {
    //No instantiation
  }

  public static DataSegment intern(DataSegment segment)
  {
    final String fingerprint = segment.getBloomFilterFingerprint();
    if (fingerprint != null) {
      if (segment instanceof DataSegmentAndLoadProfile) {
        return segment;
      }
      // DataSegment equality only compares IDs. The Bloom summary and the load spec are replica-specific.
      final BloomSegmentKey key = new BloomSegmentKey(segment);
      final DataSegment existing = BLOOM_INTERNER.asMap().putIfAbsent(key, segment);
      return existing == null ? segment : existing;
    }
    // A segment learns it's size and dimensions when it moves from a relatime to historical server
    // for that reason, we are using it's size as the indicator to decide whether to use REALTIME or
    // HISTORICAL interner.
    return segment.getSize() > 0 ? HISTORICAL_INTERNER.intern(segment) : REALTIME_INTERNER.intern(segment);
  }

  // Guava retains keys until cache maintenance. Keep the descriptor and its metadata collectible in the meantime.
  private static final class BloomSegmentKey extends WeakReference<DataSegment>
  {
    private final int hash;

    private BloomSegmentKey(DataSegment segment)
    {
      super(segment);
      hash = Objects.hash(
          segment.getId(),
          segment.getSize(),
          segment.getLoadSpec(),
          segment.getBloomFilterFingerprint(),
          segment.getBloomFilterMaxInValues()
      );
    }

    @Override
    public boolean equals(Object other)
    {
      if (this == other) {
        return true;
      }
      if (!(other instanceof BloomSegmentKey key) || hash != key.hash) {
        return false;
      }
      final DataSegment left = get();
      final DataSegment right = key.get();
      return left != null && right != null
             && left.getId().equals(right.getId())
             && left.getSize() == right.getSize()
             && Objects.equals(left.getLoadSpec(), right.getLoadSpec())
             && Objects.equals(left.getBloomFilterFingerprint(), right.getBloomFilterFingerprint())
             && left.getBloomFilterMaxInValues().equals(right.getBloomFilterMaxInValues());
    }

    @Override
    public int hashCode()
    {
      return hash;
    }
  }
}
