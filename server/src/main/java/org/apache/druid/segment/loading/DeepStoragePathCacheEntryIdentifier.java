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

package org.apache.druid.segment.loading;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.google.common.hash.Hashing;
import com.google.common.io.BaseEncoding;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;

import javax.annotation.Nullable;
import java.util.Map;

/**
 * A {@link CacheEntryIdentifier} for a segment cache entry that is derived from where the segment lives in deep
 * storage rather than its {@link SegmentId}, so that every segment pointing at the same deep storage files resolves
 * to the same entry. Used when {@link SegmentLoaderConfig#isDeepStoragePathCacheEntries()} is set.
 *
 * @param key the datasource of the segment followed by a hash of its load spec, see
 *            {@link #forSegment(DataSegment, ObjectMapper)}. This is also the name of the entry's directory in a
 *            {@link StorageLocation}
 */
public record DeepStoragePathCacheEntryIdentifier(String key) implements CacheEntryIdentifier
{
  /**
   * Makes the identifier of the files that the load spec of {@code segment} points at. The key is the datasource of
   * the segment, which is there to keep directories recognizable and is used as is, the way it is in a directory
   * named after a {@link SegmentId}, followed by a SHA-256 hash of the load spec. Two segments get the same
   * identifier exactly when their load specs are the same, whatever order the entries of the load specs are in. That
   * is what happens when Druid gives the data of an existing segment a new id without rewriting it.
   * <p>
   * The load spec that is hashed is {@link PartialLoadSpec#unwrapToDeepStorageLoadSpec}, without the wrapper of a
   * partial-load rule. The identifier therefore stays the same as a segment moves between rules, or between a rule
   * and a full load.
   *
   * @return null if the load spec does not point at any files, in which case there is nothing for the segment to
   * share. That includes a tombstone: each one is mounted as a different (empty) segment
   */
  @Nullable
  public static DeepStoragePathCacheEntryIdentifier forSegment(final DataSegment segment, final ObjectMapper jsonMapper)
      throws JsonProcessingException
  {
    final Map<String, Object> loadSpec = PartialLoadSpec.unwrapToDeepStorageLoadSpec(segment.getLoadSpec());
    if (loadSpec == null) {
      return null;
    }
    final byte[] canonicalLoadSpec = jsonMapper.writer(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                                               .writeValueAsBytes(loadSpec);
    final String hash = BaseEncoding.base16().lowerCase().encode(
        Hashing.sha256().hashBytes(canonicalLoadSpec).asBytes()
    );
    return new DeepStoragePathCacheEntryIdentifier(segment.getDataSource() + "_" + hash);
  }

  @Override
  public String toString()
  {
    return key;
  }
}
