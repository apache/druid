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

package org.apache.druid.client.selector;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import it.unimi.dsi.fastutil.ints.Int2ObjectRBTreeMap;
import org.apache.druid.client.DataSegmentInterner;
import org.apache.druid.client.QueryableDruidServer;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.CloneQueryMode;
import org.apache.druid.query.Query;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.ServerType;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.Overshadowable;
import org.apache.druid.timeline.SegmentId;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 */
public class ServerSelector implements Overshadowable<ServerSelector>
{
  @GuardedBy("this")
  private final Int2ObjectRBTreeMap<Set<QueryableDruidServer>> historicalServers;

  @GuardedBy("this")
  private final Int2ObjectRBTreeMap<Set<QueryableDruidServer>> realtimeServers;

  private final TierSelectorStrategy historicalTierStrategy;
  private final TierSelectorStrategy realtimeTierStrategy;

  private final AtomicReference<DataSegment> segment;

  /**
   * First 128 bits of a SHA-256 of the segment's ID, computed once, so that result-level cache ETags can hash each
   * segment without reading or formatting its ID. A selector's segment ID never changes.
   */
  private final long segmentIdDigestHigh;
  private final long segmentIdDigestLow;

  private final HistoricalFilter filter;

  @VisibleForTesting
  public ServerSelector(
      DataSegment segment,
      TierSelectorStrategy historicalTierStrategy,
      HistoricalFilter filter
  )
  {
    this(segment, historicalTierStrategy, historicalTierStrategy, filter);
  }

  public ServerSelector(
      DataSegment segment,
      TierSelectorStrategy historicalTierStrategy,
      TierSelectorStrategy realtimeTierStrategy,
      HistoricalFilter filter
  )
  {
    this.segment = new AtomicReference<>(DataSegmentInterner.intern(segment));
    final ByteBuffer digest = ByteBuffer.wrap(computeSegmentIdDigest(segment.getId()));
    this.segmentIdDigestHigh = digest.getLong();
    this.segmentIdDigestLow = digest.getLong();
    this.historicalTierStrategy = historicalTierStrategy;
    this.realtimeTierStrategy = realtimeTierStrategy;
    this.historicalServers = new Int2ObjectRBTreeMap<>(historicalTierStrategy.getComparator());
    this.realtimeServers = new Int2ObjectRBTreeMap<>(this.realtimeTierStrategy.getComparator());
    this.filter = filter;
  }

  public DataSegment getSegment()
  {
    return segment.get();
  }

  /**
   * Adds a digest of this segment's ID to the hasher. Two selectors add the same bytes only if their segment IDs
   * are equal, barring a 128-bit hash collision.
   */
  public void putSegmentIdDigest(final Hasher hasher)
  {
    hasher.putLong(segmentIdDigestHigh).putLong(segmentIdDigestLow);
  }

  /**
   * Hashes the fields of the ID rather than {@link SegmentId#toString()}. Strings are prefixed with their length,
   * so two different IDs never feed the hasher the same bytes.
   */
  private static byte[] computeSegmentIdDigest(final SegmentId id)
  {
    final Hasher hasher = Hashing.sha256().newHasher();
    putString(hasher, id.getDataSource());
    hasher.putLong(id.getInterval().getStartMillis()).putLong(id.getInterval().getEndMillis());
    putString(hasher, id.getVersion());
    hasher.putInt(id.getPartitionNum());
    return hasher.hash().asBytes();
  }

  private static void putString(final Hasher hasher, final String s)
  {
    final byte[] bytes = StringUtils.toUtf8(s);
    hasher.putInt(bytes.length).putBytes(bytes);
  }

  public void addServerAndUpdateSegment(QueryableDruidServer server, DataSegment segment)
  {
    synchronized (this) {
      this.segment.set(segment);
      Set<QueryableDruidServer> priorityServers;
      if (server.getServer().getType() == ServerType.HISTORICAL) {
        priorityServers = historicalServers.computeIfAbsent(
            server.getServer().getPriority(),
            p -> new HashSet<>()
        );
      } else {
        priorityServers = realtimeServers.computeIfAbsent(
            server.getServer().getPriority(),
            p -> new HashSet<>()
        );
      }
      priorityServers.add(server);
    }
  }

  public boolean removeServer(QueryableDruidServer server)
  {
    synchronized (this) {
      Int2ObjectRBTreeMap<Set<QueryableDruidServer>> servers;
      Set<QueryableDruidServer> priorityServers;
      int priority = server.getServer().getPriority();
      if (server.getServer().getType() == ServerType.HISTORICAL) {
        servers = historicalServers;
        priorityServers = historicalServers.get(priority);
      } else {
        servers = realtimeServers;
        priorityServers = realtimeServers.get(priority);
      }

      if (priorityServers == null) {
        return false;
      }

      boolean result = priorityServers.remove(server);

      if (priorityServers.isEmpty()) {
        servers.remove(priority);
      }
      return result;
    }
  }

  public boolean isEmpty()
  {
    synchronized (this) {
      return historicalServers.isEmpty() && realtimeServers.isEmpty();
    }
  }

  public List<DruidServerMetadata> getCandidates(
      final int numCandidates,
      final CloneQueryMode cloneQueryMode
  )
  {
    List<DruidServerMetadata> candidates;
    synchronized (this) {
      if (numCandidates > 0) {
        candidates = new ArrayList<>(numCandidates);
        historicalTierStrategy.pick(filter.getQueryableServers(historicalServers, cloneQueryMode), segment.get(), numCandidates)
                              .stream()
                              .map(server -> server.getServer().getMetadata())
                              .forEach(candidates::add);

        if (candidates.size() < numCandidates) { //-V6007: false alarm due to a bug in PVS-Studio
          realtimeTierStrategy.pick(realtimeServers, segment.get(), numCandidates - candidates.size())
                              .stream()
                              .map(server -> server.getServer().getMetadata())
                              .forEach(candidates::add);
        }
        return candidates;
      } else {
        return getAllServers(cloneQueryMode);
      }
    }
  }

  public List<DruidServerMetadata> getAllServers(CloneQueryMode cloneQueryMode)
  {
    final List<DruidServerMetadata> servers = new ArrayList<>();

    synchronized (this) {
      filter.getQueryableServers(historicalServers, cloneQueryMode)
            .values()
            .stream()
            .flatMap(Collection::stream)
            .map(server -> server.getServer().getMetadata())
            .forEach(servers::add);

      realtimeServers.values()
                     .stream()
                     .flatMap(Collection::stream)
                     .map(server -> server.getServer().getMetadata())
                     .forEach(servers::add);
    }

    return servers;
  }

  @Nullable
  public <T> QueryableDruidServer pick(@Nullable Query<T> query, CloneQueryMode cloneQueryMode)
  {
    synchronized (this) {
      final Int2ObjectRBTreeMap<Set<QueryableDruidServer>> queryableHistoricals =
          filter.getQueryableServers(historicalServers, cloneQueryMode);

      if (hasAnyServers(queryableHistoricals)) {
        return historicalTierStrategy.pick(query, queryableHistoricals, segment.get());
      }
      return realtimeTierStrategy.pick(query, realtimeServers, segment.get());
    }
  }

  @Override
  public boolean overshadows(ServerSelector other)
  {
    final DataSegment thisSegment = segment.get();
    final DataSegment thatSegment = other.getSegment();
    return thisSegment.overshadows(thatSegment);
  }

  @Override
  public int getStartRootPartitionId()
  {
    return segment.get().getStartRootPartitionId();
  }

  @Override
  public int getEndRootPartitionId()
  {
    return segment.get().getEndRootPartitionId();
  }

  @Override
  public String getVersion()
  {
    return segment.get().getVersion();
  }

  @Override
  public short getMinorVersion()
  {
    return segment.get().getMinorVersion();
  }

  @Override
  public short getAtomicUpdateGroupSize()
  {
    return segment.get().getAtomicUpdateGroupSize();
  }

  @Override
  public boolean hasData()
  {
    return segment.get().hasData();
  }

  /**
   * Checks if the segment is currently served by a realtime server, and is not served by a historical.
   */
  public boolean isRealtimeSegment()
  {
    synchronized (this) {
      return (!realtimeServers.isEmpty()) && historicalServers.isEmpty();
    }
  }

  /**
   * Whether the given priority-to-servers map holds at least one server.
   */
  private static boolean hasAnyServers(final Int2ObjectRBTreeMap<Set<QueryableDruidServer>> servers)
  {
    for (final Set<QueryableDruidServer> priorityServers : servers.values()) {
      if (!priorityServers.isEmpty()) {
        return true;
      }
    }

    // No sets, or all sets were empty.
    return false;
  }
}
