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

package org.apache.druid.discovery;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.druid.server.coordination.ServerType;

import javax.annotation.Nullable;
import java.util.Objects;

/**
 * Metadata announced by any node that serves segments.
 */
public class DataNodeService extends DruidService
{
  public static final String DISCOVERY_SERVICE_KEY = "dataNodeService";
  public static final String SERVER_TYPE_PROP_KEY = "serverType";

  private final String tier;
  private final long maxSize;
  private final long storageSize;
  private final ServerType serverType;
  private final int priority;
  private final boolean isDiscoverable;
  private final boolean deepStoragePathCacheEntries;

  @JsonCreator
  public static DataNodeService fromJson(
      @JsonProperty("tier") String tier,
      @JsonProperty("maxSize") long maxSize,
      @JsonProperty("storageSize") @Nullable Long storageSize,
      @JsonProperty(SERVER_TYPE_PROP_KEY) ServerType serverType,
      @JsonProperty("priority") int priority,
      @JsonProperty("deepStoragePathCacheEntries") @Nullable Boolean deepStoragePathCacheEntries
  )
  {
    return new DataNodeService(
        tier,
        maxSize,
        storageSize,
        serverType,
        priority,
        true,
        Boolean.TRUE.equals(deepStoragePathCacheEntries)
    );
  }

  public DataNodeService(
      String tier,
      long maxSize,
      @Nullable Long storageSize,
      ServerType serverType,
      int priority
  )
  {
    this(tier, maxSize, storageSize, serverType, priority, true, false);
  }

  public DataNodeService(
      String tier,
      long maxSize,
      @Nullable Long storageSize,
      ServerType serverType,
      int priority,
      boolean isDiscoverable,
      boolean deepStoragePathCacheEntries
  )
  {
    this.tier = tier;
    this.maxSize = maxSize;
    this.storageSize = storageSize == null ? maxSize : storageSize;
    this.serverType = serverType;
    this.priority = priority;
    this.isDiscoverable = isDiscoverable;
    this.deepStoragePathCacheEntries = deepStoragePathCacheEntries;
  }

  @JsonIgnore
  @Override
  public String getName()
  {
    return DISCOVERY_SERVICE_KEY;
  }

  @JsonProperty
  public String getTier()
  {
    return tier;
  }

  @JsonProperty
  public long getMaxSize()
  {
    return maxSize;
  }

  @JsonProperty
  public long getStorageSize()
  {
    return storageSize;
  }

  @JsonProperty
  public ServerType getServerType()
  {
    return serverType;
  }

  @JsonProperty
  public int getPriority()
  {
    return priority;
  }

  /**
   * Whether the segment cache keeps a single entry for all the segments that have the same load spec, see
   * {@link org.apache.druid.segment.loading.SegmentLoaderConfig#isDeepStoragePathCacheEntries()}.
   */
  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public boolean isDeepStoragePathCacheEntries()
  {
    return deepStoragePathCacheEntries;
  }

  @Override
  @JsonIgnore
  public boolean isDiscoverable()
  {
    return isDiscoverable;
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    DataNodeService that = (DataNodeService) o;
    return maxSize == that.maxSize &&
           storageSize == that.storageSize &&
           priority == that.priority &&
           deepStoragePathCacheEntries == that.deepStoragePathCacheEntries &&
           Objects.equals(tier, that.tier) &&
           serverType == that.serverType;
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(tier, maxSize, storageSize, serverType, priority, deepStoragePathCacheEntries);
  }

  @Override
  public String toString()
  {
    return "DataNodeService{" +
           "tier='" + tier + '\'' +
           ", maxSize=" + maxSize +
           ", storageSize=" + storageSize +
           ", serverType=" + serverType +
           ", priority=" + priority +
           ", deepStoragePathCacheEntries=" + deepStoragePathCacheEntries +
           '}';
  }
}
