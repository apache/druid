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

package org.apache.druid.guice.http;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.OptBoolean;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.HumanReadableDuration;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.http.client.HttpClientConfig.CompressionCodec;
import org.apache.druid.java.util.http.client.pool.ResourcePool;
import org.apache.druid.utils.RuntimeInfo;

import javax.annotation.Nullable;
import java.time.Duration;

/**
 *
 */

public class DruidHttpClientConfig
{
  private static final double DEFAULT_MAX_QUEUED_BYTES_HEAP_FRACTION = 0.02; // Per query, so 2% is reasonably safe
  private static final Logger LOG = new Logger(DruidHttpClientConfig.class);

  @JsonProperty
  @Min(1)
  private int numConnections = 20;

  @JsonProperty
  private HumanReadableDuration readTimeout = HumanReadableDuration.ofMinutes(15);

  @JsonProperty
  @Min(1)
  private int numMaxThreads;

  @JsonProperty
  @Min(1)
  private int numRequestsQueued = 1024;

  /**
   * Single response encoding to ask for, such as "gzip" or "identity". If null, the client asks for zstd first and
   * gzip second.
   */
  @JsonProperty
  @Nullable
  private CompressionCodec compressionCodec = null;

  @JsonProperty
  private int requestBuffersize = 8 * 1024;

  @JsonProperty
  private HumanReadableDuration unusedConnectionTimeout = HumanReadableDuration.ofMinutes(4);

  /**
   * Maximum number of bytes queued per query before exerting backpressure. Not always used; currently, it's only
   * respected by CachingClusteredClient (broker -> data server communication).
   */
  @JsonProperty
  private HumanReadableBytes maxQueuedBytes;

  @JsonProperty
  private Boolean eagerInitialization = null;

  @JsonProperty
  private ResourcePool.Implementation poolImplementation = ResourcePool.Implementation.RETAINING;

  @JsonProperty
  @NotNull
  private HumanReadableDuration clientConnectTimeout = HumanReadableDuration.ofMillis(500);

  /**
   * Connect timeout for the HTTP client used for direct RPC between Druid services (broker → historical
   * query dispatch, service clients, coordinator polls, and so on). Defaults to 10s, matching the
   * pre-Netty-4-upgrade default; without this setting Netty 4's own default of 30s would apply.
   * Distinct from {@link #clientConnectTimeout}, which is only applied to the HTTP client used by
   * request-forwarding servlets (Router query proxying, management API forwarding).
   */
  @JsonProperty
  private HumanReadableDuration connectTimeout = HumanReadableDuration.ofSeconds(10);

  /**
   * Netty ByteBufAllocator to use for the direct-RPC HTTP client. One of "adaptive" (default, matches Netty's own
   * picked default; adaptive between pooled and unpooled based on load), "pooled" (always pooled), or "unpooled".
   */
  @JsonProperty
  private String allocator = "adaptive";

  public DruidHttpClientConfig()
  {
    this(new RuntimeInfo());
  }

  @JsonCreator
  public DruidHttpClientConfig(
      @JacksonInject(optional = OptBoolean.TRUE) @Nullable final RuntimeInfo runtimeInfo
  )
  {
    final RuntimeInfo resolvedRuntimeInfo = runtimeInfo == null ? new RuntimeInfo() : runtimeInfo;
    numMaxThreads = resolvedRuntimeInfo.getAvailableProcessors() * 3 / 2 + 1;
    maxQueuedBytes = computeDefaultMaxQueuedBytes(resolvedRuntimeInfo);
  }

  public int getNumConnections()
  {
    return numConnections;
  }

  public Duration getReadTimeout()
  {
    return readTimeout == null ? null : readTimeout.getDuration();
  }

  public int getNumMaxThreads()
  {
    return numMaxThreads;
  }

  @Nullable
  public CompressionCodec getCompressionCodec()
  {
    return compressionCodec;
  }

  public int getNumRequestsQueued()
  {
    return numRequestsQueued;
  }

  public int getRequestBuffersize()
  {
    return requestBuffersize;
  }

  public Duration getUnusedConnectionTimeout()
  {
    if (unusedConnectionTimeout != null && readTimeout != null
        && unusedConnectionTimeout.getDuration().compareTo(readTimeout.getDuration()) >= 0) {
      LOG.warn(
          "Ohh no! UnusedConnectionTimeout[%s] is longer than readTimeout[%s], please correct"
          + " the configuration, this might not be supported in future.",
          unusedConnectionTimeout,
          readTimeout
      );
    }
    return unusedConnectionTimeout == null ? null : unusedConnectionTimeout.getDuration();
  }

  public long getMaxQueuedBytes()
  {
    return maxQueuedBytes.getBytes();
  }

  public boolean isEagerInitialization(boolean defaultValue)
  {
    if (null == eagerInitialization) {
      return defaultValue;
    }
    return eagerInitialization;
  }

  public ResourcePool.Implementation getPoolImplementation()
  {
    return poolImplementation;
  }

  public long getClientConnectTimeout()
  {
    return clientConnectTimeout.getDuration().toMillis();
  }

  public Duration getConnectTimeout()
  {
    return connectTimeout == null ? null : connectTimeout.getDuration();
  }

  public String getAllocator()
  {
    return allocator;
  }

  private static HumanReadableBytes computeDefaultMaxQueuedBytes(final RuntimeInfo runtimeInfo)
  {
    return HumanReadableBytes.valueOf(
        Math.max(
            25_000_000,
            (long) (runtimeInfo.getMaxHeapSizeBytes() * DEFAULT_MAX_QUEUED_BYTES_HEAP_FRACTION)
        )
    );
  }
}
