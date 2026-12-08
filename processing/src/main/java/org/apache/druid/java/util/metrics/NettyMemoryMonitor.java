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

package org.apache.druid.java.util.metrics;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufAllocatorMetric;
import io.netty.buffer.ByteBufAllocatorMetricProvider;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.internal.PlatformDependent;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.http.client.HttpClientConfig;

import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * Emits the memory that Netty holds for buffers.
 */
public class NettyMemoryMonitor extends AbstractMonitor
{
  public static final String ALLOCATOR_DIMENSION = "allocator";

  public static final String DIRECT_MEMORY_USED_METRIC = "netty/directMemory/used";
  public static final String DIRECT_MEMORY_MAX_METRIC = "netty/directMemory/max";
  public static final String ALLOCATOR_DIRECT_MEMORY_USED_METRIC = "netty/allocator/directMemory/used";
  public static final String ALLOCATOR_HEAP_MEMORY_USED_METRIC = "netty/allocator/heapMemory/used";

  /**
   * The allocator that the Druid HTTP clients use when {@code druid.*.http.allocator} is {@code adaptive}, the default.
   */
  public static final String HTTP_CLIENT_ALLOCATOR = "druid-http-client";
  public static final String POOLED_ALLOCATOR = "pooled";
  public static final String UNPOOLED_ALLOCATOR = "unpooled";

  /**
   * {@link ByteBufAllocator#DEFAULT}, which the system property {@code io.netty.allocator.type} selects.
   */
  public static final String DEFAULT_ALLOCATOR = "default";

  private final LongSupplier usedDirectMemory;
  private final Map<String, ByteBufAllocatorMetric> allocatorMetrics;

  public NettyMemoryMonitor()
  {
    final Map<String, ByteBufAllocator> allocators = new LinkedHashMap<>();
    allocators.put(HTTP_CLIENT_ALLOCATOR, HttpClientConfig.DEFAULT_BYTE_BUF_ALLOCATOR);
    allocators.put(POOLED_ALLOCATOR, PooledByteBufAllocator.DEFAULT);
    allocators.put(UNPOOLED_ALLOCATOR, UnpooledByteBufAllocator.DEFAULT);
    allocators.put(DEFAULT_ALLOCATOR, ByteBufAllocator.DEFAULT);

    this(PlatformDependent::usedDirectMemory, allocators);
  }

  @VisibleForTesting
  NettyMemoryMonitor(final LongSupplier usedDirectMemory, final Map<String, ByteBufAllocator> allocators)
  {
    this.usedDirectMemory = usedDirectMemory;
    this.allocatorMetrics = distinctMetrics(allocators);
  }

  @Override
  public boolean doMonitor(final ServiceEmitter emitter)
  {
    // Netty returns -1 when it does not count direct memory, that is, when -Dio.netty.maxDirectMemory=0.
    emitIfKnown(emitter, ServiceMetricEvent.builder(), DIRECT_MEMORY_USED_METRIC, usedDirectMemory.getAsLong());
    emitter.emit(ServiceMetricEvent.builder().setMetric(DIRECT_MEMORY_MAX_METRIC, PlatformDependent.maxDirectMemory()));

    for (final Map.Entry<String, ByteBufAllocatorMetric> entry : allocatorMetrics.entrySet()) {
      final ByteBufAllocatorMetric metric = entry.getValue();
      final ServiceMetricEvent.Builder builder = ServiceMetricEvent.builder()
                                                                   .setDimension(ALLOCATOR_DIMENSION, entry.getKey());
      // A pooled allocator returns -1 for a kind of memory that it has no arenas for.
      emitIfKnown(emitter, builder, ALLOCATOR_DIRECT_MEMORY_USED_METRIC, metric.usedDirectMemory());
      emitIfKnown(emitter, builder, ALLOCATOR_HEAP_MEMORY_USED_METRIC, metric.usedHeapMemory());
    }
    return true;
  }

  private static void emitIfKnown(
      final ServiceEmitter emitter,
      final ServiceMetricEvent.Builder builder,
      final String metric,
      final long bytes
  )
  {
    if (bytes >= 0) {
      emitter.emit(builder.setMetric(metric, bytes));
    }
  }

  /**
   * Keeps the allocators that report their memory, and keeps each allocator only under the first name it has.
   */
  private static Map<String, ByteBufAllocatorMetric> distinctMetrics(final Map<String, ByteBufAllocator> allocators)
  {
    final Map<ByteBufAllocator, Boolean> seen = new IdentityHashMap<>();
    final Map<String, ByteBufAllocatorMetric> metrics = new LinkedHashMap<>();
    for (final Map.Entry<String, ByteBufAllocator> entry : allocators.entrySet()) {
      final ByteBufAllocator allocator = entry.getValue();
      if (allocator instanceof ByteBufAllocatorMetricProvider && seen.put(allocator, Boolean.TRUE) == null) {
        metrics.put(entry.getKey(), ((ByteBufAllocatorMetricProvider) allocator).metric());
      }
    }
    return metrics;
  }
}
