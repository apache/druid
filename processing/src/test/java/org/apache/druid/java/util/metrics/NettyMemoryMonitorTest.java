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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.internal.PlatformDependent;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class NettyMemoryMonitorTest
{
  private StubServiceEmitter emitter;

  @BeforeEach
  public void setUp()
  {
    emitter = new StubServiceEmitter("service", "host");
  }

  /**
   * The monitor reads the memory at each run, so a released buffer shows in the next emission.
   */
  @Test
  public void testEmitsProcessAndAllocatorMemory()
  {
    final UnpooledByteBufAllocator allocator = new UnpooledByteBufAllocator(true);
    final NettyMemoryMonitor monitor = new NettyMemoryMonitor(() -> 1234L, Map.of("test", allocator));
    final Map<String, Object> dimensions = Map.of(NettyMemoryMonitor.ALLOCATOR_DIMENSION, "test");

    final ByteBuf direct = allocator.directBuffer(1024, 1024);
    final ByteBuf heap = allocator.heapBuffer(512, 512);
    try {
      monitor.doMonitor(emitter);
    }
    finally {
      direct.release();
      heap.release();
    }

    Assertions.assertEquals(List.of(1234L), emitter.getMetricValues(NettyMemoryMonitor.DIRECT_MEMORY_USED_METRIC, Map.of()));
    Assertions.assertEquals(
        List.of(PlatformDependent.maxDirectMemory()),
        emitter.getMetricValues(NettyMemoryMonitor.DIRECT_MEMORY_MAX_METRIC, Map.of())
    );
    Assertions.assertEquals(
        List.of(1024L),
        emitter.getMetricValues(NettyMemoryMonitor.ALLOCATOR_DIRECT_MEMORY_USED_METRIC, dimensions)
    );
    Assertions.assertEquals(
        List.of(512L),
        emitter.getMetricValues(NettyMemoryMonitor.ALLOCATOR_HEAP_MEMORY_USED_METRIC, dimensions)
    );

    emitter.flush();
    monitor.doMonitor(emitter);
    Assertions.assertEquals(
        List.of(0L),
        emitter.getMetricValues(NettyMemoryMonitor.ALLOCATOR_DIRECT_MEMORY_USED_METRIC, dimensions)
    );
  }

  /**
   * Netty returns -1 for memory that it does not count: the process direct memory when
   * {@code -Dio.netty.maxDirectMemory=0}, and the direct memory of a pooled allocator without direct arenas. The
   * monitor must not report -1 as a size.
   */
  @Test
  public void testSkipsMemoryThatNettyDoesNotCount()
  {
    final PooledByteBufAllocator heapOnly = new PooledByteBufAllocator(false, 1, 0, 8192, 9, 0, 0, false);
    Assertions.assertEquals(-1L, heapOnly.metric().usedDirectMemory());

    new NettyMemoryMonitor(() -> -1L, Map.of("heapOnly", heapOnly)).doMonitor(emitter);

    Assertions.assertEquals(0, emitter.getMetricEventCount(NettyMemoryMonitor.DIRECT_MEMORY_USED_METRIC));
    Assertions.assertEquals(1, emitter.getMetricEventCount(NettyMemoryMonitor.DIRECT_MEMORY_MAX_METRIC));
    Assertions.assertEquals(0, emitter.getMetricEventCount(NettyMemoryMonitor.ALLOCATOR_DIRECT_MEMORY_USED_METRIC));
    Assertions.assertEquals(
        List.of(0L),
        emitter.getMetricValues(
            NettyMemoryMonitor.ALLOCATOR_HEAP_MEMORY_USED_METRIC,
            Map.of(NettyMemoryMonitor.ALLOCATOR_DIMENSION, "heapOnly")
        )
    );
  }

  /**
   * An allocator that is known under two names must be reported once, or a sum over the rows counts it twice.
   */
  @Test
  public void testReportsSharedAllocatorOnceUnderTheFirstName()
  {
    final UnpooledByteBufAllocator shared = new UnpooledByteBufAllocator(true);
    final Map<String, ByteBufAllocator> allocators = new LinkedHashMap<>();
    allocators.put("first", shared);
    allocators.put("other", new UnpooledByteBufAllocator(true));
    allocators.put("second", shared);

    new NettyMemoryMonitor(() -> 0L, allocators).doMonitor(emitter);

    Assertions.assertEquals(
        List.of("first", "other"),
        allocatorNames(NettyMemoryMonitor.ALLOCATOR_DIRECT_MEMORY_USED_METRIC)
    );
  }

  /**
   * The test JVM does not set {@code io.netty.allocator.type}, so {@link ByteBufAllocator#DEFAULT} is an adaptive
   * allocator of its own and every well-known allocator gets a row.
   */
  @Test
  public void testDefaultMonitorReportsWellKnownAllocators()
  {
    new NettyMemoryMonitor().doMonitor(emitter);

    Assertions.assertEquals(
        List.of(
            NettyMemoryMonitor.HTTP_CLIENT_ALLOCATOR,
            NettyMemoryMonitor.POOLED_ALLOCATOR,
            NettyMemoryMonitor.UNPOOLED_ALLOCATOR,
            NettyMemoryMonitor.DEFAULT_ALLOCATOR
        ),
        allocatorNames(NettyMemoryMonitor.ALLOCATOR_HEAP_MEMORY_USED_METRIC)
    );
  }

  private List<String> allocatorNames(final String metric)
  {
    return emitter.getMetricEvents(metric)
                  .stream()
                  .map(ServiceMetricEvent::getUserDims)
                  .map(dims -> (String) dims.get(NettyMemoryMonitor.ALLOCATOR_DIMENSION))
                  .collect(Collectors.toList());
  }
}
