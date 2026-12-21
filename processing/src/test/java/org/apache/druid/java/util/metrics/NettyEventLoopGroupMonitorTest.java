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

import org.apache.druid.java.util.http.client.HttpClientInit;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class NettyEventLoopGroupMonitorTest
{
  @Test
  public void testCountsGroupsAndThreadsByOwner()
  {
    final NettyEventLoopGroupMonitor monitor = new NettyEventLoopGroupMonitor(
        () -> 1,
        () -> List.of(
            "main",
            HttpClientInit.WORKER_THREAD_NAME_PREFIX + "0",
            HttpClientInit.WORKER_THREAD_NAME_PREFIX + "1",
            "aws-java-sdk-NettyEventLoop-3-0",
            "aws-java-sdk-NettyEventLoop-3-1",
            "aws-java-sdk-NettyEventLoop-7-0",
            "aws-java-sdk-NettyEventLoop-"
        )
    );
    final StubServiceEmitter emitter = new StubServiceEmitter();
    monitor.doMonitor(emitter);

    assertMetrics(emitter, NettyEventLoopGroupMonitor.OWNER_DRUID_HTTP_CLIENT, 1, 2);
    // The last AWS SDK thread name has no group number, so it adds a thread but no group.
    assertMetrics(emitter, NettyEventLoopGroupMonitor.OWNER_AWS_SDK, 2, 4);
  }

  private static void assertMetrics(StubServiceEmitter emitter, String owner, int groups, int threads)
  {
    final Map<String, Object> dims = Map.of(NettyEventLoopGroupMonitor.OWNER_DIMENSION, owner);
    Assertions.assertEquals(List.of(groups), emitter.getMetricValues(NettyEventLoopGroupMonitor.LIVE_METRIC, dims));
    Assertions.assertEquals(
        List.of(threads),
        emitter.getMetricValues(NettyEventLoopGroupMonitor.THREADS_METRIC, dims)
    );
  }
}
