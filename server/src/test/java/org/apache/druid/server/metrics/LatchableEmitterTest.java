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

package org.apache.druid.server.metrics;

import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.NoopTaskHolder;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Concurrency tests for {@link LatchableEmitter}.
 */
public class LatchableEmitterTest
{
  @Test
  public void testEmitWhileWaitersFinish() throws Exception
  {
    final LatchableEmitter emitter =
        new LatchableEmitter("test", "localhost", new LatchableEmitterConfig(null), new NoopTaskHolder());
    final ExecutorService exec = Execs.multiThreaded(4, "LatchableEmitterTest-%d");
    final AtomicBoolean stop = new AtomicBoolean(false);

    try {
      final Future<?> emitFuture = exec.submit(() -> {
        for (int i = 0; !stop.get(); i++) {
          emitter.emit(ServiceMetricEvent.builder().setMetric("other", 1).build("test", "localhost"));
          if (i % 1000 == 0) {
            // Keep the retained events small.
            emitter.flush();
          }
        }
      });

      // Waiters time out at once, so each one adds and then removes its condition while events are emitted.
      final Future<?>[] waitFutures = new Future<?>[3];
      for (int i = 0; i < waitFutures.length; i++) {
        final String metric = "absent" + i;
        waitFutures[i] = exec.submit(() -> {
          for (int j = 0; j < 20_000; j++) {
            emitter.tryWaitForNextEvent(event -> event.hasMetricName(metric), 0);
          }
        });
      }

      for (Future<?> waitFuture : waitFutures) {
        waitFuture.get();
      }
      stop.set(true);

      // Would fail if emit() threw while a waiter removed its condition.
      emitFuture.get();
    }
    finally {
      stop.set(true);
      exec.shutdownNow();
    }
  }
}
