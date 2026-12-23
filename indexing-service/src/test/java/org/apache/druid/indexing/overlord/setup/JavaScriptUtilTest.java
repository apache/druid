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

package org.apache.druid.indexing.overlord.setup;

import org.apache.druid.java.util.common.concurrent.Execs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class JavaScriptUtilTest
{
  private static final int NUM_THREADS = 8;
  private static final int CALLS_PER_THREAD = 50;

  public interface SumFunction
  {
    int apply(int n);
  }

  @Test
  public void testCompiledFunctionCanBeCalledConcurrently() throws Exception
  {
    final SumFunction fn = JavaScriptUtil.compileSelectorFunction(
        SumFunction.class,
        "function (n) { var sum = 0; for (var i = 0; i < n; i++) { sum += i; } return sum; }"
    );

    final ExecutorService exec = Execs.multiThreaded(NUM_THREADS, "JavaScriptUtilTest-%d");
    try {
      final CountDownLatch start = new CountDownLatch(1);
      final List<Future<Void>> futures = new ArrayList<>();
      for (int t = 0; t < NUM_THREADS; t++) {
        futures.add(
            exec.submit(
                () -> {
                  start.await();
                  for (int i = 0; i < CALLS_PER_THREAD; i++) {
                    Assertions.assertEquals(49995000, fn.apply(10000));
                  }
                  return null;
                }
            )
        );
      }
      start.countDown();

      // Before calls were serialized, GraalJS rejected overlapping calls from different threads with
      // "IllegalStateException: Multi threaded access requested by thread ... but is not allowed for language(s) js."
      for (Future<Void> future : futures) {
        future.get(1, TimeUnit.MINUTES);
      }
    }
    finally {
      exec.shutdownNow();
    }
  }
}
