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


package org.apache.druid.msq.input;

import org.apache.druid.msq.counters.ChannelCounters;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

class InputFileCounterTest
{
  private final ChannelCounters counters = new ChannelCounters();
  private final InputFileCounter fileCounter = new InputFileCounter(counters);

  @Test
  void testFinish()
  {
    fileCounter.recordAcquired(10, 100);
    fileCounter.start();
    assertCounts(0, 1, 0, 0);

    fileCounter.finishIfActive();
    assertCounts(1, 0, 10, 100);

    // Processor cleanup abandons after finishing; that must not undo the count.
    fileCounter.abandonIfActive();
    assertCounts(1, 0, 10, 100);
  }

  @Test
  void testSkipPending()
  {
    fileCounter.recordAcquired(10, 100);
    fileCounter.skip();
    assertCounts(1, 0, 0, 0);
  }

  @Test
  void testSkipActive()
  {
    fileCounter.recordAcquired(10, 100);
    fileCounter.start();
    fileCounter.skip();
    assertCounts(1, 0, 0, 0);

    // The processor finishes after skipping; that must not count the file again.
    fileCounter.finishIfActive();
    assertCounts(1, 0, 0, 0);
  }

  @Test
  void testAbandon()
  {
    fileCounter.start();
    fileCounter.abandonIfActive();
    assertCounts(0, 0, 0, 0);
  }

  @Test
  void testDefer()
  {
    fileCounter.recordAcquired(10, 100);
    fileCounter.start();
    fileCounter.defer();
    assertCounts(0, 0, 0, 0);

    // The file is pending again, so a retry can start and finish it.
    fileCounter.start();
    fileCounter.finishIfActive();
    assertCounts(1, 0, 10, 100);
  }

  private void assertCounts(final long files, final long activeFiles, final long rows, final long bytes)
  {
    // The snapshot is null when every counter is zero.
    final ChannelCounters.Snapshot snapshot = counters.snapshot();
    Assertions.assertEquals(files, snapshot == null ? 0 : first(snapshot.getFiles()), "files");
    Assertions.assertEquals(activeFiles, snapshot == null ? 0 : first(snapshot.getActiveFiles()), "activeFiles");
    Assertions.assertEquals(rows, snapshot == null ? 0 : first(snapshot.getRows()), "rows");
    Assertions.assertEquals(bytes, snapshot == null ? 0 : first(snapshot.getBytes()), "bytes");
  }

  private static long first(@Nullable final long[] values)
  {
    return values == null ? 0 : values[0];
  }
}
