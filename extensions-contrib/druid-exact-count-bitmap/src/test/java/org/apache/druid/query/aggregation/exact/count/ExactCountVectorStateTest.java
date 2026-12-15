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

package org.apache.druid.query.aggregation.exact.count;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

/**
 * Covers the state transitions directly, including ones that no engine triggers today.
 * The counters are plain objects, so the tests check which counter a position maps to.
 */
public class ExactCountVectorStateTest
{
  private final ExactCountVectorState<Object> state = new ExactCountVectorState<>(Object::new);

  @Test
  public void testInitAndGet()
  {
    final ByteBuffer buf = ByteBuffer.allocate(64);
    final ByteBuffer otherBuf = ByteBuffer.allocate(64);
    state.init(buf, 0);
    state.init(buf, 16);
    state.init(otherBuf, 0);

    final Object counter = state.get(buf, 0);
    Assertions.assertSame(counter, state.get(buf, 0));
    Assertions.assertNotSame(counter, state.get(buf, 16));
    // the same position of another buffer is another group
    Assertions.assertNotSame(counter, state.get(otherBuf, 0));
  }

  /**
   * Timeseries reuses position 0 of one buffer for every time bucket.
   * A new init must not hand out the counter of the previous bucket, even if it is the last looked up one.
   */
  @Test
  public void testInitReplacesCounter()
  {
    final ByteBuffer buf = ByteBuffer.allocate(16);
    state.init(buf, 0);
    final Object first = state.get(buf, 0);

    state.init(buf, 0);
    final Object second = state.get(buf, 0);
    Assertions.assertNotSame(first, second);
    Assertions.assertSame(second, state.get(buf, 0));
  }

  @Test
  public void testRelocateToAnotherBuffer()
  {
    final ByteBuffer oldBuf = ByteBuffer.allocate(16);
    final ByteBuffer newBuf = ByteBuffer.allocate(32);
    state.init(oldBuf, 0);
    final Object counter = state.get(oldBuf, 0);

    state.relocate(0, 8, oldBuf, newBuf);
    Assertions.assertSame(counter, state.get(newBuf, 8));
    // the old position no longer has the counter, even though it was the last looked up one
    Assertions.assertNotSame(counter, state.get(oldBuf, 0));
  }

  /**
   * No vector grouper relocates within one buffer today: a growing hash table moves groups into a new buffer object.
   * This guards the state against such a move anyway, since the {@code relocate} contract allows it.
   */
  @Test
  public void testRelocateWithinSameBuffer()
  {
    final ByteBuffer buf = ByteBuffer.allocate(64);
    state.init(buf, 0);
    state.init(buf, 16);
    final Object moved = state.get(buf, 0);
    final Object kept = state.get(buf, 16);

    state.relocate(0, 32, buf, buf);
    Assertions.assertSame(moved, state.get(buf, 32));
    Assertions.assertSame(kept, state.get(buf, 16));

    // relocating a group onto its own position keeps it
    state.relocate(16, 16, buf, buf);
    Assertions.assertSame(kept, state.get(buf, 16));
  }

  @Test
  public void testCloseDropsState()
  {
    final ByteBuffer buf = ByteBuffer.allocate(16);
    state.init(buf, 0);
    final Object beforeClose = state.get(buf, 0);

    state.close();
    // neither the map nor the cached last lookup still holds the old counter
    Assertions.assertNotSame(beforeClose, state.get(buf, 0));
  }

  /**
   * The engines always call {@code init} before using a position, so this fakes a caller that does not.
   * Like the non vectorized build aggregators, an unknown position gets a new counter instead of failing.
   */
  @Test
  public void testUninitializedPositionGetsNewCounter()
  {
    final ByteBuffer buf = ByteBuffer.allocate(64);

    final Object counter = state.get(buf, 8);
    Assertions.assertNotNull(counter);
    Assertions.assertSame(counter, state.get(buf, 8));
  }

  /**
   * Relocating a position of a buffer that the state has never seen does not fail.
   */
  @Test
  public void testRelocateFromUnknownBuffer()
  {
    final ByteBuffer buf = ByteBuffer.allocate(64);
    final ByteBuffer unknownBuf = ByteBuffer.allocate(64);

    Assertions.assertDoesNotThrow(() -> state.relocate(16, 0, unknownBuf, buf));
  }
}
