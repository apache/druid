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

package org.apache.druid.offheap;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import org.apache.druid.java.util.common.logger.Logger;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

public class OffheapBufferGenerator implements Supplier<ByteBuffer>
{
  private static final Logger log = new Logger(OffheapBufferGenerator.class);

  private final String description;
  private final int computationBufferSize;
  private final Function<OutOfMemoryError, RuntimeException> outOfMemoryHandler;
  private final AtomicLong count = new AtomicLong(0);

  /**
   * Creates a generator that throws the original {@link OutOfMemoryError} if a buffer can't be allocated.
   */
  public OffheapBufferGenerator(String description, int computationBufferSize)
  {
    this(
        description,
        computationBufferSize,
        e -> {
          throw e;
        }
    );
  }

  /**
   * @param outOfMemoryHandler returns the exception to throw if there isn't enough direct memory for a buffer.
   *                           The JVM's error doesn't say what the memory was for, but the caller knows.
   */
  public OffheapBufferGenerator(
      final String description,
      final int computationBufferSize,
      final Function<OutOfMemoryError, RuntimeException> outOfMemoryHandler
  )
  {
    this.description = description;
    this.computationBufferSize = computationBufferSize;
    this.outOfMemoryHandler = outOfMemoryHandler;
  }

  @Override
  public ByteBuffer get()
  {
    log.info(
        "Allocating new %s buffer[%,d] of size[%,d]",
        description,
        count.getAndIncrement(),
        computationBufferSize
    );

    try {
      return allocate(computationBufferSize);
    }
    catch (OutOfMemoryError e) {
      throw outOfMemoryHandler.apply(e);
    }
  }

  @VisibleForTesting
  ByteBuffer allocate(final int size)
  {
    return ByteBuffer.allocateDirect(size);
  }
}
