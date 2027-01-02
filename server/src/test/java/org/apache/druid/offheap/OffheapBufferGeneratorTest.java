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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

public class OffheapBufferGeneratorTest
{
  @Test
  public void testAllocatesDirectBufferOfConfiguredSize()
  {
    final ByteBuffer buffer = new OffheapBufferGenerator("test", 1024).get();

    Assertions.assertTrue(buffer.isDirect());
    Assertions.assertEquals(1024, buffer.capacity());
  }

  @Test
  public void testOutOfMemoryThrowsExceptionFromHandler()
  {
    final RuntimeException handled = new RuntimeException("handled");
    final OffheapBufferGenerator generator = new OffheapBufferGenerator("test", 1024, e -> handled)
    {
      @Override
      ByteBuffer allocate(final int size)
      {
        throw new OutOfMemoryError("original");
      }
    };

    Assertions.assertSame(handled, Assertions.assertThrows(RuntimeException.class, generator::get));
  }

  @Test
  public void testOutOfMemoryThrowsOriginalErrorWithoutHandler()
  {
    final OutOfMemoryError original = new OutOfMemoryError("original");
    final OffheapBufferGenerator generator = new OffheapBufferGenerator("test", 1024)
    {
      @Override
      ByteBuffer allocate(final int size)
      {
        throw original;
      }
    };

    Assertions.assertSame(original, Assertions.assertThrows(OutOfMemoryError.class, generator::get));
  }
}
