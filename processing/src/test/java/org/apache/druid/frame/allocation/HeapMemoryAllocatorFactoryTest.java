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


package org.apache.druid.frame.allocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class HeapMemoryAllocatorFactoryTest
{
  /**
   * Each allocator holds at most the factory's capacity, and allocators don't share it.
   */
  @Test
  public void testEachAllocatorHoldsAtMostTheCapacity()
  {
    final HeapMemoryAllocatorFactory factory = new HeapMemoryAllocatorFactory(100);
    final MemoryAllocator allocator = factory.newAllocator();

    Assertions.assertEquals(100, factory.allocatorCapacity());
    Assertions.assertEquals(100, allocator.capacity());
    Assertions.assertTrue(allocator.allocate(60).isPresent());
    Assertions.assertFalse(allocator.allocate(60).isPresent());
    Assertions.assertTrue(factory.newAllocator().allocate(60).isPresent());
  }
}
