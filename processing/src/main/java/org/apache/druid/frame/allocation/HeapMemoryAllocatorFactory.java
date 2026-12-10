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

/**
 * Creates {@link HeapMemoryAllocator}s, which allocate each block of memory from the heap as it's requested.
 * Unlike {@link ArenaMemoryAllocatorFactory}, whose allocators reserve their whole capacity up front, an allocator
 * from this factory only takes as much memory as is written, so a large capacity costs nothing until it's used.
 * Use it for one-off writes whose size isn't known in advance and whose capacity is only an upper limit.
 */
public class HeapMemoryAllocatorFactory implements MemoryAllocatorFactory
{
  private final long capacity;

  /**
   * @param capacity the number of bytes that each allocator may hold at most
   */
  public HeapMemoryAllocatorFactory(final long capacity)
  {
    this.capacity = capacity;
  }

  @Override
  public MemoryAllocator newAllocator()
  {
    return new HeapMemoryAllocator(capacity);
  }

  @Override
  public long allocatorCapacity()
  {
    return capacity;
  }
}
