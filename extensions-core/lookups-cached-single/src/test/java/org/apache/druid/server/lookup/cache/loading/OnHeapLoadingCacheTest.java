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

package org.apache.druid.server.lookup.cache.loading;

import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.ExecutionException;

public class OnHeapLoadingCacheTest
{
  @Test
  public void testIsClosed()
  {
    OnHeapLoadingCache onHeapLookupLoadingCache = new OnHeapLoadingCache(4, 15, 100L, 10L, 10L);
    onHeapLookupLoadingCache.close();
    Assertions.assertTrue(onHeapLookupLoadingCache.isClosed());
  }

  @Test
  public void testGetWrapsCheckedException()
  {
    final OnHeapLoadingCache<String, String> cache = new OnHeapLoadingCache<>(4, 15, 100L, 10L, 10L);
    final IOException cause = new IOException("checked");
    final ExecutionException thrown = Assertions.assertThrows(
        ExecutionException.class,
        () -> cache.get("k", () -> {
          throw cause;
        })
    );
    Assertions.assertSame(cause, thrown.getCause());
  }

  @Test
  public void testGetWrapsRuntimeException()
  {
    final OnHeapLoadingCache<String, String> cache = new OnHeapLoadingCache<>(4, 15, 100L, 10L, 10L);
    final IllegalStateException cause = new IllegalStateException("runtime");
    final UncheckedExecutionException thrown = Assertions.assertThrows(
        UncheckedExecutionException.class,
        () -> cache.get("k", () -> {
          throw cause;
        })
    );
    Assertions.assertSame(cause, thrown.getCause());
  }

  @Test
  public void testGetWrapsError()
  {
    final OnHeapLoadingCache<String, String> cache = new OnHeapLoadingCache<>(4, 15, 100L, 10L, 10L);
    final AssertionError cause = new AssertionError("error");
    final ExecutionError thrown = Assertions.assertThrows(
        ExecutionError.class,
        () -> cache.get("k", () -> {
          throw cause;
        })
    );
    Assertions.assertSame(cause, thrown.getCause());
  }
}
