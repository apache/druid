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

package org.apache.druid.guice;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Guice;
import com.google.inject.Injector;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.indexing.worker.config.WorkerConfig;
import org.apache.druid.query.BrokerParallelMergeConfig;
import org.apache.druid.query.DruidProcessingConfigTest.MockRuntimeInfo;
import org.apache.druid.utils.RuntimeInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Properties;

public class RuntimeInfoServerConfigTest
{
  @Test
  public void testInjectedDefaults()
  {
    final Injector injector = makeInjector(new Properties());
    final DruidHttpClientConfig httpConfig = injector.getInstance(DruidHttpClientConfig.class);
    Assertions.assertEquals(49, httpConfig.getNumMaxThreads());
    Assertions.assertEquals(40_000_000, httpConfig.getMaxQueuedBytes());
    final WorkerConfig workerConfig = injector.getInstance(WorkerConfig.class);
    Assertions.assertEquals(31, workerConfig.getCapacity());
    Assertions.assertEquals(15, workerConfig.getNumConcurrentMerges());
    Assertions.assertEquals(333_333_333L, workerConfig.getGlobalIngestionHeapLimitBytes());
    Assertions.assertEquals(333_333_333L, workerConfig.cloneBuilder().build().getGlobalIngestionHeapLimitBytes());
    final BrokerParallelMergeConfig mergeConfig = injector.getInstance(BrokerParallelMergeConfig.class);
    Assertions.assertEquals(24, mergeConfig.getParallelism());
    Assertions.assertEquals(16, mergeConfig.getDefaultMaxQueryParallelism());
  }

  @Test
  public void testExplicitSettingsOverrideInjectedDefaults()
  {
    final Properties properties = new Properties();
    properties.setProperty("druid.http.numMaxThreads", "3");
    properties.setProperty("druid.http.maxQueuedBytes", "123");
    properties.setProperty("druid.worker.capacity", "2");
    properties.setProperty("druid.worker.globalIngestionHeapLimitBytes", "123456789");
    properties.setProperty("druid.broker.merge.parallelism", "4");
    properties.setProperty("druid.broker.merge.defaultMaxQueryParallelism", "2");
    final Injector injector = makeInjector(properties);
    Assertions.assertEquals(3, injector.getInstance(DruidHttpClientConfig.class).getNumMaxThreads());
    Assertions.assertEquals(123, injector.getInstance(DruidHttpClientConfig.class).getMaxQueuedBytes());
    Assertions.assertEquals(2, injector.getInstance(WorkerConfig.class).getCapacity());
    Assertions.assertEquals(
        123_456_789L,
        injector.getInstance(WorkerConfig.class).getGlobalIngestionHeapLimitBytes()
    );
    Assertions.assertEquals(4, injector.getInstance(BrokerParallelMergeConfig.class).getParallelism());
    Assertions.assertEquals(2, injector.getInstance(BrokerParallelMergeConfig.class).getDefaultMaxQueryParallelism());
  }

  @ParameterizedTest
  @MethodSource("org.apache.druid.guice.RuntimeInfoConfigTest#mappersWithoutRuntimeInfo")
  public void testMissingRuntimeInfoUsesJvmDefaults(final ObjectMapper mapper) throws Exception
  {
    final DruidHttpClientConfig httpConfig = mapper.readValue("{}", DruidHttpClientConfig.class);
    Assertions.assertEquals(new DruidHttpClientConfig().getNumMaxThreads(), httpConfig.getNumMaxThreads());
    Assertions.assertEquals(new DruidHttpClientConfig().getMaxQueuedBytes(), httpConfig.getMaxQueuedBytes());
    final WorkerConfig workerConfig = mapper.readValue("{}", WorkerConfig.class);
    Assertions.assertEquals(new WorkerConfig().getCapacity(), workerConfig.getCapacity());
    Assertions.assertEquals(new WorkerConfig().getNumConcurrentMerges(), workerConfig.getNumConcurrentMerges());
    Assertions.assertEquals(Runtime.getRuntime().maxMemory() / 6, workerConfig.getGlobalIngestionHeapLimitBytes());
    Assertions.assertEquals(Runtime.getRuntime().maxMemory() / 6, new WorkerConfig().getGlobalIngestionHeapLimitBytes());
    final BrokerParallelMergeConfig mergeConfig = mapper.readValue("{}", BrokerParallelMergeConfig.class);
    Assertions.assertEquals(new BrokerParallelMergeConfig().getParallelism(), mergeConfig.getParallelism());
    Assertions.assertEquals(
        new BrokerParallelMergeConfig().getDefaultMaxQueryParallelism(),
        mergeConfig.getDefaultMaxQueryParallelism()
    );
  }

  private static Injector makeInjector(final Properties properties)
  {
    final Injector startupInjector = new StartupInjectorBuilder().withProperties(properties).build();
    return Guice.createInjector(
        startupInjector.getInstance(DruidSecondaryModule.class),
        binder -> {
          binder.bind(RuntimeInfo.class).toInstance(new MockRuntimeInfo(32, 8_000_000_000L, 2_000_000_000L));
          JsonConfigProvider.bind(binder, "druid.http", DruidHttpClientConfig.class);
          JsonConfigProvider.bind(binder, "druid.worker", WorkerConfig.class);
          JsonConfigProvider.bind(binder, "druid.broker.merge", BrokerParallelMergeConfig.class);
        }
    );
  }
}
