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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import com.google.inject.ProvisionException;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import org.apache.druid.client.cache.CacheConfig;
import org.apache.druid.client.cache.CachePopulator;
import org.apache.druid.client.cache.CachePopulatorStats;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.query.BrokerParallelMergeConfig;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.utils.JvmUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.util.Properties;


@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class BrokerProcessingModuleTest
{
  private Injector injector;
  private BrokerProcessingModule target;
  @Mock
  private CacheConfig cacheConfig;
  @Mock
  private CachePopulatorStats cachePopulatorStats;

  @BeforeEach
  public void setUp()
  {
    target = new BrokerProcessingModule();
    injector = makeInjector(new Properties());
  }

  @Test
  public void testIntermediateResultsPool()
  {
    DruidProcessingConfig druidProcessingConfig = injector.getInstance(DruidProcessingConfig.class);
    target.getIntermediateResultsPool(druidProcessingConfig, JvmUtils.getRuntimeInfo());
  }


  @Test
  public void testMergeBufferPool()
  {
    DruidProcessingConfig druidProcessingConfig = injector.getInstance(DruidProcessingConfig.class);
    target.getMergeBufferPool(druidProcessingConfig, JvmUtils.getRuntimeInfo());
  }

  @Test
  public void testMergeProcessingPool()
  {
    BrokerParallelMergeConfig config = injector.getInstance(BrokerParallelMergeConfig.class);
    BrokerProcessingModule module = new BrokerProcessingModule();
    module.getMergeProcessingPoolProvider(config);
  }

  @Test
  public void testCachePopulatorAsSingleton()
  {
    CachePopulator cachePopulator = injector.getInstance(CachePopulator.class);
    Assertions.assertNotNull(cachePopulator);
  }

  @Test
  public void testMemoryCheckThrowsException()
  {
    // JDK 9 and above do not support checking for direct memory size
    // so this test only validates functionality for Java 8.
    try {
      JvmUtils.getRuntimeInfo().getDirectMemorySizeBytes();
    }
    catch (UnsupportedOperationException e) {
      Assumptions.assumeTrue(false, e::getMessage);
    }

    Assertions.assertThrows(ProvisionException.class, () -> {
      Properties props = new Properties();
      props.setProperty("druid.processing.buffer.sizeBytes", "3GiB");
      Injector injector1 = makeInjector(props);

      DruidProcessingConfig processingBufferConfig = injector1.getInstance(DruidProcessingConfig.class);
      BrokerProcessingModule module = new BrokerProcessingModule();
      module.getMergeBufferPool(processingBufferConfig, JvmUtils.getRuntimeInfo());
    });
  }

  private Injector makeInjector(Properties props)
  {

    Injector injector = ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(),
        ImmutableList.of(
            Modules.override(
                (binder) -> {
                  binder.bindConstant().annotatedWith(Names.named("serviceName")).to("test");
                  binder.bindConstant().annotatedWith(Names.named("servicePort")).to(0);
                  binder.bindConstant().annotatedWith(Names.named("tlsServicePort")).to(-1);
                  binder.bind(Properties.class).toInstance(props);
                },
                target
            ).with((binder) -> {
              binder.bind(CachePopulatorStats.class).toInstance(cachePopulatorStats);
              binder.bind(CacheConfig.class).toInstance(cacheConfig);
            })
        )
    );
    return injector;
  }
}
