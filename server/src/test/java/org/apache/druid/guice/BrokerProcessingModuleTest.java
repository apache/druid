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
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.error.DruidException;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.query.BrokerParallelMergeConfig;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.utils.RuntimeInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.List;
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
    target.getIntermediateResultsPool(druidProcessingConfig, new RuntimeInfo());
  }


  @Test
  public void testMergeBufferPool()
  {
    DruidProcessingConfig druidProcessingConfig = injector.getInstance(DruidProcessingConfig.class);
    target.getMergeBufferPool(druidProcessingConfig, new RuntimeInfo());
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
      new RuntimeInfo().getDirectMemorySizeBytes();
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
      module.getMergeBufferPool(processingBufferConfig, new RuntimeInfo());
    });
  }

  @Test
  public void testIntermediateSizeBytesOnlyAffectsIntermediatePool()
  {
    final DruidProcessingConfig config = makeInjector(makeBufferProperties("64KiB"))
        .getInstance(DruidProcessingConfig.class);

    try (ResourceHolder<ByteBuffer> holder =
             target.getIntermediateResultsPool(config, new RuntimeInfo()).take()) {
      Assertions.assertEquals(64 * 1024, holder.get().capacity());
    }
    assertMergeBufferSize(config, 1024 * 1024);
  }

  @Test
  public void testIntermediatePoolUsesSizeBytesByDefault()
  {
    final DruidProcessingConfig config = makeInjector(makeBufferProperties(null))
        .getInstance(DruidProcessingConfig.class);

    try (ResourceHolder<ByteBuffer> holder =
             target.getIntermediateResultsPool(config, new RuntimeInfo()).take()) {
      Assertions.assertEquals(1024 * 1024, holder.get().capacity());
    }
    assertMergeBufferSize(config, 1024 * 1024);
  }

  /**
   * Two merge buffers of 1 MiB and one intermediate buffer of 64 KiB must fit, and one byte less must not.
   */
  @Test
  public void testMemoryCheckUsesIntermediateSizeBytes()
  {
    final DruidProcessingConfig config = makeInjector(makeBufferProperties("64KiB"))
        .getInstance(DruidProcessingConfig.class);
    final long memoryNeeded = 2 * 1024 * 1024 + 64 * 1024;

    Assertions.assertNotNull(target.getIntermediateResultsPool(config, new DirectMemoryRuntimeInfo(memoryNeeded)));
    final ProvisionException e = Assertions.assertThrows(
        ProvisionException.class,
        () -> target.getIntermediateResultsPool(config, new DirectMemoryRuntimeInfo(memoryNeeded - 1))
    );
    Assertions.assertTrue(
        e.getMessage().contains("druid.processing.buffer.intermediateSizeBytes[65,536]"),
        e.getMessage()
    );
  }

  @Test
  public void testAllocationFailureNamesServerAndSettings()
  {
    final DruidProcessingConfig config = makeInjector(makeBufferProperties("64KiB"))
        .getInstance(DruidProcessingConfig.class);
    final OutOfMemoryError oom = new OutOfMemoryError("Cannot reserve direct buffer memory");

    final DruidException e = BrokerProcessingModule.processingBufferAllocationFailure(config, oom);
    Assertions.assertEquals(
        "Not enough direct memory on broker to allocate a processing buffer of size[65,536]. "
        + "Increase -XX:MaxDirectMemorySize, or reduce druid.processing.buffer.intermediateSizeBytes, "
        + "druid.processing.buffer.sizeBytes, or druid.processing.numMergeBuffers. "
        + "Cause: Cannot reserve direct buffer memory",
        e.getMessage()
    );
    Assertions.assertEquals(DruidException.Persona.OPERATOR, e.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.CAPACITY_EXCEEDED, e.getCategory());
    Assertions.assertSame(oom, e.getCause());
  }

  private static Properties makeBufferProperties(@Nullable final String intermediateSizeBytes)
  {
    final Properties props = new Properties();
    props.setProperty("druid.processing.buffer.sizeBytes", "1MiB");
    props.setProperty("druid.processing.numMergeBuffers", "2");
    if (intermediateSizeBytes != null) {
      props.setProperty("druid.processing.buffer.intermediateSizeBytes", intermediateSizeBytes);
    }
    return props;
  }

  private void assertMergeBufferSize(final DruidProcessingConfig config, final int expectedSize)
  {
    final List<ReferenceCountingResourceHolder<ByteBuffer>> holders =
        target.getMergeBufferPool(config, new RuntimeInfo()).takeBatch(2);
    Assertions.assertEquals(2, holders.size());
    for (final ReferenceCountingResourceHolder<ByteBuffer> holder : holders) {
      Assertions.assertEquals(expectedSize, holder.get().capacity());
      holder.close();
    }
  }

  private static class DirectMemoryRuntimeInfo extends RuntimeInfo
  {
    private final long directMemorySizeBytes;

    private DirectMemoryRuntimeInfo(final long directMemorySizeBytes)
    {
      this.directMemorySizeBytes = directMemorySizeBytes;
    }

    @Override
    public long getDirectMemorySizeBytes()
    {
      return directMemorySizeBytes;
    }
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
