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
import com.google.inject.Key;
import com.google.inject.ProvisionException;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import org.apache.druid.discovery.DataNodeService;
import org.apache.druid.error.ExceptionMatcher;
import org.apache.druid.guice.annotations.EphemeralStorageLoading;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.segment.loading.SegmentLoaderConfig;
import org.apache.druid.segment.loading.StorageLoadingThreadPool;
import org.apache.druid.segment.loading.StorageLocationConfig;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.coordination.DruidServerMetadata;
import org.apache.druid.server.coordination.ServerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.util.Collections;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class StorageNodeModuleTest
{
  private static final boolean INJECT_SERVER_TYPE_CONFIG = true;

  private DruidNode self;
  private ServerTypeConfig serverTypeConfig;
  @Mock
  private DruidProcessingConfig druidProcessingConfig;
  @Mock
  private SegmentLoaderConfig segmentLoaderConfig;
  @Mock
  private StorageLocationConfig storageLocation;

  private StorageNodeModule target;

  @BeforeEach
  public void setUp()
  {
    self = new DruidNode("test", "test-host", true, 80, 443, false, true);
    serverTypeConfig = new ServerTypeConfig(ServerType.HISTORICAL);

    Mockito.lenient().when(segmentLoaderConfig.getLocations()).thenReturn(Collections.singletonList(storageLocation));

    target = new StorageNodeModule();
  }

  @Test
  public void testIsSegmentCacheConfiguredIsInjected()
  {
    Boolean isSegmentCacheConfigured = injector().getInstance(
        Key.get(Boolean.class, Names.named(StorageNodeModule.IS_SEGMENT_CACHE_CONFIGURED))
    );
    Assertions.assertNotNull(isSegmentCacheConfigured);
    Assertions.assertTrue(isSegmentCacheConfigured);
  }

  @Test
  public void testIsSegmentCacheConfiguredWithNoLocationsConfiguredIsInjected()
  {
    mockSegmentCacheNotConfigured();
    Boolean isSegmentCacheConfigured = injector().getInstance(
        Key.get(Boolean.class, Names.named(StorageNodeModule.IS_SEGMENT_CACHE_CONFIGURED))
    );
    Assertions.assertNotNull(isSegmentCacheConfigured);
    Assertions.assertFalse(isSegmentCacheConfigured);
  }

  @Test
  public void getDataNodeServiceWithNoServerTypeConfigShouldThrowProvisionException()
  {
    Injector injector = makeInjector(!INJECT_SERVER_TYPE_CONFIG);

    ExceptionMatcher
        .of(ProvisionException.class)
        .expectMessageContains("Must override the binding for ServerTypeConfig if you want a DataNodeService.")
        .assertThrowsAndMatches(() -> injector.getInstance(DataNodeService.class));
  }

  @Test
  public void getDataNodeServiceWithNoSegmentCacheConfiguredThrowProvisionException()
  {
    mockSegmentCacheNotConfigured();

    ExceptionMatcher
        .of(ProvisionException.class)
        .expectMessageContains("druid.segmentCache.locations must be set on historicals.")
        .assertThrowsAndMatches(() -> injector().getInstance(DataNodeService.class));
  }

  @Test
  public void getDataNodeServiceIsInjectedAsSingleton()
  {
    final Injector injector = injector();

    DataNodeService dataNodeService = injector.getInstance(DataNodeService.class);
    Assertions.assertNotNull(dataNodeService);

    DataNodeService other = injector.getInstance(DataNodeService.class);
    Assertions.assertSame(dataNodeService, other);
  }

  @Test
  public void getDataNodeServiceIsInjectedAndDiscoverable()
  {
    DataNodeService dataNodeService = injector().getInstance(DataNodeService.class);
    Assertions.assertNotNull(dataNodeService);
    Assertions.assertTrue(dataNodeService.isDiscoverable());
  }

  @Test
  public void getDataNodeServiceWithSegmentCacheNotConfiguredIsInjectedAndDiscoverable()
  {
    mockSegmentCacheNotConfigured();
    serverTypeConfig = new ServerTypeConfig(ServerType.BROKER);
    DataNodeService dataNodeService = injector().getInstance(DataNodeService.class);
    Assertions.assertNotNull(dataNodeService);
    Assertions.assertFalse(dataNodeService.isDiscoverable());
  }

  @ParameterizedTest
  @EnumSource(value = ServerType.class, names = {"HISTORICAL", "BROKER", "INDEXER_EXECUTOR", "REALTIME"})
  public void testNodeAnnouncesDeepStoragePathCacheEntries(ServerType serverType)
  {
    Mockito.when(segmentLoaderConfig.isDeepStoragePathCacheEntries()).thenReturn(true);
    serverTypeConfig = new ServerTypeConfig(serverType);
    final Injector injector = injector();

    Assertions.assertTrue(injector.getInstance(DataNodeService.class).isDeepStoragePathCacheEntries());
    Assertions.assertTrue(injector.getInstance(DruidServerMetadata.class).isDeepStoragePathCacheEntries());
  }

  @Test
  public void testNodeDoesNotAnnounceDeepStoragePathCacheEntriesUnlessConfigured()
  {
    final Injector injector = injector();

    Assertions.assertFalse(injector.getInstance(DataNodeService.class).isDeepStoragePathCacheEntries());
    Assertions.assertFalse(injector.getInstance(DruidServerMetadata.class).isDeepStoragePathCacheEntries());
  }

  @Test
  public void testNodeWithEphemeralCacheDoesNotAnnounceDeepStoragePathCacheEntries()
  {
    Mockito.when(segmentLoaderConfig.isDeepStoragePathCacheEntries()).thenReturn(true);
    Mockito.when(segmentLoaderConfig.isVirtualStorageEphemeral()).thenReturn(true);
    final Injector injector = injector();

    Assertions.assertFalse(injector.getInstance(DataNodeService.class).isDeepStoragePathCacheEntries());
    Assertions.assertFalse(injector.getInstance(DruidServerMetadata.class).isDeepStoragePathCacheEntries());
  }

  @Test
  public void testDruidServerMetadataIsInjectedAsSingleton()
  {
    final Injector injector = injector();
    DruidServerMetadata druidServerMetadata = injector.getInstance(DruidServerMetadata.class);
    Assertions.assertNotNull(druidServerMetadata);

    DruidServerMetadata other = injector.getInstance(DruidServerMetadata.class);
    Assertions.assertSame(druidServerMetadata, other);
  }

  @Test
  public void testDruidServerMetadataWithNoServerTypeConfigShouldThrowProvisionException()
  {
    Injector injector = makeInjector(!INJECT_SERVER_TYPE_CONFIG);

    ExceptionMatcher
        .of(ProvisionException.class)
        .expectMessageContains("Must override the binding for ServerTypeConfig if you want a DruidServerMetadata.")
        .assertThrowsAndMatches(() -> injector.getInstance(DruidServerMetadata.class));
  }

  @Test
  public void testEphemeralStorageLoadingThreadPoolIsInjectedAndAvailable()
  {
    // The qualified ephemeral loading pool must resolve from the core injector (StorageNodeModule is universal via
    // CoreInjectorBuilder), so SegmentCacheManagerFactory's @Inject constructor can be satisfied on every process.
    // The provider forces virtual storage via config.toEphemeralVirtualStorage() regardless of the node's flag.
    Mockito.when(segmentLoaderConfig.toEphemeralVirtualStorage())
           .thenReturn(SegmentLoaderConfig.builder().virtualStorage(true).build());

    final StorageLoadingThreadPool pool = injector().getInstance(
        Key.get(StorageLoadingThreadPool.class, EphemeralStorageLoading.class)
    );
    try {
      Assertions.assertTrue(pool.isAvailable());
    }
    finally {
      pool.stop();
    }
  }

  private Injector injector()
  {
    return makeInjector(INJECT_SERVER_TYPE_CONFIG);
  }

  private Injector makeInjector(boolean withServerTypeConfig)
  {
    return ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(), (ImmutableList.of(Modules.override(
            (binder) -> {
              binder.bind(DruidNode.class).annotatedWith(Self.class).toInstance(self);
              binder.bindConstant().annotatedWith(Names.named("serviceName")).to("test");
              binder.bindConstant().annotatedWith(Names.named("servicePort")).to(0);
              binder.bindConstant().annotatedWith(Names.named("tlsServicePort")).to(-1);
              binder.bind(DruidProcessingConfig.class).toInstance(druidProcessingConfig);
            },
            target).with(
                (binder) -> {
                  binder.bind(SegmentLoaderConfig.class).toInstance(segmentLoaderConfig);
                  if (withServerTypeConfig) {
                    binder.bind(ServerTypeConfig.class).toInstance(serverTypeConfig);
                  }
                }
                )
        )));
  }

  private void mockSegmentCacheNotConfigured()
  {
    Mockito.doReturn(Collections.emptyList()).when(segmentLoaderConfig).getLocations();
  }
}
