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

package org.apache.druid.client;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import com.google.inject.util.Modules;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.StartupInjectorBuilder;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.CoreInjectorBuilder;
import org.apache.druid.java.util.common.lifecycle.Lifecycle;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.server.metrics.HttpClientPoolRegistry;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 */
public class HttpServerInventoryViewConfigTest
{
  @Test
  public void testFilteredInventoryUsesSeparateBloomPool() throws Exception
  {
    final CoreInjectorBuilder builder = new CoreInjectorBuilder(
        new StartupInjectorBuilder().build(),
        Set.of(NodeRole.BROKER)
    ).forServer();
    final Injector injector = Guice.createInjector(Modules.override(builder.modules()).with(binder -> {
      binder.bind(DruidNodeDiscoveryProvider.class).toInstance(Mockito.mock(DruidNodeDiscoveryProvider.class));
      binder.bind(new TypeLiteral<Set<NodeRole>>() {}).annotatedWith(Self.class).toInstance(Set.of(NodeRole.BROKER));
      binder.bindConstant().annotatedWith(Names.named("serviceName")).to("druid/broker");
      binder.bindConstant().annotatedWith(Names.named("servicePort")).to(8082);
      binder.bindConstant().annotatedWith(Names.named("tlsServicePort")).to(8282);
    }));
    final Lifecycle lifecycle = injector.getInstance(Lifecycle.class);
    lifecycle.start();
    try {
      injector.getInstance(FilteredServerInventoryViewProvider.class).get();
      final var pools = injector.getInstance(HttpClientPoolRegistry.class).getPools();
      Assertions.assertTrue(pools.containsKey("escalatedClient"));
      Assertions.assertTrue(pools.containsKey("bloomFilterHttpClient"));
      Assertions.assertNotSame(pools.get("escalatedClient"), pools.get("bloomFilterHttpClient"));
    }
    finally {
      lifecycle.stop();
    }
  }

  @Test
  public void testDeserializationWithDefaults() throws Exception
  {
    String json = "{}";

    HttpServerInventoryViewConfig config = TestHelper.makeJsonMapper().readValue(json, HttpServerInventoryViewConfig.class);

    Assertions.assertEquals(TimeUnit.MINUTES.toMillis(4), config.getServerTimeout());
    Assertions.assertEquals(TimeUnit.MINUTES.toMillis(1), config.getServerUnstabilityTimeout());
    Assertions.assertEquals(5, config.getNumThreads());
  }

  @Test
  public void testDeserializationWithNonDefaults() throws Exception
  {
    String json = "{\n"
                  + "  \"serverTimeout\": \"PT2M\",\n"
                  + "  \"serverUnstabilityTimeout\": \"PT3M\",\n"
                  + "  \"numThreads\": 7\n"
                  + "}";

    HttpServerInventoryViewConfig config = TestHelper.makeJsonMapper().readValue(json, HttpServerInventoryViewConfig.class);

    Assertions.assertEquals(TimeUnit.MINUTES.toMillis(2), config.getServerTimeout());
    Assertions.assertEquals(TimeUnit.MINUTES.toMillis(3), config.getServerUnstabilityTimeout());
    Assertions.assertEquals(7, config.getNumThreads());
  }
}
