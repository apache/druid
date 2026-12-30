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

package org.apache.druid.cli;

import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.guice.annotations.JSR311Resource;
import org.apache.druid.server.QueryResource;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.query.SystemTableQueryResource;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.server.system.table.ServersTableDataProvider;
import org.apache.druid.server.system.table.ServersTableDescriptor;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.sql.calcite.schema.SegmentsTableDataProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Stream;

public class MainTest
{
  private static Stream<ServerRunnable> runnables()
  {
    return Stream.of(
        new CliOverlord(),
        new CliBroker(),
        new CliHistorical(),
        new CliCoordinator(),
        new CliMiddleManager(),
        new CliRouter(),
        new CliIndexer()
    );
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("runnables")
  public void testSimpleInjection(ServerRunnable runnable)
  {
    Assertions.assertNotNull(makeInjector(runnable));
  }

  /**
   * Jersey routes each request to a single root resource class, so an endpoint is unreachable if its path falls under
   * a more specific {@code @Path} of another resource class served by the same process.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("runnables")
  public void testNoShadowedEndpoints(final ServerRunnable runnable)
  {
    final Set<Class<?>> resources = makeInjector(runnable).getInstance(
        Key.get(new TypeLiteral<Set<Class<?>>>() {}, JSR311Resource.class)
    );
    Assertions.assertFalse(resources.isEmpty());

    final List<String> shadowedEndpoints = JerseyShadowedEndpoints.find(resources);
    Assertions.assertTrue(
        shadowedEndpoints.isEmpty(),
        () -> "Unreachable endpoints:\n" + String.join("\n", shadowedEndpoints)
    );
  }

  private static Injector makeInjector(final ServerRunnable runnable)
  {
    final Injector startupInjector = GuiceInjectors.makeStartupInjector();
    startupInjector.injectMembers(runnable);
    return runnable.makeInjector(runnable.getNodeRoles(new Properties()));
  }

  @Test
  public void testMiddleManagerNativeServerPropertiesInjection()
  {
    // The startup injector reads system properties.
    System.setProperty(SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY, "true");
    try {
      final Injector middleManagerInjector = makeInjector(new CliMiddleManager());

      // Middle Managers expose /druid/v2 through the resource restricted to internal system-table scans.
      final Set<Class<?>> jerseyResources =
          middleManagerInjector.getInstance(Key.get(new TypeLiteral<>() {}, JSR311Resource.class));
      Assertions.assertTrue(jerseyResources.contains(SystemTableQueryResource.class));
      Assertions.assertFalse(jerseyResources.contains(QueryResource.class));
      Assertions.assertTrue(
          systemTableDataProviders(middleManagerInjector).containsKey(ServerPropertiesTableDescriptor.TABLE_NAME)
      );
    }
    finally {
      System.clearProperty(SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY);
    }
  }

  @Test
  public void testBrokerNativeSegmentsProviderInjection()
  {
    // The startup injector reads system properties.
    System.setProperty(SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY, "true");
    try {
      final CliBroker broker = new CliBroker();
      final Injector injector = GuiceInjectors.makeStartupInjector();
      injector.injectMembers(broker);

      final Injector brokerInjector = broker.makeInjector(broker.getNodeRoles(new Properties()));
      final SystemTableDataProvider provider = systemTableDataProviders(brokerInjector)
          .get(SegmentsTableDescriptor.TABLE_NAME);

      Assertions.assertInstanceOf(SegmentsTableDataProvider.class, provider);
      Assertions.assertInstanceOf(
          ServersTableDataProvider.class,
          systemTableDataProviders(brokerInjector).get(ServersTableDescriptor.TABLE_NAME)
      );
    }
    finally {
      System.clearProperty(SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY);
    }
  }

  private static Map<String, SystemTableDataProvider> systemTableDataProviders(final Injector injector)
  {
    return injector.getInstance(Key.get(new TypeLiteral<>() {}));
  }
}
