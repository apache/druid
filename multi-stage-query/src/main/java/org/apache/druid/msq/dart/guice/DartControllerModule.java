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

package org.apache.druid.msq.dart.guice;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.inject.Binder;
import com.google.inject.Inject;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.multibindings.Multibinder;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.LifecycleModule;
import org.apache.druid.guice.ManageLifecycle;
import org.apache.druid.guice.annotations.EscalatedGlobal;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.guice.annotations.LoadScope;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutors;
import org.apache.druid.msq.dart.Dart;
import org.apache.druid.msq.dart.DartResourcePermissionMapper;
import org.apache.druid.msq.dart.controller.ControllerMessageListener;
import org.apache.druid.msq.dart.controller.ControllerThreadPool;
import org.apache.druid.msq.dart.controller.DartControllerContextFactory;
import org.apache.druid.msq.dart.controller.DartControllerContextFactoryImpl;
import org.apache.druid.msq.dart.controller.DartControllerRegistry;
import org.apache.druid.msq.dart.controller.DartMessageRelayFactoryImpl;
import org.apache.druid.msq.dart.controller.DartMessageRelays;
import org.apache.druid.msq.dart.controller.DartTableInputSpecSlicerProvider;
import org.apache.druid.msq.dart.controller.DartWorkerSyncer;
import org.apache.druid.msq.dart.controller.http.DartQueryInfo;
import org.apache.druid.msq.dart.controller.sql.DartRunningQueryProvider;
import org.apache.druid.msq.dart.controller.sql.DartSqlClientFactory;
import org.apache.druid.msq.dart.controller.sql.DartSqlClientFactoryImpl;
import org.apache.druid.msq.dart.controller.sql.DartSqlClients;
import org.apache.druid.msq.dart.controller.sql.DartSqlEngine;
import org.apache.druid.msq.dart.worker.DartWorkerService;
import org.apache.druid.msq.guice.MSQBinders;
import org.apache.druid.msq.rpc.ResourcePermissionMapper;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.rpc.ServiceClientFactory;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.query.RunningQueryProvider;
import org.apache.druid.sql.SqlStatementFactory;
import org.apache.druid.sql.SqlToolbox;
import org.apache.druid.sql.calcite.run.SqlEngine;

import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/**
 * Primary module for Brokers. Checks {@link DartModules#isDartEnabled(Properties)} before installing itself.
 */
@LoadScope(roles = NodeRole.BROKER_JSON_NAME)
public class DartControllerModule implements DruidModule
{
  @Inject
  private Properties properties;

  @Override
  public void configure(Binder binder)
  {
    if (DartModules.isDartEnabled(properties)) {
      binder.install(new ActualModule());
      if (SystemTableModule.isEnabled(properties)) {
        Multibinder.newSetBinder(binder, RunningQueryProvider.class)
                   .addBinding()
                   .to(DartRunningQueryProvider.class)
                   .in(LazySingleton.class);
      }
    }
  }

  public static class ActualModule implements Module
  {
    @Override
    public void configure(Binder binder)
    {
      JsonConfigProvider.bind(binder, DartModules.DART_PROPERTY_BASE + ".controller", DartControllerConfig.class);
      JsonConfigProvider.bind(binder, DartModules.DART_PROPERTY_BASE + ".query", DefaultQueryConfig.class, Dart.class);
      // Dart uses its own static DefaultQueryConfig rather than BrokerViewOfBrokerConfig because
      // DartSqlEngine.initContext() manages context merging independently for Dart queries.
      binder.bind(Key.get(QueryConfigProvider.class, Dart.class))
            .to(Key.get(DefaultQueryConfig.class, Dart.class));

      LifecycleModule.register(binder, DartSqlClients.class);
      LifecycleModule.register(binder, DartMessageRelays.class);
      LifecycleModule.register(binder, DartControllerRegistry.class);
      LifecycleModule.register(binder, DartWorkerSyncer.class);

      binder.bind(ControllerMessageListener.class).in(LazySingleton.class);
      binder.bind(DartMessageRelayFactoryImpl.class).in(LazySingleton.class);
      binder.bind(DartControllerContextFactory.class)
            .to(DartControllerContextFactoryImpl.class)
            .in(LazySingleton.class);
      binder.bind(DartSqlClientFactory.class)
            .to(DartSqlClientFactoryImpl.class)
            .in(LazySingleton.class);
      binder.bind(ResourcePermissionMapper.class)
            .annotatedWith(Dart.class)
            .to(DartResourcePermissionMapper.class);
      Multibinder.newSetBinder(binder, SqlEngine.class)
                 .addBinding()
                 .to(DartSqlEngine.class)
                 .in(LazySingleton.class);
      MSQBinders.inputSpecSlicerProviderBinder(binder, Dart.class)
                .addBinding()
                .to(DartTableInputSpecSlicerProvider.class)
                .in(LazySingleton.class);
    }

    @Provides
    @Dart
    @LazySingleton
    public SqlStatementFactory makeSqlStatementFactory(final DartSqlEngine engine, final SqlToolbox toolbox)
    {
      return new SqlStatementFactory(toolbox.withEngine(engine));
    }

    @Provides
    @ManageLifecycle
    public DartMessageRelays makeMessageRelays(
        final DruidNodeDiscoveryProvider discoveryProvider,
        final DartMessageRelayFactoryImpl messageRelayFactory
    )
    {
      return new DartMessageRelays(discoveryProvider, messageRelayFactory);
    }

    @Provides
    @ManageLifecycle
    public DartWorkerSyncer makeWorkerSyncer(
        final DartControllerRegistry controllerRegistry,
        final DruidNodeDiscoveryProvider discoveryProvider,
        @EscalatedGlobal final ServiceClientFactory clientFactory,
        @Json final ObjectMapper jsonMapper,
        @Self final DruidNode selfNode,
        final DartControllerConfig config,
        final ScheduledExecutorFactory execFactory
    )
    {
      return new DartWorkerSyncer(
          controllerRegistry,
          () -> discoveryProvider.getForServiceAndRoles(DartWorkerService.NAME, Set.of(NodeRole.HISTORICAL)),
          clientFactory,
          jsonMapper,
          selfNode.getHostAndPortToUse(),
          config,
          execFactory
      );
    }

    @Provides
    @Dart
    @ManageLifecycle
    public ControllerThreadPool makeControllerThreadPool(DartControllerConfig dartControllerConfig)
    {
      return new ControllerThreadPool(
          MoreExecutors.listeningDecorator(
              Execs.multiThreaded(
                  dartControllerConfig.getConcurrentQueries(),
                  "dart-controller-%s"
              )
          ),
          ScheduledExecutors.fixed(1, "dart-controller-timeout-%s")
      );
    }
  }

  @Override
  public List<? extends com.fasterxml.jackson.databind.Module> getJacksonModules()
  {
    return Collections.<com.fasterxml.jackson.databind.Module>singletonList(
        new SimpleModule("DartModule").registerSubtypes(
            new NamedType(
                DartQueryInfo.class,
                DartSqlEngine.NAME
            )
        )
    );
  }
}
