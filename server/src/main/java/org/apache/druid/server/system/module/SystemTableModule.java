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

package org.apache.druid.server.system.module;

import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.multibindings.MapBinder;
import com.google.inject.multibindings.Multibinder;
import org.apache.druid.guice.DruidBinders;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.server.NativeRunningQueryProvider;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.ServerPropertiesTableDataProvider;
import org.apache.druid.server.system.table.ServerPropertiesTableDescriptor;
import org.apache.druid.server.system.table.ServerSegmentsTableDescriptor;
import org.apache.druid.server.system.table.ServersTableDescriptor;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.apache.druid.server.system.table.SystemTableSegmentWrangler;
import org.apache.druid.server.system.table.query.QueriesTableDataProvider;
import org.apache.druid.server.system.table.query.QueriesTableDescriptor;
import org.apache.druid.server.system.table.query.RunningQueryProvider;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;

import java.util.Properties;

/**
 * Registers the segment wrangler that reads system tables, the descriptors of the native system tables, and the
 * {@code sys.server_properties} and {@code sys.queries} tables.
 *
 * <p>Table-specific integrations contribute their providers to the system-table multibinders on the services that
 * serve them, such as the {@code sys.supervisors} and {@code sys.tasks} providers on the Overlord.</p>
 */
public class SystemTableModule implements Module
{
  /**
   * Server property that enables running system-table queries on the Druid query engine. When it is off, servers don't
   * bind system tables or the endpoints that serve them, and the {@code useDruidEngineForSystemTables} query
   * context parameter has no effect.
   */
  public static final String ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY =
      "druid.query.enableDruidEngineForSystemTables";

  public static boolean isEnabled(final Properties properties)
  {
    return Boolean.parseBoolean(properties.getProperty(ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY, "false"));
  }

  @Override
  public void configure(final Binder binder)
  {
    DruidBinders.segmentWranglerBinder(binder)
                .addBinding(SystemTableDataSource.class)
                .to(SystemTableSegmentWrangler.class);
    binder.bind(SystemTableSegmentWrangler.class).in(LazySingleton.class);

    final MapBinder<String, SystemTableDescriptor> descriptorBinder = DruidBinders.systemTableDescriptorBinder(binder);
    descriptorBinder.addBinding(ServerPropertiesTableDescriptor.TABLE_NAME)
                    .toInstance(new ServerPropertiesTableDescriptor());
    descriptorBinder.addBinding(QueriesTableDescriptor.TABLE_NAME)
                    .toInstance(new QueriesTableDescriptor());
    // Only Brokers bind the providers of the segments, server_segments and servers tables, which read the Broker's views.
    descriptorBinder.addBinding(SegmentsTableDescriptor.TABLE_NAME)
                    .toInstance(new SegmentsTableDescriptor());
    descriptorBinder.addBinding(ServerSegmentsTableDescriptor.TABLE_NAME)
                    .toInstance(new ServerSegmentsTableDescriptor());
    descriptorBinder.addBinding(ServersTableDescriptor.TABLE_NAME)
                    .toInstance(new ServersTableDescriptor());
    // Only Brokers bind the provider of the query context parameters table, whose effective defaults are a Broker's.
    descriptorBinder.addBinding(QueryContextParametersTableDescriptor.TABLE_NAME)
                    .toInstance(new QueryContextParametersTableDescriptor());
    // Only Overlords bind the providers of sys.supervisors and sys.tasks, which read the Overlord's state.
    descriptorBinder.addBinding(SupervisorTableDescriptor.TABLE_NAME)
                    .toInstance(new SupervisorTableDescriptor());
    descriptorBinder.addBinding(TaskTableDescriptor.TABLE_NAME)
                    .toInstance(new TaskTableDescriptor());
    final MapBinder<String, SystemTableDataProvider> dataProviderBinder =
        MapBinder.newMapBinder(binder, String.class, SystemTableDataProvider.class);
    dataProviderBinder.addBinding(ServerPropertiesTableDescriptor.TABLE_NAME)
                      .to(ServerPropertiesTableDataProvider.class)
                      .in(LazySingleton.class);
    dataProviderBinder.addBinding(QueriesTableDescriptor.TABLE_NAME)
                      .to(QueriesTableDataProvider.class)
                      .in(LazySingleton.class);

    Multibinder.newSetBinder(binder, RunningQueryProvider.class)
               .addBinding()
               .to(NativeRunningQueryProvider.class)
               .in(LazySingleton.class);
  }
}
