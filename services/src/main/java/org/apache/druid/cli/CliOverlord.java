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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.rvesse.airline.annotations.Command;
import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Binder;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.TypeLiteral;
import com.google.inject.multibindings.MapBinder;
import com.google.inject.multibindings.Multibinder;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import com.google.inject.util.Providers;
import org.apache.druid.client.indexing.IndexingService;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.DerbyTaskStorageModule;
import org.apache.druid.guice.IndexingServiceInputSourceModule;
import org.apache.druid.guice.IndexingServiceModuleHelper;
import org.apache.druid.guice.IndexingServiceTaskLogsModule;
import org.apache.druid.guice.IndexingServiceTuningConfigModule;
import org.apache.druid.guice.JacksonConfigProvider;
import org.apache.druid.guice.Jerseys;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.LifecycleModule;
import org.apache.druid.guice.ListProvider;
import org.apache.druid.guice.ManageLifecycle;
import org.apache.druid.guice.MetadataManagerModule;
import org.apache.druid.guice.NativeQueryEngineModule;
import org.apache.druid.guice.PolyBind;
import org.apache.druid.guice.RegexEngineModule;
import org.apache.druid.guice.SupervisorModule;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.indexing.common.RetryPolicyFactory;
import org.apache.druid.indexing.common.TaskStorageDirTracker;
import org.apache.druid.indexing.common.actions.LocalTaskActionClientFactory;
import org.apache.druid.indexing.common.actions.TaskActionClientFactory;
import org.apache.druid.indexing.common.actions.TaskActionToolbox;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.indexing.common.config.TaskStorageConfig;
import org.apache.druid.indexing.common.stats.DropwizardRowIngestionMetersFactory;
import org.apache.druid.indexing.common.task.NoopTaskContextEnricher;
import org.apache.druid.indexing.common.task.TaskContextEnricher;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexSupervisorTaskClientProvider;
import org.apache.druid.indexing.common.task.batch.parallel.ShuffleClient;
import org.apache.druid.indexing.common.tasklogs.SwitchingTaskLogStreamer;
import org.apache.druid.indexing.common.tasklogs.TaskRunnerTaskLogStreamer;
import org.apache.druid.indexing.compact.CompactionScheduler;
import org.apache.druid.indexing.compact.DruidInputSourceFactory;
import org.apache.druid.indexing.compact.OverlordCompactionScheduler;
import org.apache.druid.indexing.overlord.DruidOverlord;
import org.apache.druid.indexing.overlord.ForkingTaskRunnerFactory;
import org.apache.druid.indexing.overlord.GlobalTaskLockbox;
import org.apache.druid.indexing.overlord.HeapMemoryTaskStorage;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageAdapter;
import org.apache.druid.indexing.overlord.LeaderOverlordService;
import org.apache.druid.indexing.overlord.MetadataTaskStorage;
import org.apache.druid.indexing.overlord.OverlordMode;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.indexing.overlord.TaskQueryTool;
import org.apache.druid.indexing.overlord.TaskRunnerFactory;
import org.apache.druid.indexing.overlord.TaskStorage;
import org.apache.druid.indexing.overlord.autoscaling.PendingTaskBasedWorkerProvisioningConfig;
import org.apache.druid.indexing.overlord.autoscaling.PendingTaskBasedWorkerProvisioningStrategy;
import org.apache.druid.indexing.overlord.autoscaling.ProvisioningSchedulerConfig;
import org.apache.druid.indexing.overlord.autoscaling.ProvisioningStrategy;
import org.apache.druid.indexing.overlord.autoscaling.SimpleWorkerProvisioningConfig;
import org.apache.druid.indexing.overlord.autoscaling.SimpleWorkerProvisioningStrategy;
import org.apache.druid.indexing.overlord.config.DefaultTaskConfig;
import org.apache.druid.indexing.overlord.config.IndexingStateCleanupConfig;
import org.apache.druid.indexing.overlord.config.OverlordKillConfigs;
import org.apache.druid.indexing.overlord.config.TaskLockConfig;
import org.apache.druid.indexing.overlord.config.TaskQueueConfig;
import org.apache.druid.indexing.overlord.duty.KillUnreferencedIndexingState;
import org.apache.druid.indexing.overlord.duty.OverlordDuty;
import org.apache.druid.indexing.overlord.duty.TaskLogAutoCleaner;
import org.apache.druid.indexing.overlord.duty.TaskLogAutoCleanerConfig;
import org.apache.druid.indexing.overlord.duty.UnusedSegmentCountReporter;
import org.apache.druid.indexing.overlord.duty.UnusedSegmentsKiller;
import org.apache.druid.indexing.overlord.hrtr.HttpRemoteTaskRunnerFactory;
import org.apache.druid.indexing.overlord.hrtr.HttpRemoteTaskRunnerResource;
import org.apache.druid.indexing.overlord.http.OverlordCompactionResource;
import org.apache.druid.indexing.overlord.http.OverlordDataSourcesResource;
import org.apache.druid.indexing.overlord.http.OverlordRedirectInfo;
import org.apache.druid.indexing.overlord.http.OverlordResource;
import org.apache.druid.indexing.overlord.sampler.SamplerModule;
import org.apache.druid.indexing.overlord.setup.WorkerBehaviorConfig;
import org.apache.druid.indexing.overlord.supervisor.SupervisorManager;
import org.apache.druid.indexing.overlord.supervisor.SupervisorResource;
import org.apache.druid.indexing.overlord.supervisor.SupervisorsTableDataProvider;
import org.apache.druid.indexing.overlord.task.TasksTableDataProvider;
import org.apache.druid.indexing.scheduledbatch.ScheduledBatchTaskManager;
import org.apache.druid.indexing.worker.config.WorkerConfig;
import org.apache.druid.indexing.worker.shuffle.DeepStorageIntermediaryDataManager;
import org.apache.druid.indexing.worker.shuffle.IntermediaryDataManager;
import org.apache.druid.indexing.worker.shuffle.LocalIntermediaryDataManager;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.metadata.input.InputSourceModule;
import org.apache.druid.msq.guice.MSQDurableStorageModule;
import org.apache.druid.msq.guice.MSQExternalDataSourceModule;
import org.apache.druid.msq.guice.MSQIndexingModule;
import org.apache.druid.msq.indexing.MSQRunningQueryProvider;
import org.apache.druid.query.lookup.LookupSerdeModule;
import org.apache.druid.segment.incremental.RowIngestionMetersFactory;
import org.apache.druid.segment.realtime.ChatHandlerProvider;
import org.apache.druid.segment.realtime.appenderator.AppenderatorsManager;
import org.apache.druid.segment.realtime.appenderator.DummyForInjectionAppenderatorsManager;
import org.apache.druid.server.compaction.CompactionStatusTracker;
import org.apache.druid.server.coordinator.DruidCompactionConfig;
import org.apache.druid.server.http.RedirectFilter;
import org.apache.druid.server.http.RedirectInfo;
import org.apache.druid.server.http.SelfDiscoveryResource;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.initialization.jetty.JettyBindings;
import org.apache.druid.server.initialization.jetty.JettyServerInitUtils;
import org.apache.druid.server.initialization.jetty.JettyServerInitializer;
import org.apache.druid.server.metrics.ServiceStatusMonitor;
import org.apache.druid.server.metrics.SupervisorStatsProvider;
import org.apache.druid.server.metrics.TaskCountStatsProvider;
import org.apache.druid.server.metrics.TaskSlotCountStatsProvider;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationUtils;
import org.apache.druid.server.security.Authenticator;
import org.apache.druid.server.security.AuthenticatorMapper;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.query.RunningQueryProvider;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;
import org.apache.druid.storage.local.LocalTmpStorageConfig;
import org.apache.druid.tasklogs.TaskLogStreamer;
import org.apache.druid.tasklogs.TaskLogs;
import org.eclipse.jetty.ee8.servlet.DefaultServlet;
import org.eclipse.jetty.ee8.servlet.FilterHolder;
import org.eclipse.jetty.ee8.servlet.ServletContextHandler;
import org.eclipse.jetty.ee8.servlet.ServletHolder;
import org.eclipse.jetty.rewrite.handler.RewriteHandler;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Server;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 */
@Command(
    name = "overlord",
    description = "Runs an Overlord node, see https://druid.apache.org/docs/latest/Indexing-Service.html for a description"
)
public class CliOverlord extends ServerRunnable
{
  private static final Logger log = new Logger(CliOverlord.class);
  private static final String DEFAULT_SERVICE_NAME = "druid/overlord";

  protected static final List<String> UNSECURED_PATHS = ImmutableList.of(
      "/druid/indexer/v1/isLeader",
      "/status/health",
      "/status/ready"
  );

  private Properties properties;

  public CliOverlord()
  {
    super(log);
  }

  @Override
  protected Set<NodeRole> getNodeRoles(Properties properties)
  {
    return ImmutableSet.of(NodeRole.OVERLORD);
  }

  @Override
  protected List<? extends Module> getModules()
  {
    return getModules(true);
  }

  @Inject
  public void configure(Properties properties)
  {
    this.properties = properties;
  }

  protected List<? extends Module> getModules(final boolean standalone)
  {
    final ImmutableList.Builder<Module> modules = ImmutableList.builder();
    modules.add(new DerbyTaskStorageModule());
    modules.add(standalone ? new MetadataManagerModule() : binder -> {});
    if (standalone && SystemTableModule.isEnabled(properties)) {
      modules.add(NativeQueryEngineModule.builder().scanOnly().enableSystemTableQuery(true).build());
    }
    modules.add(
        new Module()
        {
          @Override
          public void configure(Binder binder)
          {
            if (SystemTableModule.isEnabled(properties)) {
              final MapBinder<String, SystemTableDataProvider> dataProviderBinder = MapBinder.newMapBinder(
                  binder,
                  String.class,
                  SystemTableDataProvider.class
              );
              dataProviderBinder.addBinding(SupervisorTableDescriptor.TABLE_NAME)
                                .to(SupervisorsTableDataProvider.class)
                                .in(LazySingleton.class);
              dataProviderBinder.addBinding(TaskTableDescriptor.TABLE_NAME)
                                .to(TasksTableDataProvider.class)
                                .in(LazySingleton.class);
            }

            validateCentralizedDatasourceSchemaConfig(properties);

            if (standalone) {
              binder.bindConstant()
                    .annotatedWith(Names.named("serviceName"))
                    .to(DEFAULT_SERVICE_NAME);
              binder.bindConstant().annotatedWith(Names.named("servicePort")).to(8090);
              binder.bindConstant().annotatedWith(Names.named("tlsServicePort")).to(8290);

              binder.bind(CompactionStatusTracker.class).in(LazySingleton.class);
            }

            binder.bind(OverlordMode.class)
                  .toInstance(standalone ? OverlordMode.STANDALONE : OverlordMode.EMBEDDED_IN_COORDINATOR);
            JsonConfigProvider.bind(binder, "druid.indexer.queue", TaskQueueConfig.class);
            JsonConfigProvider.bind(binder, "druid.indexer.tasklock", TaskLockConfig.class);
            JsonConfigProvider.bind(binder, "druid.indexer.task", TaskConfig.class);
            JsonConfigProvider.bind(binder, "druid.indexer.task.default", DefaultTaskConfig.class);
            binder.bind(RetryPolicyFactory.class).in(LazySingleton.class);

            binder.bind(DruidOverlord.class).in(ManageLifecycle.class);
            binder.bind(TaskMaster.class).in(ManageLifecycle.class);
            if (SystemTableModule.isEnabled(properties)) {
              Multibinder.newSetBinder(binder, RunningQueryProvider.class)
                         .addBinding()
                         .to(MSQRunningQueryProvider.class)
                         .in(LazySingleton.class);
            }
            binder.bind(TaskCountStatsProvider.class).to(TaskMaster.class);
            binder.bind(TaskSlotCountStatsProvider.class).to(TaskMaster.class);
            binder.bind(SupervisorStatsProvider.class).to(SupervisorManager.class);

            binder.bind(TaskLogStreamer.class)
                  .to(SwitchingTaskLogStreamer.class)
                  .in(LazySingleton.class);
            binder.bind(new TypeLiteral<List<TaskLogStreamer>>() {})
                  .toProvider(new ListProvider<TaskLogStreamer>().add(TaskLogs.class))
                  .in(LazySingleton.class);

            binder.bind(TaskLogStreamer.class)
                  .annotatedWith(Names.named("taskstreamer"))
                  .to(TaskRunnerTaskLogStreamer.class)
                  .in(LazySingleton.class);

            binder.bind(TaskActionClientFactory.class).to(LocalTaskActionClientFactory.class).in(LazySingleton.class);
            binder.bind(TaskActionToolbox.class).in(LazySingleton.class);
            binder.bind(GlobalTaskLockbox.class).in(LazySingleton.class);
            binder.bind(TaskQueryTool.class).in(LazySingleton.class);
            binder.bind(IndexerMetadataStorageAdapter.class).in(LazySingleton.class);
            binder.bind(CompactionScheduler.class).to(OverlordCompactionScheduler.class).in(ManageLifecycle.class);
            binder.bind(DruidInputSourceFactory.class).in(LazySingleton.class);
            binder.bind(ScheduledBatchTaskManager.class).in(LazySingleton.class);
            binder.bind(SupervisorManager.class).in(LazySingleton.class);

            binder.bind(ParallelIndexSupervisorTaskClientProvider.class).toProvider(Providers.of(null));
            binder.bind(ShuffleClient.class).toProvider(Providers.of(null));
            binder.bind(ChatHandlerProvider.class).in(LazySingleton.class);

            // Bind the schedulers as impls of LeaderOverlordService
            final Multibinder<LeaderOverlordService> leaderServiceBinder =
                Multibinder.newSetBinder(binder, LeaderOverlordService.class);
            leaderServiceBinder.addBinding().to(CompactionScheduler.class);
            leaderServiceBinder.addBinding().to(ScheduledBatchTaskManager.class);

            CliPeon.bindDataSegmentKiller(binder);

            PolyBind.createChoice(
                binder,
                "druid.indexer.task.rowIngestionMeters.type",
                Key.get(RowIngestionMetersFactory.class),
                Key.get(DropwizardRowIngestionMetersFactory.class)
            );
            final MapBinder<String, RowIngestionMetersFactory> rowIngestionMetersHandlerProviderBinder =
                PolyBind.optionBinder(binder, Key.get(RowIngestionMetersFactory.class));
            rowIngestionMetersHandlerProviderBinder
                .addBinding("dropwizard")
                .to(DropwizardRowIngestionMetersFactory.class)
                .in(LazySingleton.class);
            binder.bind(DropwizardRowIngestionMetersFactory.class).in(LazySingleton.class);

            PolyBind.optionBinder(binder, Key.get(TaskContextEnricher.class))
                    .addBinding(NoopTaskContextEnricher.TYPE)
                    .to(NoopTaskContextEnricher.class)
                    .in(LazySingleton.class);

            PolyBind.createChoiceWithDefault(
                binder,
                "druid.indexer.task.contextenricher.type",
                Key.get(TaskContextEnricher.class),
                NoopTaskContextEnricher.TYPE
            );

            configureTaskStorage(binder);
            configureIntermediaryData(binder);
            configureAutoscale(binder);
            binder.install(runnerConfigModule());
            configureOverlordHelpers(binder);

            if (standalone) {
              binder.bind(RedirectFilter.class).in(LazySingleton.class);
              binder.bind(RedirectInfo.class).to(OverlordRedirectInfo.class).in(LazySingleton.class);
              binder.bind(JettyServerInitializer.class)
                    .to(OverlordJettyServerInitializer.class)
                    .in(LazySingleton.class);
            }

            configureOverlordWebResources(binder);

            binder.bind(AppenderatorsManager.class)
                  .to(DummyForInjectionAppenderatorsManager.class)
                  .in(LazySingleton.class);

            if (standalone) {
              LifecycleModule.register(binder, Server.class);

              bindAnnouncer(
                  binder,
                  IndexingService.class,
                  DiscoverySideEffectsProvider.create()
              );
            }

            Jerseys.addResource(binder, SelfDiscoveryResource.class);
            LifecycleModule.registerKey(binder, Key.get(SelfDiscoveryResource.class));

            binder.bind(LocalTmpStorageConfig.class)
                  .toProvider(new LocalTmpStorageConfig.DefaultLocalTmpStorageConfigProvider("overlord"))
                  .in(LazySingleton.class);
          }

          private void configureTaskStorage(Binder binder)
          {
            JsonConfigProvider.bind(binder, "druid.indexer.storage", TaskStorageConfig.class);

            PolyBind.createChoice(
                binder,
                "druid.indexer.storage.type",
                Key.get(TaskStorage.class),
                Key.get(HeapMemoryTaskStorage.class)
            );
            final MapBinder<String, TaskStorage> storageBinder =
                PolyBind.optionBinder(binder, Key.get(TaskStorage.class));

            storageBinder.addBinding("local").to(HeapMemoryTaskStorage.class);
            binder.bind(HeapMemoryTaskStorage.class).in(LazySingleton.class);

            storageBinder.addBinding("metadata").to(MetadataTaskStorage.class).in(ManageLifecycle.class);
            binder.bind(MetadataTaskStorage.class).in(LazySingleton.class);
          }
          private void configureIntermediaryData(Binder binder)
          {
            PolyBind.createChoice(
                binder,
                "druid.processing.intermediaryData.storage.type",
                Key.get(IntermediaryDataManager.class),
                Key.get(LocalIntermediaryDataManager.class)
            );
            final MapBinder<String, IntermediaryDataManager> biddy = PolyBind.optionBinder(
                binder,
                Key.get(IntermediaryDataManager.class)
            );
            biddy.addBinding("local").to(LocalIntermediaryDataManager.class);
            biddy.addBinding("deepstore").to(DeepStorageIntermediaryDataManager.class).in(LazySingleton.class);
          }

          private Module runnerConfigModule()
          {
            return new Module()
            {
              @Override
              public void configure(Binder binder)
              {
                JsonConfigProvider.bind(binder, "druid.worker", WorkerConfig.class);

                PolyBind.createChoice(
                    binder,
                    "druid.indexer.runner.type",
                    Key.get(TaskRunnerFactory.class),
                    Key.get(HttpRemoteTaskRunnerFactory.class)
                );
                final MapBinder<String, TaskRunnerFactory> biddy = PolyBind.optionBinder(
                    binder,
                    Key.get(TaskRunnerFactory.class)
                );

                IndexingServiceModuleHelper.configureTaskRunnerConfigs(binder);
                biddy.addBinding("local").to(ForkingTaskRunnerFactory.class);
                binder.bind(ForkingTaskRunnerFactory.class).in(LazySingleton.class);

                biddy.addBinding(HttpRemoteTaskRunnerFactory.TYPE_NAME)
                     .to(HttpRemoteTaskRunnerFactory.class)
                     .in(LazySingleton.class);
                binder.bind(HttpRemoteTaskRunnerFactory.class).in(LazySingleton.class);

                JacksonConfigProvider.bind(binder, WorkerBehaviorConfig.CONFIG_KEY, WorkerBehaviorConfig.class, null);
                JacksonConfigProvider.bind(
                    binder,
                    DruidCompactionConfig.CONFIG_KEY,
                    DruidCompactionConfig.class,
                    DruidCompactionConfig.empty()
                );
              }

              @Provides
              @ManageLifecycle
              public TaskStorageDirTracker getTaskStorageDirTracker(WorkerConfig workerConfig, TaskConfig taskConfig)
              {
                return TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig);
              }

              @Provides
              @LazySingleton
              public IndexingStateCleanupConfig provideIndexingStateCleanupConfig(OverlordKillConfigs killConfigs)
              {
                return killConfigs.indexingStates();
              }

              @Provides
              @LazySingleton
              @Named(ServiceStatusMonitor.HEARTBEAT_TAGS_BINDING)
              public Supplier<Map<String, Object>> getHeartbeatSupplier(DruidOverlord overlord)
              {
                return () -> {
                  Map<String, Object> heartbeatTags = new HashMap<>();
                  heartbeatTags.put("leader", overlord.isLeader() ? 1 : 0);

                  return heartbeatTags;
                };
              }
            };
          }

          private void configureAutoscale(Binder binder)
          {
            JsonConfigProvider.bind(binder, "druid.indexer.autoscale", ProvisioningSchedulerConfig.class);
            JsonConfigProvider.bind(
                binder,
                "druid.indexer.autoscale",
                PendingTaskBasedWorkerProvisioningConfig.class
            );
            JsonConfigProvider.bind(binder, "druid.indexer.autoscale", SimpleWorkerProvisioningConfig.class);

            PolyBind.createChoice(
                binder,
                "druid.indexer.autoscale.strategy.type",
                Key.get(ProvisioningStrategy.class),
                Key.get(SimpleWorkerProvisioningStrategy.class)
            );
            final MapBinder<String, ProvisioningStrategy> biddy = PolyBind.optionBinder(
                binder,
                Key.get(ProvisioningStrategy.class)
            );
            biddy.addBinding("simple").to(SimpleWorkerProvisioningStrategy.class);
            biddy.addBinding("pendingTaskBased").to(PendingTaskBasedWorkerProvisioningStrategy.class);
          }

          private void configureOverlordHelpers(Binder binder)
          {
            JsonConfigProvider.bind(binder, "druid.indexer.logs.kill", TaskLogAutoCleanerConfig.class);
            JsonConfigProvider.bind(binder, "druid.overlord.kill", OverlordKillConfigs.class);
            final Multibinder<OverlordDuty> dutyBinder = Multibinder.newSetBinder(binder, OverlordDuty.class);
            dutyBinder.addBinding().to(TaskLogAutoCleaner.class);
            dutyBinder.addBinding().to(UnusedSegmentsKiller.class).in(LazySingleton.class);
            dutyBinder.addBinding().to(KillUnreferencedIndexingState.class);
            dutyBinder.addBinding().to(UnusedSegmentCountReporter.class);
          }

          /**
           * Configures Overlord-specific web resources and QoS filtering.
           * This method performs two main tasks:
           * <ol>
           *   <li>Registers Jersey resources for Overlord REST endpoints</li>
           *   <li>Configures QoS (Quality of Service) filtering for action APIs only</li>
           * </ol>
           * <p>
           * QoS filtering is applied to action APIs to prevent the Overlord from becoming
           * unresponsive to health checks
           */
          private void configureOverlordWebResources(Binder binder)
          {
            Jerseys.addResource(binder, OverlordResource.class);
            Jerseys.addResource(binder, SupervisorResource.class);
            Jerseys.addResource(binder, HttpRemoteTaskRunnerResource.class);
            Jerseys.addResource(binder, OverlordCompactionResource.class);
            Jerseys.addResource(binder, OverlordDataSourcesResource.class);


            // QoS filtering to prevent action requests from starving health check endpoints.
            // Set druid.indexer.server.maxConcurrentActions=-1 to disable.
            final int serverHttpNumThreads = ServerConfig.getNumThreadsFromProperties(properties);
            final int maxConcurrentActions = properties.containsKey("druid.indexer.server.maxConcurrentActions")
                ? Integer.parseInt(properties.getProperty("druid.indexer.server.maxConcurrentActions"))
                : ServerConfig.getDefaultMaxConcurrentRequests(serverHttpNumThreads);
            if (maxConcurrentActions > 0) {
              log.info("Overlord QoS filtering enabled for action endpoints. Max concurrent actions: [%d]", maxConcurrentActions);
              JettyBindings.addQosFilter(binder, "/druid/indexer/v1/action", maxConcurrentActions);
            } else {
              log.info("Overlord QoS filtering disabled for action endpoints.");
            }
          }
        },
        new IndexingServiceInputSourceModule(),
        new IndexingServiceTaskLogsModule(properties),
        new IndexingServiceTuningConfigModule(),
        new InputSourceModule(),
        new SupervisorModule(),
        new LookupSerdeModule(),
        new SamplerModule(),
        new MSQIndexingModule(),
        new MSQDurableStorageModule(),
        new MSQExternalDataSourceModule(),
        new RegexEngineModule()
    );
    return modules.build();
  }

  /**
   */
  private static class OverlordJettyServerInitializer implements JettyServerInitializer
  {
    private final AuthConfig authConfig;
    private final ServerConfig serverConfig;

    @Inject
    OverlordJettyServerInitializer(AuthConfig authConfig, ServerConfig serverConfig)
    {
      this.authConfig = authConfig;
      this.serverConfig = serverConfig;
    }

    @Override
    public void initialize(Server server, Injector injector)
    {
      final ServletContextHandler root = new ServletContextHandler(ServletContextHandler.SESSIONS);
      root.setInitParameter("org.eclipse.jetty.servlet.Default.dirAllowed", "false");

      ServletHolder holderPwd = new ServletHolder("default", DefaultServlet.class);

      root.addServlet(holderPwd, "/");

      final ObjectMapper jsonMapper = injector.getInstance(Key.get(ObjectMapper.class, Json.class));
      final AuthenticatorMapper authenticatorMapper = injector.getInstance(AuthenticatorMapper.class);

      JettyServerInitUtils.addQosFilters(root, injector);
      AuthenticationUtils.addSecuritySanityCheckFilter(root, jsonMapper);

      // perform no-op authorization/authentication for these resources
      AuthenticationUtils.addNoopAuthenticationAndAuthorizationFilters(root, UNSECURED_PATHS);
      WebConsoleJettyServerInitializer.intializeServerForWebConsoleRoot(root);
      AuthenticationUtils.addNoopAuthenticationAndAuthorizationFilters(root, authConfig.getUnsecuredPaths());

      final List<Authenticator> authenticators = authenticatorMapper.getAuthenticatorChain();
      AuthenticationUtils.addAuthenticationFilterChain(root, authenticators);

      AuthenticationUtils.addAllowOptionsFilter(root, authConfig.isAllowUnauthenticatedHttpOptions());
      JettyServerInitUtils.addAllowHttpMethodsFilter(root, serverConfig.getAllowedHttpMethods());

      JettyServerInitUtils.addExtensionFilters(root, injector);


      // Check that requests were authorized before sending responses
      AuthenticationUtils.addPreResponseAuthorizationCheckFilter(
          root,
          authenticators,
          jsonMapper
      );

      // add some paths not to be redirected to leader.
      final FilterHolder guiceFilterHolder = JettyServerInitUtils.getGuiceFilterHolder(injector);
      root.addFilter(guiceFilterHolder, "/status/*", null);
      root.addFilter(guiceFilterHolder, "/druid-internal/*", null);

      // redirect anything other than status to the current lead
      root.addFilter(new FilterHolder(injector.getInstance(RedirectFilter.class)), "/*", null);

      // Can't use /* here because of Guice and Jetty static content conflicts
      root.addFilter(guiceFilterHolder, "/druid/*", null);

      root.addFilter(guiceFilterHolder, "/druid-ext/*", null);

      RewriteHandler rewriteHandler = WebConsoleJettyServerInitializer.createWebConsoleRewriteHandler();
      JettyServerInitUtils.maybeAddHSTSPatternRule(serverConfig, rewriteHandler);

      Handler.Sequence handlerList = new Handler.Sequence(
          rewriteHandler,
          JettyServerInitUtils.wrapWithCompressionHandler(
              root,
              serverConfig.getHttpServerCompression(),
              serverConfig.getAllowedHttpMethods()
          )
      );

      server.setHandler(handlerList);
    }
  }
}
