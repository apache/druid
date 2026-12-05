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

package org.apache.druid.sql.calcite.schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Function;
import com.google.common.collect.FluentIterable;
import com.google.common.collect.Iterables;
import com.google.inject.Provider;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.DefaultEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.ProjectableFilterableTable;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.druid.client.FilteredServerInventoryView;
import org.apache.druid.client.ImmutableDruidServer;
import org.apache.druid.client.TimelineServerView;
import org.apache.druid.client.coordinator.CoordinatorClient;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexer.TaskStatusPlus;
import org.apache.druid.indexing.overlord.supervisor.SupervisorStatus;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.rpc.indexing.OverlordClient;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.ServerSegmentsTableDescriptor;
import org.apache.druid.server.system.table.ServersTableDataProvider;
import org.apache.druid.server.system.table.ServersTableDescriptor;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableAuthorization;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.apache.druid.server.system.table.query.QueriesTableDescriptor;
import org.apache.druid.server.system.table.task.TaskTableDescriptor;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.apache.druid.sql.calcite.table.RowSignatures;
import org.apache.druid.sql.http.GetQueriesResponse;
import org.apache.druid.sql.http.QueryInfo;
import org.apache.druid.sql.http.SqlEngineRegistry;
import org.apache.druid.timeline.DataSegment;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.IntStream;

public class SystemSchema extends AbstractTableSchema
{
  public static final String SERVERS_TABLE = "servers";
  public static final String QUERIES_TABLE = "queries";

  private static final Function<DataSegment, Iterable<ResourceAction>> SEGMENT_RA_GENERATOR =
      segment -> Collections.singletonList(AuthorizationUtils.DATASOURCE_READ_RA_GENERATOR.apply(
          segment.getDataSource())
      );

  /**
   * Whether a system table is planned as a {@code SystemTableDataSource} instead of on the Bindable path. The native
   * engine does so when {@code useDruidEngineForSystemTables} is set, if the table offers a datasource representation.
   */
  public static boolean canUseSystemTableDataSource(
      final RelOptTable table,
      final PlannerContext plannerContext
  )
  {
    return plannerContext.useDruidEngineForSystemTables()
           && NativeSqlEngine.NAME.equals(plannerContext.getEngine().name())
           && getSystemTableDataSourceTable(table) != null;
  }

  /**
   * Returns the datasource representation advertised by a system table resolved through {@link SystemSchemaProvider}.
   * Eligibility must be checked with {@link #canUseSystemTableDataSource} before calling this method.
   */
  @Nullable
  public static DruidTable getSystemTableDataSourceTable(final RelOptTable table)
  {
    final SystemTableDataSourceTable dataSourceTable = table.unwrap(SystemTableDataSourceTable.class);
    return dataSourceTable == null ? null : dataSourceTable.asDataSourceTable();
  }

  static final RowSignature SEGMENTS_SIGNATURE = SegmentsTableDescriptor.ROW_SIGNATURE;

  static final RowSignature QUERIES_SIGNATURE = QueriesTableDescriptor.ROW_SIGNATURE;

  /**
   * List of [0..n) where n is the size of {@link #QUERIES_SIGNATURE}.
   */
  private static final int[] QUERIES_PROJECT_ALL = IntStream.range(0, QUERIES_SIGNATURE.size()).toArray();

  private final BrokerSegmentMetadataCache segmentMetadataCache;
  private final MetadataSegmentView metadataView;
  private final TimelineServerView serverView;
  private final FilteredServerInventoryView serverInventoryView;
  private final AuthorizerMapper authorizerMapper;
  private final CoordinatorClient coordinatorClient;
  private final OverlordClient overlordClient;
  private final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider;
  private final ObjectMapper jsonMapper;
  private final HttpClient httpClient;
  private final Provider<SqlEngineRegistry> sqlEngineRegistryProvider;
  private final PlannerConfig plannerConfig;
  private final QueryConfigProvider queryConfigProvider;
  private final Properties properties;
  private final DruidNode selfNode;
  private final AuthenticationResult authenticationResult;
  private final Set<String> allTableNames;

  public SystemSchema(
      final BrokerSegmentMetadataCache segmentMetadataCache,
      final MetadataSegmentView metadataView,
      final TimelineServerView serverView,
      final FilteredServerInventoryView serverInventoryView,
      final AuthorizerMapper authorizerMapper,
      final CoordinatorClient coordinatorClient,
      final OverlordClient overlordClient,
      final DruidNodeDiscoveryProvider druidNodeDiscoveryProvider,
      final ObjectMapper jsonMapper,
      final HttpClient httpClient,
      final Provider<SqlEngineRegistry> sqlEngineRegistryProvider,
      final PlannerConfig plannerConfig,
      final QueryConfigProvider queryConfigProvider,
      final Properties properties,
      final DruidNode selfNode,
      final AuthenticationResult authenticationResult,
      final Set<String> allTableNames
  )
  {
    this.segmentMetadataCache = segmentMetadataCache;
    this.metadataView = metadataView;
    this.serverView = serverView;
    this.serverInventoryView = serverInventoryView;
    this.authorizerMapper = authorizerMapper;
    this.coordinatorClient = coordinatorClient;
    this.overlordClient = overlordClient;
    this.druidNodeDiscoveryProvider = druidNodeDiscoveryProvider;
    this.jsonMapper = jsonMapper;
    this.httpClient = httpClient;
    this.sqlEngineRegistryProvider = sqlEngineRegistryProvider;
    this.plannerConfig = plannerConfig;
    this.queryConfigProvider = queryConfigProvider;
    this.properties = properties;
    this.selfNode = selfNode;
    this.authenticationResult = authenticationResult;
    this.allTableNames = allTableNames;
  }

  @Override
  @Nullable
  public Table getTable(String name)
  {
    if (!isTableVisible(name)) {
      return null;
    }

    return switch (name) {
      case SegmentsTableDescriptor.TABLE_NAME -> new SegmentsTable(
          segmentMetadataCache,
          metadataView,
          jsonMapper,
          authorizerMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case SERVERS_TABLE -> new ServersTable(
          druidNodeDiscoveryProvider,
          serverInventoryView,
          authorizerMapper,
          overlordClient,
          coordinatorClient,
          jsonMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case ServerSegmentsTableDescriptor.TABLE_NAME -> new ServerSegmentsTable(
          serverView,
          authorizerMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case TaskTableDescriptor.TABLE_NAME -> new TasksTable(
          overlordClient,
          authorizerMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case SupervisorTableDescriptor.TABLE_NAME -> new SupervisorsTable(
          overlordClient,
          authorizerMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case SystemServerPropertiesTable.TABLE_NAME -> new SystemServerPropertiesTable(
          druidNodeDiscoveryProvider,
          authorizerMapper,
          httpClient,
          jsonMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case SystemQueryContextParametersTable.TABLE_NAME -> new SystemQueryContextParametersTable(
          jsonMapper,
          queryConfigProvider,
          properties,
          authorizerMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case QUERIES_TABLE -> new QueriesTable(
          sqlEngineRegistryProvider,
          selfNode,
          jsonMapper,
          authorizerMapper,
          authenticationResult,
          SystemTableModule.isEnabled(properties)
      );
      case null, default -> throw DruidException.defensive("Unrecognized table name[%s]", name);
    };
  }

  @Override
  public Set<String> getTableNames()
  {
    if (plannerConfig.isAuthorizeTableVisibility() && plannerConfig.isAuthorizeSystemTablesDirectly()) {
      return SchemaUtils.filterVisibleTables(
          authorizerMapper,
          authenticationResult,
          allTableNames,
          ResourceType.SYSTEM_TABLE
      );
    } else {
      // sys table authorization is not enabled, so all sys tables are visible to all users.
      return allTableNames;
    }
  }

  /**
   * Returns whether a sys table with a particular name should be visible to the provided user.
   */
  private boolean isTableVisible(final String sysTableName)
  {
    if (!allTableNames.contains(sysTableName)) {
      // Short circuit that hides sys.queries if it is disabled server-wide.
      return false;
    } else if (plannerConfig.isAuthorizeTableVisibility() && plannerConfig.isAuthorizeSystemTablesDirectly()) {
      return SchemaUtils.isTableVisible(
          authorizerMapper,
          authenticationResult,
          sysTableName,
          ResourceType.SYSTEM_TABLE
      );
    } else {
      // sys table authorization is not enabled, so all sys tables are visible to all users.
      return true;
    }
  }

  /**
   * This table contains row per segment from metadata store as well as served segments.
   */
  static class SegmentsTable extends AbstractTable implements ProjectableFilterableTable, SystemTableDataSourceTable
  {
    private static final int DATASOURCE_COLUMN = SEGMENTS_SIGNATURE.indexOf("datasource");
    private static final SystemTableRowAuthorizer SEGMENTS_ROW_AUTHORIZER =
        SystemTableAuthorization.dataSourceReadRowAuthorizer(DATASOURCE_COLUMN);

    private final BrokerSegmentMetadataCache segmentMetadataCache;
    private final ObjectMapper jsonMapper;
    private final AuthorizerMapper authorizerMapper;
    private final MetadataSegmentView metadataView;
    private final AuthenticationResult authenticationResult;
    private final boolean enableDruidEngineForSystemTables;

    public SegmentsTable(
        BrokerSegmentMetadataCache segmentMetadataCache,
        MetadataSegmentView metadataView,
        ObjectMapper jsonMapper,
        AuthorizerMapper authorizerMapper,
        AuthenticationResult authenticationResult,
        boolean enableDruidEngineForSystemTables
    )
    {
      this.segmentMetadataCache = segmentMetadataCache;
      this.metadataView = metadataView;
      this.jsonMapper = jsonMapper;
      this.authorizerMapper = authorizerMapper;
      this.authenticationResult = authenticationResult;
      this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory)
    {
      return RowSignatures.toRelDataType(SEGMENTS_SIGNATURE, typeFactory);
    }

    @Override
    public TableType getJdbcTableType()
    {
      return TableType.SYSTEM_TABLE;
    }

    @Override
    @Nullable
    public DruidTable asDataSourceTable()
    {
      return enableDruidEngineForSystemTables ? new SegmentsDataSourceTable() : null;
    }

    @Override
    public Enumerable<Object[]> scan(
        final DataContext root,
        final List<RexNode> filters,
        @Nullable final int[] projects
    )
    {
      final Set<String> dataSourceFilter = getDataSourceFilter(filters);
      // Segments from the Coordinator are fetched on first read, so a scan that is never read holds no response.
      final Closer closer = Closer.create();
      final SystemTableAccess access = SEGMENTS_ROW_AUTHORIZER.authorize(authenticationResult, authorizerMapper);
      final Iterable<Object[]> authorizedRows = access.apply(
          Iterables.filter(
              SegmentsTableDataProvider.getRawRows(segmentMetadataCache, metadataView, dataSourceFilter, closer),
              Objects::nonNull
          ),
          SegmentsTableDescriptor.ROW_SIGNATURE
      );
      return Linq4j.asEnumerable(() -> wrap(authorizedRows.iterator(), closer))
                   .where(Objects::nonNull)
                   .select(row -> SegmentsTableDataProvider.projectRow(row, projects, jsonMapper));
    }

    /**
     * Best-effort extraction of an exact-match {@code datasource} constraint (column
     * {@link #DATASOURCE_COLUMN}) from the pushed-down filters, so sys.segments can restrict its scan
     * to the matching datasources rather than materializing every segment in the cluster. Delegates to
     * {@link SystemSchemaFilters}, which handles {@code datasource = 'x'}, {@code datasource IN (...)},
     * OR-of-equalities, and nested {@code AND}/{@code OR}. Returns {@code null} when no usable
     * datasource predicate is present, in which case the previous full-scan behavior is retained.
     */
    @Nullable
    static Set<String> getDataSourceFilter(List<RexNode> filters)
    {
      return SystemSchemaFilters.extractColumnValues(filters, DATASOURCE_COLUMN);
    }

  }

  /**
   * This table contains row per server. It contains all the discovered servers in Druid cluster.
   * Some columns like tier and size are only applicable to historical nodes which contain segments.
   */
  static class ServersTable extends AbstractTable implements ScannableTable, SystemTableDataSourceTable
  {
    private final ServersTableDataProvider rowsProvider;
    private final AuthorizerMapper authorizerMapper;
    private final AuthenticationResult authenticationResult;
    private final boolean enableDruidEngineForSystemTables;

    public ServersTable(
        DruidNodeDiscoveryProvider druidNodeDiscoveryProvider,
        FilteredServerInventoryView serverInventoryView,
        AuthorizerMapper authorizerMapper,
        OverlordClient overlordClient,
        CoordinatorClient coordinatorClient,
        ObjectMapper jsonMapper,
        AuthenticationResult authenticationResult,
        boolean enableDruidEngineForSystemTables
    )
    {
      this.rowsProvider = new ServersTableDataProvider(
          druidNodeDiscoveryProvider,
          serverInventoryView,
          overlordClient,
          coordinatorClient,
          jsonMapper
      );
      this.authorizerMapper = authorizerMapper;
      this.authenticationResult = authenticationResult;
      this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory)
    {
      return RowSignatures.toRelDataType(ServersTableDescriptor.ROW_SIGNATURE, typeFactory);
    }

    @Override
    public TableType getJdbcTableType()
    {
      return TableType.SYSTEM_TABLE;
    }

    @Nullable
    @Override
    public DruidTable asDataSourceTable()
    {
      return enableDruidEngineForSystemTables ? new ServersDataSourceTable() : null;
    }

    /**
     * Builds the same rows as the native path, after the same STATE READ check its row authorizer applies.
     */
    @Override
    public Enumerable<Object[]> scan(DataContext root)
    {
      checkStateReadAccessForServers(authenticationResult, authorizerMapper);
      return Linq4j.asEnumerable(rowsProvider.getAllRows());
    }
  }

  /**
   * This table contains row per segment per server.
   */
  static class ServerSegmentsTable extends AbstractTable implements ScannableTable, SystemTableDataSourceTable
  {
    private final TimelineServerView serverView;
    private final AuthorizerMapper authorizerMapper;
    private final AuthenticationResult authenticationResult;
    private final boolean enableDruidEngineForSystemTables;

    public ServerSegmentsTable(
        TimelineServerView serverView,
        AuthorizerMapper authorizerMapper,
        AuthenticationResult authenticationResult,
        boolean enableDruidEngineForSystemTables
    )
    {
      this.serverView = serverView;
      this.authorizerMapper = authorizerMapper;
      this.authenticationResult = authenticationResult;
      this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory)
    {
      return RowSignatures.toRelDataType(ServerSegmentsTableDescriptor.ROW_SIGNATURE, typeFactory);
    }

    @Override
    public TableType getJdbcTableType()
    {
      return TableType.SYSTEM_TABLE;
    }

    @Override
    @Nullable
    public DruidTable asDataSourceTable()
    {
      return enableDruidEngineForSystemTables ? new ServerSegmentsDataSourceTable() : null;
    }

    @Override
    public Enumerable<Object[]> scan(DataContext root)
    {
      checkStateReadAccessForServers(authenticationResult, authorizerMapper);

      final List<Object[]> rows = new ArrayList<>();
      final List<ImmutableDruidServer> druidServers = serverView.getDruidServers();
      final int serverSegmentsTableSize = ServerSegmentsTableDescriptor.ROW_SIGNATURE.size();
      for (ImmutableDruidServer druidServer : druidServers) {
        final Iterable<DataSegment> authorizedServerSegments = AuthorizationUtils.filterAuthorizedResources(
            authenticationResult,
            druidServer.iterateAllSegments(),
            SEGMENT_RA_GENERATOR,
            authorizerMapper
        );

        for (DataSegment segment : authorizedServerSegments) {
          Object[] row = new Object[serverSegmentsTableSize];
          row[0] = druidServer.getHost();
          row[1] = segment.getId().toString();
          row[2] = segment.getDataSource();
          rows.add(row);
        }
      }
      return Linq4j.asEnumerable(rows);
    }
  }

  /**
   * This table contains row per task.
   */
  static class TasksTable extends AbstractTable implements ScannableTable, SystemTableDataSourceTable
  {
    private final OverlordClient overlordClient;
    private final AuthorizerMapper authorizerMapper;
    private final AuthenticationResult authenticationResult;
    private final boolean enableDruidEngineForSystemTables;

    public TasksTable(
        OverlordClient overlordClient,
        AuthorizerMapper authorizerMapper,
        AuthenticationResult authenticationResult,
        boolean enableDruidEngineForSystemTables
    )
    {
      this.overlordClient = overlordClient;
      this.authorizerMapper = authorizerMapper;
      this.authenticationResult = authenticationResult;
      this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory)
    {
      return RowSignatures.toRelDataType(TaskTableDescriptor.ROW_SIGNATURE, typeFactory);
    }

    @Override
    public TableType getJdbcTableType()
    {
      return TableType.SYSTEM_TABLE;
    }

    @Nullable
    @Override
    public DruidTable asDataSourceTable()
    {
      return enableDruidEngineForSystemTables ? new TasksDataSourceTable() : null;
    }

    @Override
    public Enumerable<Object[]> scan(DataContext root)
    {
      class TasksEnumerable extends DefaultEnumerable<Object[]>
      {
        private final CloseableIterator<TaskStatusPlus> it;

        public TasksEnumerable(CloseableIterator<TaskStatusPlus> tasks)
        {
          this.it = getAuthorizedTasks(tasks);
        }

        @Override
        public Iterator<Object[]> iterator()
        {
          throw new UnsupportedOperationException("Do not use iterator(), it cannot be closed.");
        }

        @Override
        public Enumerator<Object[]> enumerator()
        {
          return new Enumerator<>()
          {
            @Override
            public Object[] current()
            {
              final TaskStatusPlus task = it.next();

              return new Object[]{
                  task.getId(),
                  task.getGroupId(),
                  task.getType(),
                  task.getDataSource(),
                  toStringOrNull(task.getCreatedTime()),
                  toStringOrNull(task.getQueueInsertionTime()),
                  toStringOrNull(task.getStatusCode()),
                  toStringOrNull(task.getRunnerStatusCode()),
                  task.getDuration() == null ? 0L : task.getDuration(),
                  task.getLocation().getLocation(),
                  task.getLocation().getHost(),
                  (long) task.getLocation().getPort(),
                  (long) task.getLocation().getTlsPort(),
                  task.getErrorMsg()
              };
            }

            @Override
            public boolean moveNext()
            {
              return it.hasNext();
            }

            @Override
            public void reset()
            {

            }

            @Override
            public void close()
            {
              try {
                it.close();
              }
              catch (IOException e) {
                throw new RuntimeException(e);
              }
            }
          };
        }
      }

      return new TasksEnumerable(FutureUtils.getUnchecked(overlordClient.taskStatuses(null, null, null), true));
    }

    private CloseableIterator<TaskStatusPlus> getAuthorizedTasks(CloseableIterator<TaskStatusPlus> it)
    {
      Function<TaskStatusPlus, Iterable<ResourceAction>> raGenerator = task -> Collections.singletonList(
          AuthorizationUtils.DATASOURCE_READ_RA_GENERATOR.apply(task.getDataSource()));

      final Iterable<TaskStatusPlus> authorizedTasks = AuthorizationUtils.filterAuthorizedResources(
          authenticationResult,
          () -> it,
          raGenerator,
          authorizerMapper
      );

      return wrap(authorizedTasks.iterator(), it);
    }

  }

  /**
   * This table contains a row per supervisor.
   */
  static class SupervisorsTable extends AbstractTable implements ScannableTable, SystemTableDataSourceTable
  {
    private final OverlordClient overlordClient;
    private final AuthorizerMapper authorizerMapper;
    private final AuthenticationResult authenticationResult;
    private final boolean enableDruidEngineForSystemTables;

    public SupervisorsTable(
        OverlordClient overlordClient,
        AuthorizerMapper authorizerMapper,
        AuthenticationResult authenticationResult,
        boolean enableDruidEngineForSystemTables
    )
    {
      this.overlordClient = overlordClient;
      this.authorizerMapper = authorizerMapper;
      this.authenticationResult = authenticationResult;
      this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
    }


    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory)
    {
      return RowSignatures.toRelDataType(SupervisorTableDescriptor.ROW_SIGNATURE, typeFactory);
    }

    @Override
    public TableType getJdbcTableType()
    {
      return TableType.SYSTEM_TABLE;
    }

    @Nullable
    @Override
    public DruidTable asDataSourceTable()
    {
      return enableDruidEngineForSystemTables ? new SupervisorsDataSourceTable() : null;
    }

    @Override
    public Enumerable<Object[]> scan(DataContext root)
    {
      class SupervisorsEnumerable extends DefaultEnumerable<Object[]>
      {
        private final CloseableIterator<SupervisorStatus> it;

        public SupervisorsEnumerable(CloseableIterator<SupervisorStatus> tasks)
        {
          this.it = getAuthorizedSupervisors(tasks);
        }

        @Override
        public Iterator<Object[]> iterator()
        {
          throw new UnsupportedOperationException("Do not use iterator(), it cannot be closed.");
        }

        @Override
        public Enumerator<Object[]> enumerator()
        {
          return new Enumerator<>()
          {
            @Override
            public Object[] current()
            {
              final SupervisorStatus supervisor = it.next();
              return new Object[]{
                  supervisor.getId(),
                  supervisor.getDataSource(),
                  supervisor.getState(),
                  supervisor.getDetailedState(),
                  supervisor.isHealthy() ? 1L : 0L,
                  supervisor.getType(),
                  supervisor.getSource(),
                  supervisor.isSuspended() ? 1L : 0L,
                  supervisor.getSpecString()
              };
            }

            @Override
            public boolean moveNext()
            {
              return it.hasNext();
            }

            @Override
            public void reset()
            {

            }

            @Override
            public void close()
            {
              try {
                it.close();
              }
              catch (IOException e) {
                throw new RuntimeException(e);
              }
            }
          };
        }
      }

      return new SupervisorsEnumerable(FutureUtils.getUnchecked(overlordClient.supervisorStatuses(), true));
    }

    private CloseableIterator<SupervisorStatus> getAuthorizedSupervisors(CloseableIterator<SupervisorStatus> it)
    {
      Function<SupervisorStatus, Iterable<ResourceAction>> raGenerator = supervisor -> Collections.singletonList(
          AuthorizationUtils.DATASOURCE_READ_RA_GENERATOR.apply(supervisor.getDataSource()));

      final Iterable<SupervisorStatus> authorizedSupervisors = AuthorizationUtils.filterAuthorizedResources(
          authenticationResult,
          () -> it,
          raGenerator,
          authorizerMapper
      );

      return wrap(authorizedSupervisors.iterator(), it);
    }
  }

  private static <T> CloseableIterator<T> wrap(Iterator<T> iterator, Closeable closer)
  {
    return new CloseableIterator<>()
    {
      @Override
      public boolean hasNext()
      {
        final boolean hasNext = iterator.hasNext();
        if (!hasNext) {
          try {
            closer.close();
          }
          catch (IOException e) {
            throw new RuntimeException(e);
          }
        }
        return hasNext;
      }

      @Override
      public T next()
      {
        return iterator.next();
      }

      @Override
      public void close() throws IOException
      {
        closer.close();
      }
    };
  }

  @Nullable
  private static String toStringOrNull(@Nullable final Object object)
  {
    if (object == null) {
      return null;
    }

    return object.toString();
  }

  /**
   * Checks if an authenticated user has the STATE READ permissions needed to view server information.
   */
  public static void checkStateReadAccessForServers(
      AuthenticationResult authenticationResult,
      AuthorizerMapper authorizerMapper
  )
  {
    SystemTableAuthorization.authorizeStateRead(authenticationResult, authorizerMapper);
  }

  /**
   * Returns an iterator over all discoverable Druid nodes in the cluster.
   */
  public static Iterator<DiscoveryDruidNode> getDruidServers(DruidNodeDiscoveryProvider druidNodeDiscoveryProvider)
  {
    return ServersTableDataProvider.getDruidServers(druidNodeDiscoveryProvider);
  }

  /**
   * This table contains currently running and recently completed queries from all SQL engines.
   * Enabled based on {@link PlannerConfig#isEnableSysQueriesTable()}.
   */
  static class QueriesTable extends AbstractTable implements ProjectableFilterableTable, SystemTableDataSourceTable
  {
    private final Provider<SqlEngineRegistry> sqlEngineRegistryProvider;
    private final DruidNode selfNode;
    private final ObjectMapper jsonMapper;
    private final AuthorizerMapper authorizerMapper;
    private final AuthenticationResult authenticationResult;
    private final boolean enableDruidEngineForSystemTables;

    public QueriesTable(
        final Provider<SqlEngineRegistry> sqlEngineRegistryProvider,
        final DruidNode selfNode,
        final ObjectMapper jsonMapper,
        final AuthorizerMapper authorizerMapper,
        final AuthenticationResult authenticationResult,
        final boolean enableDruidEngineForSystemTables
    )
    {
      this.sqlEngineRegistryProvider = sqlEngineRegistryProvider;
      this.selfNode = selfNode;
      this.jsonMapper = jsonMapper;
      this.authorizerMapper = authorizerMapper;
      this.authenticationResult = authenticationResult;
      this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
    }

    @Override
    public RelDataType getRowType(final RelDataTypeFactory typeFactory)
    {
      return RowSignatures.toRelDataType(QUERIES_SIGNATURE, typeFactory);
    }

    @Override
    public TableType getJdbcTableType()
    {
      return TableType.SYSTEM_TABLE;
    }

    @Nullable
    @Override
    public QueriesDataSourceTable asDataSourceTable()
    {
      return enableDruidEngineForSystemTables ? new QueriesDataSourceTable() : null;
    }

    @Override
    public Enumerable<Object[]> scan(
        final DataContext root,
        final List<RexNode> filters,
        @Nullable final int[] projects
    )
    {
      // Check STATE READ authorization
      final AuthorizationResult stateReadAuthorization = AuthorizationUtils.authorizeAllResourceActions(
          authenticationResult,
          Collections.singletonList(new ResourceAction(Resource.STATE_RESOURCE, Action.READ)),
          authorizerMapper
      );

      // Get queries from all engines
      final List<QueryInfo> allQueries = new ArrayList<>();
      for (final SqlEngine sqlEngine : sqlEngineRegistryProvider.get().getAllEngines()) {
        final GetQueriesResponse response = sqlEngine.getQueries(
            false, // selfOnly false to get queries from all servers
            true, // includeComplete true to include all queries
            authenticationResult,
            stateReadAuthorization
        );
        allQueries.addAll(response.getQueries());
      }

      // Determine if we need to serialize the info field (based on projection pushdown)
      final int[] nonNullProjects = projects == null ? QUERIES_PROJECT_ALL : projects;
      final boolean includeInfo = containsIndex(nonNullProjects, QueriesTableDescriptor.COL_INFO.index);

      // Build rows
      final FluentIterable<Object[]> results = FluentIterable
          .from(allQueries)
          .transform(queryInfo -> buildQueryRow(queryInfo, includeInfo))
          .transform(row -> projectQueriesRow(row, nonNullProjects));

      return Linq4j.asEnumerable(results);
    }

    /**
     * Build a full row for a query.
     * The SQL engines only list queries that run on Brokers.
     */
    private Object[] buildQueryRow(final QueryInfo queryInfo, final boolean includeInfo)
    {
      final Object[] row = new Object[QUERIES_SIGNATURE.size()];
      row[QueriesTableDescriptor.COL_SERVER.index] =
          queryInfo.server() == null ? selfNode.getHostAndPortToUse() : queryInfo.server();
      row[QueriesTableDescriptor.COL_SERVER_TYPE.index] = NodeRole.BROKER.getJsonName();
      row[QueriesTableDescriptor.COL_ID.index] = queryInfo.executionId();
      row[QueriesTableDescriptor.COL_ENGINE.index] = queryInfo.engine();
      row[QueriesTableDescriptor.COL_STATE.index] = queryInfo.state();

      // Only serialize info if it's in the projection
      if (includeInfo) {
        try {
          row[QueriesTableDescriptor.COL_INFO.index] = jsonMapper.writeValueAsString(queryInfo);
        }
        catch (JsonProcessingException e) {
          throw new RuntimeException(e);
        }
      }

      return row;
    }

    /**
     * Project a row to include only the columns in the projection.
     */
    private static Object[] projectQueriesRow(final Object[] row, final int[] projects)
    {
      final Object[] projectedRow = new Object[projects.length];
      for (int i = 0; i < projects.length; i++) {
        projectedRow[i] = row[projects[i]];
      }
      return projectedRow;
    }

    /**
     * Check if an array contains a specific index.
     */
    private static boolean containsIndex(final int[] array, final int index)
    {
      for (final int i : array) {
        if (i == index) {
          return true;
        }
      }
      return false;
    }
  }
}
