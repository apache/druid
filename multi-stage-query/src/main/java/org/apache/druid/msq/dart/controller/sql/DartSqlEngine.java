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

package org.apache.druid.msq.dart.controller.sql;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.Futures;
import com.google.inject.Inject;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.msq.dart.Dart;
import org.apache.druid.msq.dart.controller.ControllerThreadPool;
import org.apache.druid.msq.dart.controller.DartControllerContextFactory;
import org.apache.druid.msq.dart.controller.DartControllerRegistry;
import org.apache.druid.msq.dart.controller.QueryInfoAndReport;
import org.apache.druid.msq.dart.controller.http.DartQueryInfo;
import org.apache.druid.msq.dart.guice.DartControllerConfig;
import org.apache.druid.msq.dart.guice.DartModules;
import org.apache.druid.msq.exec.Controller;
import org.apache.druid.msq.exec.ControllerHolder;
import org.apache.druid.msq.exec.QueryKitSpecFactory;
import org.apache.druid.msq.indexing.error.CancellationReason;
import org.apache.druid.msq.querykit.MultiQueryKit;
import org.apache.druid.msq.sql.DartQueryKitSpecFactory;
import org.apache.druid.msq.sql.MSQTaskSqlEngine;
import org.apache.druid.query.BadQueryContextException;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryContexts;
import org.apache.druid.query.context.QueryContextConfig;
import org.apache.druid.query.context.QueryContextParameterValidator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.sql.SqlLifecycleManager;
import org.apache.druid.sql.SqlStatementFactory;
import org.apache.druid.sql.SqlToolbox;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.run.QueryMaker;
import org.apache.druid.sql.calcite.run.SqlEngine;
import org.apache.druid.sql.calcite.run.SqlEngines;
import org.apache.druid.sql.destination.IngestDestination;
import org.apache.druid.sql.http.GetQueriesResponse;
import org.apache.druid.sql.http.GetQueryReportResponse;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;

@LazySingleton
public class DartSqlEngine implements SqlEngine
{
  public static final String NAME = "msq-dart";
  private static final Logger log = new Logger(DartSqlEngine.class);
  private final DartControllerContextFactory controllerContextFactory;
  private final DartControllerRegistry controllerRegistry;
  private final DartControllerConfig controllerConfig;
  private final ControllerThreadPool controllerThreadPool;
  private final ServerConfig serverConfig;
  private final QueryKitSpecFactory queryKitSpecFactory;
  private final MultiQueryKit queryKit;
  private final QueryConfigProvider queryConfigProvider;
  private final SqlToolbox toolbox;
  private final DartSqlClients sqlClients;

  @Inject
  public DartSqlEngine(
      DartControllerContextFactory controllerContextFactory,
      DartControllerRegistry controllerRegistry,
      DartControllerConfig controllerConfig,
      @Dart ControllerThreadPool controllerThreadPool,
      DartQueryKitSpecFactory queryKitSpecFactory,
      MultiQueryKit queryKit,
      ServerConfig serverConfig,
      @Dart QueryConfigProvider queryConfigProvider,
      SqlToolbox toolbox,
      DartSqlClients sqlClients,
      QueryContextConfig queryContextConfig
  )
  {
    this(
        controllerContextFactory,
        controllerRegistry,
        controllerConfig,
        controllerThreadPool,
        queryKitSpecFactory,
        queryKit,
        serverConfig,
        queryConfigProvider,
        toolbox,
        sqlClients,
        queryContextConfig,
        DartModules.DART_PROPERTY_BASE + ".query.context"
    );
  }

  /**
   * Constructor for subclasses whose default query context is bound from another runtime property.
   *
   * @param defaultQueryContextProperty runtime property of the default query context, named when it is invalid
   */
  protected DartSqlEngine(
      DartControllerContextFactory controllerContextFactory,
      DartControllerRegistry controllerRegistry,
      DartControllerConfig controllerConfig,
      ControllerThreadPool controllerThreadPool,
      DartQueryKitSpecFactory queryKitSpecFactory,
      MultiQueryKit queryKit,
      ServerConfig serverConfig,
      QueryConfigProvider queryConfigProvider,
      SqlToolbox toolbox,
      DartSqlClients sqlClients,
      QueryContextConfig queryContextConfig,
      String defaultQueryContextProperty
  )
  {
    try {
      QueryContextParameterValidator.validate(
          queryConfigProvider.getContext().asMap(),
          queryContextConfig.isRejectUnknownParameters()
      );
    }
    catch (BadQueryContextException e) {
      throw new IAE(
          e,
          "Invalid default query context [%s]: %s",
          defaultQueryContextProperty,
          e.getMessage()
      );
    }
    this.controllerContextFactory = controllerContextFactory;
    this.controllerRegistry = controllerRegistry;
    this.controllerConfig = controllerConfig;
    this.controllerThreadPool = controllerThreadPool;
    this.queryKitSpecFactory = queryKitSpecFactory;
    this.queryKit = queryKit;
    this.serverConfig = serverConfig;
    this.queryConfigProvider = queryConfigProvider;
    this.toolbox = toolbox;
    this.sqlClients = sqlClients;
  }

  /**
   * Dart queryId must be globally unique, so we cannot use the user-provided
   * {@link org.apache.druid.query.context.QueryContextParameters#SQL_QUERY_ID}
   * or {@link QueryContextParameters#QUERY_ID}. Instead we generate a UUID that becomes the {@link Controller#queryId()}.
   *
   * The user-provided {@link org.apache.druid.query.context.QueryContextParameters#SQL_QUERY_ID} is still registered
   * with the {@link SqlLifecycleManager}
   * for purposes of query cancellation.
   */
  public static String generateExecutionId()
  {
    return UUID.randomUUID().toString();
  }

  @Override
  public String name()
  {
    return NAME;
  }

  @Override
  public boolean featureAvailable(EngineFeature feature)
  {
    switch (feature) {
      case CAN_SELECT:
      case SCAN_ORDER_BY_NON_TIME:
      case WINDOW_FUNCTIONS:
      case WINDOW_LEAF_OPERATOR:
      case UNNEST:
      case ALLOW_BINDABLE_PLAN:
      case CAN_DDL:
        return true;

      case CAN_INSERT:
      case CAN_REPLACE:
      case READ_EXTERNAL_DATA:
      case ALLOW_BROADCAST_RIGHTY_JOIN:
      case ALLOW_TOP_LEVEL_UNION_ALL:
      case TIMESERIES_QUERY:
      case TOPN_QUERY:
      case TIME_BOUNDARY_QUERY:
      case GROUPING_SETS:
      case GROUPBY_IMPLICITLY_SORTS:
        return false;

      default:
        throw new IAE("Unrecognized feature: %s", feature);
    }
  }

  @Override
  public void validateContext(QueryContext queryContext)
  {
    SqlEngines.validateNoSpecialContextKeys(queryContext, MSQTaskSqlEngine.SYSTEM_CONTEXT_PARAMETERS);
    queryContext.verifyMaxQueryTimeout(serverConfig.getMaxQueryTimeout());
  }

  @Override
  public RelDataType resultTypeForSelect(
      RelDataTypeFactory typeFactory,
      RelDataType validatedRowType,
      QueryContext queryContext
  )
  {
    if (queryContext.getFullReport()) {
      return typeFactory.createStructType(
          ImmutableList.of(
              Calcites.createSqlType(typeFactory, SqlTypeName.VARCHAR)
          ),
          ImmutableList.of(QueryContextParameters.FULL_REPORT.getName())
      );
    } else {
      return validatedRowType;
    }
  }

  @Override
  public RelDataType resultTypeForInsert(
      RelDataTypeFactory typeFactory,
      RelDataType validatedRowType,
      QueryContext queryContext
  )
  {
    // Defensive, because we expect this method will not be called without the CAN_INSERT and CAN_REPLACE features.
    throw DruidException.defensive("Cannot execute DML commands with engine[%s]", name());
  }

  @Override
  public QueryMaker buildQueryMakerForSelect(RelRoot relRoot, PlannerContext plannerContext)
  {
    DartQueryMaker dartQueryMaker = new DartQueryMaker(
        relRoot.fields,
        controllerContextFactory,
        plannerContext,
        controllerRegistry,
        controllerConfig,
        controllerThreadPool,
        queryKitSpecFactory,
        queryKit
    );
    if (plannerContext.queryContext().isPrePlanned()) {
      return new PrePlannedDartQueryMaker(plannerContext, dartQueryMaker);
    }
    return dartQueryMaker;
  }

  @Override
  public QueryMaker buildQueryMakerForInsert(
      IngestDestination destination,
      RelRoot relRoot,
      PlannerContext plannerContext
  )
  {
    // Defensive, because we expect this method will not be called without the CAN_INSERT and CAN_REPLACE features.
    throw DruidException.defensive("Cannot execute DML commands with engine[%s]", name());
  }

  @Override
  public QueryContext initContext(QueryContext context)
  {
    // Default context keys from dartQueryConfig.
    final Map<String, Object> contextMap =
        QueryContexts.withDefaults(queryConfigProvider.getContext().asMap(), context.asMap());

    // Set default query timeout if not already specified.
    contextMap.putIfAbsent(QueryContextParameters.TIMEOUT.getName(), serverConfig.getDefaultQueryTimeout());

    // Add execution ID, and use it as the default queryId.
    final String executionId = generateExecutionId();
    QueryContextParameters.DART_QUERY_ID.set(contextMap, executionId);
    contextMap.putIfAbsent(QueryContextParameters.QUERY_ID.getName(), executionId);
    return QueryContext.of(contextMap);
  }

  @Override
  public SqlStatementFactory getSqlStatementFactory()
  {
    return new SqlStatementFactory(toolbox.withEngine(this));
  }

  @Override
  public GetQueriesResponse getQueries(
      boolean selfOnly,
      boolean includeComplete,
      AuthenticationResult authenticationResult,
      AuthorizationResult stateReadAuthorization
  )
  {
    final List<QueryInfoAndReport> queryDetails = controllerRegistry.getAllQueryDetails(includeComplete);
    final List<DartQueryInfo> queries = new ArrayList<>(queryDetails.size());

    for (final QueryInfoAndReport queryDetail : queryDetails) {
      queries.add(queryDetail.getQueryInfo());
    }

    // Add queries from all other servers, if "selfOnly" is false.
    if (!selfOnly) {
      final List<GetQueriesResponse> otherQueries = FutureUtils.getUnchecked(
          Futures.successfulAsList(
              Iterables.transform(
                  sqlClients.getAllClients(),
                  client -> client.getQueries(true, includeComplete)
              )
          ),
          true
      );

      for (final GetQueriesResponse response : otherQueries) {
        if (response != null) {
          response.getQueries().stream()
                  .filter(queryInfo -> (queryInfo instanceof DartQueryInfo))
                  .map(queryInfo -> (DartQueryInfo) queryInfo)
                  .forEach(queries::add);
        }
      }
    }

    // Sort queries by start time, breaking ties by query ID, so the list comes back in a consistent and nice order.
    queries.sort(Comparator.comparing(DartQueryInfo::getStartTime).thenComparing(DartQueryInfo::getDartQueryId));

    if (stateReadAuthorization.allowAccessWithNoRestriction()) {
      // User can READ STATE, so they can see all running queries, as well as authentication details.
      return new GetQueriesResponse(List.copyOf(queries));
    } else {
      // User cannot READ STATE, so they can see only their own queries, without authentication details.
      return new GetQueriesResponse(
          queries.stream()
                 .filter(query -> isOwnQuery(authenticationResult, query))
                 .map(DartQueryInfo::withoutAuthenticationResult)
                 .collect(Collectors.toList())
      );
    }
  }

  @Override
  @Nullable
  public GetQueryReportResponse getQueryReport(
      final String sqlQueryId,
      final boolean selfOnly,
      final AuthenticationResult authenticationResult,
      final AuthorizationResult stateReadAuthorization
  )
  {
    QueryInfoAndReport infoAndReport = controllerRegistry.getQueryDetailsBySqlQueryId(sqlQueryId);

    if (infoAndReport == null && !selfOnly) {
      final List<GetQueryReportResponse> otherReports = FutureUtils.getUnchecked(
          Futures.successfulAsList(
              Iterables.transform(sqlClients.getAllClients(), client -> client.getQueryReport(sqlQueryId, true))
          ),
          true
      );

      for (final GetQueryReportResponse otherReport : otherReports) {
        // Check for non-null report with non-null content (a 404 response returns GetReportResponse with null fields).
        // Another engine, such as the native engine, may answer for the same query ID, so check the type.
        if (otherReport != null && otherReport.getQueryInfo() instanceof DartQueryInfo) {
          infoAndReport = new QueryInfoAndReport(
              (DartQueryInfo) otherReport.getQueryInfo(),
              otherReport.getReportMap(),
              DateTimes.utc(0)
          );
          break;
        }
      }
    }

    if (infoAndReport == null) {
      return null;
    }

    if (stateReadAuthorization.allowAccessWithNoRestriction()) {
      // User can READ STATE, so they can see any report.
      return new GetQueryReportResponse(infoAndReport.getQueryInfo(), infoAndReport.getReportMap());
    } else {
      // User cannot READ STATE, so they can see only their own queries, without authentication details.
      final DartQueryInfo queryInfo = infoAndReport.getQueryInfo();
      if (isOwnQuery(authenticationResult, queryInfo)) {
        return new GetQueryReportResponse(queryInfo.withoutAuthenticationResult(), infoAndReport.getReportMap());
      } else {
        return null;
      }
    }
  }

  /**
   * Returns whether the given query belongs to the authenticated user.
   */
  private static boolean isOwnQuery(
      final AuthenticationResult authenticationResult,
      final DartQueryInfo queryInfo
  )
  {
    return authenticationResult.getAuthenticatedBy() != null
           && authenticationResult.getIdentity() != null
           && Objects.equals(authenticationResult.getAuthenticatedBy(), queryInfo.getAuthenticator())
           && Objects.equals(authenticationResult.getIdentity(), queryInfo.getIdentity());
  }

  @Override
  public void cancelQuery(PlannerContext plannerContext, QueryScheduler queryScheduler)
  {
    final String dartQueryId;
    try {
      dartQueryId = plannerContext.queryContext().get(QueryContextParameters.DART_QUERY_ID);
    }
    catch (BadQueryContextException e) {
      log.warn(
          e,
          "Invalid %s for query[%s], cannot cancel.",
          QueryContextParameters.DART_QUERY_ID,
          plannerContext.getSqlQueryId()
      );
      return;
    }
    if (dartQueryId != null) {
      final ControllerHolder holder = controllerRegistry.getController(dartQueryId);
      if (holder != null) {
        holder.cancel(CancellationReason.USER_REQUEST, null);
      }
    } else {
      log.warn(
          "%s for query[%s] is not set, cannot cancel.",
          QueryContextParameters.DART_QUERY_ID,
          plannerContext.getSqlQueryId()
      );
    }
  }
}
