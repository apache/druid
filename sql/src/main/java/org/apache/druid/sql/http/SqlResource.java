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

package org.apache.druid.sql.http;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import com.sun.jersey.api.core.HttpContext;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextConfig;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.QueryResource;
import org.apache.druid.server.QueryResultPusher;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.sql.HttpStatement;
import org.apache.druid.sql.SqlLifecycleManager;
import org.apache.druid.sql.SqlLifecycleManager.Cancelable;
import org.apache.druid.sql.SqlQueryPlus;
import org.apache.druid.sql.calcite.run.SqlEngine;

import javax.annotation.Nullable;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.Consumes;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

@Path(SqlResource.PATH)
public class SqlResource
{
  /**
   * Name of the Dart engine, which is the only engine that Brokers predating the {@code engine} parameter can
   * deserialize.
   */
  private static final String DART_ENGINE_NAME = "msq-dart";

  public static final String PATH = "/druid/v2/sql/";
  public static final String SQL_QUERY_ID_RESPONSE_HEADER = "X-Druid-SQL-Query-Id";
  public static final String SQL_HEADER_RESPONSE_HEADER = "X-Druid-SQL-Header-Included";
  public static final String SQL_HEADER_VALUE = "yes";

  private static final Logger log = new Logger(SqlResource.class);
  public static final SqlResourceQueryMetricCounter QUERY_METRIC_COUNTER = new SqlResourceQueryMetricCounter();

  private final AuthorizerMapper authorizerMapper;
  private final SqlResourceQueryResultPusherFactory resultPusherFactory;
  private final SqlLifecycleManager sqlLifecycleManager;
  private final SqlEngineRegistry sqlEngineRegistry;
  private final QueryConfigProvider queryConfigProvider;
  private final ServerConfig serverConfig;
  private final QueryContextConfig queryContextConfig;

  @VisibleForTesting
  @Inject
  public SqlResource(
      final AuthorizerMapper authorizerMapper,
      final SqlLifecycleManager sqlLifecycleManager,
      final SqlEngineRegistry sqlEngineRegistry,
      final SqlResourceQueryResultPusherFactory resultPusherFactory,
      final QueryConfigProvider queryConfigProvider,
      final ServerConfig serverConfig,
      final QueryContextConfig queryContextConfig
  )
  {
    this.resultPusherFactory = resultPusherFactory;
    this.sqlEngineRegistry = Preconditions.checkNotNull(sqlEngineRegistry, "sqlEngineRegistry");
    this.authorizerMapper = Preconditions.checkNotNull(authorizerMapper, "authorizerMapper");
    this.sqlLifecycleManager = Preconditions.checkNotNull(sqlLifecycleManager, "sqlLifecycleManager");
    this.queryConfigProvider = Preconditions.checkNotNull(queryConfigProvider, "queryConfigProvider");
    this.serverConfig = serverConfig;
    this.queryContextConfig = queryContextConfig;
  }

  @GET
  @Path("/engines")
  @Produces(MediaType.APPLICATION_JSON)
  public Response getSupportedEngines(@Context final HttpServletRequest request)
  {
    AuthorizationUtils.setRequestAuthorizationAttributeIfNeeded(request);
    Set<EngineInfo> engines = sqlEngineRegistry.getSupportedEngines()
                                               .stream()
                                               .map(EngineInfo::new)
                                               .collect(Collectors.toSet());
    return Response.ok(new SupportedEnginesResponse(engines)).build();
  }

  @POST
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes({
      MediaType.APPLICATION_JSON,
      MediaType.TEXT_PLAIN,
      MediaType.APPLICATION_FORM_URLENCODED,
  })
  @Nullable
  public Response doPost(
      @Context final HttpServletRequest req,
      @Context final HttpContext httpContext
  )
  {
    return doPost(SqlQuery.from(httpContext), req);
  }

  /**
   * API to list all running queries, for all engines that supports such listings. Although this API lives under
   * {@code /druid/v2/sql/}, it is not limited to SQL queries: the native engine also reports the native queries that
   * were submitted directly to {@code /druid/v2/}.
   *
   * @param engine          comma-separated names of the engines to include. If absent, include all engines. Brokers use
   *                        this to ask their peers for the queries of one engine, so that peers running an older
   *                        version do not have to understand the query info of every engine.
   * @param selfOnly        if present, return queries running on this server only. If absent, return queries
   *                        running on all servers.
   * @param includeComplete if present, include completed queries in the response. The number of completed queries
   *                        returned is determined by engine-specific retention settings.
   * @param request         http request.
   */
  @GET
  @Path("/queries")
  @Produces(MediaType.APPLICATION_JSON)
  public Response doGetRunningQueries(
      @QueryParam("engine") final String engine,
      @QueryParam("selfOnly") final String selfOnly,
      @QueryParam("includeComplete") final String includeComplete,
      @Context final HttpServletRequest request
  )
  {
    final AuthenticationResult authenticationResult = AuthorizationUtils.authenticationResultFromRequest(request);
    final AuthorizationResult stateReadAccess = AuthorizationUtils.authorizeAllResourceActions(
        authenticationResult,
        Collections.singletonList(new ResourceAction(Resource.STATE_RESOURCE, Action.READ)),
        authorizerMapper
    );

    final Collection<SqlEngine> engines = filterEngines(sqlEngineRegistry.getAllEngines(), engine, selfOnly != null);
    final List<QueryInfo> queries = new ArrayList<>();

    // Get running queries from all engines that support it.
    for (SqlEngine sqlEngine : engines) {
      queries.addAll(
          sqlEngine.getQueries(
              selfOnly != null,
              includeComplete != null,
              authenticationResult,
              stateReadAccess
          ).getQueries()
      );
    }

    AuthorizationUtils.setRequestAuthorizationAttributeIfNeeded(request);
    return Response.ok().entity(new GetQueriesResponse(queries)).build();
  }

  /**
   * API to get query reports, for all engines that support such reports.
   *
   * @param sqlQueryId SQL query ID, or native query ID for engines that support native queries
   * @param engine     comma-separated names of the engines to check. If absent, check the Dart engine only, because
   *                   query IDs are not unique across engines.
   * @param selfOnly   if true, check reports from this server only. If false, check reports on all servers.
   * @param request    http request.
   */
  @GET
  @Path("/queries/{sqlQueryId}/reports")
  @Produces(MediaType.APPLICATION_JSON)
  public Response doGetQueryReport(
      @PathParam("sqlQueryId") final String sqlQueryId,
      @QueryParam("engine") final String engine,
      @QueryParam("selfOnly") final String selfOnly,
      @Context final HttpServletRequest request
  )
  {
    final AuthenticationResult authenticationResult = AuthorizationUtils.authenticationResultFromRequest(request);
    final AuthorizationResult stateReadAccess = AuthorizationUtils.authorizeAllResourceActions(
        authenticationResult,
        Collections.singletonList(new ResourceAction(Resource.STATE_RESOURCE, Action.READ)),
        authorizerMapper
    );

    // Query IDs are not unique across engines, so a report is only returned for the Dart engine unless the caller
    // names the engine. This also keeps the behavior of the endpoint for existing callers, which predate the
    // "engine" parameter.
    final Collection<SqlEngine> engines = filterEngines(sqlEngineRegistry.getAllEngines(), engine, true);

    // Get task report from the first engine that recognizes the SQL query ID.
    GetQueryReportResponse retVal = null;
    for (SqlEngine sqlEngine : engines) {
      retVal = sqlEngine.getQueryReport(
          sqlQueryId,
          selfOnly != null,
          authenticationResult,
          stateReadAccess
      );

      if (retVal != null) {
        break;
      }
    }

    AuthorizationUtils.setRequestAuthorizationAttributeIfNeeded(request);
    if (retVal == null) {
      return Response.status(Status.NOT_FOUND).entity(new GetQueryReportResponse(null, null)).build();
    } else {
      return Response.ok().entity(retVal).build();
    }
  }

  /**
   * This method is defined as public so that tests can access it
   */
  public Response doPost(
      final SqlQuery sqlQuery,
      final HttpServletRequest req
  )
  {
    final HttpStatement stmt;
    final QueryContext queryContext;

    try {
      final SqlQueryPlus sqlQueryPlus =
          makeSqlQueryPlus(sqlQuery, req, queryConfigProvider.getContext(), queryContextConfig);

      // Redefine queryContext to include SET parameters and default context.
      queryContext = sqlQueryPlus.context();
      final String engineName = queryContext.getEngine();
      final SqlEngine engine = sqlEngineRegistry.getEngine(engineName);
      stmt = engine.getSqlStatementFactory().httpStatement(sqlQueryPlus, req);
    }
    catch (Exception e) {
      // Can't use the queryContext with SETs since it might not have been created yet. Use the original one.
      return handleExceptionBeforeStatementCreated(
          e,
          sqlQuery.queryContext(),
          serverConfig.getErrorResponseTransformStrategy()
      );
    }

    final String currThreadName = Thread.currentThread().getName();
    try {
      Thread.currentThread().setName(StringUtils.format("sql[%s]", stmt.sqlQueryId()));

      QueryResultPusher pusher = resultPusherFactory.factorize(req, stmt, sqlQuery);
      return pusher.push();
    }
    finally {
      Thread.currentThread().setName(currThreadName);
    }
  }

  @DELETE
  @Path("{id}")
  @Produces(MediaType.APPLICATION_JSON)
  public Response cancelQuery(
      @PathParam("id") String sqlQueryId,
      @Context final HttpServletRequest req
  )
  {
    log.debug("Received cancel request for query [%s]", sqlQueryId);

    List<Cancelable> lifecycles = sqlLifecycleManager.getAll(sqlQueryId);
    if (lifecycles.isEmpty()) {
      return Response.status(Status.NOT_FOUND).build();
    }

    if (canCancelAll(req, lifecycles)) {
      // should remove only the lifecycles in the snapshot.
      sqlLifecycleManager.removeAll(sqlQueryId, lifecycles);
      lifecycles.forEach(Cancelable::cancel);
      return Response.status(Status.ACCEPTED).build();
    } else {
      return Response.status(Status.FORBIDDEN).build();
    }
  }

  /**
   * The SqlResource only generates metrics and doesn't keep track of aggregate counts of successful/failed/interrupted
   * queries, so this implementation is effectively just a noop.
   */
  private static class SqlResourceQueryMetricCounter implements QueryResource.QueryMetricCounter
  {
    @Override
    public void incrementSuccess()
    {
    }

    @Override
    public void incrementFailed()
    {
    }

    @Override
    public void incrementInterrupted()
    {
    }

    @Override
    public void incrementTimedOut()
    {
    }
  }

  /**
   * Whether the requester may cancel all of {@code cancelables}: it must have submitted every one of them, or have
   * WRITE access to the STATE resource.
   */
  private boolean canCancelAll(final HttpServletRequest req, final List<Cancelable> cancelables)
  {
    if (req.getAttribute(AuthConfig.DRUID_ALLOW_UNSECURED_PATH) != null) {
      return true;
    }
    final AuthenticationResult requester = AuthorizationUtils.authenticationResultFromRequest(req);
    final boolean allowed =
        cancelables.stream().allMatch(cancelable -> isOwner(requester, cancelable.owner()))
        || AuthorizationUtils.authorizeAllResourceActions(
            requester,
            Collections.singletonList(new ResourceAction(Resource.STATE_RESOURCE, Action.WRITE)),
            authorizerMapper
        ).allowAccessWithNoRestriction();
    req.setAttribute(AuthConfig.DRUID_AUTHORIZATION_CHECKED, allowed);
    return allowed;
  }

  private static boolean isOwner(final AuthenticationResult requester, @Nullable final AuthenticationResult owner)
  {
    return owner != null && AuthorizationUtils.isSameUser(requester, owner.getIdentity(), owner.getAuthenticatedBy());
  }

  /**
   * Create a {@link SqlQueryPlus}, which involves parsing the query from {@link SqlQuery#getQuery()} and
   * extracing any SET parameters into the query context, which is validated as configured by
   * {@code queryContextConfig}.
   */
  public static SqlQueryPlus makeSqlQueryPlus(
      final SqlQuery sqlQuery,
      final HttpServletRequest req,
      final QueryContext defaultQueryConfig,
      final QueryContextConfig queryContextConfig
  )
  {
    return SqlQueryPlus.builder()
                       .sql(sqlQuery.getQuery())
                       .systemDefaultContext(defaultQueryConfig)
                       .queryContext(sqlQuery.queryContext())
                       .rejectUnknownParameters(queryContextConfig.isRejectUnknownParameters())
                       .parameters(sqlQuery.getParameters())
                       .auth(AuthorizationUtils.authenticationResultFromRequest(req))
                       .build();
  }

  /**
   * Generates a response for a {@link DruidException} that occurs prior to the {@link HttpStatement} being created.
   */
  public static Response handleExceptionBeforeStatementCreated(
      final Exception e,
      final QueryContext queryContext,
      final ErrorResponseTransformStrategy strategy
  )
  {
    // Not parsed, as the context may be the cause of the exception
    final Object rawSqlQueryId = queryContext.asMap().get(QueryContextParameters.SQL_QUERY_ID.getName());
    final String sqlQueryId = rawSqlQueryId instanceof String ? (String) rawSqlQueryId : null;
    final String errorId = sqlQueryId == null ? UUID.randomUUID().toString() : sqlQueryId;

    final DruidException druidException;
    final Map<String, String> headers;
    if (e instanceof DruidException) {
      druidException = (DruidException) e;
      headers = sqlQueryId != null
                ? ImmutableMap.<String, String>builder()
                              .put(QueryResource.QUERY_ID_RESPONSE_HEADER, sqlQueryId)
                              .put(SQL_QUERY_ID_RESPONSE_HEADER, sqlQueryId)
                              .build()
                : Collections.emptyMap();
    } else {
      druidException = DruidException.forPersona(DruidException.Persona.OPERATOR)
                                     .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                                     .build(e, "Cannot handle query");
      headers = Collections.emptyMap();
    }

    final Optional<DruidException> transformed = strategy.maybeTransform(druidException, Optional.of(errorId));
    if (transformed.isPresent()) {
      // Nothing else logs this failure, and the client is only given the error id from here on.
      log.error(e, StringUtils.format("External Error ID: [%s]", errorId));
    }

    return QueryResultPusher.handleDruidExceptionBeforeResponseStarted(
        transformed.orElse(druidException),
        MediaType.APPLICATION_JSON_TYPE,
        headers
    );
  }

  /**
   * Returns the engines that a request applies to. If the request names engines, returns those engines. If it does
   * not, returns all engines, unless {@code dartOnlyByDefault} is set: then returns only the Dart engine.
   * <p>
   * The list API sets {@code dartOnlyByDefault} for requests that ask for a local listing without naming an engine,
   * because Brokers that predate the {@code engine} parameter send such requests and cannot deserialize the query info
   * of engines they do not know. The report API always sets it, because query IDs are not unique across engines and
   * the report API predates the {@code engine} parameter, when only the Dart engine had reports.
   */
  private static Collection<SqlEngine> filterEngines(
      final Collection<SqlEngine> engines,
      final String engineNames,
      final boolean dartOnlyByDefault
  )
  {
    final Set<String> requestedEngines = engineNames == null
                                         ? Collections.emptySet()
                                         : new HashSet<>(
                                             Splitter.on(',')
                                                     .trimResults()
                                                     .omitEmptyStrings()
                                                     .splitToList(engineNames)
                                         );

    if (requestedEngines.isEmpty()) {
      if (dartOnlyByDefault) {
        return filterEnginesByName(engines, Collections.singleton(DART_ENGINE_NAME));
      }
      return engines;
    }

    return filterEnginesByName(engines, requestedEngines);
  }

  private static Collection<SqlEngine> filterEnginesByName(
      final Collection<SqlEngine> engines,
      final Set<String> engineNames
  )
  {
    return engines.stream()
                  .filter(engine -> engineNames.contains(engine.name()))
                  .collect(Collectors.toList());
  }

}
