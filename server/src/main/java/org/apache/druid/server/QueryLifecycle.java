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

package org.apache.druid.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Iterables;
import org.apache.druid.client.DirectDruidClient;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.SequenceWrapper;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.GenericQueryMetricsFactory;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryInterruptedException;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.QueryPlus;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.QuerySegmentWalker;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.QueryToolChest;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.RequestHeaderContextConfig;
import org.apache.druid.query.context.RequestHeaders;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.policy.PolicyEnforcer;
import org.apache.druid.server.broker.QueryConfigSnapshot;
import org.apache.druid.server.log.RequestLogger;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.SystemTableDescriptor;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;

import javax.annotation.Nullable;
import javax.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Class that helps a Druid server (broker, historical, etc) manage the lifecycle of a query that it is handling. It
 * ensures that a query goes through the following stages, in the proper order:
 *
 * <ol>
 * <li>Initialization ({@link #initialize(Query)})</li>
 * <li>Authorization ({@link #authorize(HttpServletRequest)}</li>
 * <li>Execution ({@link #execute()}</li>
 * <li>Logging ({@link #emitLogsAndMetrics(Throwable, String, long)}</li>
 * </ol>
 * Alternatively, if the request is already authenticated and authorized, just call
 * {@link #runSimple(Query, AuthenticationResult, AuthorizationResult)}.
 *
 * <p>
 * This object is not thread-safe.
 */
public class QueryLifecycle
{
  private static final Logger log = new Logger(QueryLifecycle.class);

  private RequestHeaderContextConfig requestHeaderConfig = new RequestHeaderContextConfig();

  void setRequestHeaderConfig(final RequestHeaderContextConfig config)
  {
    this.requestHeaderConfig = config;
  }

  private final QueryRunnerFactoryConglomerate conglomerate;
  private final QuerySegmentWalker texasRanger;
  private final GenericQueryMetricsFactory queryMetricsFactory;
  private final ServiceEmitter emitter;
  private final RequestLogger requestLogger;
  private final AuthorizerMapper authorizerMapper;
  private final AuthConfig authConfig;
  private final PolicyEnforcer policyEnforcer;
  private final QueryConfigSnapshot configSnapshot;
  private final Map<String, SystemTableDescriptor> systemTableDescriptors;
  private final RunningQueryRegistry runningQueryRegistry;
  private final long startMs;
  private final long startNs;

  private State state = State.NEW;
  private AuthenticationResult authenticationResult;
  private QueryToolChest toolChest;

  @MonotonicNonNull
  private Query<?> baseQuery;

  /**
   * SQL text of this query, when it came in through the SQL layer. Null for native queries.
   */
  @Nullable
  private String sqlText;

  /**
   * Entry that this query registered in the running query registry, or null if it was not registered.
   */
  @Nullable
  private RunningQueryRegistry.Entry runningQueryEntry;

  /**
   * Context keys as received, i.e. the candidate set for {@link AuthConfig#contextKeysToAuthorize}.
   */
  @MonotonicNonNull
  private Set<String> queryContextKeysToAuthorize;

  public QueryLifecycle(
      final QueryRunnerFactoryConglomerate conglomerate,
      final QuerySegmentWalker texasRanger,
      final GenericQueryMetricsFactory queryMetricsFactory,
      final ServiceEmitter emitter,
      final RequestLogger requestLogger,
      final AuthorizerMapper authorizerMapper,
      final AuthConfig authConfig,
      final PolicyEnforcer policyEnforcer,
      final QueryConfigSnapshot configSnapshot,
      final Map<String, SystemTableDescriptor> systemTableDescriptors,
      final RunningQueryRegistry runningQueryRegistry,
      final long startMs,
      final long startNs
  )
  {
    this.conglomerate = conglomerate;
    this.texasRanger = texasRanger;
    this.queryMetricsFactory = queryMetricsFactory;
    this.emitter = emitter;
    this.requestLogger = requestLogger;
    this.authorizerMapper = authorizerMapper;
    this.authConfig = authConfig;
    this.policyEnforcer = policyEnforcer;
    this.configSnapshot = configSnapshot;
    this.systemTableDescriptors = systemTableDescriptors;
    this.runningQueryRegistry = runningQueryRegistry;
    this.startMs = startMs;
    this.startNs = startNs;
  }

  /**
   * For callers who have already authorized their query, and where simplicity is desired over flexibility. This method
   * does it all in one call. Logs and metrics are emitted when the Sequence is either fully iterated or throws an
   * exception.
   * <p>
   * The {@code state} transitions from NEW, to INITIALIZED, to AUTHORIZING, to AUTHORIZED, to EXECUTING, then DONE.
   *
   * @param query                the query
   * @param authenticationResult authentication result indicating identity of the requester
   * @param authorizationResult  authorization result of requester
   * @return results
   * @throws DruidException      if the given authorizationResult deny access, which indicates a bug
   * @throws ForbiddenException if the row authorizer of a system table that the query reads rejects the caller
   */
  public <T> QueryResponse<T> runSimple(
      final Query<T> query,
      final AuthenticationResult authenticationResult,
      final AuthorizationResult authorizationResult
  )
  {
    return runSimple(query, authenticationResult, authorizationResult, null);
  }

  /**
   * As {@link #runSimple(Query, AuthenticationResult, AuthorizationResult)}, but takes the context keys the client
   * actually set. See {@link #initialize(Query, Set)}.
   */
  public <T> QueryResponse<T> runSimple(
      final Query<T> query,
      final AuthenticationResult authenticationResult,
      final AuthorizationResult authorizationResult,
      @Nullable final Set<String> clientProvidedQueryContextKeys
  )
  {
    return runSimple(query, authenticationResult, authorizationResult, clientProvidedQueryContextKeys, null);
  }

  /**
   * As {@link #runSimple(Query, AuthenticationResult, AuthorizationResult, Set)}, but also takes the SQL text of the
   * query, for the running query registry. See {@link RunningQueryRegistry}.
   */
  public <T> QueryResponse<T> runSimple(
      final Query<T> query,
      final AuthenticationResult authenticationResult,
      final AuthorizationResult authorizationResult,
      @Nullable final Set<String> clientProvidedQueryContextKeys,
      @Nullable final String sqlText
  )
  {
    this.sqlText = sqlText;
    initialize(query, clientProvidedQueryContextKeys);

    final Sequence<T> results;

    final QueryResponse<T> queryResponse;
    try {
      preAuthorized(authenticationResult, authorizationResult);
      queryResponse = execute();
      results = queryResponse.getResults();
    }
    catch (Throwable e) {
      emitLogsAndMetrics(e, null, -1);
      throw e;
    }

    /*
     * It seems extremely weird that the below code is wrapping the Sequence in order to emitLogsAndMetrics.
     * The Sequence was returned by the call to execute, it would be worthwile to figure out why this wrapping
     * cannot be moved into execute().  We leave this as an exercise for the future, however as this oddity
     * was discovered while just trying to expose HTTP response headers
     */
    return new QueryResponse<>(
        Sequences.wrap(
            results,
            new SequenceWrapper()
            {
              @Override
              public void after(final boolean isDone, final Throwable thrown)
              {
                emitLogsAndMetrics(thrown, null, -1);
              }
            }
        ),
        queryResponse.getResponseContext()
    );
  }

  /**
   * Initializes this object to execute a specific query. Does not actually execute the query.
   * <p>
   * The {@code state} transitions from NEW, to INITIALIZED.
   *
   * @param baseQuery the query
   * @throws DruidException if the current state is not NEW, which indicates a bug
   */
  public void initialize(final Query<?> baseQuery)
  {
    initialize(baseQuery, null);
  }

  /**
   * As {@link #initialize(Query)}, but takes the context keys the client actually set. Pass {@code null} to treat the
   * whole context as client-set. The SQL layer must pass the real keys, since it merges defaults into the context
   * and those should still be overridable by dynamic config.
   *
   * @throws DruidException if the current state is not NEW, which indicates a bug
   */
  public void initialize(final Query<?> baseQuery, @Nullable final Set<String> clientProvidedQueryContextKeys)
  {
    transition(State.NEW, State.INITIALIZED);

    final Map<String, Object> baseContext = baseQuery.getContext();
    queryContextKeysToAuthorize = new HashSet<>(baseContext.keySet());

    final Set<String> effectiveClientProvidedQueryContextKeys =
        clientProvidedQueryContextKeys != null ? clientProvidedQueryContextKeys : baseContext.keySet();

    String queryId = baseQuery.getId();
    if (Strings.isNullOrEmpty(queryId)) {
      queryId = UUID.randomUUID().toString();
    }

    final Map<String, Object> finalContext =
        configSnapshot.resolveContext(baseQuery, effectiveClientProvidedQueryContextKeys);
    QueryContextParameters.QUERY_ID.set(finalContext, queryId);
    RequestHeaders.currentContext().forEach((key, value) -> {
      if (requestHeaderConfig.getHeaderToContextKey().containsValue(key)) {
        finalContext.putIfAbsent(key, value);
        queryContextKeysToAuthorize.add(key);
      }
    });

    this.baseQuery = baseQuery.withOverriddenContext(finalContext);
    this.toolChest = conglomerate.getToolChest(this.baseQuery);
  }

  /**
   * Returns {@link AuthorizationResult} based on {@code DRUID_AUTHENTICATION_RESULT} in the given request, base query
   * would be transformed with restrictions on the AuthorizationResult.
   * <p>
   * The {@code state} transitions from INITIALIZED, to AUTHORIZING, then to AUTHORIZED or UNAUTHORIZED.
   * <p>
   * Note this won't throw exception if authorization deny access or impose policy restrictions. It is the caller's
   * responsibility to throw exception on denial and impose policy restriction.
   *
   * @param req HTTP request to be authorized. The auth-related fields in the HTTP request will be set.
   * @return authorization result denoting whether the query is authorized or not, along with policy restrictions
   * @throws IllegalStateException if the request was not authenticated
   * @throws DruidException        if the current state is not INITIALIZED, which indicates a bug
   */
  public AuthorizationResult authorize(HttpServletRequest req)
  {
    transition(State.INITIALIZED, State.AUTHORIZING);
    final Iterable<ResourceAction> resourcesToAuthorize = Iterables.concat(
        dataSourceResourcesToAuthorize(),
        Iterables.transform(
            authConfig.contextKeysToAuthorize(queryContextKeysToAuthorize),
            contextParam -> new ResourceAction(new Resource(contextParam, ResourceType.QUERY_CONTEXT), Action.WRITE)
        )
    );
    try (RequestHeaders.Scope ignored = RequestHeaders.open(requestHeaderConfig, baseQuery.getContext())) {
      return doAuthorize(
          AuthorizationUtils.authenticationResultFromRequest(req),
          AuthorizationUtils.authorizeAllResourceActions(
              req,
              resourcesToAuthorize,
              authorizerMapper
          )
      );
    }
  }

  /**
   * Returns {@link AuthorizationResult} based on the given {@link AuthenticationResult}, base query would be
   * transformed with restrictions on the AuthorizationResult.
   * <p>
   * The {@code state} transitions from INITIALIZED, to AUTHORIZING, then to AUTHORIZED or UNAUTHORIZED.
   * <p>
   * Note this won't throw exception if authorization deny access or impose policy restrictions. It is the caller's
   * responsibility to throw exception on denial and impose policy restriction.
   * <p>
   * This method is to be used by the grpc-query-extension.
   *
   * @param authenticationResult authentication result indicating identity of the requester
   * @return authorization result denoting whether the query is authorized or not, along with policy restrictions.
   * @throws DruidException if the current state is not INITIALIZED, which indicates a bug
   */
  public AuthorizationResult authorize(AuthenticationResult authenticationResult)
  {
    transition(State.INITIALIZED, State.AUTHORIZING);
    final Iterable<ResourceAction> resourcesToAuthorize = Iterables.concat(
        dataSourceResourcesToAuthorize(),
        Iterables.transform(
            authConfig.contextKeysToAuthorize(queryContextKeysToAuthorize),
            contextParam -> new ResourceAction(new Resource(contextParam, ResourceType.QUERY_CONTEXT), Action.WRITE)
        )
    );
    try (RequestHeaders.Scope ignored = RequestHeaders.open(requestHeaderConfig, baseQuery.getContext())) {
      return doAuthorize(
          authenticationResult,
          AuthorizationUtils.authorizeAllResourceActions(
              authenticationResult,
              resourcesToAuthorize,
              authorizerMapper
          )
      );
    }
  }

  /**
   * Returns the READ resource actions for the datasources of the query. System tables aren't Druid datasources: like
   * the SQL {@code sys} schema, they need {@link ResourceType#SYSTEM_TABLE} READ only when
   * {@link AuthConfig#isAuthorizeSystemTablesDirectly()} is set, and otherwise rely on the table's own row
   * authorization.
   */
  private Iterable<ResourceAction> dataSourceResourcesToAuthorize()
  {
    final List<ResourceAction> resourceActions = new ArrayList<>();
    for (final Resource resource : AuthorizationUtils.getDataSourceResources(baseQuery.getDataSource())) {
      if (ResourceType.SYSTEM_TABLE.equals(resource.getType()) && !authConfig.isAuthorizeSystemTablesDirectly()) {
        // Like the SQL sys schema, system tables have no table-level check unless authorizeSystemTablesDirectly is set.
        continue;
      }
      resourceActions.add(new ResourceAction(resource, Action.READ));
    }
    return resourceActions;
  }

  private void preAuthorized(
      final AuthenticationResult authenticationResult,
      final AuthorizationResult authorizationResult
  )
  {
    // The authorization have already been checked previously (or skipped). This just follows the state transition
    // process, should not throw unauthorized error, except that the row authorizer of a system table may still reject
    // the caller.
    transition(State.INITIALIZED, State.AUTHORIZING);
    final AuthorizationResult result = doAuthorize(authenticationResult, authorizationResult);
    if (authorizationResult.allowBasicAccess() && !result.allowBasicAccess()) {
      throw new ForbiddenException(result.getErrorMessage());
    }
    if (!state.equals(State.AUTHORIZED)) {
      throw DruidException.defensive("Unexpected state [%s], expecting [%s].", state, State.AUTHORIZED);
    }
  }

  /**
   * Checks if the query matches any blocklist rules. If a rule matches, throws a DruidException.
   * Rules are evaluated in order, and the first match wins.
   *
   * @throws DruidException if the query is blocklisted
   */
  private void checkQueryBlocklist()
  {
    final List<QueryBlocklistRule> queryBlocklist = configSnapshot.getQueryBlocklist();

    if (queryBlocklist.isEmpty()) {
      return;
    }

    for (QueryBlocklistRule rule : queryBlocklist) {
      if (rule.matches(this.baseQuery)) {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.FORBIDDEN)
                            .build(
                                "Query[%s] blocked by rule[%s]",
                                this.baseQuery.getId(),
                                rule.getRuleName()
                            );
      }
    }
  }

  private AuthorizationResult doAuthorize(
      final AuthenticationResult authenticationResult,
      final AuthorizationResult authorizationResult
  )
  {
    Preconditions.checkNotNull(authenticationResult, "authenticationResult");
    Preconditions.checkNotNull(authorizationResult, "authorizationResult");

    // Authentication has already happened, so record the identity before anything below can throw. Note this means
    // a set authenticationResult implies only that authorization was attempted, not that it succeeded.
    this.authenticationResult = authenticationResult;

    if (!authorizationResult.allowBasicAccess()) {
      // Not authorized; go straight to Jail, do not pass Go.
      transition(State.AUTHORIZING, State.UNAUTHORIZED);
      return authorizationResult;
    }

    final DataSource authorizedDataSource;
    try {
      authorizedDataSource = withSystemTableAccess(baseQuery.getDataSource(), authenticationResult);
    }
    catch (ForbiddenException e) {
      transition(State.AUTHORIZING, State.UNAUTHORIZED);
      return AuthorizationResult.deny(e.getMessage());
    }

    // Check blocklist while in AUTHORIZING state, before transitioning to AUTHORIZED
    // This ensures the exception is properly handled as an authorization failure
    checkQueryBlocklist();

    transition(State.AUTHORIZING, State.AUTHORIZED);
    this.baseQuery = this.baseQuery.withDataSource(authorizedDataSource.withPolicies(
        authorizationResult.getPolicyMap(),
        policyEnforcer
    ));
    return authorizationResult;
  }

  /**
   * Attaches to each system table in the datasource the {@link org.apache.druid.query.SystemTableAccess} of the given
   * identity, which says which rows of the table it may read. The table can't be read without it. Tables without a
   * descriptor are left as they are, and {@link #execute()} rejects them.
   *
   * @throws ForbiddenException if the identity may not read one of the tables at all
   */
  private DataSource withSystemTableAccess(final DataSource dataSource, final AuthenticationResult authenticationResult)
  {
    if (!SystemTableDataSource.readsSystemTable(dataSource)) {
      return dataSource;
    }
    if (dataSource instanceof SystemTableDataSource systemTable) {
      final SystemTableDescriptor descriptor = systemTableDescriptors.get(systemTable.getTable());
      if (descriptor == null) {
        return systemTable;
      }
      return systemTable.withAccess(descriptor.getRowAuthorizer().authorize(authenticationResult, authorizerMapper));
    }
    final List<DataSource> children = dataSource.getChildren();
    if (children.isEmpty()) {
      return dataSource;
    }
    final List<DataSource> authorizedChildren = new ArrayList<>(children.size());
    for (final DataSource child : children) {
      authorizedChildren.add(withSystemTableAccess(child, authenticationResult));
    }
    return dataSource.withChildren(authorizedChildren);
  }

  private DruidException unservedSystemTableException(final SystemTableDataSource systemTable)
  {
    if (systemTableDescriptors.isEmpty()) {
      // Descriptors are bound only when the Druid engine is enabled for system tables.
      return DruidException.forPersona(DruidException.Persona.USER)
                           .ofCategory(DruidException.Category.UNSUPPORTED)
                           .build(
                               "System table[%s] can't be queried with native queries unless [%s] is set on all "
                               + "services",
                               systemTable.getTable(),
                               SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY
                           );
    }
    return InvalidInput.exception(
        "System table[%s] can't be queried with native queries. Tables that can: %s",
        systemTable.getTable(),
        new TreeSet<>(systemTableDescriptors.keySet())
    );
  }

  /**
   * Returns a system table in the datasource that this service has no descriptor for, if any.
   */
  @Nullable
  private SystemTableDataSource findUnservedSystemTable(final DataSource dataSource)
  {
    if (dataSource instanceof SystemTableDataSource systemTable) {
      return systemTableDescriptors.containsKey(systemTable.getTable()) ? null : systemTable;
    }
    for (final DataSource child : dataSource.getChildren()) {
      final SystemTableDataSource unservedSystemTable = findUnservedSystemTable(child);
      if (unservedSystemTable != null) {
        return unservedSystemTable;
      }
    }
    return null;
  }

  /**
   * Executes the query.
   * <p>
   * Note that query logs and metrics will not be emitted automatically when the Sequence is fully iterated withou. It
   * is the caller's responsibility to call {@link #emitLogsAndMetrics(Throwable, String, long)} to emit logs and
   * metrics.
   * <p>
   * The {@code state} transitions from AUTHORIZED, to EXECUTING.
   *
   * @return result sequence and response context
   * @throws DruidException if the current state is not AUTHORIZED, which indicates a bug
   */
  public <T> QueryResponse<T> execute()
  {
    transition(State.AUTHORIZED, State.EXECUTING);

    runningQueryEntry = runningQueryRegistry.register(baseQuery, sqlText, authenticationResult);

    final ResponseContext responseContext = DirectDruidClient.makeResponseContextForQuery();

    final SystemTableDataSource unservedSystemTable = findUnservedSystemTable(baseQuery.getDataSource());
    if (unservedSystemTable != null) {
      throw unservedSystemTableException(unservedSystemTable);
    }

    try (RequestHeaders.Scope ignored = RequestHeaders.open(requestHeaderConfig, baseQuery.getContext())) {
      @SuppressWarnings("unchecked")
      final Sequence<T> res = QueryPlus.wrap((Query<T>) baseQuery)
                                       .withIdentity(authenticationResult.getIdentity())
                                       .run(texasRanger, responseContext);
      return new QueryResponse<>(RequestHeaders.wrap(res == null ? Sequences.empty() : res), responseContext);
    }
  }

  /**
   * Emits logs and metrics for this query.
   * <p>
   * The {@code state} transitions to DONE. The initial state can be anything, but it likely shouldn't be set to DONE.
   * <p>
   * If {@code baseQuery} is null, likely because {@link #initialize(Query)} was never call, do nothing.
   *
   * @param e             exception that occurred while processing this query
   * @param remoteAddress remote address, for logging; or null if unknown
   * @param bytesWritten  number of bytes written; will become a query/bytes metric if >= 0
   */
  @SuppressWarnings("unchecked")
  public void emitLogsAndMetrics(
      @Nullable final Throwable e,
      @Nullable final String remoteAddress,
      final long bytesWritten
  )
  {
    if (baseQuery == null) {
      // Never initialized, don't log or emit anything.
      return;
    }

    runningQueryRegistry.unregister(runningQueryEntry);
    runningQueryEntry = null;

    if (state == State.DONE) {
      log.warn("Tried to emit logs and metrics twice for query[%s]!", baseQuery.getId());
    }

    state = State.DONE;

    final boolean success = e == null;

    try {
      final long queryTimeNs = System.nanoTime() - startNs;

      QueryMetrics queryMetrics = DruidMetrics.makeRequestMetrics(
          queryMetricsFactory,
          toolChest,
          baseQuery,
          StringUtils.nullToEmptyNonDruidDataString(remoteAddress)
      );
      queryMetrics.success(success);

      final int statusCode = DruidMetrics.computeStatusCode(e);
      queryMetrics.statusCode(statusCode);
      queryMetrics.reportQueryTime(queryTimeNs);

      if (bytesWritten >= 0) {
        queryMetrics.reportQueryBytes(bytesWritten);
      }

      if (authenticationResult != null) {
        queryMetrics.identity(authenticationResult.getIdentity());
      }

      queryMetrics.emit(emitter);

      final Map<String, Object> statsMap = new LinkedHashMap<>();
      statsMap.put("query/time", TimeUnit.NANOSECONDS.toMillis(queryTimeNs));
      statsMap.put("query/bytes", bytesWritten);
      statsMap.put("success", success);
      statsMap.put(DruidMetrics.STATUS_CODE, statusCode);

      if (authenticationResult != null) {
        statsMap.put("identity", authenticationResult.getIdentity());
      }

      if (e != null) {
        statsMap.put("exception", e.toString());
        if (shouldLogStackTrace(e, baseQuery.context())) {
          log.warn(e, "Exception while processing queryId [%s]", baseQuery.getId());
        } else if (isUserError(e)) {
          log.noStackTrace().debug(e, "Exception while processing queryId [%s]", baseQuery.getId());
        } else {
          log.noStackTrace().warn(e, "Exception while processing queryId [%s]", baseQuery.getId());
        }
        if (e instanceof QueryInterruptedException || e instanceof QueryTimeoutException) {
          // Mimic behavior from QueryResource, where this code was originally taken from.
          statsMap.put("interrupted", true);
          statsMap.put("reason", e.toString());
        }
      }

      requestLogger.logNativeQuery(
          RequestLogLine.forNative(
              baseQuery,
              DateTimes.utc(startMs),
              StringUtils.nullToEmptyNonDruidDataString(remoteAddress),
              new QueryStats(statsMap)
          )
      );
    }
    catch (Exception ex) {
      log.error(ex, "Unable to log query [%s]!", baseQuery);
    }
  }

  @Nullable
  public Query<?> getQuery()
  {
    return baseQuery;
  }

  public String getQueryId()
  {
    return baseQuery.getId();
  }

  public String threadName(String currThreadName)
  {
    return StringUtils.format(
        "%s[%s_%s_%s]",
        currThreadName,
        baseQuery.getType(),
        baseQuery.getDataSource().getTableNames(),
        getQueryId()
    );
  }

  private boolean isSerializeDateTimeAsLong()
  {
    final QueryContext queryContext = baseQuery.context();
    final boolean shouldFinalize = queryContext.isFinalize(true);
    return queryContext.isSerializeDateTimeAsLong(false)
           || (!shouldFinalize && queryContext.isSerializeDateTimeAsLongInner(false));
  }

  public ObjectMapper newOutputWriter(ResourceIOReaderWriterFactory.ResourceIOReaderWriter ioReaderWriter)
  {
    return ioReaderWriter.getResponseWriter().newOutputWriter(
        getToolChest(),
        baseQuery,
        isSerializeDateTimeAsLong()
    );
  }

  public QueryToolChest getToolChest()
  {
    if (state.compareTo(State.INITIALIZED) < 0) {
      throw new ISE("Not yet initialized");
    }

    //noinspection unchecked
    return toolChest;
  }

  private void transition(final State from, final State to)
  {
    if (state != from) {
      throw DruidException.defensive("Cannot transition from[%s] to[%s], current state[%s].", from, to, state);
    }

    state = to;
  }

  enum State
  {
    NEW,
    INITIALIZED,
    AUTHORIZING,
    AUTHORIZED,
    EXECUTING,
    UNAUTHORIZED,
    DONE
  }

  /**
   * Returns whether stack traces should be logged for a particular exception thrown with a particular query context.
   * Stack traces are logged if {@link QueryContext#isDebug()}, or if the {@link DruidException.Persona} is
   * {@link DruidException.Persona#DEVELOPER} or {@link DruidException.Persona#OPERATOR}. The idea is that other
   * personas are meant to interact with the API, not with code or logs, so logging stack traces by default adds
   * clutter that is not very helpful.
   *
   * @param e            exception
   * @param queryContext query context
   */
  public static boolean shouldLogStackTrace(final Throwable e, final QueryContext queryContext)
  {
    if (queryContext.isDebug() || e.getMessage() == null) {
      return true;
    } else if (e instanceof DruidException) {
      final DruidException.Persona persona = ((DruidException) e).getTargetPersona();
      return persona == DruidException.Persona.OPERATOR || persona == DruidException.Persona.DEVELOPER;
    } else {
      return false;
    }
  }

  /**
   * Returns whether the exception is an error the user caused and can fix themselves, such as invalid SQL or an
   * unknown table. The client already receives these in the response, and they are recorded in the request log and
   * query metrics, so they don't need a WARN in the server log.
   *
   * The persona alone is not enough: {@link DruidException.Persona#USER} exceptions are also raised for timeouts,
   * capacity limits and runtime failures that may need operator attention. So only categories describing a problem
   * with the request itself are considered user errors.
   *
   * @param e exception
   */
  public static boolean isUserError(final Throwable e)
  {
    if (!(e instanceof DruidException)) {
      return false;
    }
    final DruidException de = (DruidException) e;
    if (de.getTargetPersona() != DruidException.Persona.USER) {
      return false;
    }
    switch (de.getCategory()) {
      case INVALID_INPUT:
      case NOT_FOUND:
      case UNSUPPORTED:
        return true;
      default:
        return false;
    }
  }
}
