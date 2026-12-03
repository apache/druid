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

package org.apache.druid.sql;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.error.Forbidden;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.sql.calcite.planner.DruidPlanner;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.planner.PlannerHook;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/**
 * Represents a SQL statement either for preparation or execution.
 * A statement is given by a lifecycle context and the statement
 * to execute. See derived classes for actions. Closing the statement
 * emits logs and metrics for the statement.
 * <p>
 * The query context has a complex lifecycle. It is provided in the SQL query
 * request ({@link SqlQueryPlus}), then modified during planning. The
 * user-provided copy is immutable: a copy is made in this class, and that
 * copy is the one which the planner adjusts as planning proceeds. Context
 * authorization, if enabled, is done based on the user-provided context keys,
 * not the internally-defined context.
 */
public abstract class AbstractStatement implements Closeable
{
  private static final Logger log = new Logger(AbstractStatement.class);

  protected final SqlToolbox sqlToolbox;
  protected final SqlQueryPlus queryPlus;
  protected final SqlExecutionReporter reporter;

  /**
   * Immutable set of query context keys needs to be authorization checked.
   */
  protected final Set<String> authContextKeys;

  /**
   * The query context of this statement: the context from {@link SqlQueryPlus#context()} after the engine's changes
   * from {@link org.apache.druid.sql.calcite.run.SqlEngine#initContext}, without {@code bySegment}, and with a
   * {@code sqlQueryId}. Planning works on its own copy, see {@link PlannerContext}.
   */
  protected final QueryContext queryContext;
  protected PlannerContext plannerContext;
  protected DruidPlanner.AuthResult authResult;
  protected PlannerHook hook;

  public AbstractStatement(
      final SqlToolbox sqlToolbox,
      final SqlQueryPlus queryPlus,
      final String remoteAddress
  )
  {
    this.sqlToolbox = sqlToolbox;
    this.reporter = new SqlExecutionReporter(this, remoteAddress);
    this.queryPlus = queryPlus;
    this.authContextKeys = queryPlus.authContextKeys();

    QueryContext context = sqlToolbox.engine.initContext(queryPlus.context());

    // "bySegment" results are never valid to use with SQL because the result format is incompatible
    // so, overwrite any user specified context to avoid exceptions down the line
    if (context.has(QueryContextParameters.BY_SEGMENT)) {
      log.warn("'bySegment' results are not supported for SQL queries, ignoring query context parameter");
      context = context.override(QueryContextParameters.BY_SEGMENT, null);
    }

    if (!context.has(QueryContextParameters.SQL_QUERY_ID)) {
      context = context.override(QueryContextParameters.SQL_QUERY_ID, UUID.randomUUID().toString());
    }

    this.queryContext = context;
  }

  public String sqlQueryId()
  {
    return queryContext.get(QueryContextParameters.SQL_QUERY_ID);
  }

  /**
   * Returns the context of this statement, see {@link #queryContext}. In general, this <i>will not</i>
   * be the same as the one from {@code getQuery().context()}, which planning adds to.
   */
  public QueryContext context()
  {
    return queryContext;
  }

  /**
   * Set the hook which can capture planner artifacts during planning. Primarily used
   * for testing. Defaults to a "no op" hook that does nothing.
   */
  public void setHook(PlannerHook hook)
  {
    this.hook = hook;
  }

  /**
   * Validate SQL query and authorize against any datasources or views which
   * will take part in the query. Must be called by the API methods, not
   * directly.
   */
  protected void validate(final DruidPlanner planner)
  {
    plannerContext = planner.getPlannerContext();
    plannerContext.setParameters(queryPlus.resolveParameters(plannerContext.getTimeZone()));
    planner.validate();
  }

  /**
   * Authorize the query using the authorizer provided, and an option to authorize
   * context variables as well as query resources.
   */
  protected void authorize(
      final DruidPlanner planner,
      final Function<Set<ResourceAction>, AuthorizationResult> authorizer
  )
  {
    Set<String> securedKeys = this.sqlToolbox.plannerFactory.getAuthConfig()
        .contextKeysToAuthorize(plannerContext.authContextKeys());
    // Keeping query order makes the first denied resource, which a forbidden error names, the same on every broker.
    Set<ResourceAction> contextResources = new LinkedHashSet<>();
    securedKeys.forEach(key -> contextResources.add(
        new ResourceAction(new Resource(key, ResourceType.QUERY_CONTEXT), Action.WRITE)
    ));

    // Authentication is done by the planner using the function provided
    // here. The planner ensures that this step is done before planning.
    authResult = planner.authorize(authorizer, contextResources);
    if (!authResult.authorizationResult.allowBasicAccess()) {
      final AuthorizationResult authorizationResult = authResult.authorizationResult;
      final String detailedMessage = forbiddenMessage(queryPlus.authResult(), authorizationResult);
      // Log the full detail for operators; the client gets it only if the error-response strategy allows it.
      log.info("Query[%s] forbidden due to reason[%s]", sqlQueryId(), detailedMessage);
      throw new ForbiddenException(
          sanitizeForbiddenMessage(
              sqlToolbox.errorResponseTransformStrategy,
              detailedMessage,
              authorizationResult.getErrorMessage()
          )
      );
    }
  }

  /**
   * Names the denied resource in the error, along with who was denied and by which authorizer, so an admin can grant
   * the permission without a round trip. Every resource checked here comes from the query itself (tables, input source
   * types, context keys), and the identity is the caller's own. The authorizer name is a config label, not a secret.
   * Returns the authorizer's own message when the denied resource was not recorded.
   */
  @VisibleForTesting
  static String forbiddenMessage(
      AuthenticationResult authenticationResult,
      AuthorizationResult authorizationResult
  )
  {
    final String errorMessage = authorizationResult.getErrorMessage();
    return authorizationResult.getDeniedResourceAction().map(
        resourceAction -> StringUtils.format(
            "%s: user[%s] has no %s permission on resource type[%s] name[%s] in authorizer[%s]. "
            + "Ask your administrator to grant this permission to you or your roles.",
            errorMessage,
            authenticationResult.getIdentity(),
            resourceAction.getAction(),
            resourceAction.getResource().getType(),
            resourceAction.getResource().getName(),
            authenticationResult.getAuthorizerName()
        )
    ).orElse(errorMessage);
  }

  /**
   * Returns the message the client may see for a forbidden SQL query. This is applied here, where the message is
   * built, because the forbidden error leaves through paths that do not transform it ({@link ForbiddenException} is
   * rethrown by the SQL result pusher and mapped as-is by Avatica).
   * <p>
   * Tries {@code detailedMessage} first, then the authorizer's own {@code authorizerMessage}, then the bare
   * {@link Access#DEFAULT_ERROR_MESSAGE}.
   */
  @VisibleForTesting
  static String sanitizeForbiddenMessage(
      ErrorResponseTransformStrategy strategy,
      String detailedMessage,
      String authorizerMessage
  )
  {
    final String detailed = allowedMessage(strategy, detailedMessage);
    if (detailed != null) {
      return detailed;
    }
    final String authorizer = allowedMessage(strategy, authorizerMessage);
    return authorizer != null ? authorizer : Access.DEFAULT_ERROR_MESSAGE;
  }

  /**
   * Returns the message as the strategy would show it to the client, or null if the strategy hides it.
   * <p>
   * Every strategy is asked through {@link ErrorResponseTransformStrategy#maybeTransform} first, which is all that
   * {@link org.apache.druid.common.exception.PersonaBasedErrorTransformStrategy} implements; a forbidden error is a
   * USER-persona error, which that strategy shows. Strategies may throw {@link UnsupportedOperationException} from
   * {@link ErrorResponseTransformStrategy#getErrorMessageTransformFunction()} when they only transform
   * {@link org.apache.druid.error.DruidException}s, so that is treated as "no message transform".
   */
  @Nullable
  private static String allowedMessage(ErrorResponseTransformStrategy strategy, String message)
  {
    if (strategy.maybeTransform(Forbidden.exception("%s", message), Optional.empty()).isPresent()) {
      return null;
    }
    final Function<String, String> transform;
    try {
      transform = strategy.getErrorMessageTransformFunction();
    }
    catch (UnsupportedOperationException e) {
      return message;
    }
    return transform.apply(message);
  }

  /**
   * Returns an authorizer that can provide authorization result given a set of required resource actions and authentication result.
   */
  protected Function<Set<ResourceAction>, AuthorizationResult> authorizer()
  {
    return resourceActions ->
      AuthorizationUtils.authorizeAllResourceActions(
          queryPlus.authResult(),
          resourceActions,
          sqlToolbox.plannerFactory.getAuthorizerMapper()
    );
  }

  /**
   * Return the datasource and table resources for this
   * statement.
   */
  public Set<ResourceAction> resources()
  {
    return Objects.requireNonNull(authResult.sqlResourceActions);
  }

  public Set<ResourceAction> allResources()
  {
    return Objects.requireNonNull(authResult.allResourceActions);
  }

  public SqlQueryPlus query()
  {
    return queryPlus;
  }

  public SqlExecutionReporter reporter()
  {
    return reporter;
  }

  /**
   * Releases resources and emits logs and metrics as defined the
   * associated reporter.
   */
  @Override
  public void close()
  {
    try {
      closeQuietly();
    }
    catch (Exception e) {
      reporter.failed(e);
    }
    reporter.emit();
  }

  /**
   * Closes the statement without reporting metrics.
   */
  public void closeQuietly()
  {
  }

  /**
   * Convenience method to close the statement and report an error
   * associated with the statement. Same as calling:{@code
   * stmt.reporter().failed(e);
   * stmt.close();
   * }
   */
  public void closeWithError(Throwable e)
  {
    reporter.failed(e);
    close();
  }
}
