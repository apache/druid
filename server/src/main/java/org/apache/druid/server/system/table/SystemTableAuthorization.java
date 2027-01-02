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


package org.apache.druid.server.system.table;

import org.apache.druid.error.DruidException;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Authorization checks shared by native system tables.
 */
public final class SystemTableAuthorization
{
  private static final String VIEW_SERVERS_DENIED_MESSAGE = "Insufficient permission to view servers";

  /**
   * Row authorizer for tables whose rows are all visible to users with {@code STATE READ}, and to no one else.
   */
  public static final SystemTableRowAuthorizer STATE_READ_ROW_AUTHORIZER =
      stateReadRowAuthorizer(VIEW_SERVERS_DENIED_MESSAGE);

  private SystemTableAuthorization()
  {
  }

  /**
   * As {@link #STATE_READ_ROW_AUTHORIZER}, but a denied caller gets the given message, which names what the table
   * shows.
   */
  public static SystemTableRowAuthorizer stateReadRowAuthorizer(final String deniedMessage)
  {
    return (authenticationResult, authorizerMapper) -> {
      authorizeStateRead(authenticationResult, authorizerMapper, deniedMessage);
      return SystemTableAccess.ALL_ROWS;
    };
  }

  /**
   * Row authorizer for tables whose rows belong to datasources, like SQL {@code sys.segments}. The caller may read the
   * rows whose datasource, read from column {@code dataSourceColumn}, it has {@code DATASOURCE READ} on.
   * A row without a datasource has no resource to authorize, so it is hidden unless every row is allowed.
   */
  public static SystemTableRowAuthorizer dataSourceReadRowAuthorizer(final int dataSourceColumn)
  {
    return (authenticationResult, authorizerMapper) -> {
      final Authorizer authorizer = authorizerMapper.getAuthorizer(authenticationResult.getAuthorizerName());
      if (authorizer == null) {
        throw DruidException.defensive("No authorizer found with name[%s]", authenticationResult.getAuthorizerName());
      }
      if (authorizer instanceof AllowAllAuthorizer) {
        return SystemTableAccess.ALL_ROWS;
      }
      // Rows of one datasource share a decision, so ask the authorizer once per datasource.
      final Map<String, Boolean> readableDataSources = new ConcurrentHashMap<>();
      return new SystemTableAccess(
          row -> {
            final String dataSource = (String) row[dataSourceColumn];
            return dataSource != null && readableDataSources.computeIfAbsent(
                dataSource,
                name -> authorizer.authorize(
                    authenticationResult,
                    new Resource(name, ResourceType.DATASOURCE),
                    Action.READ
                ).isAllowed()
            );
          }
      );
    };
  }

  /**
   * Requires {@code STATE READ}, the permission the SQL system schema requires to view servers.
   *
   * @throws ForbiddenException if the identity lacks the permission
   */
  public static void authorizeStateRead(
      final AuthenticationResult authenticationResult,
      final AuthorizerMapper authorizerMapper
  )
  {
    authorizeStateRead(authenticationResult, authorizerMapper, VIEW_SERVERS_DENIED_MESSAGE);
  }

  private static void authorizeStateRead(
      final AuthenticationResult authenticationResult,
      final AuthorizerMapper authorizerMapper,
      final String deniedMessage
  )
  {
    final AuthorizationResult authorizationResult = AuthorizationUtils.authorizeAllResourceActions(
        authenticationResult,
        Collections.singletonList(new ResourceAction(Resource.STATE_RESOURCE, Action.READ)),
        authorizerMapper
    );
    if (!authorizationResult.allowAccessWithNoRestriction()) {
      throw new ForbiddenException(deniedMessage + ": " + authorizationResult.getErrorMessage());
    }
  }
}
