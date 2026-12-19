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

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Descriptor for the native {@code sys.query_context_parameters} table, which lists the query context parameters that
 * users can set.
 */
public class QueryContextParametersTableDescriptor implements SystemTableDescriptor
{
  public static final String TABLE_NAME = "query_context_parameters";

  public static final SystemTableColumn COL_NAME = new SystemTableColumn("name", ColumnType.STRING, 0);
  public static final SystemTableColumn COL_TYPE = new SystemTableColumn("type", ColumnType.STRING, 1);
  public static final SystemTableColumn COL_VALUE_RANGE = new SystemTableColumn("value_range", ColumnType.STRING, 2);
  public static final SystemTableColumn COL_DEFAULT_VALUE = new SystemTableColumn("default_value", ColumnType.STRING, 3);
  public static final SystemTableColumn COL_EFFECTIVE_VALUE = new SystemTableColumn("effective_value", ColumnType.STRING, 4);
  public static final SystemTableColumn COL_EFFECTIVE_SOURCE = new SystemTableColumn("effective_source", ColumnType.STRING, 5);
  public static final SystemTableColumn COL_DEFAULT_DESCRIPTION = new SystemTableColumn("default_description", ColumnType.STRING, 6);
  public static final SystemTableColumn COL_DESCRIPTION = new SystemTableColumn("description", ColumnType.STRING, 7);
  public static final SystemTableColumn COL_VISIBILITY = new SystemTableColumn("visibility", ColumnType.STRING, 8);
  public static final SystemTableColumn COL_QUERY_LANGUAGES = new SystemTableColumn("query_languages", ColumnType.STRING_ARRAY, 9);
  public static final SystemTableColumn COL_ENGINES = new SystemTableColumn("engines", ColumnType.STRING_ARRAY, 10);
  public static final SystemTableColumn COL_NATIVE_QUERY_TYPES = new SystemTableColumn("native_query_types", ColumnType.STRING_ARRAY, 11);
  public static final SystemTableColumn COL_STATEMENT_TYPES = new SystemTableColumn("statement_types", ColumnType.STRING_ARRAY, 12);
  public static final SystemTableColumn COL_SINCE = new SystemTableColumn("since", ColumnType.STRING, 13);
  public static final SystemTableColumn COL_IS_NULLABLE = new SystemTableColumn("is_nullable", ColumnType.LONG, 14);
  public static final SystemTableColumn COL_DEPRECATION = new SystemTableColumn("deprecation", ColumnType.STRING, 15);

  public static final RowSignature ROW_SIGNATURE = SystemTableColumn.toRowSignature(
      COL_NAME,
      COL_TYPE,
      COL_VALUE_RANGE,
      COL_DEFAULT_VALUE,
      COL_EFFECTIVE_VALUE,
      COL_EFFECTIVE_SOURCE,
      COL_DEFAULT_DESCRIPTION,
      COL_DESCRIPTION,
      COL_VISIBILITY,
      COL_QUERY_LANGUAGES,
      COL_ENGINES,
      COL_NATIVE_QUERY_TYPES,
      COL_STATEMENT_TYPES,
      COL_SINCE,
      COL_IS_NULLABLE,
      COL_DEPRECATION
  );

  /**
   * Where the effective default of a parameter comes from, in increasing precedence.
   */
  public enum EffectiveSource
  {
    /**
     * The default declared with the parameter.
     */
    BUILT_IN,
    /**
     * The runtime property that is the default of the parameter, as set on this Broker.
     */
    RUNTIME_PROPERTY,
    /**
     * A {@code druid.query.default.context.<name>} runtime property.
     */
    DEFAULT_CONTEXT_PROPERTY,
    /**
     * The {@code queryContext} of the Broker dynamic configuration.
     */
    BROKER_DYNAMIC_CONFIG,
    /**
     * The user may not read the Broker configuration, so the effective default is not shown.
     */
    UNAUTHORIZED
  }

  private static final Set<NodeRole> NODE_ROLES = Set.of(NodeRole.BROKER);
  private static final Resource CONFIG_RESOURCE = new Resource("CONFIG", ResourceType.CONFIG);
  /**
   * Hides the effective default of every parameter the same way, so that a user who may not read the Broker
   * configuration can't tell which parameters the operator has configured.
   */
  private static final SystemTableAccess HIDE_EFFECTIVE_DEFAULTS = new SystemTableAccess(
      null,
      hiddenEffectiveDefaults()
  );
  /**
   * Every user who may read the table may read its rows, which come from the parameters declared in the code.
   * The effective defaults come from the Broker configuration, so they're shown only to users who may read it through
   * the API.
   */
  private static final SystemTableRowAuthorizer ROW_AUTHORIZER = (authenticationResult, authorizerMapper) ->
      canReadConfig(authenticationResult, authorizerMapper)
      ? SystemTableAccess.ALL_ROWS
      : HIDE_EFFECTIVE_DEFAULTS;

  @Override
  public String getTableName()
  {
    return TABLE_NAME;
  }

  @Override
  public Set<NodeRole> getNodeRoles()
  {
    return NODE_ROLES;
  }

  /**
   * The effective defaults are those of the Broker that receives the query.
   */
  @Override
  public boolean isLocalOnly()
  {
    return true;
  }

  @Override
  public RowSignature getRowSignature()
  {
    return ROW_SIGNATURE;
  }

  @Override
  public SystemTableRowAuthorizer getRowAuthorizer()
  {
    return ROW_AUTHORIZER;
  }

  private static Map<String, Object> hiddenEffectiveDefaults()
  {
    // A map that allows the null replacement of effective_value, which Map.of doesn't.
    final Map<String, Object> maskedValues = new LinkedHashMap<>();
    maskedValues.put(COL_EFFECTIVE_VALUE.name, null);
    maskedValues.put(COL_EFFECTIVE_SOURCE.name, EffectiveSource.UNAUTHORIZED.name());
    return maskedValues;
  }

  private static boolean canReadConfig(
      final AuthenticationResult authenticationResult,
      final AuthorizerMapper authorizerMapper
  )
  {
    return AuthorizationUtils.authorizeAllResourceActions(
        authenticationResult,
        List.of(new ResourceAction(CONFIG_RESOURCE, Action.READ)),
        authorizerMapper
    ).allowAccessWithNoRestriction();
  }
}
