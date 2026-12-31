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

import com.google.inject.Inject;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.server.system.table.query.RunningQueryProvider;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Contributes the queries that this server is running on the native query engine, from its {@link RunningQueryRegistry}.
 * On a Broker these are the queries it received from users, and the scans of system tables it received from other
 * Brokers.
 * On other servers they are the queries they received from Brokers.
 */
public class NativeRunningQueryProvider implements RunningQueryProvider
{
  private static final String NATIVE_ENGINE = "native";
  private static final String RUNNING_STATE = "RUNNING";

  private final RunningQueryRegistry runningQueryRegistry;
  private final DruidNode selfNode;
  private final Set<NodeRole> selfNodeRoles;

  @Inject
  public NativeRunningQueryProvider(
      final RunningQueryRegistry runningQueryRegistry,
      @Self final DruidNode selfNode,
      @Self final Set<NodeRole> selfNodeRoles
  )
  {
    this.runningQueryRegistry = runningQueryRegistry;
    this.selfNode = selfNode;
    this.selfNodeRoles = selfNodeRoles;
  }

  @Override
  public String getEngine()
  {
    return NATIVE_ENGINE;
  }

  @Override
  public Iterable<Query> getQueries()
  {
    final boolean isBroker = selfNodeRoles.contains(NodeRole.BROKER);
    final String server = selfNode.getHostAndPortToUse();
    final String serverType = selfNodeRoles.stream()
                                           .map(NodeRole::getJsonName)
                                           .sorted()
                                           .collect(Collectors.joining(","));

    final List<Query> queryInfo = new ArrayList<>();
    for (final RunningQueryRegistry.Entry entry : runningQueryRegistry.getAll()) {
      queryInfo.add(
          new Query(
              entry.getQueryId(),
              RUNNING_STATE,
              () -> makeInfo(entry),
              entry.getSqlQueryId() == null ? entry.getQueryId() : entry.getSqlQueryId(),
              isBroker && !isSystemTableNodeQuery(entry),
              server,
              serverType
          )
      );
    }
    return queryInfo;
  }

  /**
   * Whether this is a scan that a Broker sent to gather the rows of a system table.
   * Only SQL queries send such scans, which carry the SQL query ID of the query.
   * The SQL query itself has the {@code CLUSTER} scope, and a user's native query on a system table has no SQL query ID.
   */
  private static boolean isSystemTableNodeQuery(final RunningQueryRegistry.Entry entry)
  {
    return entry.getNativeQuery() != null
           && entry.getNativeQuery().getDataSource() instanceof SystemTableDataSource systemTable
           && systemTable.getScope() == SystemTableDataSource.Scope.LOCAL
           && entry.getSqlQueryId() != null;
  }

  /**
   * Returns the same fields as the SQL layer's {@code NativeQueryInfo}, which the Broker's SQL interpreter shows in
   * the {@code info} column.
   */
  private static Map<String, Object> makeInfo(final RunningQueryRegistry.Entry entry)
  {
    final Map<String, Object> info = new LinkedHashMap<>();
    info.put("engine", NATIVE_ENGINE);
    info.put("state", RUNNING_STATE);
    info.put("queryId", entry.getQueryId());
    putIfNotNull(info, "sqlQueryId", entry.getSqlQueryId());
    info.put("queryType", entry.getQueryType());
    info.put("datasources", entry.getDatasources());
    putIfNotNull(info, "identity", entry.getIdentity());
    putIfNotNull(info, "authenticator", entry.getAuthenticator());
    info.put("startTime", entry.getStartTime().toString());
    return info;
  }

  private static void putIfNotNull(final Map<String, Object> info, final String key, @Nullable final String value)
  {
    if (value != null) {
      info.put(key, value);
    }
  }
}
