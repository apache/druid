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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.msq.dart.controller.DartControllerRegistry;
import org.apache.druid.msq.dart.controller.QueryInfoAndReport;
import org.apache.druid.msq.dart.controller.http.DartQueryInfo;
import org.apache.druid.server.system.table.query.RunningQueryProvider;

import java.util.ArrayList;
import java.util.List;

/**
 * Contributes node-local Dart controller executions to the native {@code sys.queries} table.
 */
public class DartRunningQueryProvider implements RunningQueryProvider
{
  private static final String SERVER_TYPE = "broker";

  private final DartControllerRegistry controllerRegistry;
  private final ObjectMapper jsonMapper;

  @Inject
  public DartRunningQueryProvider(
      final DartControllerRegistry controllerRegistry,
      @Json final ObjectMapper jsonMapper
  )
  {
    this.controllerRegistry = controllerRegistry;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public String getEngine()
  {
    return DartSqlEngine.NAME;
  }

  @Override
  public Iterable<Query> getQueries()
  {
    final List<QueryInfoAndReport> queryDetails = controllerRegistry.getAllQueryDetails(true);
    final List<Query> queryInfo = new ArrayList<>(queryDetails.size());
    for (final QueryInfoAndReport queryDetail : queryDetails) {
      final DartQueryInfo dartQueryInfo = queryDetail.getQueryInfo();
      queryInfo.add(
          new Query(
              dartQueryInfo.executionId(),
              dartQueryInfo.state(),
              () -> jsonMapper.convertValue(dartQueryInfo, JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT),
              dartQueryInfo.getSqlQueryId(),
              true,
              dartQueryInfo.getControllerHost(),
              SERVER_TYPE
          )
      );
    }
    return queryInfo;
  }

}
