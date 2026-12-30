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
import com.google.common.util.concurrent.ListenableFuture;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.common.guava.FutureUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.rpc.RequestBuilder;
import org.apache.druid.rpc.ServiceClient;
import org.apache.druid.sql.http.GetQueriesResponse;
import org.apache.druid.sql.http.GetQueryReportResponse;
import org.apache.http.client.utils.URIBuilder;

import java.net.URISyntaxException;

/**
 * Production implementation of {@link DartSqlClient}.
 */
public class DartSqlClientImpl implements DartSqlClient
{
  private final ServiceClient client;
  private final ObjectMapper jsonMapper;

  public DartSqlClientImpl(final ServiceClient client, final ObjectMapper jsonMapper)
  {
    this.client = client;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public ListenableFuture<GetQueriesResponse> getQueries(final boolean selfOnly, final boolean includeComplete)
  {
    try {
      URIBuilder builder = new URIBuilder("/queries");
      // Ask for the Dart engine only, so that a peer running an older version does not have to deserialize the query
      // info of engines it does not know about.
      builder.addParameter("engine", DartSqlEngine.NAME);
      if (selfOnly) {
        builder.addParameter("selfOnly", null);
      }
      if (includeComplete) {
        builder.addParameter("includeComplete", null);
      }

      return FutureUtils.transform(
          client.asyncRequest(
              new RequestBuilder(HttpMethod.GET, builder.toString()),
              new BytesFullResponseHandler()
          ),
          holder -> JacksonUtils.readValue(jsonMapper, holder.getContent(), GetQueriesResponse.class)
      );
    }
    catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public ListenableFuture<GetQueryReportResponse> getQueryReport(String sqlQueryId, boolean selfOnly)
  {
    try {
      URIBuilder builder = new URIBuilder(StringUtils.format("/queries/%s/reports", StringUtils.urlEncode(sqlQueryId)));
      // Ask for the Dart engine only, so that a peer running an older version does not have to deserialize the query
      // info of engines it does not know about.
      builder.addParameter("engine", DartSqlEngine.NAME);
      if (selfOnly) {
        builder.addParameter("selfOnly", null);
      }

      return FutureUtils.transform(
          client.asyncRequest(
              new RequestBuilder(HttpMethod.GET, builder.toString()),
              new BytesFullResponseHandler()
          ),
          holder -> JacksonUtils.readValue(jsonMapper, holder.getContent(), GetQueryReportResponse.class)
      );
    }
    catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }
}
