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

package org.apache.druid.testing.embedded.query;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.zip.GZIPInputStream;

/**
 * A segment scan through the broker is one gzip layer. The router must forward
 * that body unchanged. If the router compresses an already-gzipped broker body
 * under a single {@code Content-Encoding: gzip}, clients that honor that header
 * once (browsers, {@code java.net.http.HttpClient}) see truncated JSON.
 *
 * <p>A broker-only literal such as {@code SELECT 1} stays one layer even when
 * the router double-gzips scans, so this test queries ingested rows.
 *
 * <p>Related: apache/druid#19956 copies {@code X-Druid-Response-Context} as a
 * raw string so Jetty does not drop {@code Content-Encoding} while parsing that
 * header. This test asserts the observable contract rather than the servlet
 * header map. Do not use the Netty test client: it auto-decompresses one layer
 * and hides nested gzip.
 */
public class RouterJettyGzipEmbeddedTest extends QueryTestBase
{
  private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
  private static final int EXPECTED_ARRAY_ROWS = 11;
  private static final int EXPECTED_COLUMNS = 3;
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final TypeReference<List<List<Object>>> ARRAY_ROWS = new TypeReference<>() {};
  private static final String TRUNCATED =
      "Query results were truncated midstream. This may indicate a server-side error or a client-side issue. "
      + "Try re-running your query using a lower limit.";

  private String dataSourceName;

  @Override
  protected void beforeAll()
  {
    dataSourceName = ingestBasicData();
  }

  @Test
  @Timeout(60)
  public void routerForwardsBrokerGzipOnce() throws Exception
  {
    final String query = StringUtils.format(
        "{\"query\":\"SELECT * FROM \\\"%s\\\"\",\"resultFormat\":\"array\",\"header\":true}",
        dataSourceName
    );
    try (HttpClient client = HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build()) {
      final HttpResponse<byte[]> brokerResponse = post(client, brokerEndpoint, query);
      final HttpResponse<byte[]> routerResponse = post(client, routerEndpoint, query);
      final int brokerLayers = gzipLayers(brokerResponse.body());
      final int routerLayers = gzipLayers(routerResponse.body());
      Assertions.assertEquals(200, brokerResponse.statusCode(), preview(brokerResponse.body()));
      Assertions.assertEquals(200, routerResponse.statusCode(), preview(routerResponse.body()));
      Assertions.assertEquals("gzip", encoding(brokerResponse), describe("broker", brokerResponse, brokerLayers));
      Assertions.assertEquals("gzip", encoding(routerResponse), describe("router", routerResponse, routerLayers));
      Assertions.assertEquals(1, brokerLayers, describe("broker", brokerResponse, brokerLayers));
      Assertions.assertEquals(
          1,
          routerLayers,
          describe("router", routerResponse, routerLayers)
          + " brokerLayers=" + brokerLayers
          + " brokerBytes=" + brokerResponse.body().length
          + ". " + TRUNCATED
      );
      final List<List<Object>> brokerRows = parseArrayRows(gunzipOnce(brokerResponse.body()));
      final List<List<Object>> routerRows = parseArrayRows(gunzipOnce(routerResponse.body()));
      Assertions.assertEquals(EXPECTED_ARRAY_ROWS, brokerRows.size(), preview(brokerResponse.body()));
      Assertions.assertEquals(EXPECTED_ARRAY_ROWS, routerRows.size(), preview(routerResponse.body()));
      Assertions.assertEquals(EXPECTED_COLUMNS, brokerRows.get(0).size());
      Assertions.assertEquals(brokerRows, routerRows);
    }
  }

  private static HttpResponse<byte[]> post(HttpClient client, String sqlEndpoint, String query) throws Exception
  {
    HttpRequest request = HttpRequest.newBuilder(URI.create(sqlEndpoint))
                                     .timeout(REQUEST_TIMEOUT)
                                     .header("Accept-Encoding", "gzip")
                                     .header("Content-Type", "application/json")
                                     .POST(HttpRequest.BodyPublishers.ofString(query))
                                     .build();
    return client.send(request, HttpResponse.BodyHandlers.ofByteArray());
  }

  private static List<List<Object>> parseArrayRows(byte[] json) throws Exception
  {
    return MAPPER.readValue(json, ARRAY_ROWS);
  }

  private static String encoding(HttpResponse<byte[]> response)
  {
    return response.headers().firstValue("content-encoding").orElse("identity");
  }

  private static String describe(String who, HttpResponse<byte[]> response, int layers) throws Exception
  {
    return StringUtils.format(
        "%s content-encoding=%s gzipLayers=%d bytes=%d afterOneInflate=%s",
        who,
        response.headers().firstValue("content-encoding").orElse("identity"),
        layers,
        response.body().length,
        preview(response.body())
    );
  }

  private static String preview(byte[] body) throws Exception
  {
    byte[] current = body;
    while (isGzip(current)) {
      current = gunzip(current);
    }
    return new String(current, 0, Math.min(current.length, 80), StandardCharsets.UTF_8);
  }

  private static byte[] gunzipOnce(byte[] body) throws Exception
  {
    return isGzip(body) ? gunzip(body) : body;
  }

  private static int gzipLayers(byte[] body) throws Exception
  {
    int layers = 0;
    byte[] current = body;
    while (isGzip(current)) {
      layers++;
      current = gunzip(current);
    }
    return layers;
  }

  private static boolean isGzip(byte[] body)
  {
    return body.length >= 2 && (body[0] & 0xff) == 0x1f && (body[1] & 0xff) == 0x8b;
  }

  private static byte[] gunzip(byte[] gzipped) throws Exception
  {
    try (
        GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(gzipped));
        ByteArrayOutputStream out = new ByteArrayOutputStream()
    ) {
      in.transferTo(out);
      return out.toByteArray();
    }
  }
}
