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

package org.apache.druid.data.input.impl;

import com.google.common.collect.ImmutableMap;
import com.google.common.net.HttpHeaders;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.apache.commons.io.IOUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.context.RequestHeaderContextConfig;
import org.apache.druid.query.context.RequestHeaders;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class HttpEntityTest
{
  private URI uri;
  private URL url;
  private URLConnection urlConnection;
  private InputStream inputStreamMock;

  @BeforeEach
  public void setup() throws IOException
  {
    uri = Mockito.mock(URI.class);
    url = Mockito.mock(URL.class);
    urlConnection = Mockito.mock(URLConnection.class);
    inputStreamMock = Mockito.mock(InputStream.class);
    Mockito.when(uri.toURL()).thenReturn(url);
    Mockito.when(url.openConnection()).thenReturn(urlConnection);
    Mockito.when(urlConnection.getInputStream()).thenReturn(inputStreamMock);
    Mockito.when(inputStreamMock.skip(ArgumentMatchers.anyLong())).then(AdditionalAnswers.returnsFirstArg());
  }

  @Test
  public void testOperationHeadersAndExplicitOverrides() throws Exception
  {
    final List<String> received = new ArrayList<>();
    final List<List<String>> ranges = new ArrayList<>();
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      received.add(exchange.getRequestHeaders().getFirst("X-Druid-Trace-Id"));
      ranges.add(List.copyOf(exchange.getRequestHeaders().get(HttpHeaders.RANGE)));
      exchange.getResponseHeaders().set(HttpHeaders.CONTENT_RANGE, "bytes 5-5/6");
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
    });
    server.start();
    try {
      final URI endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
      try (RequestHeaders.Scope ignored = RequestHeaders.open(
          new RequestHeaderContextConfig(Map.of("rAnGe", "originalRange", "X-Druid-Trace-Id", "traceId")),
          Map.of("originalRange", "bytes=0-2", "traceId", "task-trace")
      )) {
        HttpEntity.openInputStream(endpoint, null, null, 5, null).close();
        HttpEntity.openInputStream(endpoint, null, null, 0, Map.of("x-druid-trace-id", "explicit")).close();
      }
      HttpEntity.openInputStream(endpoint, null, null, 0, Map.of()).close();
      Assertions.assertEquals("task-trace", received.get(0));
      Assertions.assertEquals("explicit", received.get(1));
      Assertions.assertNull(received.get(2));
      Assertions.assertEquals(List.of(List.of("bytes=5-"), List.of("bytes=0-"), List.of("bytes=0-")), ranges);
      Assertions.assertTrue(RequestHeaders.current().isEmpty());
    }
    finally {
      server.stop(0);
    }
  }

  @Test
  public void testOpenInputStream() throws IOException, URISyntaxException
  {
    HttpServer server = null;
    InputStream inputStream = null;
    InputStream inputStreamPartial = null;
    ServerSocket serverSocket = null;
    try {
      serverSocket = new ServerSocket(0);
      int port = serverSocket.getLocalPort();
      // closing port so that the httpserver can use. Can cause race conditions.
      serverSocket.close();
      server = HttpServer.create(new InetSocketAddress("localhost", port), 0);
      server.createContext(
          "/test",
          (httpExchange) -> {
            String payload = "12345678910";
            byte[] outputBytes = payload.getBytes(StandardCharsets.UTF_8);
            httpExchange.sendResponseHeaders(200, outputBytes.length);
            OutputStream os = httpExchange.getResponseBody();
            httpExchange.getResponseHeaders().set(HttpHeaders.CONTENT_TYPE, "application/octet-stream");
            httpExchange.getResponseHeaders().set(HttpHeaders.CONTENT_LENGTH, String.valueOf(outputBytes.length));
            httpExchange.getResponseHeaders().set(HttpHeaders.CONTENT_RANGE, "bytes 0");
            os.write(outputBytes);
            os.close();
          }
      );
      server.start();

      URI url = new URI("http://" + server.getAddress().getHostName() + ":" + server.getAddress().getPort() + "/test");
      inputStream = HttpEntity.openInputStream(url, "", null, 0, Collections.emptyMap());
      inputStreamPartial = HttpEntity.openInputStream(url, "", null, 5, Collections.emptyMap());
      inputStream.skip(5);
      Assertions.assertTrue(IOUtils.contentEquals(inputStream, inputStreamPartial));
    }
    finally {
      IOUtils.closeQuietly(inputStream);
      IOUtils.closeQuietly(inputStreamPartial);
      if (server != null) {
        server.stop(0);
      }
      if (serverSocket != null) {
        serverSocket.close();
      }
    }
  }

  @Test
  public void testRequestHeaders() throws IOException, URISyntaxException
  {
    HttpServer server = null;
    InputStream inputStream = null;
    InputStream inputStreamPartial = null;
    ServerSocket serverSocket = null;
    Map<String, String> requestHeaders = ImmutableMap.of("r-Cookie", "test", "Content-Type", "application/json");
    try {
      serverSocket = new ServerSocket(0);
      int port = serverSocket.getLocalPort();
      // closing port so that the httpserver can use. Can cause race conditions.
      serverSocket.close();
      server = HttpServer.create(new InetSocketAddress("localhost", port), 0);
      server.createContext(
          "/test",
          (httpExchange) -> {
            Headers headers = httpExchange.getRequestHeaders();
            for (Map.Entry<String, String> entry : requestHeaders.entrySet()) {
              Assertions.assertTrue(headers.containsKey(entry.getKey()));
              Assertions.assertEquals(headers.get(entry.getKey()).get(0), entry.getValue());
            }
            String payload = "12345678910";
            byte[] outputBytes = payload.getBytes(StandardCharsets.UTF_8);
            httpExchange.sendResponseHeaders(200, outputBytes.length);
            OutputStream os = httpExchange.getResponseBody();
            httpExchange.getResponseHeaders().set(HttpHeaders.CONTENT_TYPE, "application/octet-stream");
            httpExchange.getResponseHeaders().set(HttpHeaders.CONTENT_LENGTH, String.valueOf(outputBytes.length));
            httpExchange.getResponseHeaders().set(HttpHeaders.CONTENT_RANGE, "bytes 0");
            os.write(outputBytes);
            os.close();
          }
      );
      server.start();

      URI url = new URI("http://" + server.getAddress().getHostName() + ":" + server.getAddress().getPort() + "/test");
      inputStream = HttpEntity.openInputStream(url, "", null, 0, requestHeaders);
      inputStreamPartial = HttpEntity.openInputStream(url, "", null, 5, requestHeaders);
      inputStream.skip(5);
      Assertions.assertTrue(IOUtils.contentEquals(inputStream, inputStreamPartial));
    }
    finally {
      IOUtils.closeQuietly(inputStream);
      IOUtils.closeQuietly(inputStreamPartial);
      if (server != null) {
        server.stop(0);
      }
      if (serverSocket != null) {
        serverSocket.close();
      }
    }
  }

  @Test
  public void testWithServerSupportingRanges() throws IOException
  {
    long offset = 15;
    String contentRange = StringUtils.format("bytes %d-%d/%d", offset, 1000, 1000);
    Mockito.when(urlConnection.getHeaderField(HttpHeaders.CONTENT_RANGE)).thenReturn(contentRange);
    HttpEntity.openInputStream(uri, "", null, offset, Collections.emptyMap());
    Mockito.verify(inputStreamMock, Mockito.times(0)).skip(offset);
  }

  @Test
  public void testWithServerNotSupportingRanges() throws IOException
  {
    long offset = 15;
    Mockito.when(urlConnection.getHeaderField(HttpHeaders.CONTENT_RANGE)).thenReturn(null);
    HttpEntity.openInputStream(uri, "", null, offset, Collections.emptyMap());
    Mockito.verify(inputStreamMock, Mockito.times(1)).skip(offset);
  }

  @Test
  public void testWithServerNotSupportingBytesRanges() throws IOException
  {
    long offset = 15;
    Mockito.when(urlConnection.getHeaderField(HttpHeaders.CONTENT_RANGE)).thenReturn("token 2-12/12");
    HttpEntity.openInputStream(uri, "", null, offset, Collections.emptyMap());
    Mockito.verify(inputStreamMock, Mockito.times(1)).skip(offset);
  }
}
