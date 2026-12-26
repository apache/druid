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

package org.apache.druid.java.util.http.client;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.sun.net.httpserver.HttpServer;
import io.netty.channel.ChannelException;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponse;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.lifecycle.Lifecycle;
import org.apache.druid.java.util.http.client.response.ClientResponse;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.query.context.RequestHeaderContextConfig;
import org.apache.druid.query.context.RequestHeaders;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Tests for {@link NettyHttpClient} exercising real socket I/O.
 */
public class NettyHttpClientTest
{
  @Test
  public void testOperationHeadersPreserveExplicitValuesAndDoNotMutateReusedRequests() throws Exception
  {
    final List<List<String>> received = Collections.synchronizedList(new ArrayList<>());
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      received.add(List.copyOf(exchange.getRequestHeaders().getOrDefault("X-Trace", List.of())));
      exchange.sendResponseHeaders(204, -1);
      exchange.close();
    });
    server.start();
    final Lifecycle lifecycle = new Lifecycle();
    try {
      final HttpClient client = HttpClientInit.createClient(HttpClientConfig.builder().build(), lifecycle);
      final Request request = new Request(HttpMethod.GET, URI.create("http://127.0.0.1:" + server.getAddress().getPort()).toURL());
      final RequestHeaderContextConfig config = new RequestHeaderContextConfig(Map.of("X-Trace", "traceId"));
      try (RequestHeaders.Scope ignored = RequestHeaders.open(config, Map.of("traceId", "operation"))) {
        client.go(request, StatusResponseHandler.getInstance()).get(10, TimeUnit.SECONDS);
        client.go(request.copy().setHeader("x-trace", "explicit"), StatusResponseHandler.getInstance()).get(10, TimeUnit.SECONDS);
      }
      client.go(request, StatusResponseHandler.getInstance()).get(10, TimeUnit.SECONDS);
      Assertions.assertEquals(List.of(List.of("operation"), List.of("explicit"), List.of()), received);
      Assertions.assertTrue(request.getHeaders().isEmpty());
    }
    finally {
      lifecycle.stop();
      server.stop(0);
    }
  }

  /**
   * A response handler whose {@link #handleResponse} throws, simulating a handler that rejects the response (for
   * example because of an unexpected status code or content type) before any content has been processed.
   */
  private static class ThrowingResponseHandler implements HttpResponseHandler<Object, Object>
  {
    private final RuntimeException toThrow;

    ThrowingResponseHandler(RuntimeException toThrow)
    {
      this.toThrow = toThrow;
    }

    @Override
    public ClientResponse<Object> handleResponse(HttpResponse response, TrafficCop trafficCop)
    {
      throw toThrow;
    }

    @Override
    public ClientResponse<Object> handleChunk(ClientResponse<Object> clientResponse, HttpContent chunk, long chunkNum)
    {
      return clientResponse;
    }

    @Override
    public ClientResponse<Object> done(ClientResponse<Object> clientResponse)
    {
      return ClientResponse.finished(clientResponse.getObj());
    }

    @Override
    public void exceptionCaught(ClientResponse<Object> clientResponse, Throwable e)
    {
      // Nothing to do.
    }
  }

  /**
   * Regression test: an exception thrown from {@link HttpResponseHandler#handleResponse} must fail the future
   * returned by {@link HttpClient#go}, not resolve it to {@code null}. Previously, {@link NettyHttpClient} would
   * call {@code retVal.set(null)} in its catch block before rethrowing, which meant the thrown exception was
   * discarded and callers observed a successful null result instead of a failure.
   */
  @Test
  public void testHandleResponseExceptionFailsFuture() throws Exception
  {
    final ExecutorService exec = Executors.newSingleThreadExecutor();
    final ServerSocket serverSocket = new ServerSocket(0);
    serveRawResponse(exec, serverSocket, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}");

    final Lifecycle lifecycle = new Lifecycle();
    try {
      final HttpClientConfig config = HttpClientConfig.builder().build();
      final HttpClient client = HttpClientInit.createClient(config, lifecycle);

      final RuntimeException expected = new RuntimeException("boom from handleResponse");
      final ListenableFuture<Object> future = client.go(
          new Request(
              HttpMethod.GET,
              URI.create(StringUtils.format("http://localhost:%d/", serverSocket.getLocalPort())).toURL()
          ),
          new ThrowingResponseHandler(expected)
      );

      final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
      Assertions.assertSame(expected, e.getCause(), "the exception thrown by handleResponse must not be lost");
    }
    finally {
      exec.shutdownNow();
      serverSocket.close();
      lifecycle.stop();
    }
  }

  /**
   * A response handler that (like DirectDruidClient) completes the future from {@link #handleResponse}, then
   * throws from {@link #handleChunk} on a later chunk, and records whatever {@link #exceptionCaught} is eventually
   * handed.
   */
  private static class ThrowingChunkHandler implements HttpResponseHandler<Object, Object>
  {
    private final RuntimeException toThrow;
    private final SettableFuture<Throwable> caught = SettableFuture.create();

    ThrowingChunkHandler(RuntimeException toThrow)
    {
      this.toThrow = toThrow;
    }

    @Override
    public ClientResponse<Object> handleResponse(HttpResponse response, TrafficCop trafficCop)
    {
      return ClientResponse.finished("initial");
    }

    @Override
    public ClientResponse<Object> handleChunk(ClientResponse<Object> clientResponse, HttpContent chunk, long chunkNum)
    {
      if (chunkNum >= 2) {
        throw toThrow;
      }
      return clientResponse;
    }

    @Override
    public ClientResponse<Object> done(ClientResponse<Object> clientResponse)
    {
      return ClientResponse.finished(clientResponse.getObj());
    }

    @Override
    public void exceptionCaught(ClientResponse<Object> clientResponse, Throwable e)
    {
      caught.set(e);
    }
  }

  /**
   * Regression test: when the future has already been completed by {@link HttpResponseHandler#handleResponse} (as
   * DirectDruidClient does for chunked responses), an exception thrown by {@link HttpResponseHandler#handleChunk}
   * on a later chunk must be delivered to {@link HttpResponseHandler#exceptionCaught} as itself. Previously the
   * catch block only closed the channel, so the handler instead saw the generic "Channel disconnected"
   * {@link io.netty.channel.ChannelException} raised by the resulting disconnect, and the real cause was lost.
   */
  @Test
  public void testHandleChunkExceptionReachesExceptionCaught() throws Exception
  {
    final ExecutorService exec = Executors.newSingleThreadExecutor();
    final ServerSocket serverSocket = new ServerSocket(0);
    serveRawResponse(
        exec,
        serverSocket,
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n6\r\n<html>\r\n0\r\n\r\n"
    );

    final Lifecycle lifecycle = new Lifecycle();
    try {
      final HttpClientConfig config = HttpClientConfig.builder().build();
      final HttpClient client = HttpClientInit.createClient(config, lifecycle);

      final RuntimeException expected = new RuntimeException("boom from handleChunk");
      final ThrowingChunkHandler handler = new ThrowingChunkHandler(expected);
      final ListenableFuture<Object> future = client.go(
          new Request(
              HttpMethod.GET,
              URI.create(StringUtils.format("http://localhost:%d/", serverSocket.getLocalPort())).toURL()
          ),
          handler
      );

      Assertions.assertEquals("initial", future.get(10, TimeUnit.SECONDS));
      Assertions.assertSame(
          expected,
          handler.caught.get(10, TimeUnit.SECONDS),
          "the exception thrown by handleChunk must reach exceptionCaught, not a generic channel-disconnected error"
      );
    }
    finally {
      exec.shutdownNow();
      serverSocket.close();
      lifecycle.stop();
    }
  }

  private static class StartRecordingHandler implements HttpResponseHandler<Object, Object>
  {
    private final SettableFuture<TrafficCop> started = SettableFuture.create();

    @Override
    public void requestStarted(TrafficCop trafficCop)
    {
      started.set(trafficCop);
    }

    @Override
    public ClientResponse<Object> handleResponse(HttpResponse response, TrafficCop trafficCop)
    {
      return ClientResponse.finished("initial");
    }

    @Override
    public ClientResponse<Object> handleChunk(ClientResponse<Object> clientResponse, HttpContent chunk, long chunkNum)
    {
      return clientResponse;
    }

    @Override
    public ClientResponse<Object> done(ClientResponse<Object> clientResponse)
    {
      return ClientResponse.finished(clientResponse.getObj());
    }

    @Override
    public void exceptionCaught(ClientResponse<Object> clientResponse, Throwable e)
    {
      // Nothing to do.
    }
  }

  @Test
  public void testAbortWhileWaitingForResponseFailsFuture() throws Exception
  {
    final ExecutorService exec = Executors.newSingleThreadExecutor();
    final ServerSocket serverSocket = new ServerSocket(0);
    final CountDownLatch release = new CountDownLatch(1);
    serveSilently(exec, serverSocket, release);

    final Lifecycle lifecycle = new Lifecycle();
    try {
      final HttpClientConfig config = HttpClientConfig.builder().build();
      final HttpClient client = HttpClientInit.createClient(config, lifecycle);

      final StartRecordingHandler handler = new StartRecordingHandler();
      final ListenableFuture<Object> future = client.go(
          new Request(
              HttpMethod.GET,
              URI.create(StringUtils.format("http://localhost:%d/", serverSocket.getLocalPort())).toURL()
          ),
          handler
      );

      final HttpResponseHandler.TrafficCop trafficCop = handler.started.get(10, TimeUnit.SECONDS);
      Assertions.assertFalse(future.isDone());

      trafficCop.abort();

      final ExecutionException e = Assertions.assertThrows(
          ExecutionException.class,
          () -> future.get(10, TimeUnit.SECONDS)
      );
      Assertions.assertInstanceOf(ChannelException.class, e.getCause());
    }
    finally {
      release.countDown();
      exec.shutdownNow();
      serverSocket.close();
      lifecycle.stop();
    }
  }

  /**
   * Accepts one connection on {@code serverSocket} and keeps it open without any answer until {@code release} opens.
   */
  private static void serveSilently(ExecutorService exec, ServerSocket serverSocket, CountDownLatch release)
  {
    exec.submit(
        () -> {
          try (Socket clientSocket = serverSocket.accept()) {
            release.await();
          }
          catch (Exception e) {
            // Suppress
          }
        }
    );
  }

  /**
   * Accepts connections on {@code serverSocket} until interrupted; for each, reads the request headers and writes
   * {@code rawResponse} verbatim.
   */
  private static void serveRawResponse(ExecutorService exec, ServerSocket serverSocket, String rawResponse)
  {
    exec.submit(
        new Runnable()
        {
          @Override
          public void run()
          {
            while (!Thread.currentThread().isInterrupted()) {
              try (
                  Socket clientSocket = serverSocket.accept();
                  BufferedReader in = new BufferedReader(
                      new InputStreamReader(clientSocket.getInputStream(), StandardCharsets.UTF_8)
                  );
                  OutputStream out = clientSocket.getOutputStream()
              ) {
                while (!in.readLine().isEmpty()) {
                  // skip lines
                }
                out.write(rawResponse.getBytes(StandardCharsets.UTF_8));
                out.flush();
              }
              catch (Exception e) {
                // Suppress
              }
            }
          }
        }
    );
  }
}
