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
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.lifecycle.Lifecycle;
import org.apache.druid.java.util.http.client.pool.ResourceContainer;
import org.apache.druid.java.util.http.client.pool.ResourcePool;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHandler;
import org.apache.druid.java.util.http.client.response.BytesFullResponseHolder;
import org.apache.druid.java.util.http.client.response.ClientResponse;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.java.util.http.client.response.SequenceInputStreamResponseHandler;
import org.joda.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests for {@link NettyHttpClient} exercising real socket I/O.
 */
public class NettyHttpClientTest
{
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("unchecked")
  public void testFailedWriteReturnsConnectionOnce(boolean responseStarted) throws Exception
  {
    final RuntimeException writeFailure = new RuntimeException("write failed");
    final AtomicReference<ChannelPromise> pendingWrite = new AtomicReference<>();
    final EmbeddedChannel channel = new EmbeddedChannel(new ChannelOutboundHandlerAdapter()
    {
      @Override
      public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
      {
        ReferenceCountUtil.release(msg);
        if (responseStarted) {
          pendingWrite.set(promise);
        } else {
          promise.setFailure(writeFailure);
        }
      }
    });
    final ResourcePool<String, ChannelFuture> pool = Mockito.mock(ResourcePool.class);
    final ResourceContainer<ChannelFuture> connection = Mockito.mock(ResourceContainer.class);
    Mockito.when(pool.take(Mockito.anyString())).thenReturn(connection);
    Mockito.when(connection.get()).thenReturn(channel.newSucceededFuture());
    final NettyHttpClient client = new NettyHttpClient(pool, null, "gzip");

    try {
      final var response = client.go(
          new Request(HttpMethod.GET, URI.create("http://localhost/").toURL()),
          new SequenceInputStreamResponseHandler()
      );
      if (responseStarted) {
        channel.writeInbound(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
        final var stream = response.get(1, TimeUnit.SECONDS);
        pendingWrite.get().setFailure(writeFailure);
        // The response future already returned the stream, so the reader must receive the error itself.
        final FutureTask<Integer> read = new FutureTask<>(() -> stream.read());
        Thread.ofVirtual().start(read);
        try {
          final ExecutionException failure = Assertions.assertThrows(
              ExecutionException.class,
              () -> read.get(1, TimeUnit.SECONDS)
          );
          Assertions.assertInstanceOf(IOException.class, failure.getCause());
          Assertions.assertSame(writeFailure, failure.getCause().getCause().getCause());
        }
        finally {
          read.cancel(true);
        }
      } else {
        final ExecutionException failure = Assertions.assertThrows(
            ExecutionException.class,
            () -> response.get(1, TimeUnit.SECONDS)
        );
        Assertions.assertSame(writeFailure, failure.getCause().getCause());
      }
      Assertions.assertFalse(channel.isOpen());
      Mockito.verify(connection).returnResource();
    }
    finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testOversizedResponseReturnsConnectionOnce() throws Exception
  {
    final EmbeddedChannel channel = new EmbeddedChannel();
    final ResourcePool<String, ChannelFuture> pool = Mockito.mock(ResourcePool.class);
    final ResourceContainer<ChannelFuture> connection = Mockito.mock(ResourceContainer.class);
    Mockito.when(pool.take(Mockito.anyString())).thenReturn(connection);
    Mockito.when(connection.get()).thenReturn(channel.newSucceededFuture());
    final NettyHttpClient client = new NettyHttpClient(pool, null, "gzip");

    try {
      final var response = client.go(
          new Request(HttpMethod.GET, URI.create("http://localhost/").toURL()),
          new BytesFullResponseHandler(1)
      );
      ReferenceCountUtil.release(channel.readOutbound());
      channel.writeInbound(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
      channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[]{1, 2})));

      final ExecutionException failure = Assertions.assertThrows(
          ExecutionException.class,
          () -> response.get(1, TimeUnit.SECONDS)
      );
      Assertions.assertInstanceOf(ISE.class, failure.getCause());
      Assertions.assertFalse(channel.isOpen());
      Mockito.verify(connection).returnResource();
    }
    finally {
      channel.finishAndReleaseAll();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("unchecked")
  public void testResponseDeadlineClosesStreamingResponse(boolean exceptionCallbackThrows) throws Exception
  {
    final EmbeddedChannel channel = new EmbeddedChannel();
    final ResourcePool<String, ChannelFuture> pool = Mockito.mock(ResourcePool.class);
    final ResourceContainer<ChannelFuture> connection = Mockito.mock(ResourceContainer.class);
    Mockito.when(pool.take(Mockito.anyString())).thenReturn(connection);
    Mockito.when(connection.get()).thenReturn(channel.newSucceededFuture());
    final NettyHttpClient client = new NettyHttpClient(pool, null, "gzip");
    final Request request = new Request(HttpMethod.GET, URI.create("http://localhost/").toURL())
        .setResponseTimeout(Duration.standardSeconds(5));
    final Duration idleTimeout = Duration.standardSeconds(10);
    channel.freezeTime();

    try {
      final var first = client.go(request, new BytesFullResponseHandler(), idleTimeout);
      ReferenceCountUtil.release(channel.readOutbound());
      channel.advanceTimeBy(3, TimeUnit.SECONDS);
      channel.writeInbound(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
      channel.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT);
      Assertions.assertEquals(HttpResponseStatus.OK, first.get(1, TimeUnit.SECONDS).getStatus());

      final var second = client.go(
          request.copy(),
          new BytesFullResponseHandler()
          {
            @Override
            public void exceptionCaught(ClientResponse<BytesFullResponseHolder> response, Throwable error)
            {
              if (exceptionCallbackThrows) {
                throw new IllegalStateException("Test response handler failure");
              }
            }
          },
          idleTimeout
      );
      ReferenceCountUtil.release(channel.readOutbound());
      channel.writeInbound(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK));
      channel.advanceTimeBy(4, TimeUnit.SECONDS);
      channel.runScheduledPendingTasks();
      Assertions.assertFalse(second.isDone(), "the completed request's deadline must not close a reused connection");
      channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[]{1})));
      channel.advanceTimeBy(1, TimeUnit.SECONDS);
      channel.runScheduledPendingTasks();

      final ExecutionException failure = Assertions.assertThrows(
          ExecutionException.class,
          () -> second.get(1, TimeUnit.SECONDS)
      );
      Assertions.assertInstanceOf(TimeoutException.class, failure.getCause());
      Assertions.assertFalse(channel.isOpen());
      Mockito.verify(connection, Mockito.times(2)).returnResource();
    }
    finally {
      channel.finishAndReleaseAll();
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
