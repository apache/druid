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

import com.google.common.base.Preconditions;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelException;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.util.ReferenceCountUtil;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.lifecycle.LifecycleStart;
import org.apache.druid.java.util.common.lifecycle.LifecycleStop;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.http.client.pool.ResourceContainer;
import org.apache.druid.java.util.http.client.pool.ResourcePool;
import org.apache.druid.java.util.http.client.response.ClientResponse;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.joda.time.Duration;

import java.net.URL;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Implementation of {@link HttpClient} built using Netty.
 */
public class NettyHttpClient extends AbstractHttpClient
{
  private static final Logger log = new Logger(NettyHttpClient.class);

  private static final String READ_TIMEOUT_HANDLER_NAME = "read-timeout";
  private static final String LAST_HANDLER_NAME = "last-handler";

  private final ResourcePool<String, ChannelFuture> pool;
  private final String acceptEncoding;
  private final java.time.Duration defaultReadTimeout;
  private long backPressureStartTimeNs;

  NettyHttpClient(
      ResourcePool<String, ChannelFuture> pool,
      java.time.Duration defaultReadTimeout,
      String acceptEncoding
  )
  {
    this.pool = Preconditions.checkNotNull(pool, "pool");
    this.defaultReadTimeout = defaultReadTimeout;
    this.acceptEncoding = Preconditions.checkNotNull(acceptEncoding, "acceptEncoding");
  }

  public ResourcePool<String, ChannelFuture> getPool()
  {
    return pool;
  }

  @LifecycleStart
  public void start()
  {
  }

  @LifecycleStop
  public void stop()
  {
    pool.close();
  }

  @Override
  public <Intermediate, Final> ListenableFuture<Final> go(
      final Request request,
      final HttpResponseHandler<Intermediate, Final> handler,
      final Duration requestReadTimeout
  )
  {
    final HttpMethod method = request.getMethod();
    final URL url = request.getUrl();
    final Multimap<String, String> headers = request.getHeaders();

    final String requestDesc = method + " " + url;
    if (log.isDebugEnabled()) {
      log.debug("[%s] starting", requestDesc);
    }

    // Block while acquiring a channel from the pool, then complete the request asynchronously.
    final Channel channel;
    final String hostKey = getPoolKey(url);
    final ResourceContainer<ChannelFuture> channelResourceContainer = pool.take(hostKey);
    // pool.take() returns null only when the pool is closed (the HttpClient has been stopped); that path
    // already logs at ERROR inside ResourcePool. Surface it here so the caller sees a real exception
    // instead of an NPE.
    if (channelResourceContainer == null) {
      return Futures.immediateFailedFuture(
          new ChannelException(
              StringUtils.format("HttpClient is closed; cannot obtain a channel for host[%s]", hostKey)
          )
      );
    }
    // channelResourceContainer.get() itself can be null when the underlying holder was interrupted (or
    // the pool was closed) while waiting for capacity; in either case the pool never incremented its
    // lent-resources count, so we do NOT call returnResource() (which would NPE inside giveBack); we
    // just fail the request.
    final ChannelFuture rawChannelFuture = channelResourceContainer.get();
    if (rawChannelFuture == null) {
      return Futures.immediateFailedFuture(
          new ChannelException(
              StringUtils.format("Interrupted or pool closed while waiting for a channel to host[%s]", hostKey)
          )
      );
    }
    final ChannelFuture channelFuture;
    try {
      channelFuture = rawChannelFuture.awaitUninterruptibly();
    }
    catch (Throwable t) {
      channelResourceContainer.returnResource();
      return Futures.immediateFailedFuture(t);
    }
    if (!channelFuture.isSuccess()) {
      channelResourceContainer.returnResource(); // Some other poor sap will have to deal with it...
      return Futures.immediateFailedFuture(
          new ChannelException(
              "Faulty channel in resource pool",
              channelFuture.cause()
          )
      );
    }
    channel = channelFuture.channel();

    final long readTimeout = getReadTimeout(requestReadTimeout);
    final Duration responseTimeout = request.getResponseTimeout();
    final SettableFuture<Final> retVal = SettableFuture.create();

    // Pipeline can hand us chunks even after exceptionCaught is called. This has the potential to confuse
    // HttpResponseHandler implementations, which expect exceptionCaught to be the final method called. So, we
    // use this boolean to ensure that handlers do not see any chunks after exceptionCaught fires.
    final AtomicBoolean didEncounterException = new AtomicBoolean();

    FullHttpRequest httpRequest = null;
    boolean readTimeoutHandlerAdded = false;
    boolean lastHandlerAdded = false;
    try {
      // In case we get a channel that never had its reads turned back on.
      channel.config().setAutoRead(true);

      final String urlFile = StringUtils.nullToEmptyNonDruidDataString(url.getFile());
      // retainedDuplicate so the encoder's read+release doesn't disturb the Request's stored
      // ByteBuf, preserving it for callers that resend or copy() the Request.
      httpRequest = new DefaultFullHttpRequest(
          HttpVersion.HTTP_1_1,
          method,
          urlFile.isEmpty() ? "/" : urlFile,
          request.hasContent() ? request.getContent().retainedDuplicate() : Unpooled.EMPTY_BUFFER
      );

      // Copy caller-supplied headers first, then apply defaults only for ones the caller didn't already provide.
      // Request stores headers in a case-sensitive Guava Multimap, but HTTP header names are case-insensitive;
      // checking presence against Netty 4's lowercase HttpHeaderNames constants directly would miss headers set
      // with conventional HTTP casing and result in duplicate headers on the wire. Netty's HttpHeaders.contains()
      // is case-insensitive, so applying defaults after the copy is the reliable check.
      for (Map.Entry<String, Collection<String>> entry : headers.asMap().entrySet()) {
        String key = entry.getKey();
        for (String obj : entry.getValue()) {
          httpRequest.headers().add(key, obj);
        }
      }

      if (!httpRequest.headers().contains(HttpHeaderNames.HOST)) {
        httpRequest.headers().add(HttpHeaderNames.HOST, getHost(url));
      }

      // If Accept-Encoding is set in the Request, use that. Otherwise use the default from "acceptEncoding".
      if (!httpRequest.headers().contains(HttpHeaderNames.ACCEPT_ENCODING)) {
        httpRequest.headers().set(HttpHeaderNames.ACCEPT_ENCODING, acceptEncoding);
      }

      if (request.hasContent()) {
        HttpUtil.setContentLength(httpRequest, request.getContent().readableBytes());
      }

      if (readTimeout > 0) {
        channel.pipeline().addLast(
            READ_TIMEOUT_HANDLER_NAME,
            new ReadTimeoutHandler(readTimeout, TimeUnit.MILLISECONDS)
        );
        readTimeoutHandlerAdded = true;
      }

      final var requestHandler =
          new SimpleChannelInboundHandler<HttpObject>()
        {
          // Single-threaded access: all reads and writes happen on the channel's EventLoop thread
          // (channelRead0, exceptionCaught, channelInactive are all serial inbound events). The
          // TrafficCop callback can fire from arbitrary threads but doesn't touch this field.
          private ClientResponse<Intermediate> response = null;

          // Chunk number most recently assigned.
          private long currentChunkNum = 0;

          // Suspend and resume watermarks (respectively: last chunk number that triggered a suspend, and that was
          // provided to the TrafficCop's resume method). Synchronized access since they are not always accessed
          // from an I/O thread. (TrafficCops can be called from any thread.)
          private final Object watermarkLock = new Object();
          private long suspendWatermark = -1;
          private long resumeWatermark = -1;
          private boolean returnedToPool = false;
          private ScheduledFuture<?> responseTimeoutTask;

          @Override
          public void handlerAdded(ChannelHandlerContext ctx)
          {
            if (responseTimeout != null) {
              responseTimeoutTask = ctx.executor().schedule(
                  () -> handleExceptionAndCloseChannel(
                      new TimeoutException("HTTP response timed out for request[" + requestDesc + "]"),
                      true
                  ),
                  responseTimeout.getMillis(),
                  TimeUnit.MILLISECONDS
              );
            }
          }

          @Override
          public void handlerRemoved(ChannelHandlerContext ctx)
          {
            if (responseTimeoutTask != null) {
              responseTimeoutTask.cancel(false);
            }
          }

          @Override
          protected void channelRead0(ChannelHandlerContext ctx, HttpObject msg)
          {
            if (log.isDebugEnabled()) {
              log.debug("[%s] messageReceived: %s", requestDesc, msg);
            }
            try {
              // Netty 4's HTTP codec does not throw on a malformed status line, headers, or chunk framing;
              // instead it attaches a failed DecoderResult to a best-effort HttpObject (e.g. status "999 Unknown"
              // for a status line it could not parse). Propagate the failure explicitly so the caller sees the
              // real cause instead of a synthesized response, and so we stop processing subsequent objects on
              // the same broken message.
              if (msg.decoderResult().isFailure()) {
                handleExceptionAndCloseChannel(msg.decoderResult().cause(), false);
                return;
              }

              if (msg instanceof HttpResponse httpResponse) {
                if (didEncounterException.get()) {
                  // Don't process HttpResponse after encountering an exception.
                  return;
                }

                if (log.isDebugEnabled()) {
                  log.debug("[%s] Got response: %s", requestDesc, httpResponse.status());
                }

                HttpResponseHandler.TrafficCop trafficCop = new HttpResponseHandler.TrafficCop()
                {
                  @Override
                  public long resume(long resumeChunkNum)
                  {
                    synchronized (watermarkLock) {
                      if (returnedToPool) {
                        return 0;
                      }
                      resumeWatermark = Math.max(resumeWatermark, resumeChunkNum);

                      if (suspendWatermark >= 0 && resumeWatermark >= suspendWatermark) {
                        suspendWatermark = -1;
                        channel.config().setAutoRead(true);
                        channel.read();
                        long backPressureDuration = System.nanoTime() - backPressureStartTimeNs;
                        log.debug("[%s] Resumed reads from channel (chunkNum = %,d).", requestDesc, resumeChunkNum);
                        return backPressureDuration;
                      }
                    }

                    return 0; //If we didn't resume, don't know if backpressure was happening
                  }

                  @Override
                  public void abort()
                  {
                    // On the event loop, so that it is ordered against finishRequest handing the channel back.
                    if (channel.eventLoop().inEventLoop()) {
                      closeUnlessReturnedToPool();
                    } else {
                      channel.eventLoop().execute(() -> closeUnlessReturnedToPool());
                    }
                  }
                };

                response = handler.handleResponse(httpResponse, trafficCop);
                if (response.isFinished()) {
                  retVal.set((Final) response.getObj());
                }

                assert currentChunkNum == 0;
                possiblySuspendReads(response);
              }

              if (msg instanceof HttpContent httpContent) {
                if (didEncounterException.get()) {
                  // Don't process HttpContent after encountering an exception.
                  return;
                }

                if (log.isDebugEnabled()) {
                  log.debug(
                      "[%s] Got chunk: %sB, last=%s",
                      requestDesc,
                      httpContent.content().readableBytes(),
                      msg instanceof LastHttpContent
                  );
                }

                if (msg instanceof LastHttpContent) {
                  // Hand the final chunk's bytes to the handler if it has any, then finish.
                  if (httpContent.content().isReadable()) {
                    response = handler.handleChunk(response, httpContent, ++currentChunkNum);
                    if (response.isFinished() && !retVal.isDone()) {
                      retVal.set((Final) response.getObj());
                    }
                  }
                  finishRequest();
                } else {
                  response = handler.handleChunk(response, httpContent, ++currentChunkNum);
                  if (response.isFinished() && !retVal.isDone()) {
                    retVal.set((Final) response.getObj());
                  }
                  possiblySuspendReads(response);
                }
              }
            }
            catch (Exception ex) {
              log.warn(ex, "[%s] Exception thrown while processing message, closing channel.", requestDesc);
              handleExceptionAndCloseChannel(ex, true);
            }
          }

          private void possiblySuspendReads(ClientResponse<?> response)
          {
            if (!response.isContinueReading()) {
              synchronized (watermarkLock) {
                suspendWatermark = Math.max(suspendWatermark, currentChunkNum);
                if (suspendWatermark > resumeWatermark) {
                  channel.config().setAutoRead(false);
                  backPressureStartTimeNs = System.nanoTime();
                  log.debug("[%s] Suspended reads from channel (chunkNum = %,d).", requestDesc, currentChunkNum);
                }
              }
            }
          }

          private void finishRequest()
          {
            ClientResponse<Final> finalResponse = handler.done(response);

            if (!finalResponse.isFinished() || !finalResponse.isContinueReading()) {
              throw new ISE(
                  "[%s] Didn't get a completed ClientResponse Object from [%s] (finished = %s, continueReading = %s)",
                  requestDesc,
                  handler.getClass(),
                  finalResponse.isFinished(),
                  finalResponse.isContinueReading()
              );
            }
            if (!retVal.isDone()) {
              retVal.set(finalResponse.getObj());
            }
            removeHandlers();
            channel.config().setAutoRead(true);
            synchronized (watermarkLock) {
              returnedToPool = true;
            }
            channelResourceContainer.returnResource();
          }

          private void closeUnlessReturnedToPool()
          {
            synchronized (watermarkLock) {
              if (!returnedToPool) {
                log.debug("[%s] Aborted connection at caller's request.", requestDesc);
                channel.close();
              }
            }
          }

          @Override
          public void exceptionCaught(ChannelHandlerContext context, Throwable cause)
          {
            handleExceptionAndCloseChannel(cause, false);
          }

          @Override
          public void channelInactive(ChannelHandlerContext context)
          {
            handleExceptionAndCloseChannel(new ChannelException("Channel disconnected"), true);
          }

          /**
           * Handle an exception by logging it, possibly calling {@link SettableFuture#setException} on {@code retVal},
           * possibly calling {@link HttpResponseHandler#exceptionCaught}, and possibly closing the channel.
           *
           * No actions will be taken (other than logging) if an exception has already been handled for this request.
           *
           * @param t exception
           * @param closeIfNotOpen Call {@link Channel#close()} even if {@link Channel#isOpen()} returns false.
           *                       Provided to retain existing behavior of two different chunks of code that were
           *                       merged into this single method.
           */
          private void handleExceptionAndCloseChannel(final Throwable t, final boolean closeIfNotOpen)
          {
            if (log.isDebugEnabled()) {
              log.debug(t, "[%s] Caught exception", requestDesc);
            }

            // A late write failure must not close a connection already returned to the pool.
            if (returnedToPool || !didEncounterException.compareAndSet(false, true)) {
              return;
            }

            if (!retVal.isDone()) {
              retVal.setException(t);
            }

            try {
              // response is non-null if we received initial chunk and then exception occurs
              if (response != null) {
                handler.exceptionCaught(response, t);
              }
            }
            catch (RuntimeException e) {
              log.warn(e, "[%s] Response handler threw while handling failure", requestDesc);
            }
            finally {
              try {
                if (closeIfNotOpen || channel.isOpen()) {
                  channel.close();
                }
              }
              catch (Exception e) {
                log.warn(e, "[%s] Error while closing channel", requestDesc);
              }
              finally {
                channelResourceContainer.returnResource();
              }
            }
          }

          private void removeHandlers()
          {
            if (readTimeout > 0) {
              channel.pipeline().remove(READ_TIMEOUT_HANDLER_NAME);
            }
            channel.pipeline().remove(LAST_HANDLER_NAME);
          }
        };
      channel.pipeline().addLast(LAST_HANDLER_NAME, requestHandler);
      lastHandlerAdded = true;

      channel.writeAndFlush(httpRequest).addListener(
          new ChannelFutureListener()
          {
            @Override
            public void operationComplete(ChannelFuture future)
            {
              if (!future.isSuccess()) {
                requestHandler.handleExceptionAndCloseChannel(
                    new ChannelException(
                        StringUtils.format("[%s] Failed to write request to channel", requestDesc),
                        future.cause()
                    ),
                    true
                );
              }
            }
          }
      );
    }
    catch (Throwable t) {
      // Any partial state (pipeline handlers we added, the retained content buffer inside httpRequest) has to be
      // undone or Netty will leak both the pooled buffer and the channel — the pool would then hand out a channel
      // whose pipeline still carries our handler, which would misroute the next request's inbound messages.
      // Reaching this block means writeAndFlush was never called (all earlier statements can throw; nothing after
      // writeAndFlush does), so Netty never took ownership of httpRequest and it is always safe to release it here.
      if (lastHandlerAdded && channel.pipeline().get(LAST_HANDLER_NAME) != null) {
        channel.pipeline().remove(LAST_HANDLER_NAME);
      }
      if (readTimeoutHandlerAdded && channel.pipeline().get(READ_TIMEOUT_HANDLER_NAME) != null) {
        channel.pipeline().remove(READ_TIMEOUT_HANDLER_NAME);
      }
      if (httpRequest != null) {
        // The request owns the retainedDuplicate content; releasing the request releases that buffer.
        ReferenceCountUtil.safeRelease(httpRequest);
      }
      channelResourceContainer.returnResource();
      log.warn(t, "[%s] Failed to build or submit request", requestDesc);
      return Futures.immediateFailedFuture(t);
    }

    return retVal;
  }

  private long getReadTimeout(Duration requestReadTimeout)
  {
    final long timeout;
    if (requestReadTimeout != null) {
      timeout = requestReadTimeout.getMillis();
    } else if (defaultReadTimeout != null) {
      timeout = defaultReadTimeout.toMillis();
    } else {
      timeout = 0;
    }

    return timeout;
  }

  private String getHost(URL url)
  {
    int port = url.getPort();

    if (port == -1) {
      final String protocol = url.getProtocol();

      if ("http".equalsIgnoreCase(protocol)) {
        port = 80;
      } else if ("https".equalsIgnoreCase(protocol)) {
        port = 443;
      } else {
        throw new IAE("Cannot figure out default port for protocol[%s], please set Host header.", protocol);
      }
    }

    return url.getHost() + ":" + port;
  }

  private String getPoolKey(URL url)
  {
    return url.getProtocol() + "://" + url.getHost() + ":"
           + (url.getPort() == -1 ? url.getDefaultPort() : url.getPort());
  }
}
