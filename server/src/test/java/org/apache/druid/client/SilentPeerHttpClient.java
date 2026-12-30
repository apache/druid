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

package org.apache.druid.client;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelException;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.ClientResponse;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.joda.time.Duration;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * An {@link HttpClient} whose peer delivers the headers and the start of the body and then stays silent for good,
 * like a peer that vanished without a packet. With {@code reportsClose}, it reports the connection closed after
 * {@link HttpResponseHandler.TrafficCop#abort}.
 */
class SilentPeerHttpClient implements HttpClient, AutoCloseable
{
  private static final String PARTIAL_BODY = "[{\"timestamp\":\"2000-01-01T00:00:00.000Z\",\"result\":{\"minTime\":";

  private final ExecutorService transportThread = Execs.singleThreaded("silent-peer-transport");
  private final List<Thread> abortCallers = new CopyOnWriteArrayList<>();
  private final CountDownLatch partialResponseDelivered = new CountDownLatch(1);
  private final boolean reportsClose;

  SilentPeerHttpClient()
  {
    this(false);
  }

  SilentPeerHttpClient(boolean reportsClose)
  {
    this.reportsClose = reportsClose;
  }

  List<Thread> getAbortCallers()
  {
    return abortCallers;
  }

  boolean awaitPartialResponse() throws InterruptedException
  {
    return partialResponseDelivered.await(5, TimeUnit.SECONDS);
  }

  @Override
  public void close()
  {
    transportThread.shutdownNow();
  }

  @Override
  public <Intermediate, Final> ListenableFuture<Final> go(Request request, HttpResponseHandler<Intermediate, Final> handler)
  {
    return go(request, handler, null);
  }

  @Override
  public <Intermediate, Final> ListenableFuture<Final> go(
      Request request,
      HttpResponseHandler<Intermediate, Final> handler,
      Duration readTimeout
  )
  {
    try {
      return transportThread.submit(() -> deliverPartialResponse(handler)).get();
    }
    catch (InterruptedException | ExecutionException e) {
      throw new RuntimeException(e);
    }
  }

  private <Intermediate, Final> ListenableFuture<Final> deliverPartialResponse(
      HttpResponseHandler<Intermediate, Final> handler
  )
  {
    final AtomicReference<ClientResponse<Intermediate>> latestResponse = new AtomicReference<>();
    final HttpResponseHandler.TrafficCop trafficCop = new HttpResponseHandler.TrafficCop()
    {
      @Override
      public long resume(long chunkNum)
      {
        return 0;
      }

      @Override
      public void abort()
      {
        abortCallers.add(Thread.currentThread());
        if (reportsClose) {
          transportThread.execute(
              () -> handler.exceptionCaught(latestResponse.get(), new ChannelException("Channel disconnected"))
          );
        }
      }
    };
    handler.requestStarted(trafficCop);
    final HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().set(HttpHeaders.Names.CONTENT_TYPE, "application/json");
    latestResponse.set(handler.handleResponse(response, trafficCop));
    latestResponse.set(
        handler.handleChunk(
            latestResponse.get(),
            new DefaultHttpContent(Unpooled.wrappedBuffer(StringUtils.toUtf8(PARTIAL_BODY))),
            0
        )
    );
    partialResponseDelivered.countDown();
    @SuppressWarnings("unchecked")
    final Final alreadyCompletedResult = (Final) latestResponse.get().getObj();
    return Futures.immediateFuture(alreadyCompletedResult);
  }
}
