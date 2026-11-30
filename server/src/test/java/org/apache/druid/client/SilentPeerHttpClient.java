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

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;

/**
 * An {@link HttpClient} that delivers the headers and the start of the body and then stays silent for good. It
 * never finishes the response and never reports an exception, like a connection to a peer that vanished without a
 * packet. Like Netty, it calls the handler from one transport thread only.
 */
class SilentPeerHttpClient implements HttpClient, AutoCloseable
{
  private static final String PARTIAL_BODY = "[{\"timestamp\":\"2000-01-01T00:00:00.000Z\",\"result\":{\"minTime\":";

  private final ExecutorService transportThread = Execs.singleThreaded("silent-peer-transport");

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
      }
    };
    final HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().set(HttpHeaders.Names.CONTENT_TYPE, "application/json");
    final ClientResponse<Intermediate> afterHeaders = handler.handleResponse(response, trafficCop);
    final ClientResponse<Intermediate> afterChunk = handler.handleChunk(
        afterHeaders,
        new DefaultHttpContent(Unpooled.wrappedBuffer(StringUtils.toUtf8(PARTIAL_BODY))),
        0
    );
    @SuppressWarnings("unchecked")
    final Final alreadyCompletedResult = (Final) afterChunk.getObj();
    return Futures.immediateFuture(alreadyCompletedResult);
  }
}
