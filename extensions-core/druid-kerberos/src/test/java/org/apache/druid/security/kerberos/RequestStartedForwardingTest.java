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

package org.apache.druid.security.kerberos;

import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpResponse;
import org.apache.druid.java.util.http.client.response.ClientResponse;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.CookieManager;
import java.net.URI;

public class RequestStartedForwardingTest
{
  private final HttpResponseHandler.TrafficCop trafficCop = new HttpResponseHandler.TrafficCop()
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

  @Test
  public void testResponseCookieHandlerForwardsRequestStarted()
  {
    final RecordingHandler delegate = new RecordingHandler();

    new ResponseCookieHandler<>(URI.create("http://localhost/"), new CookieManager(), delegate).requestStarted(trafficCop);

    Assertions.assertSame(trafficCop, delegate.trafficCop);
  }

  @Test
  public void testRetryIfUnauthorizedResponseHandlerForwardsRequestStarted()
  {
    final RecordingHandler delegate = new RecordingHandler();

    new RetryIfUnauthorizedResponseHandler<>(delegate).requestStarted(trafficCop);

    Assertions.assertSame(trafficCop, delegate.trafficCop);
  }

  private static class RecordingHandler implements HttpResponseHandler<Object, Object>
  {
    private TrafficCop trafficCop;

    @Override
    public void requestStarted(TrafficCop trafficCop)
    {
      this.trafficCop = trafficCop;
    }

    @Override
    public ClientResponse<Object> handleResponse(HttpResponse response, TrafficCop trafficCop)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public ClientResponse<Object> handleChunk(ClientResponse<Object> clientResponse, HttpContent chunk, long chunkNum)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public ClientResponse<Object> done(ClientResponse<Object> clientResponse)
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public void exceptionCaught(ClientResponse<Object> clientResponse, Throwable e)
    {
      throw new UnsupportedOperationException();
    }
  }
}
