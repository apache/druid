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

package org.apache.druid.java.util.http.client.response;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import org.apache.commons.io.IOUtils;
import org.apache.druid.java.util.common.Either;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

public class ObjectOrErrorResponseHandlerTest
{
  @Test
  public void testOk() throws Exception
  {
    HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);

    final ObjectOrErrorResponseHandler<InputStreamFullResponseHolder, InputStreamFullResponseHolder> responseHandler =
        new ObjectOrErrorResponseHandler<>(new InputStreamFullResponseHandler());

    ClientResponse<Either<StringFullResponseHolder, InputStreamFullResponseHolder>> clientResp =
        responseHandler.handleResponse(response, null);

    // In Netty 4 the body arrives via HttpContent chunks after the initial HttpResponse.
    DefaultHttpContent firstChunk =
        new DefaultHttpContent(Unpooled.wrappedBuffer("abcd".getBytes(StandardCharsets.UTF_8)));
    clientResp = responseHandler.handleChunk(clientResp, firstChunk, 1);
    DefaultHttpContent secondChunk =
        new DefaultHttpContent(Unpooled.wrappedBuffer("efg".getBytes(StandardCharsets.UTF_8)));
    clientResp = responseHandler.handleChunk(clientResp, secondChunk, 2);
    clientResp = responseHandler.done(clientResp);

    Assertions.assertTrue(clientResp.isFinished());
    Assertions.assertEquals(
        "abcdefg",
        IOUtils.toString(clientResp.getObj().valueOrThrow().getContent(), StandardCharsets.UTF_8)
    );
  }

  @Test
  public void testExceptionAfterOk()
  {
    HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);

    final ObjectOrErrorResponseHandler<InputStreamFullResponseHolder, InputStreamFullResponseHolder> responseHandler =
        new ObjectOrErrorResponseHandler<>(new InputStreamFullResponseHandler());

    ClientResponse<Either<StringFullResponseHolder, InputStreamFullResponseHolder>> clientResp =
        responseHandler.handleResponse(response, null);

    Exception ex = new RuntimeException("dummy!");
    responseHandler.exceptionCaught(clientResp, ex);

    // Exception after HTTP OK still is handled by the "OK handler"
    // (The handler that starts the request gets to finish it.)
    Assertions.assertTrue(clientResp.isFinished());
    Assertions.assertTrue(clientResp.getObj().isValue());

    final InputStream responseStream = clientResp.getObj().valueOrThrow().getContent();
    final IOException e = Assertions.assertThrows(
        IOException.class,
        () -> IOUtils.toString(responseStream, StandardCharsets.UTF_8)
    );
    Assertions.assertEquals("java.lang.RuntimeException: dummy!", e.getMessage());
  }

  @Test
  public void testServerError() throws Exception
  {
    HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR);

    final ObjectOrErrorResponseHandler<InputStreamFullResponseHolder, InputStreamFullResponseHolder> responseHandler =
        new ObjectOrErrorResponseHandler<>(new InputStreamFullResponseHandler());

    ClientResponse<Either<StringFullResponseHolder, InputStreamFullResponseHolder>> clientResp =
        responseHandler.handleResponse(response, null);

    // Body chunks for an error response.
    DefaultHttpContent firstChunk =
        new DefaultHttpContent(Unpooled.wrappedBuffer("abcd".getBytes(StandardCharsets.UTF_8)));
    clientResp = responseHandler.handleChunk(clientResp, firstChunk, 1);
    DefaultHttpContent secondChunk =
        new DefaultHttpContent(Unpooled.wrappedBuffer("efg".getBytes(StandardCharsets.UTF_8)));
    clientResp = responseHandler.handleChunk(clientResp, secondChunk, 2);
    clientResp = responseHandler.done(clientResp);

    // 5xx HTTP code is handled by the error handler.
    Assertions.assertTrue(clientResp.isFinished());
    Assertions.assertTrue(clientResp.getObj().isError());
    Assertions.assertEquals(
        HttpResponseStatus.INTERNAL_SERVER_ERROR.code(),
        clientResp.getObj().error().getResponse().status().code()
    );
    Assertions.assertEquals("abcdefg", clientResp.getObj().error().getContent());
  }

  @Test
  public void testRequestStartedIsForwardedToOkHandler()
  {
    final AtomicReference<HttpResponseHandler.TrafficCop> started = new AtomicReference<>();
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
    final ObjectOrErrorResponseHandler<InputStreamFullResponseHolder, InputStreamFullResponseHolder> responseHandler =
        new ObjectOrErrorResponseHandler<>(
            new InputStreamFullResponseHandler()
            {
              @Override
              public void requestStarted(TrafficCop trafficCop)
              {
                started.set(trafficCop);
              }
            }
        );

    responseHandler.requestStarted(trafficCop);

    Assertions.assertSame(trafficCop, started.get());
  }
}
