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

package org.apache.druid.indexing.overlord;

import com.google.common.base.Optional;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.timeout.ReadTimeoutException;
import org.apache.druid.indexing.worker.Worker;
import org.apache.druid.indexing.worker.config.WorkerConfig;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.easymock.Capture;
import org.easymock.EasyMock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.net.URL;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;


public class WorkerTaskRunnerQueryAdpaterTest
{
  private WorkerTaskRunnerQueryAdapter workerTaskRunnerQueryAdapter;
  private HttpClient httpClient;
  private WorkerTaskRunner workerTaskRunner;
  private TaskMaster taskMaster;

  @BeforeEach
  public void setup()
  {
    httpClient = EasyMock.createNiceMock(HttpClient.class);
    workerTaskRunner = EasyMock.createMock(WorkerTaskRunner.class);
    taskMaster = EasyMock.createStrictMock(TaskMaster.class);

    workerTaskRunnerQueryAdapter = new WorkerTaskRunnerQueryAdapter(taskMaster, httpClient);

    EasyMock.expect(taskMaster.getTaskRunner()).andReturn(
        Optional.of(workerTaskRunner)
    ).once();

    EasyMock.expect(workerTaskRunner.getWorkers()).andReturn(
        ImmutableList.of(
            new ImmutableWorkerInfo(
                new Worker(
                    "http", "worker-host1", "192.0.0.1", 10, "v1", WorkerConfig.DEFAULT_CATEGORY
                ),
                2,
                ImmutableSet.of("grp1", "grp2"),
                ImmutableSet.of("task1", "task2"),
                DateTimes.of("2015-01-01T01:01:01Z")
            ),
            new ImmutableWorkerInfo(
                new Worker(
                    "https", "worker-host2", "192.0.0.2", 4, "v1", WorkerConfig.DEFAULT_CATEGORY
                ),
                1,
                ImmutableSet.of("grp1"),
                ImmutableSet.of("task1"),
                DateTimes.of("2015-01-01T01:01:01Z")
            )
        )
    ).once();
  }

  @AfterEach
  public void tearDown()
  {
    EasyMock.verify(workerTaskRunner, taskMaster, httpClient);
  }

  @ParameterizedTest
  @MethodSource("requestFailures")
  public void testDisableWorkerPreservesRequestFailure(
      final Exception failure,
      final boolean wrapped
  ) throws Exception
  {
    final ListenableFuture<StatusResponseHolder> future = EasyMock.createMock(ListenableFuture.class);
    EasyMock.expect(future.get()).andThrow(failure);
    EasyMock.expect(httpClient.go(EasyMock.anyObject(Request.class), EasyMock.anyObject(StatusResponseHandler.class)))
            .andReturn(future);
    EasyMock.replay(workerTaskRunner, taskMaster, httpClient, future);

    final Class<? extends Exception> expectedType = wrapped ? RuntimeException.class : failure.getClass();
    final Exception thrown = Assertions.assertThrows(
        expectedType,
        () -> workerTaskRunnerQueryAdapter.disableWorker("worker-host1")
    );

    if (wrapped) {
      Assertions.assertEquals(RuntimeException.class, thrown.getClass());
      Assertions.assertSame(failure, thrown.getCause());
    } else {
      Assertions.assertSame(failure, thrown);
    }
    EasyMock.verify(future);
  }

  static Stream<Arguments> requestFailures()
  {
    return Stream.of(
        Arguments.of(new ExecutionException(new IOException("request failed")), true),
        Arguments.of(new InterruptedException("interrupted"), true),
        Arguments.of(ReadTimeoutException.INSTANCE, false)
    );
  }

  @Test
  public void testDisableWorker() throws Exception
  {
    final URL workerUrl = URIs.toURL("http://worker-host1/druid/worker/v1/disable");
    final String workerResponse = "{\"worker-host1\":\"disabled\"}";
    Capture<Request> capturedRequest = getHttpClientRequestCapture(HttpResponseStatus.OK, workerResponse);

    EasyMock.replay(workerTaskRunner, taskMaster, httpClient);

    workerTaskRunnerQueryAdapter.disableWorker("worker-host1");

    Assertions.assertEquals(HttpMethod.POST, capturedRequest.getValue().getMethod());
    Assertions.assertEquals(workerUrl, capturedRequest.getValue().getUrl());
  }

  @Test
  public void testDisableWorkerWhenWorkerRaisesError() throws Exception
  {
    final URL workerUrl = URIs.toURL("http://worker-host1/druid/worker/v1/disable");
    Capture<Request> capturedRequest = getHttpClientRequestCapture(HttpResponseStatus.INTERNAL_SERVER_ERROR, "");

    EasyMock.replay(workerTaskRunner, taskMaster, httpClient);

    Assertions.assertThrows(
        RE.class,
        () -> workerTaskRunnerQueryAdapter.disableWorker("worker-host1")
    );

    Assertions.assertEquals(HttpMethod.POST, capturedRequest.getValue().getMethod());
    Assertions.assertEquals(workerUrl, capturedRequest.getValue().getUrl());
  }

  @Test
  public void testDisableWorkerWhenWorkerNotExists()
  {
    EasyMock.replay(workerTaskRunner, taskMaster, httpClient);

    Assertions.assertThrows(
        RE.class,
        () -> workerTaskRunnerQueryAdapter.disableWorker("not-existing-worker")
    );
  }

  @Test
  public void testEnableWorker() throws Exception
  {
    final URL workerUrl = URIs.toURL("https://worker-host2/druid/worker/v1/enable");
    final String workerResponse = "{\"worker-host2\":\"enabled\"}";
    Capture<Request> capturedRequest = getHttpClientRequestCapture(HttpResponseStatus.OK, workerResponse);

    EasyMock.replay(workerTaskRunner, taskMaster, httpClient);

    workerTaskRunnerQueryAdapter.enableWorker("worker-host2");

    Assertions.assertEquals(HttpMethod.POST, capturedRequest.getValue().getMethod());
    Assertions.assertEquals(workerUrl, capturedRequest.getValue().getUrl());
  }

  @Test
  public void testEnableWorkerWhenWorkerRaisesError() throws Exception
  {
    final URL workerUrl = URIs.toURL("https://worker-host2/druid/worker/v1/enable");
    Capture<Request> capturedRequest = getHttpClientRequestCapture(HttpResponseStatus.INTERNAL_SERVER_ERROR, "");

    EasyMock.replay(workerTaskRunner, taskMaster, httpClient);

    Assertions.assertThrows(
        RE.class,
        () -> workerTaskRunnerQueryAdapter.enableWorker("worker-host2")
    );

    Assertions.assertEquals(HttpMethod.POST, capturedRequest.getValue().getMethod());
    Assertions.assertEquals(workerUrl, capturedRequest.getValue().getUrl());
  }

  @Test
  public void testEnableWorkerWhenWorkerNotExists()
  {
    EasyMock.replay(workerTaskRunner, taskMaster, httpClient);

    Assertions.assertThrows(
        RE.class,
        () -> workerTaskRunnerQueryAdapter.enableWorker("not-existing-worker")
    );
  }

  private Capture<Request> getHttpClientRequestCapture(HttpResponseStatus httpStatus, String responseContent)
  {
    SettableFuture<StatusResponseHolder> futureResult = SettableFuture.create();
    futureResult.set(
        new StatusResponseHolder(httpStatus, new StringBuilder(responseContent))
    );
    Capture<Request> capturedRequest = EasyMock.newCapture();
    EasyMock.expect(
        httpClient.go(
            EasyMock.capture(capturedRequest),
            EasyMock.<HttpResponseHandler>anyObject()
        )
    )
            .andReturn(futureResult)
            .once();

    return capturedRequest;
  }
}
