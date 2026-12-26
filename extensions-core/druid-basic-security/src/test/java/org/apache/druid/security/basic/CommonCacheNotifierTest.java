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

package org.apache.druid.security.basic;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.HttpResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.server.DruidNode;
import org.joda.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.net.URI;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CommonCacheNotifierTest
{
  private static final String ITEM_NAME = "testAuth";
  private static final String BASE_URL = "/druid-ext/basic-security/listen/%s";

  private DruidNodeDiscoveryProvider discoveryProvider;
  private HttpClient httpClient;
  private CommonCacheNotifier notifier;

  @BeforeEach
  void setUp()
  {
    discoveryProvider = mock(DruidNodeDiscoveryProvider.class);
    httpClient = mock(HttpClient.class);

    DruidNodeDiscovery emptyDiscovery = mock(DruidNodeDiscovery.class);
    when(emptyDiscovery.getAllNodes()).thenReturn(Collections.emptyList());
    when(discoveryProvider.getForNodeRole(any())).thenReturn(emptyDiscovery);
  }

  @AfterEach
  void tearDown()
  {
    if (notifier != null) {
      notifier.stop();
    }
    Thread.interrupted();
  }

  private static ExecutorService getExec(CommonCacheNotifier notifier) throws Exception
  {
    Field f = CommonCacheNotifier.class.getDeclaredField("exec");
    f.setAccessible(true);
    return (ExecutorService) f.get(notifier);
  }

  private CommonCacheNotifier createNotifier(boolean enableNotifications, long timeoutMs)
  {
    BasicAuthDBConfig config = new BasicAuthDBConfig(
        null,
        null,
        null,
        null,
        null,
        enableNotifications,
        timeoutMs,
        10
    );
    return new CommonCacheNotifier(
        Collections.singletonMap(ITEM_NAME, config),
        discoveryProvider,
        httpClient,
        BASE_URL,
        "test-notifier"
    );
  }

  @Test
  @Timeout(10)
  void testInterruptDuringQueueTakePreservesFlag() throws Exception
  {
    notifier = createNotifier(true, 5000);
    notifier.start();

    // The notifier thread is blocked on updateQueue.take(). Give it a moment to enter the wait.
    Thread.sleep(200);

    // stop() calls exec.shutdownNow() which interrupts the worker thread.
    // The outer catch (InterruptedException) should restore the flag and exit the loop.
    notifier.stop();

    // The worker must actually terminate: if interrupt restoration is removed, the worker
    // loops back into updateQueue.take() and the executor never finishes.
    assertTrue(
        getExec(notifier).awaitTermination(5, TimeUnit.SECONDS),
        "Worker thread must terminate after stop(); interrupt flag was not restored"
    );
  }

  @Test
  @Timeout(10)
  void testInterruptDuringFutureGetPreservesFlag() throws Exception
  {
    DruidNode druidNode = mock(DruidNode.class);
    when(druidNode.getUriToUse()).thenReturn(URI.create("http://localhost:8080"));

    DiscoveryDruidNode discoveryNode = mock(DiscoveryDruidNode.class);
    when(discoveryNode.getDruidNode()).thenReturn(druidNode);

    DruidNodeDiscovery nodeDiscovery = mock(DruidNodeDiscovery.class);
    when(nodeDiscovery.getAllNodes()).thenReturn(Collections.singletonList(discoveryNode));
    when(discoveryProvider.getForNodeRole(any())).thenReturn(nodeDiscovery);

    CountDownLatch httpGoReached = new CountDownLatch(1);

    // Return a SettableFuture that never completes, so Futures.allAsList(...).get()
    // blocks until the worker thread is interrupted by stop()
    SettableFuture<StatusResponseHolder> neverCompletingFuture = SettableFuture.create();

    when(httpClient.go(any(Request.class), any(HttpResponseHandler.class), any(Duration.class)))
        .thenAnswer(invocation -> {
          httpGoReached.countDown();
          return neverCompletingFuture;
        });

    notifier = createNotifier(true, 5000);
    notifier.start();

    notifier.addUpdate(ITEM_NAME, new byte[]{1, 2, 3});

    // Wait until httpClient.go() is called, meaning we're about to enter Futures.allAsList().get()
    assertTrue(httpGoReached.await(5, TimeUnit.SECONDS), "httpClient.go() should have been called");

    // Give time for the thread to enter Futures.allAsList().get()
    Thread.sleep(200);

    // stop() calls shutdownNow() which interrupts the worker thread.
    // The thread is blocked inside Futures.allAsList(futures).get(timeout, MILLISECONDS),
    // which throws InterruptedException.
    // The inner catch checks instanceof InterruptedException and restores the flag via
    // Thread.currentThread().interrupt(). The while(!Thread.interrupted()) then exits.
    notifier.stop();

    assertTrue(
        getExec(notifier).awaitTermination(5, TimeUnit.SECONDS),
        "Worker thread must terminate after stop(); interrupt flag was not restored"
    );
  }

  @Test
  @Timeout(10)
  void testSuccessfulNotificationSendsHttpRequests() throws Exception
  {
    DruidNode druidNode = mock(DruidNode.class);
    when(druidNode.getUriToUse()).thenReturn(URI.create("http://localhost:8080"));

    DiscoveryDruidNode discoveryNode = mock(DiscoveryDruidNode.class);
    when(discoveryNode.getDruidNode()).thenReturn(druidNode);

    DruidNodeDiscovery nodeDiscovery = mock(DruidNodeDiscovery.class);
    when(nodeDiscovery.getAllNodes()).thenReturn(Collections.singletonList(discoveryNode));
    when(discoveryProvider.getForNodeRole(any())).thenReturn(nodeDiscovery);

    CountDownLatch httpGoReached = new CountDownLatch(1);

    StatusResponseHolder okResponse = mock(StatusResponseHolder.class);
    when(okResponse.getStatus()).thenReturn(HttpResponseStatus.OK);

    when(httpClient.go(any(Request.class), any(HttpResponseHandler.class), any(Duration.class)))
        .thenAnswer(invocation -> {
          httpGoReached.countDown();
          return Futures.immediateFuture(okResponse);
        });

    notifier = createNotifier(true, 5000);
    notifier.start();

    notifier.addUpdate(ITEM_NAME, new byte[]{1, 2, 3});

    assertTrue(httpGoReached.await(5, TimeUnit.SECONDS), "httpClient.go() should have been called");

    // Allow the response processing loop to complete
    Thread.sleep(500);

    verify(httpClient, atLeastOnce()).go(any(Request.class), any(HttpResponseHandler.class), any(Duration.class));
  }

  @Test
  @Timeout(10)
  void testNotificationsDisabledSkipsHttpCalls() throws Exception
  {
    notifier = createNotifier(false, 5000);
    notifier.start();

    notifier.addUpdate(ITEM_NAME, new byte[]{1, 2, 3});

    // Allow time for the update to be dequeued and the enableCacheNotifications check to run
    Thread.sleep(500);

    // httpClient.go() should never be called because notifications are disabled
    verify(httpClient, org.mockito.Mockito.never())
        .go(any(Request.class), any(HttpResponseHandler.class), any(Duration.class));
  }
}
