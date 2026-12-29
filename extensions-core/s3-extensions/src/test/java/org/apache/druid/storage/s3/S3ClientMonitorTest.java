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

package org.apache.druid.storage.s3;

import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.List;
import java.util.Map;

public class S3ClientMonitorTest
{
  @Test
  public void testEmitsLiveClientsAndClientsCreatedAndClosedSincePreviousEmission()
  {
    final S3Client s3Client = EasyMock.createMock(S3Client.class);
    final S3AsyncClient s3AsyncClient = EasyMock.createMock(S3AsyncClient.class);
    s3Client.close();
    EasyMock.expectLastCall().once();
    s3AsyncClient.close();
    EasyMock.expectLastCall().once();
    EasyMock.replay(s3Client, s3AsyncClient);

    // Other tests in the JVM also create clients, so read the live counts before this test creates a client.
    final S3ClientMonitor monitor = new S3ClientMonitor();
    final StubServiceEmitter emitter = new StubServiceEmitter();
    monitor.doMonitor(emitter);
    final long syncLive = liveCount(emitter, "sync");
    final long asyncLive = liveCount(emitter, "async");

    final ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        s3Client,
        s3AsyncClient,
        new NoopServerSideEncryption(),
        null,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.EXPORT
    );
    emitter.flush();
    monitor.doMonitor(emitter);
    assertMetrics(emitter, "sync", syncLive + 1, 1, 0);
    assertMetrics(emitter, "async", asyncLive + 1, 1, 0);

    s3.close();
    s3.close();
    emitter.flush();
    monitor.doMonitor(emitter);
    assertMetrics(emitter, "sync", syncLive, 0, 1);
    assertMetrics(emitter, "async", asyncLive, 0, 1);
    EasyMock.verify(s3Client, s3AsyncClient);
  }

  private static long liveCount(StubServiceEmitter emitter, String clientType)
  {
    final List<Number> values = emitter.getMetricValues(S3ClientMonitor.LIVE_METRIC, dimensions(clientType));
    return values.isEmpty() ? 0 : values.get(0).longValue();
  }

  private static void assertMetrics(StubServiceEmitter emitter, String clientType, long live, long created, long closed)
  {
    final Map<String, Object> dims = dimensions(clientType);
    Assertions.assertEquals(List.of(live), emitter.getMetricValues(S3ClientMonitor.LIVE_METRIC, dims));
    Assertions.assertEquals(List.of(created), emitter.getMetricValues(S3ClientMonitor.CREATED_METRIC, dims));
    Assertions.assertEquals(List.of(closed), emitter.getMetricValues(S3ClientMonitor.CLOSED_METRIC, dims));
  }

  private static Map<String, Object> dimensions(String clientType)
  {
    return Map.of(
        S3ClientMonitor.ORIGIN_DIMENSION, ServerSideEncryptingAmazonS3.S3ClientOrigin.EXPORT.toString(),
        S3ClientMonitor.CLIENT_TYPE_DIMENSION, clientType
    );
  }
}
