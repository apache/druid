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

import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.AbstractMonitor;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Emits the live S3 clients of {@link ServerSideEncryptingAmazonS3}, and the S3 clients that were created and closed
 * since the previous emission. A steady gap between the created and the closed clients shows a client leak.
 */
public class S3ClientMonitor extends AbstractMonitor
{
  public static final String ORIGIN_DIMENSION = "origin";
  public static final String CLIENT_TYPE_DIMENSION = "clientType";

  public static final String LIVE_METRIC = "s3/client/live";
  public static final String CREATED_METRIC = "s3/client/created";
  public static final String CLOSED_METRIC = "s3/client/closed";

  private final Map<List<String>, Long> previousCreated = new HashMap<>();
  private final Map<List<String>, Long> previousClosed = new HashMap<>();

  @Override
  public boolean doMonitor(ServiceEmitter emitter)
  {
    for (Map.Entry<List<String>, AtomicLong> entry : ServerSideEncryptingAmazonS3.CREATED_CLIENTS.entrySet()) {
      final List<String> key = entry.getKey();
      // Read the closed count first, so that the live count is never negative.
      final AtomicLong closedCount = ServerSideEncryptingAmazonS3.CLOSED_CLIENTS.get(key);
      final long closed = closedCount == null ? 0 : closedCount.get();
      final long created = entry.getValue().get();

      final ServiceMetricEvent.Builder builder = ServiceMetricEvent.builder()
                                                                   .setDimension(ORIGIN_DIMENSION, key.get(0))
                                                                   .setDimension(CLIENT_TYPE_DIMENSION, key.get(1));
      emitter.emit(builder.setMetric(LIVE_METRIC, created - closed));
      emitter.emit(builder.setMetric(CREATED_METRIC, created - previousCreated.getOrDefault(key, 0L)));
      emitter.emit(builder.setMetric(CLOSED_METRIC, closed - previousClosed.getOrDefault(key, 0L)));
      previousCreated.put(key, created);
      previousClosed.put(key, closed);
    }
    return true;
  }
}
