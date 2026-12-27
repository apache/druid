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

package org.apache.druid.java.util.metrics;

import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.http.client.HttpClientInit;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Emits the live Netty event loop groups of this process and their threads, by the owner of the groups.
 * <ul>
 *   <li>Owner {@value #OWNER_DRUID_HTTP_CLIENT}: the groups of the Druid HTTP clients, from
 *   {@link HttpClientInit#liveEventLoopGroups()}. The threads are the live threads of these groups.</li>
 *   <li>Owner {@value #OWNER_AWS_SDK}: the groups of the AWS SDK Netty clients, found from the names of the live
 *   threads. A group whose threads have not started yet is not counted.</li>
 * </ul>
 */
public class NettyEventLoopGroupMonitor extends AbstractMonitor
{
  public static final String OWNER_DIMENSION = "owner";

  public static final String LIVE_METRIC = "netty/eventLoopGroup/live";
  public static final String THREADS_METRIC = "netty/eventLoopGroup/threads";

  public static final String OWNER_DRUID_HTTP_CLIENT = "druidHttpClient";
  public static final String OWNER_AWS_SDK = "awsSdk";

  /**
   * The name prefix of the event loop threads of the AWS SDK. The SDK names these threads
   * {@code aws-java-sdk-NettyEventLoop-<group>-<thread>}.
   */
  static final String AWS_SDK_THREAD_NAME_PREFIX = "aws-java-sdk-NettyEventLoop-";

  private final IntSupplier druidHttpClientGroups;
  private final Supplier<List<String>> liveThreadNames;

  public NettyEventLoopGroupMonitor()
  {
    this(HttpClientInit::liveEventLoopGroups, NettyEventLoopGroupMonitor::liveThreadNames);
  }

  @VisibleForTesting
  NettyEventLoopGroupMonitor(IntSupplier druidHttpClientGroups, Supplier<List<String>> liveThreadNames)
  {
    this.druidHttpClientGroups = druidHttpClientGroups;
    this.liveThreadNames = liveThreadNames;
  }

  @Override
  public boolean doMonitor(ServiceEmitter emitter)
  {
    int druidHttpClientThreads = 0;
    int awsSdkThreads = 0;
    final Set<String> awsSdkGroups = new HashSet<>();

    for (String name : liveThreadNames.get()) {
      if (name.startsWith(HttpClientInit.WORKER_THREAD_NAME_PREFIX)) {
        druidHttpClientThreads++;
      } else if (name.startsWith(AWS_SDK_THREAD_NAME_PREFIX)) {
        awsSdkThreads++;
        final int groupEnd = name.indexOf('-', AWS_SDK_THREAD_NAME_PREFIX.length());
        if (groupEnd > AWS_SDK_THREAD_NAME_PREFIX.length()) {
          awsSdkGroups.add(name.substring(AWS_SDK_THREAD_NAME_PREFIX.length(), groupEnd));
        }
      }
    }

    emit(emitter, OWNER_DRUID_HTTP_CLIENT, druidHttpClientGroups.getAsInt(), druidHttpClientThreads);
    emit(emitter, OWNER_AWS_SDK, awsSdkGroups.size(), awsSdkThreads);
    return true;
  }

  private static void emit(ServiceEmitter emitter, String owner, int groups, int threads)
  {
    final ServiceMetricEvent.Builder builder = ServiceMetricEvent.builder().setDimension(OWNER_DIMENSION, owner);
    emitter.emit(builder.setMetric(LIVE_METRIC, groups));
    emitter.emit(builder.setMetric(THREADS_METRIC, threads));
  }

  /**
   * Returns the names of the live platform threads of this JVM. The call does not collect stack traces.
   */
  private static List<String> liveThreadNames()
  {
    final ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
    final List<String> names = new ArrayList<>();
    for (ThreadInfo info : threadBean.getThreadInfo(threadBean.getAllThreadIds())) {
      // A thread that ended after getAllThreadIds() has no info.
      if (info != null) {
        names.add(info.getThreadName());
      }
    }
    return names;
  }
}
