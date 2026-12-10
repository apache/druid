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

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Predicates;
import com.google.inject.Provider;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.guice.ServerViewModule.BloomFilterHttpClient;
import org.apache.druid.guice.annotations.EscalatedClient;
import org.apache.druid.guice.annotations.Smile;
import org.apache.druid.java.util.common.concurrent.ScheduledExecutorFactory;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.http.client.HttpClient;

/**
 */
public class FilteredHttpServerInventoryViewProvider implements FilteredServerInventoryViewProvider
{
  @JacksonInject
  @NotNull
  @EscalatedClient
  HttpClient httpClient;

  @JacksonInject
  @NotNull
  @BloomFilterHttpClient
  private Provider<HttpClient> bloomHttpClient;

  @JacksonInject
  @NotNull
  @Smile
  ObjectMapper smileMapper;

  @JacksonInject
  @NotNull
  HttpServerInventoryViewConfig config;

  @JacksonInject
  @NotNull
  private DruidNodeDiscoveryProvider druidNodeDiscoveryProvider;

  @JacksonInject
  @NotNull
  private ScheduledExecutorFactory executorFactory;

  @JacksonInject
  @NotNull
  private ServiceEmitter serviceEmitter;

  @Override
  public HttpServerInventoryView get()
  {
    return new HttpServerInventoryView(
        smileMapper,
        httpClient,
        druidNodeDiscoveryProvider,
        Predicates.alwaysFalse(),
        config,
        serviceEmitter,
        executorFactory,
        "FilteredHttpServerInventoryView",
        config.getSegmentBloomFilterCacheBytes() == 0 ? null : bloomHttpClient.get()
    );
  }
}
