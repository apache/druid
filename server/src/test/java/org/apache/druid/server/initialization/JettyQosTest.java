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

package org.apache.druid.server.initialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import io.netty.handler.codec.http.HttpMethod;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.guice.Jerseys;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.LifecycleModule;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.Request;
import org.apache.druid.java.util.http.client.response.StatusResponseHandler;
import org.apache.druid.java.util.http.client.response.StatusResponseHolder;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.initialization.jetty.JettyBindings;
import org.apache.druid.server.initialization.jetty.JettyServerInitializer;
import org.apache.druid.server.security.AuthTestUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.eclipse.jetty.ee8.servlets.QoSFilter;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;

import javax.servlet.FilterConfig;
import javax.servlet.ServletContext;
import java.util.Enumeration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;

public class JettyQosTest extends BaseJettyTest
{
  @Override
  protected Injector setupInjector()
  {
    return ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(),
        ImmutableList.<Module>of(
            new Module()
            {
              @Override
              public void configure(Binder binder)
              {
                JsonConfigProvider.bindInstance(
                    binder,
                    Key.get(DruidNode.class, Self.class),
                    new DruidNode("test", "localhost", false, null, null, true, false)
                );
                binder.bind(JettyServerInitializer.class).to(JettyServerInit.class).in(LazySingleton.class);
                Jerseys.addResource(binder, SlowResource.class);
                Jerseys.addResource(binder, ExceptionResource.class);
                Jerseys.addResource(binder, DefaultResource.class);
                binder.bind(AuthorizerMapper.class).toInstance(AuthTestUtils.TEST_AUTHORIZER_MAPPER);
                JettyBindings.addQosFilter(binder, "/slow/*", 2);
                final ServerConfig serverConfig = new ObjectMapper().convertValue(
                    ImmutableMap.of("numThreads", "2"),
                    ServerConfig.class
                );
                binder.bind(ServerConfig.class).toInstance(serverConfig);
                LifecycleModule.register(binder, Server.class);
              }
            }
        )
    );
  }

  @Test
  public void testNumThreads()
  {
    // Just make sure the injector stuff for this test is actually working.
    Assertions.assertEquals(
        10,
        ((QueuedThreadPool) server.getThreadPool()).getMaxThreads()
    );
  }

  @Test
  @Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testQoS() throws Exception
  {
    final int fastThreads = 20;
    final int slowThreads = 15;
    final int slowRequestsPerThread = 5;
    final int fastRequestsPerThread = 200;
    final HttpClient fastClient = new ClientHolder(fastThreads).getClient();
    final HttpClient slowClient = new ClientHolder(slowThreads).getClient();
    final ExecutorService fastPool = Execs.multiThreaded(fastThreads, "fast-%d");
    final ExecutorService slowPool = Execs.multiThreaded(slowThreads, "slow-%d");
    final CountDownLatch latch = new CountDownLatch(fastThreads * fastRequestsPerThread);
    final AtomicLong fastCount = new AtomicLong();
    final AtomicLong slowCount = new AtomicLong();
    final AtomicLong fastElapsed = new AtomicLong();
    final AtomicLong slowElapsed = new AtomicLong();

    for (int i = 0; i < slowThreads; i++) {
      slowPool.submit(new Runnable()
      {
        @Override
        public void run()
        {
          for (int i = 0; i < slowRequestsPerThread; i++) {
            long startTime = System.currentTimeMillis();
            try {
              ListenableFuture<StatusResponseHolder> go =
                  slowClient.go(
                      new Request(HttpMethod.GET, URIs.toURL("http://localhost:" + port + "/slow/hello")),
                      StatusResponseHandler.getInstance()
                  );
              go.get();
              slowCount.incrementAndGet();
              slowElapsed.addAndGet(System.currentTimeMillis() - startTime);
            }
            catch (InterruptedException e) {
              // BE COOL
            }
            catch (Exception e) {
              e.printStackTrace();
              throw new RuntimeException(e);
            }
          }
        }
      });
    }

    // wait for jetty server pool to completely fill up
    while (server.getThreadPool().getIdleThreads() != 0) {
      Thread.sleep(25);
    }

    for (int i = 0; i < fastThreads; i++) {
      fastPool.submit(new Runnable()
      {
        @Override
        public void run()
        {
          for (int i = 0; i < fastRequestsPerThread; i++) {
            long startTime = System.currentTimeMillis();
            try {
              ListenableFuture<StatusResponseHolder> go =
                  fastClient.go(
                      new Request(HttpMethod.GET, URIs.toURL("http://localhost:" + port + "/default")),
                    StatusResponseHandler.getInstance()
                  );
              go.get();
              fastCount.incrementAndGet();
              fastElapsed.addAndGet(System.currentTimeMillis() - startTime);
              latch.countDown();
            }
            catch (InterruptedException e) {
              // BE COOL
            }
            catch (Exception e) {
              e.printStackTrace();
              throw new RuntimeException(e);
            }
          }
        }
      });
    }

    // Wait for all fast requests to be served
    latch.await();

    slowPool.shutdownNow();
    fastPool.shutdown();

    // check that fast requests finished quickly
    Assertions.assertTrue(fastElapsed.get() / fastCount.get() < 500);
  }

  @Test
  public void testQoSFilterMaxTimeout()
  {
    QoSFilter filter = new QoSFilter();
    JettyBindings.QosFilterHolder qosFilterHolder = new JettyBindings.QosFilterHolder(new String[]{"/slow/*"}, 1,
                                                                                      Long.MAX_VALUE
    );
    filter.init(new QoSFilterConfig(qosFilterHolder));
    Assertions.assertEquals(Integer.MAX_VALUE, filter.getSuspendMs());
  }

  @Test
  public void testQoSFilterNoTimeout()
  {
    QoSFilter filter = new QoSFilter();
    JettyBindings.QosFilterHolder qosFilterHolder = new JettyBindings.QosFilterHolder(new String[]{"/slow/*"}, 1);
    filter.init(new QoSFilterConfig(qosFilterHolder));
    Assertions.assertEquals(-1, filter.getSuspendMs());
  }

  private static class QoSFilterConfig implements FilterConfig
  {
    private JettyBindings.QosFilterHolder qosFilterHolder;

    public QoSFilterConfig(JettyBindings.QosFilterHolder qosFilterHolder)
    {
      this.qosFilterHolder = qosFilterHolder;
    }

    @Override
    public String getFilterName()
    {
      return "dummy";
    }

    @Override
    public ServletContext getServletContext()
    {
      return null;
    }

    @Override
    public String getInitParameter(String name)
    {
      return qosFilterHolder.getInitParameters().get(name);
    }

    @Override
    public Enumeration<String> getInitParameterNames()
    {
      return Iterators.asEnumeration(qosFilterHolder.getInitParameters().keySet().iterator());
    }
  }
}
