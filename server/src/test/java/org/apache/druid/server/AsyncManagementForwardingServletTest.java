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

package org.apache.druid.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import com.google.inject.Key;
import org.apache.commons.io.IOUtils;
import org.apache.druid.common.utils.SocketUtil;
import org.apache.druid.discovery.DruidLeaderSelector;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.LifecycleModule;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.server.initialization.BaseJettyTest;
import org.apache.druid.server.initialization.HttpServerCompression;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.initialization.jetty.JettyServerInitUtils;
import org.apache.druid.server.initialization.jetty.JettyServerInitializer;
import org.apache.druid.server.security.AllowAllAuthenticator;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthenticationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.ee8.servlet.DefaultServlet;
import org.eclipse.jetty.ee8.servlet.ServletContextHandler;
import org.eclipse.jetty.ee8.servlet.ServletHolder;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class AsyncManagementForwardingServletTest extends BaseJettyTest
{
  private static final ExpectedRequest COORDINATOR_EXPECTED_REQUEST = new ExpectedRequest();
  private static final ExpectedRequest OVERLORD_EXPECTED_REQUEST = new ExpectedRequest();

  private static int coordinatorPort;
  private static int overlordPort;
  private static boolean isValidLeader;

  private Server coordinator;
  private Server overlord;

  private static class ExpectedRequest
  {
    private boolean called = false;
    private String path;
    private String query;
    private String method;
    private Map<String, String> headers;
    private String body;

    private void reset()
    {
      called = false;
      path = null;
      query = null;
      method = null;
      headers = null;
      body = null;
    }
  }

  @Override
  @BeforeEach
  public void setup() throws Exception
  {
    super.setup();

    coordinatorPort = SocketUtil.findOpenPortFrom(port + 1);
    overlordPort = SocketUtil.findOpenPortFrom(coordinatorPort + 1);

    coordinator = makeTestServer(coordinatorPort, COORDINATOR_EXPECTED_REQUEST);
    overlord = makeTestServer(overlordPort, OVERLORD_EXPECTED_REQUEST);

    coordinator.start();
    overlord.start();
    isValidLeader = true;
  }

  @AfterEach
  public void tearDown() throws Exception
  {
    try {
      coordinator.stop();
      overlord.stop();

      COORDINATOR_EXPECTED_REQUEST.reset();
      OVERLORD_EXPECTED_REQUEST.reset();
      isValidLeader = true;
    }
    finally {
      super.teardown();
    }
  }

  @Override
  protected Injector setupInjector()
  {
    return ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(),
        ImmutableList.of((binder) -> {
          JsonConfigProvider.bindInstance(
              binder,
              Key.get(DruidNode.class, Self.class),
              new DruidNode("test", "localhost", false, null, null, true, false)
          );
          binder.bind(JettyServerInitializer.class).to(ProxyJettyServerInit.class).in(LazySingleton.class);
          LifecycleModule.register(binder, Server.class);
        })
    );
  }

  @Test
  public void testCoordinatorDatasources() throws Exception
  {
    COORDINATOR_EXPECTED_REQUEST.path = "/druid/coordinator/v1/datasources";
    COORDINATOR_EXPECTED_REQUEST.method = "GET";
    COORDINATOR_EXPECTED_REQUEST.headers = ImmutableMap.of(
        "Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=", "X-Druid-Trace-Id", "caller"
    );

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d%s", port, COORDINATOR_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(COORDINATOR_EXPECTED_REQUEST.method);

    COORDINATOR_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertTrue(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorLoadStatus() throws Exception
  {
    COORDINATOR_EXPECTED_REQUEST.path = "/druid/coordinator/v1/loadstatus";
    COORDINATOR_EXPECTED_REQUEST.query = "full";
    COORDINATOR_EXPECTED_REQUEST.method = "GET";
    COORDINATOR_EXPECTED_REQUEST.headers = ImmutableMap.of("Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=");

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format(
            "http://localhost:%d%s?%s", port, COORDINATOR_EXPECTED_REQUEST.path, COORDINATOR_EXPECTED_REQUEST.query
        )).openConnection());
    connection.setRequestMethod(COORDINATOR_EXPECTED_REQUEST.method);

    COORDINATOR_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertTrue(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorEnable() throws Exception
  {
    COORDINATOR_EXPECTED_REQUEST.path = "/druid/coordinator/v1/datasources/myDatasource";
    COORDINATOR_EXPECTED_REQUEST.method = "POST";

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d%s", port, COORDINATOR_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(COORDINATOR_EXPECTED_REQUEST.method);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertTrue(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorDisable() throws Exception
  {
    COORDINATOR_EXPECTED_REQUEST.path = "/druid/coordinator/v1/datasources/myDatasource/intervals/2016-06-27_2016-06-28";
    COORDINATOR_EXPECTED_REQUEST.method = "DELETE";

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d%s", port, COORDINATOR_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(COORDINATOR_EXPECTED_REQUEST.method);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertTrue(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorProxyStatus() throws Exception
  {
    COORDINATOR_EXPECTED_REQUEST.path = "/status";
    COORDINATOR_EXPECTED_REQUEST.method = "GET";
    COORDINATOR_EXPECTED_REQUEST.headers = ImmutableMap.of("Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=");

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/coordinator%s", port, COORDINATOR_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(COORDINATOR_EXPECTED_REQUEST.method);

    COORDINATOR_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertTrue(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorProxySegments() throws Exception
  {
    COORDINATOR_EXPECTED_REQUEST.path = "/druid/coordinator/v1/metadata/datasources/myDatasource/segments";
    COORDINATOR_EXPECTED_REQUEST.method = "POST";
    COORDINATOR_EXPECTED_REQUEST.headers = ImmutableMap.of("Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=");
    COORDINATOR_EXPECTED_REQUEST.body = "[\"2012-01-01T00:00:00.000/2012-01-03T00:00:00.000\", \"2012-01-05T00:00:00.000/2012-01-07T00:00:00.000\"]";

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/coordinator%s", port, COORDINATOR_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(COORDINATOR_EXPECTED_REQUEST.method);

    COORDINATOR_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    connection.setDoOutput(true);
    OutputStream os = connection.getOutputStream();
    os.write(COORDINATOR_EXPECTED_REQUEST.body.getBytes(StandardCharsets.UTF_8));
    os.close();

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertTrue(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testOverlordPostTask() throws Exception
  {
    OVERLORD_EXPECTED_REQUEST.path = "/druid/indexer/v1/task";
    OVERLORD_EXPECTED_REQUEST.method = "POST";
    OVERLORD_EXPECTED_REQUEST.headers = ImmutableMap.of(
        "Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=",
        "Content-Type", "application/json"
    );
    OVERLORD_EXPECTED_REQUEST.body = "{\"type\": \"index\", \"spec\": \"stuffGoesHere\"}";

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d%s", port, OVERLORD_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(OVERLORD_EXPECTED_REQUEST.method);

    OVERLORD_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    connection.setDoOutput(true);
    OutputStream os = connection.getOutputStream();
    os.write(OVERLORD_EXPECTED_REQUEST.body.getBytes(StandardCharsets.UTF_8));
    os.close();

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertTrue(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testOverlordTaskStatus() throws Exception
  {
    OVERLORD_EXPECTED_REQUEST.path = "/druid/indexer/v1/task/myTaskId/status";
    OVERLORD_EXPECTED_REQUEST.method = "GET";
    OVERLORD_EXPECTED_REQUEST.headers = ImmutableMap.of(
        "Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=", "X-Druid-Trace-Id", "caller"
    );

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d%s", port, OVERLORD_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(OVERLORD_EXPECTED_REQUEST.method);

    OVERLORD_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertTrue(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testOverlordProxyLeader() throws Exception
  {
    OVERLORD_EXPECTED_REQUEST.path = "/druid/indexer/v1/leader";
    OVERLORD_EXPECTED_REQUEST.method = "GET";
    OVERLORD_EXPECTED_REQUEST.headers = ImmutableMap.of("Authorization", "Basic bXl1c2VyOm15cGFzc3dvcmQ=");

    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/overlord%s", port, OVERLORD_EXPECTED_REQUEST.path))
            .openConnection());
    connection.setRequestMethod(OVERLORD_EXPECTED_REQUEST.method);

    OVERLORD_EXPECTED_REQUEST.headers.forEach(connection::setRequestProperty);

    Assertions.assertEquals(200, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertTrue(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testProxyEnabledCheck() throws Exception
  {
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/enabled", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(200, connection.getResponseCode());
    byte[] bytes = new byte[connection.getContentLength()];
    Assertions.assertEquals(connection.getInputStream().read(bytes), connection.getContentLength());
    Assertions.assertEquals(ImmutableMap.of("enabled", true), new ObjectMapper().readValue(bytes, Map.class));
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testBadProxyDestination() throws Exception
  {
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/other/status", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(400, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorNoPath() throws Exception
  {
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/coordinator", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(403, connection.getResponseCode()); // proxy with no path is not allowed
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testOverlordNoPath() throws Exception
  {
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/overlord", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(403, connection.getResponseCode()); // proxy with no path is not allowed
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testCoordinatorLeaderUnknown() throws Exception
  {
    isValidLeader = false;
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/druid/coordinator/status", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(503, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testOverlordLeaderUnknown() throws Exception
  {
    isValidLeader = false;
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/druid/indexer/status", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(503, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
    isValidLeader = true;
  }

  @Test
  public void testUnsupportedProxyDestination() throws Exception
  {
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/proxy/other/status2", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(400, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  @Test
  public void testLocalRequest() throws Exception
  {
    HttpURLConnection connection = ((HttpURLConnection)
        URIs.toURL(StringUtils.format("http://localhost:%d/status", port)).openConnection());
    connection.setRequestMethod("GET");

    Assertions.assertEquals(404, connection.getResponseCode());
    Assertions.assertFalse(COORDINATOR_EXPECTED_REQUEST.called, "coordinator called");
    Assertions.assertFalse(OVERLORD_EXPECTED_REQUEST.called, "overlord called");
  }

  private static Server makeTestServer(int port, ExpectedRequest expectedRequest)
  {
    Server server = new Server(port);
    ServletContextHandler servletContextHandler = new ServletContextHandler();
    servletContextHandler.addServlet(new ServletHolder(new HttpServlet()
    {
      @Override
      protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException
      {
        handle(req, resp);
      }

      @Override
      protected void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException
      {
        handle(req, resp);
      }

      @Override
      protected void doPut(HttpServletRequest req, HttpServletResponse resp) throws IOException
      {
        handle(req, resp);
      }

      @Override
      protected void doDelete(HttpServletRequest req, HttpServletResponse resp) throws IOException
      {
        handle(req, resp);
      }

      private void handle(HttpServletRequest req, HttpServletResponse resp) throws IOException
      {
        boolean passed = expectedRequest.path.equals(req.getRequestURI());
        passed &= expectedRequest.query == null || expectedRequest.query.equals(req.getQueryString());
        passed &= expectedRequest.method.equals(req.getMethod());

        if (expectedRequest.headers != null) {
          for (Map.Entry<String, String> header : expectedRequest.headers.entrySet()) {
            passed &= header.getValue().equals(req.getHeader(header.getKey()));
          }
        }

        passed &= expectedRequest.body == null || expectedRequest.body.equals(IOUtils.toString(req.getReader()));

        expectedRequest.called = true;
        resp.setStatus(passed ? 200 : 400);
      }
    }), "/*");

    server.setHandler(servletContextHandler);
    return server;
  }

  public static class ProxyJettyServerInit implements JettyServerInitializer
  {
    @Override
    public void initialize(Server server, Injector injector)
    {
      final ServletContextHandler root = new ServletContextHandler(ServletContextHandler.SESSIONS);
      root.addServlet(new ServletHolder(new DefaultServlet()), "/*");

      final DruidLeaderSelector coordinatorLeaderSelector = new TestDruidLeaderSelector()
      {
        @Override
        public String getCurrentLeader()
        {
          if (isValidLeader) {
            return StringUtils.format("http://localhost:%d", coordinatorPort);
          } else {
            return null;
          }
        }
      };

      final DruidLeaderSelector overlordLeaderSelector = new TestDruidLeaderSelector()
      {
        @Override
        public String getCurrentLeader()
        {
          if (isValidLeader) {
            return StringUtils.format("http://localhost:%d", overlordPort);
          } else {
            return null;
          }
        }
      };

      ServletHolder holder = new ServletHolder(
          new AsyncManagementForwardingServlet(
              injector.getInstance(ObjectMapper.class),
              injector.getProvider(HttpClient.class),
              injector.getInstance(DruidHttpClientConfig.class),
              coordinatorLeaderSelector,
              overlordLeaderSelector,
              new AuthorizerMapper(ImmutableMap.of("allowAll", new AllowAllAuthorizer(null))),
              injector.getInstance(ServerConfig.class)
          )
      );

      //NOTE: explicit maxThreads to workaround https://tickets.puppetlabs.com/browse/TK-152
      holder.setInitParameter("maxThreads", "256");

      root.addServlet(holder, "/druid/coordinator/*");
      root.addServlet(holder, "/druid/indexer/*");
      root.addServlet(holder, "/proxy/*");

      AuthenticationUtils.addAuthenticationFilterChain(root, ImmutableList.of(new AllowAllAuthenticator()));
      JettyServerInitUtils.addExtensionFilters(root, injector);

      final Handler.Sequence handlerList = new Handler.Sequence(
          JettyServerInitUtils.wrapWithCompressionHandler(
              root,
              HttpServerCompression.DEFAULT,
              List.of()
          )
      );
      server.setHandler(handlerList);
    }
  }

  private static class TestDruidLeaderSelector implements DruidLeaderSelector
  {
    @Nullable
    @Override
    public String getCurrentLeader()
    {
      return null;
    }

    @Override
    public boolean isLeader()
    {
      return false;
    }

    @Override
    public int localTerm()
    {
      return 0;
    }

    @Override
    public void registerListener(Listener listener)
    {
    }

    @Override
    public void unregisterListener()
    {
    }
  }
}
