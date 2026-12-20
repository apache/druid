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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.net.HostAndPort;
import com.google.inject.Binder;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.servlet.GuiceFilter;
import com.sun.jersey.guice.spi.container.servlet.GuiceContainer;
import org.apache.calcite.avatica.Meta;
import org.apache.calcite.avatica.remote.Service;
import org.apache.commons.io.IOUtils;
import org.apache.druid.common.exception.AllowedRegexErrorResponseTransformStrategy;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.common.utils.SocketUtil;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.guice.Jerseys;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.guice.LifecycleModule;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.guice.annotations.Smile;
import org.apache.druid.guice.http.DruidHttpClientConfig;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.URIs;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.java.util.common.lifecycle.Lifecycle;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.query.DefaultGenericQueryMetricsFactory;
import org.apache.druid.query.DefaultQueryMetrics;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.Druids;
import org.apache.druid.query.GenericQueryMetricsFactory;
import org.apache.druid.query.MapQueryToolChestWarehouse;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.QueryException;
import org.apache.druid.query.QueryMetrics;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.any.StringAnyAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.lookup.LookupExtractorFactoryContainer;
import org.apache.druid.query.lookup.LookupExtractorFactoryContainerProvider;
import org.apache.druid.query.lookup.LookupModule;
import org.apache.druid.query.lookup.RegisteredLookupExtractionFn;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.server.initialization.BaseJettyTest;
import org.apache.druid.server.initialization.HttpServerCompression;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.initialization.jetty.JettyServerInitUtils;
import org.apache.druid.server.initialization.jetty.JettyServerInitializer;
import org.apache.druid.server.initialization.jetty.RequestHeaderContextFilterHolder;
import org.apache.druid.server.log.NoopRequestLogger;
import org.apache.druid.server.log.RequestLogger;
import org.apache.druid.server.metrics.NoopServiceEmitter;
import org.apache.druid.server.router.QueryHostFinder;
import org.apache.druid.server.router.RendezvousHashAvaticaConnectionBalancer;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthenticatorMapper;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.system.module.SystemTableModule;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.sql.http.SqlQuery;
import org.easymock.EasyMock;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.client.Response;
import org.eclipse.jetty.client.Result;
import org.eclipse.jetty.ee8.servlet.DefaultServlet;
import org.eclipse.jetty.ee8.servlet.ServletContextHandler;
import org.eclipse.jetty.ee8.servlet.ServletHolder;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.io.EofException;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import javax.servlet.ReadListener;
import javax.servlet.ServletInputStream;
import javax.servlet.ServletOutputStream;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

public class AsyncQueryForwardingServletTest extends BaseJettyTest
{
  private static final String RESPONSE_CONTEXT = "{\"missingSegments\":[]}";

  private static int port1;
  private static int port2;

  @Override
  @BeforeEach
  public void setup() throws Exception
  {
    setProperties();
    Injector injector = setupInjector();
    final DruidNode node = injector.getInstance(Key.get(DruidNode.class, Self.class));
    port = node.getPlaintextPort();
    port1 = SocketUtil.findOpenPortFrom(port + 1);
    port2 = SocketUtil.findOpenPortFrom(port1 + 1);

    lifecycle = injector.getInstance(Lifecycle.class);
    lifecycle.start();
    ClientHolder holder = injector.getInstance(ClientHolder.class);
    client = holder.getClient();
  }

  @Override
  protected Injector setupInjector()
  {
    return ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(), ImmutableList.<Module>of(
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
                binder.bind(JettyServerInitializer.class).to(ProxyJettyServerInit.class).in(LazySingleton.class);
                binder.bind(AuthorizerMapper.class).toInstance(
                    new AuthorizerMapper(null)
                    {

                      @Override
                      public Authorizer getAuthorizer(String name)
                      {
                        return new AllowAllAuthorizer(null);
                      }
                    }
                );
                Jerseys.addResource(binder, SlowResource.class);
                Jerseys.addResource(binder, ExceptionResource.class);
                Jerseys.addResource(binder, DefaultResource.class);
                Jerseys.addResource(binder, ResponseContextResource.class);
                LifecycleModule.register(binder, Server.class);
              }
            }
        )
    );
  }

  @Test
  public void testProxyGzipCompression() throws Exception
  {
    final URL url = URIs.toURL("http://localhost:" + port + "/proxy/default");

    final HttpURLConnection get = (HttpURLConnection) url.openConnection();
    get.setRequestProperty("Accept-Encoding", "gzip");
    Assertions.assertEquals("gzip", get.getContentEncoding());

    final HttpURLConnection post = (HttpURLConnection) url.openConnection();
    post.setRequestProperty("Accept-Encoding", "gzip");
    post.setRequestMethod("POST");
    Assertions.assertEquals("gzip", post.getContentEncoding());

    final HttpURLConnection getNoGzip = (HttpURLConnection) url.openConnection();
    Assertions.assertNotEquals("gzip", getNoGzip.getContentEncoding());

    final HttpURLConnection postNoGzip = (HttpURLConnection) url.openConnection();
    postNoGzip.setRequestMethod("POST");
    Assertions.assertNotEquals("gzip", postNoGzip.getContentEncoding());
  }

  @Test
  public void testProxyResponseContextHeader() throws Exception
  {
    final URL url = URI.create("http://localhost:" + port + "/proxy/response-context").toURL();
    final HttpURLConnection get = (HttpURLConnection) url.openConnection();
    get.setRequestProperty("X-Druid-Trace-Id", "caller");

    Assertions.assertEquals(DEFAULT_RESPONSE_CONTENT, IOUtils.toString(get.getInputStream(), StandardCharsets.UTF_8));
    Assertions.assertEquals(RESPONSE_CONTEXT, get.getHeaderField(QueryResource.HEADER_RESPONSE_CONTEXT));
    Assertions.assertEquals("caller", get.getHeaderField("X-Druid-Trace-Id"));
  }

  @Test
  @Timeout(value = 60, threadMode = ThreadMode.SEPARATE_THREAD)
  public void testDeleteBroadcast() throws Exception
  {
    CountDownLatch latch = new CountDownLatch(2);
    makeTestDeleteServer(port1, latch).start();
    makeTestDeleteServer(port2, latch).start();

    final URL url = URIs.toURL("http://localhost:" + port + "/druid/v2/abc123");
    final HttpURLConnection post = (HttpURLConnection) url.openConnection();
    post.setRequestMethod("DELETE");
    int code = post.getResponseCode();
    Assertions.assertEquals(200, code);

    latch.await();
  }

  /**
   * Cancelling a node query that a Broker sent to this Router while gathering system-table rows dispatches the
   * cancellation to the Router-local query resource, where the query runs.
   */
  @Test
  public void testNodeQueryCancellationIsDispatchedLocally() throws Exception
  {
    assertDelete("/druid/v2/" + SystemTableDataSource.NODE_QUERY_ID_PREFIX + "query-id", true, true);
  }

  /**
   * Node query cancellations are forwarded like any other unless the Druid engine is enabled for system tables.
   */
  @Test
  public void testNodeQueryCancellationIsForwardedWhenDruidEngineForSystemTablesIsDisabled() throws Exception
  {
    assertDelete("/druid/v2/" + SystemTableDataSource.NODE_QUERY_ID_PREFIX + "query-id", false, false);
  }

  /**
   * Other cancellations are forwarded to the Brokers.
   */
  @Test
  public void testOtherCancellationIsForwarded() throws Exception
  {
    assertDelete("/druid/v2/query-id", true, false);
  }

  /**
   * The Router answers native system-table queries with its own rows.
   * A Router-local system table query reports the length of its reserialized body, not the original request body.
   * The original body is padded with whitespace, so the two lengths differ.
   */
  @Test
  public void testLocalSystemTableQueryUsesReserializedBodyLength() throws Exception
  {
    final byte[] originalBody = paddedSystemTableQueryBody();
    final HttpServletRequest request = systemTableQueryRequest(originalBody);
    Mockito.when(request.getContentLength()).thenReturn(originalBody.length);
    Mockito.when(request.getContentLengthLong()).thenReturn((long) originalBody.length);
    Mockito.when(request.getHeader(HttpHeader.CONTENT_LENGTH.asString()))
           .thenReturn(String.valueOf(originalBody.length));

    final HttpServletRequest reserializedRequest = serviceLocalSystemTableQuery(request);

    final byte[] reserializedBody = IOUtils.toByteArray(reserializedRequest.getInputStream());
    Assertions.assertNotEquals(originalBody.length, reserializedBody.length);
    Assertions.assertEquals(reserializedBody.length, reserializedRequest.getContentLength());
    Assertions.assertEquals(reserializedBody.length, reserializedRequest.getContentLengthLong());
    Assertions.assertEquals(
        String.valueOf(reserializedBody.length),
        reserializedRequest.getHeader(HttpHeader.CONTENT_LENGTH.asString())
    );
    Assertions.assertEquals(
        Collections.singletonList(String.valueOf(reserializedBody.length)),
        Collections.list(reserializedRequest.getHeaders(HttpHeader.CONTENT_LENGTH.asString()))
    );
    Assertions.assertEquals(
        reserializedBody.length,
        reserializedRequest.getIntHeader(HttpHeader.CONTENT_LENGTH.asString())
    );
  }

  /**
   * A Router-local system table query keeps the caller's identity and isn't marked as authorized, so the Router's
   * local {@code QueryResource} authorizes the caller as any other node would.
   */
  @Test
  public void testLocalSystemTableQueryKeepsCallerIdentityAndIsNotMarkedAuthorized() throws Exception
  {
    final HttpServletRequest request = systemTableQueryRequest(paddedSystemTableQueryBody());
    final AuthenticationResult caller = new AuthenticationResult("caller", "basic", "basic", null);
    Mockito.when(request.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT)).thenReturn(caller);

    final HttpServletRequest localRequest = serviceLocalSystemTableQuery(request);

    Assertions.assertSame(caller, localRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT));
    // The request is a mock, so getAttribute returns the stub even after a setAttribute: verify no call replaces it.
    Mockito.verify(request, Mockito.never())
           .setAttribute(Mockito.eq(AuthConfig.DRUID_AUTHENTICATION_RESULT), Mockito.any());
    Mockito.verify(request, Mockito.never())
           .setAttribute(Mockito.eq(AuthConfig.DRUID_AUTHORIZATION_CHECKED), Mockito.any());
  }

  /**
   * Returns a native Scan on {@code sys.server_properties}, padded with whitespace.
   */
  private static byte[] paddedSystemTableQueryBody() throws IOException
  {
    final Query<?> query = Druids.newScanQueryBuilder()
                                  .dataSource(new SystemTableDataSource("server_properties"))
                                  .eternityInterval()
                                  .build();
    return StringUtils.toUtf8("  " + TestHelper.makeJsonMapper().writeValueAsString(query) + "  ");
  }

  /**
   * Returns a mocked POST to {@code /druid/v2} with the given JSON body, authenticated as {@code caller}.
   */
  private static HttpServletRequest systemTableQueryRequest(final byte[] body) throws IOException
  {
    final ByteArrayInputStream input = new ByteArrayInputStream(body);
    final ServletInputStream requestInputStream = new ServletInputStream()
    {
      @Override
      public boolean isFinished()
      {
        return input.available() == 0;
      }

      @Override
      public boolean isReady()
      {
        return true;
      }

      @Override
      public void setReadListener(final ReadListener readListener)
      {
        // Synchronous in-memory request body.
      }

      @Override
      public int read()
      {
        return input.read();
      }
    };
    final HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getContentType()).thenReturn(MediaType.APPLICATION_JSON);
    Mockito.when(request.getRequestURI()).thenReturn("/druid/v2");
    Mockito.when(request.getMethod()).thenReturn("POST");
    Mockito.when(request.getInputStream()).thenReturn(requestInputStream);
    Mockito.when(request.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(new AuthenticationResult("caller", "basic", "basic", null));
    return request;
  }

  /**
   * Services the request with a Router that runs native system-table queries itself, and returns the request that the
   * Router passed to its local query resource.
   */
  private static HttpServletRequest serviceLocalSystemTableQuery(final HttpServletRequest request) throws Exception
  {
    final ObjectMapper objectMapper = TestHelper.makeJsonMapper();
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        objectMapper,
        TestHelper.makeSmileMapper(),
        Mockito.mock(QueryHostFinder.class),
        null,
        null,
        NoopServiceEmitter.instance(),
        NoopRequestLogger.instance(),
        new DefaultGenericQueryMetricsFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        enableDruidEngineForSystemTablesProperties(true),
        new ServerConfig()
    );
    final GuiceContainer localQueryContainer = Mockito.mock(GuiceContainer.class);
    servlet.setLocalQueryContainer(localQueryContainer);
    servlet.setSystemTableDataProviders(Map.of("server_properties", Mockito.mock(SystemTableDataProvider.class)));
    final HttpServletResponse response = Mockito.mock(HttpServletResponse.class);

    servlet.service(request, response);

    final ArgumentCaptor<HttpServletRequest> localRequest = ArgumentCaptor.forClass(HttpServletRequest.class);
    Mockito.verify(localQueryContainer).service(localRequest.capture(), Mockito.same(response));
    return localRequest.getValue();
  }

  /**
   * A query that the Router can't run by itself goes to a Broker: a query on a subquery of a system table, which the
   * Broker runs, or a query on a system table that the Router doesn't serve, such as {@code sys.segments}.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("forwardedSystemTableQueries")
  public void testSystemTableQueryIsForwarded(final Query<?> query) throws Exception
  {
    final ObjectMapper objectMapper = TestHelper.makeJsonMapper();
    final byte[] body = objectMapper.writeValueAsBytes(query);
    final ByteArrayInputStream input = new ByteArrayInputStream(body);
    final ServletInputStream requestInputStream = new ServletInputStream()
    {
      @Override
      public boolean isFinished()
      {
        return input.available() == 0;
      }

      @Override
      public boolean isReady()
      {
        return true;
      }

      @Override
      public void setReadListener(final ReadListener readListener)
      {
        // Synchronous in-memory request body.
      }

      @Override
      public int read()
      {
        return input.read();
      }
    };
    final QueryHostFinder hostFinder = Mockito.mock(QueryHostFinder.class);
    Mockito.when(hostFinder.pickServer(Mockito.any())).thenReturn(new TestServer("http", "localhost", 8082));
    final AtomicInteger proxyCalls = new AtomicInteger();
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        objectMapper,
        TestHelper.makeSmileMapper(),
        hostFinder,
        null,
        null,
        NoopServiceEmitter.instance(),
        NoopRequestLogger.instance(),
        new DefaultGenericQueryMetricsFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        enableDruidEngineForSystemTablesProperties(true),
        new ServerConfig()
    )
    {
      @Override
      protected void doService(final HttpServletRequest request, final HttpServletResponse response)
      {
        proxyCalls.incrementAndGet();
      }
    };
    final GuiceContainer localQueryContainer = Mockito.mock(GuiceContainer.class);
    servlet.setLocalQueryContainer(localQueryContainer);
    servlet.setSystemTableDataProviders(Map.of("server_properties", Mockito.mock(SystemTableDataProvider.class)));

    final HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getContentType()).thenReturn(MediaType.APPLICATION_JSON);
    Mockito.when(request.getRequestURI()).thenReturn("/druid/v2/");
    Mockito.when(request.getMethod()).thenReturn("POST");
    Mockito.when(request.getInputStream()).thenReturn(requestInputStream);
    Mockito.when(request.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(new AuthenticationResult("caller", "basic", "basic", null));

    servlet.service(request, Mockito.mock(HttpServletResponse.class));

    Mockito.verifyNoInteractions(localQueryContainer);
    Assertions.assertEquals(1, proxyCalls.get());
  }

  private static Stream<Arguments> forwardedSystemTableQueries()
  {
    return Stream.of(
        Arguments.of(
            Named.of(
                "subquery",
                Druids.newScanQueryBuilder()
                      .dataSource(
                          new QueryDataSource(
                              Druids.newScanQueryBuilder()
                                    .dataSource(new SystemTableDataSource("server_properties"))
                                    .eternityInterval()
                                    .build()
                          )
                      )
                      .eternityInterval()
                      .build()
            )
        ),
        Arguments.of(
            Named.of(
                "table not served by the Router",
                Druids.newScanQueryBuilder()
                      .dataSource(new SystemTableDataSource("segments"))
                      .eternityInterval()
                      .build()
            )
        )
    );
  }

  private static Properties enableDruidEngineForSystemTablesProperties(final boolean enabled)
  {
    final Properties properties = new Properties();
    properties.setProperty(SystemTableModule.ENABLE_DRUID_ENGINE_FOR_SYSTEM_TABLES_PROPERTY, String.valueOf(enabled));
    return properties;
  }

  private void assertDelete(
      final String requestURI,
      final boolean enableDruidEngineForSystemTables,
      final boolean expectedLocal
  ) throws Exception
  {
    final QueryHostFinder hostFinder = Mockito.mock(QueryHostFinder.class);
    final org.apache.druid.client.selector.Server defaultServer =
        new TestServer("http", "localhost", 8082);
    Mockito.when(hostFinder.pickDefaultServer()).thenReturn(defaultServer);
    Mockito.when(hostFinder.getAllServers()).thenReturn(List.of(defaultServer));

    final AtomicInteger proxyCalls = new AtomicInteger();
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        TestHelper.makeJsonMapper(),
        TestHelper.makeSmileMapper(),
        hostFinder,
        null,
        null,
        NoopServiceEmitter.instance(),
        NoopRequestLogger.instance(),
        new DefaultGenericQueryMetricsFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        enableDruidEngineForSystemTablesProperties(enableDruidEngineForSystemTables),
        new ServerConfig()
    )
    {
      @Override
      protected void doService(final HttpServletRequest request, final HttpServletResponse response)
      {
        proxyCalls.incrementAndGet();
      }
    };
    final GuiceContainer localQueryContainer = Mockito.mock(GuiceContainer.class);
    servlet.setLocalQueryContainer(localQueryContainer);

    final HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    final HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
    Mockito.when(request.getContentType()).thenReturn(MediaType.APPLICATION_JSON);
    Mockito.when(request.getRequestURI()).thenReturn(requestURI);
    Mockito.when(request.getMethod()).thenReturn("DELETE");
    Mockito.when(request.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(new AuthenticationResult("alice", "allow", "external", null));

    servlet.service(request, response);

    if (expectedLocal) {
      final ArgumentCaptor<HttpServletRequest> localRequest = ArgumentCaptor.forClass(HttpServletRequest.class);
      Mockito.verify(localQueryContainer).service(localRequest.capture(), Mockito.same(response));
      Assertions.assertEquals("", localRequest.getValue().getServletPath());
      Assertions.assertEquals(request.getRequestURI(), localRequest.getValue().getPathInfo());
    } else {
      Mockito.verifyNoInteractions(localQueryContainer);
    }
    Assertions.assertEquals(expectedLocal ? 0 : 1, proxyCalls.get());
  }

  @Test
  public void testSqlQueryProxy() throws Exception
  {
    final SqlQuery query = new SqlQuery(
        "SELECT * FROM foo",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.SQL_QUERY_ID, "dummy"),
        null
    );
    final QueryHostFinder hostFinder = EasyMock.createMock(QueryHostFinder.class);
    EasyMock.expect(hostFinder.findServerSql(
        query.withOverridenContext(QueryContext.ofMap(
            QueryContextParameters.SQL_QUERY_ID,
            "dummy",
            QueryContextParameters.QUERY_ID,
            "dummy"
        )))
    ).andReturn(new TestServer("http", "1.2.3.4", 9999)).once();
    EasyMock.replay(hostFinder);

    Properties properties = new Properties();
    properties.setProperty("druid.router.sql.enable", "true");
    verifyServletCallsForQuery(query, true, false, hostFinder, properties, false);
  }

  @Test
  public void testQueryProxy() throws Exception
  {
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource("foo")
                                        .intervals("2000/P1D")
                                        .granularity(Granularities.ALL)
                                        .context(QueryContext.ofMap(QueryContextParameters.QUERY_ID, "dummy"))
                                        .build();

    final QueryHostFinder hostFinder = EasyMock.createMock(QueryHostFinder.class);
    EasyMock.expect(hostFinder.pickServer(query)).andReturn(new TestServer("http", "1.2.3.4", 9999)).once();
    EasyMock.replay(hostFinder);

    verifyServletCallsForQuery(query, false, false, hostFinder, new Properties(), false);
  }

  @Test
  public void testJDBCSqlProxy() throws Exception
  {
    final ImmutableMap<String, Object> jdbcRequest = ImmutableMap.of("connectionId", "dummy");

    final QueryHostFinder hostFinder = EasyMock.createMock(QueryHostFinder.class);
    EasyMock.expect(hostFinder.findServerAvatica("dummy"))
            .andReturn(new TestServer("http", "1.2.3.4", 9999))
            .once();
    EasyMock.replay(hostFinder);

    verifyServletCallsForQuery(jdbcRequest, false, true, hostFinder, new Properties(), false);
  }

  @Test
  public void testHandleExceptionWithFilterDisabled() throws Exception
  {
    String errorMessage = "test exception message";
    ServerConfig serverConfig = new ServerConfig();
    ArgumentCaptor<Exception> captor = captureExceptionHandledByServlet(
        serverConfig,
        (servlet, request, response, mapper)
            -> servlet.handleException(response, mapper, new IllegalStateException(errorMessage))
    );
    Assertions.assertTrue(captor.getValue() instanceof QueryException);
    Assertions.assertEquals("Unknown exception", ((QueryException) captor.getValue()).getErrorCode());
    Assertions.assertEquals(errorMessage, captor.getValue().getMessage());
    Assertions.assertEquals(IllegalStateException.class.getName(), ((QueryException) captor.getValue()).getErrorClass());
  }

  @Test
  public void testHandleExceptionWithFilterEnabled() throws Exception
  {
    String errorMessage = "test exception message";
    ServerConfig serverConfig = new ServerConfig() 
    {
      @Override
      public boolean isShowDetailedJettyErrors()
      {
        return true;
      }

      @Override
      public ErrorResponseTransformStrategy getErrorResponseTransformStrategy()
      {
        return new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of());
      }
    };
    ArgumentCaptor<Exception> captor = captureExceptionHandledByServlet(
        serverConfig,
        (servlet, request, response, mapper)
            -> servlet.handleException(response, mapper, new IllegalStateException(errorMessage))
    );
    Assertions.assertTrue(captor.getValue() instanceof QueryException);
    Assertions.assertEquals("Unknown exception", ((QueryException) captor.getValue()).getErrorCode());
    Assertions.assertNull(captor.getValue().getMessage());
    Assertions.assertNull(((QueryException) captor.getValue()).getErrorClass());
    Assertions.assertNull(((QueryException) captor.getValue()).getHost());
  }

  @Test
  public void testHandleExceptionWithFilterEnabledButMessageMatchAllowedRegex() throws Exception
  {
    String errorMessage = "test exception message";
    ServerConfig serverConfig = new ServerConfig()
    {
      @Override
      public boolean isShowDetailedJettyErrors()
      {
        return true;
      }

      @Override
      public ErrorResponseTransformStrategy getErrorResponseTransformStrategy()
      {
        return new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of("test .*"));
      }
    };
    ArgumentCaptor<Exception> captor = captureExceptionHandledByServlet(
        serverConfig,
        (servlet, request, response, mapper)
            -> servlet.handleException(response, mapper, new IllegalStateException(errorMessage))
    );
    Assertions.assertTrue(captor.getValue() instanceof QueryException);
    Assertions.assertEquals("Unknown exception", ((QueryException) captor.getValue()).getErrorCode());
    Assertions.assertEquals(errorMessage, captor.getValue().getMessage());
    Assertions.assertNull(((QueryException) captor.getValue()).getErrorClass());
    Assertions.assertNull(((QueryException) captor.getValue()).getHost());
  }

  @Test
  public void testHandleQueryParseExceptionWithFilterDisabled() throws Exception
  {
    String errorMessage = "test exception message";
    ServerConfig serverConfig = new ServerConfig();
    ArgumentCaptor<Exception> captor = captureExceptionHandledByServlet(
        serverConfig,
        (servlet, request, response, mapper)
            -> servlet.handleQueryParseException(request, response, mapper, new IOException(errorMessage), false)
    );
    Assertions.assertTrue(captor.getValue() instanceof QueryException);
    Assertions.assertEquals("Unknown exception", ((QueryException) captor.getValue()).getErrorCode());
    Assertions.assertEquals(errorMessage, captor.getValue().getMessage());
    Assertions.assertEquals(IOException.class.getName(), ((QueryException) captor.getValue()).getErrorClass());
  }

  @Test
  public void testHandleQueryParseExceptionWithFilterEnabled() throws Exception
  {
    String errorMessage = "test exception message";
    ServerConfig serverConfig = new ServerConfig() {
      @Override
      public boolean isShowDetailedJettyErrors()
      {
        return true;
      }

      @Override
      public ErrorResponseTransformStrategy getErrorResponseTransformStrategy()
      {
        return new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of());
      }
    };
    ArgumentCaptor<Exception> captor = captureExceptionHandledByServlet(
        serverConfig,
        (servlet, request, response, mapper)
            -> servlet.handleQueryParseException(request, response, mapper, new IOException(errorMessage), false)
    );
    Assertions.assertTrue(captor.getValue() instanceof QueryException);
    Assertions.assertEquals("Unknown exception", ((QueryException) captor.getValue()).getErrorCode());
    Assertions.assertNull(captor.getValue().getMessage());
    Assertions.assertNull(((QueryException) captor.getValue()).getErrorClass());
    Assertions.assertNull(((QueryException) captor.getValue()).getHost());
  }

  @Test
  public void testHandleQueryParseExceptionWithFilterEnabledButMessageMatchAllowedRegex() throws Exception
  {
    String errorMessage = "test exception message";
    ServerConfig serverConfig = new ServerConfig()
    {
      @Override
      public boolean isShowDetailedJettyErrors()
      {
        return true;
      }

      @Override
      public ErrorResponseTransformStrategy getErrorResponseTransformStrategy()
      {
        return new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of("test .*"));
      }
    };
    ArgumentCaptor<Exception> captor = captureExceptionHandledByServlet(
        serverConfig,
        (servlet, request, response, mapper)
            -> servlet.handleQueryParseException(request, response, mapper, new IOException(errorMessage), false)
    );
    Assertions.assertTrue(captor.getValue() instanceof QueryException);
    Assertions.assertEquals("Unknown exception", ((QueryException) captor.getValue()).getErrorCode());
    Assertions.assertEquals(errorMessage, captor.getValue().getMessage());
    Assertions.assertNull(((QueryException) captor.getValue()).getErrorClass());
    Assertions.assertNull(((QueryException) captor.getValue()).getHost());
  }

  @Test
  public void testNativeQueryProxyFailure() throws Exception
  {
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource("foo")
                                        .intervals("2000/P1D")
                                        .granularity(Granularities.ALL)
                                        .context(QueryContext.ofMap(QueryContextParameters.QUERY_ID, "dummy"))
                                        .build();

    final QueryHostFinder hostFinder = EasyMock.createMock(QueryHostFinder.class);
    EasyMock.expect(hostFinder.pickServer(query)).andReturn(new TestServer("http", "1.2.3.4", 9999)).once();
    EasyMock.replay(hostFinder);

    verifyServletCallsForQuery(query, false, false, hostFinder, new Properties(), true);
  }

  @Test
  public void testSqlQueryProxyFailure() throws Exception
  {
    final SqlQuery query = new SqlQuery(
        "SELECT * FROM foo",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.SQL_QUERY_ID, "dummy"),
        null
    );
    final QueryHostFinder hostFinder = EasyMock.createMock(QueryHostFinder.class);
    EasyMock.expect(hostFinder.findServerSql(
        query.withOverridenContext(QueryContext.ofMap(
            QueryContextParameters.SQL_QUERY_ID,
            "dummy",
            QueryContextParameters.QUERY_ID,
            "dummy"
        )))
    ).andReturn(new TestServer("http", "1.2.3.4", 9999)).once();
    EasyMock.replay(hostFinder);

    Properties properties = new Properties();
    properties.setProperty("druid.router.sql.enable", "true");
    verifyServletCallsForQuery(query, true, false, hostFinder, properties, true);
  }

  /**
   * A {@link GenericQueryMetricsFactory} that overrides no-op dimensions (e.g. identity) so tests can assert on them.
   */
  private static GenericQueryMetricsFactory makeRouterTestOverrideEmittingFactory()
  {
    return new GenericQueryMetricsFactory()
    {
      private DefaultQueryMetrics makeOverridingMetrics()
      {
        return new DefaultQueryMetrics()
        {
          @Override
          public void identity(String identity)
          {
            setDimension("identity", identity);
          }
        };
      }

      @Override
      public QueryMetrics<Query<?>> makeMetrics(Query<?> query)
      {
        DefaultQueryMetrics metrics = makeOverridingMetrics();
        metrics.query(query);
        return metrics;
      }

      @Override
      public QueryMetrics<Query<?>> makeMetrics()
      {
        return makeOverridingMetrics();
      }
    };
  }

  @Test
  public void testMetricsEmittedWithErrorStatusCodeButNoResultException() throws IOException
  {
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource("foo")
                                        .intervals("2000/P1D")
                                        .granularity(Granularities.ALL)
                                        .context(QueryContext.ofMap(QueryContextParameters.QUERY_ID, "test-query-504"))
                                        .build();

    final HttpServletRequest requestMock = Mockito.mock(HttpServletRequest.class);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.avaticaQuery")).thenReturn(null);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.query")).thenReturn(query);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.sqlQuery")).thenReturn(null);
    Mockito.when(requestMock.getRemoteAddr()).thenReturn("127.0.0.1");
    Mockito.when(requestMock.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(new AuthenticationResult("testUser", "basic", "basic", null));

    final Request proxyRequestMock = Mockito.mock(Request.class);
    final Response responseMock = Mockito.mock(Response.class);
    Mockito.when(responseMock.getStatus()).thenReturn(504); // Gateway Timeout
    Mockito.when(responseMock.getHeaders()).thenReturn(HttpFields.build());
    Mockito.when(responseMock.getRequest()).thenReturn(proxyRequestMock);

    final Result result = new Result(proxyRequestMock, responseMock)
    {
      @Override
      public Throwable getFailure()
      {
        return null; // No exception thrown
      }
    };

    final StubServiceEmitter stubServiceEmitter = StubServiceEmitter.createStarted();
    final RequestLogger requestLogger = Mockito.mock(RequestLogger.class);
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        TestHelper.makeJsonMapper(),
        TestHelper.makeSmileMapper(),
        null,
        null,
        null,
        stubServiceEmitter,
        requestLogger,
        makeRouterTestOverrideEmittingFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        new Properties(),
        new ServerConfig()
    );

    try {
      servlet.newProxyResponseListener(requestMock, null).onComplete(result);
    }
    catch (NullPointerException ignored) {
    }

    stubServiceEmitter.verifyEmitted("query/time", 1);
    Assertions.assertEquals("test-query-504", stubServiceEmitter.getEvents().get(0).toMap().get("id"));
    Assertions.assertEquals(
        504,
        stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
    );
    assertNativeQueryStatusCodeMatchesMetric(requestLogger, getEmittedStatusCode(stubServiceEmitter));
    Assertions.assertEquals("false", stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get("success"));
    Assertions.assertEquals("testUser", stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get("identity"));
  }

  @Test
  public void testOnCompleteWithClosedException()
  {
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource("foo")
                                        .intervals("2000/P1D")
                                        .granularity(Granularities.ALL)
                                        .context(QueryContext.ofMap(QueryContextParameters.QUERY_ID, "closed-test"))
                                        .build();

    final HttpServletRequest requestMock = Mockito.mock(HttpServletRequest.class);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.avaticaQuery")).thenReturn(null);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.query")).thenReturn(query);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.sqlQuery")).thenReturn(null);
    Mockito.when(requestMock.getRemoteAddr()).thenReturn("127.0.0.1");
    Mockito.when(requestMock.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(new AuthenticationResult("testUser", "basic", "basic", null));

    final Request proxyRequestMock = Mockito.mock(Request.class);
    final Response responseMock = Mockito.mock(Response.class);
    Mockito.when(responseMock.getStatus()).thenReturn(200); // Status OK
    Mockito.when(responseMock.getHeaders()).thenReturn(HttpFields.build());
    Mockito.when(responseMock.getRequest()).thenReturn(proxyRequestMock);

    // Result where connection is closed prematurely
    final Result result = new Result(proxyRequestMock, responseMock)
    {
      @Override
      public boolean isSucceeded()
      {
        return false;
      }

      @Override
      public Throwable getFailure()
      {
        return new EofException("Stream closed");
      }
    };

    final StubServiceEmitter stubServiceEmitter = StubServiceEmitter.createStarted();
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        TestHelper.makeJsonMapper(),
        TestHelper.makeSmileMapper(),
        null,
        null,
        null,
        stubServiceEmitter,
        NoopRequestLogger.instance(),
        makeRouterTestOverrideEmittingFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        new Properties(),
        new ServerConfig()
    );

    try {
      servlet.newProxyResponseListener(requestMock, null).onComplete(result);
    }
    catch (NullPointerException ignored) {
    }

    stubServiceEmitter.verifyEmitted("query/time", 1);
    Assertions.assertEquals("closed-test", stubServiceEmitter.getEvents().get(0).toMap().get("id"));
    Assertions.assertEquals(
        500,
        stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
    );
    Assertions.assertEquals("false", stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get("success"));
    Assertions.assertEquals("testUser", stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get("identity"));
  }

  @Test
  public void testOnFailureWithExceptionAndUnassignedStatusCode() throws IOException
  {
    final TimeseriesQuery query = Druids.newTimeseriesQueryBuilder()
                                        .dataSource("foo")
                                        .intervals("2000/P1D")
                                        .granularity(Granularities.ALL)
                                        .context(QueryContext.ofMap(QueryContextParameters.QUERY_ID, "zero-status-test"))
                                        .build();

    final HttpServletRequest requestMock = Mockito.mock(HttpServletRequest.class);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.avaticaQuery")).thenReturn(null);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.query")).thenReturn(query);
    Mockito.when(requestMock.getAttribute("org.apache.druid.proxy.sqlQuery")).thenReturn(null);
    Mockito.when(requestMock.getRemoteAddr()).thenReturn("127.0.0.1");
    Mockito.when(requestMock.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(new AuthenticationResult("testUser", "basic", "basic", null));

    final Response responseMock = Mockito.mock(Response.class);
    Mockito.when(responseMock.getStatus()).thenReturn(0); // Test unassigned http status code case from server
    Mockito.when(responseMock.getHeaders()).thenReturn(HttpFields.build());

    final StubServiceEmitter stubServiceEmitter = StubServiceEmitter.createStarted();
    final RequestLogger requestLogger = Mockito.mock(RequestLogger.class);
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        TestHelper.makeJsonMapper(),
        TestHelper.makeSmileMapper(),
        null,
        null,
        null,
        stubServiceEmitter,
        requestLogger,
        makeRouterTestOverrideEmittingFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        new Properties(),
        new ServerConfig()
    );

    try {
      servlet.newProxyResponseListener(requestMock, null)
             .onFailure(responseMock, new IOException("Connection reset by peer"));
    }
    catch (NullPointerException ignored) {
    }

    stubServiceEmitter.verifyEmitted("query/time", 1);
    Assertions.assertEquals("zero-status-test", stubServiceEmitter.getEvents().get(0).toMap().get("id"));
    Assertions.assertEquals(
        500, // Should default to 500 when status is 0
        stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
    );
    assertNativeQueryStatusCodeMatchesMetric(requestLogger, getEmittedStatusCode(stubServiceEmitter));
    Assertions.assertEquals("false", stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get("success"));
    Assertions.assertEquals("testUser", stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get("identity"));
  }


  @Test
  public void testNoParseExceptionOnGroupByWithFilteredAggregationOnLookups() throws Exception
  {
    class TestLookupReferenceManager implements LookupExtractorFactoryContainerProvider
    {
      @Override
      public Set<String> getAllLookupNames()
      {
        return null;
      }

      @Override
      public Optional<LookupExtractorFactoryContainer> get(String lookupName)
      {
        return Optional.empty();
      }

      @Override
      public String getCanonicalLookupName(String lookupName)
      {
        return lookupName;
      }
    }

    final TimeseriesQuery query =
        Druids.newTimeseriesQueryBuilder()
              .dataSource("foo")
              .intervals("2000/P1D")
              .aggregators(
                  Collections.singletonList(
                      new FilteredAggregatorFactory(
                          new StringAnyAggregatorFactory("stringAny", "col", 1024, true),
                          new SelectorDimFilter(
                              "test",
                              "1",
                              new RegisteredLookupExtractionFn(
                                  new TestLookupReferenceManager(),
                                  "somelookup",
                                  false,
                                  null,
                                  null,
                                  false
                              )
                          ),
                          "agg"
                      )))
              .granularity(Granularities.ALL)
              .context(QueryContext.ofMap(QueryContextParameters.QUERY_ID, "dummy"))
              .build();

    final QueryHostFinder hostFinder = EasyMock.createMock(QueryHostFinder.class);
    EasyMock.expect(hostFinder.pickServer(query)).andReturn(new TestServer("http", "1.2.3.4", 9999)).once();
    EasyMock.replay(hostFinder);

    final ObjectMapper jsonMapper =
        TestHelper.makeJsonMapper()
                  .registerModules(new LookupModule().getJacksonModules())
                  .setInjectableValues(
                      new InjectableValues.Std().addValue(
                          LookupExtractorFactoryContainerProvider.class,
                          new TestLookupReferenceManager()
                      )
                  );
    verifyServletCallsForQuery(query, false, false, hostFinder, new Properties(), false, jsonMapper);
  }

  private void verifyServletCallsForQuery(
      Object query,
      boolean isNativeSql,
      boolean isJDBCSql,
      QueryHostFinder hostFinder,
      Properties properties,
      boolean isFailure
  ) throws Exception
  {
    verifyServletCallsForQuery(query, isNativeSql, isJDBCSql, hostFinder, properties, isFailure, TestHelper.makeJsonMapper());
  }

  /**
   * Verifies that the Servlet calls the right methods the right number of times.
   */
  private void verifyServletCallsForQuery(
      Object query,
      boolean isNativeSql,
      boolean isJDBCSql,
      QueryHostFinder hostFinder,
      Properties properties,
      boolean isFailure,
      ObjectMapper jsonMapper
  ) throws Exception
  {
    final ByteArrayInputStream inputStream = new ByteArrayInputStream(jsonMapper.writeValueAsBytes(query));
    final ServletInputStream servletInputStream = new ServletInputStream()
    {
      private boolean finished;

      @Override
      public boolean isFinished()
      {
        return finished;
      }

      @Override
      public boolean isReady()
      {
        return true;
      }

      @Override
      public void setReadListener(final ReadListener readListener)
      {
        // do nothing
      }

      @Override
      public int read()
      {
        final int b = inputStream.read();
        if (b < 0) {
          finished = true;
        }
        return b;
      }
    };
    final HttpServletRequest requestMock = EasyMock.createMock(HttpServletRequest.class);
    EasyMock.expect(requestMock.getAttribute(RequestHeaderContextFilterHolder.class.getName()))
            .andReturn(Map.of("traceId", "router-trace"))
            .anyTimes();
    EasyMock.expect(requestMock.getContentType()).andReturn("application/json").anyTimes();
    requestMock.setAttribute("org.apache.druid.proxy.objectMapper", jsonMapper);
    EasyMock.expectLastCall();
    EasyMock.expect(requestMock.getRequestURI())
            .andReturn(isNativeSql ? "/druid/v2/sql" : (isJDBCSql ? "/druid/v2/sql/avatica" : "/druid/v2/"));
    EasyMock.expect(requestMock.getMethod()).andReturn("POST");
    if (isNativeSql) {
      SqlQuery sqlQuery = (SqlQuery) query;
      query = sqlQuery.withOverridenContext(QueryContext.ofMap(
          QueryContextParameters.SQL_QUERY_ID,
          "dummy",
          QueryContextParameters.QUERY_ID,
          "dummy"
      ));
    }
    requestMock.setAttribute(
        "org.apache.druid.proxy." + (isNativeSql ? "sqlQuery" : (isJDBCSql ? "avaticaQuery" : "query")),
        isJDBCSql ? jsonMapper.writeValueAsBytes(query) : query
    );
    EasyMock.expectLastCall();
    EasyMock.expect(requestMock.getInputStream()).andReturn(servletInputStream);

    // metrics related mocking
    EasyMock.expect(requestMock.getAttribute("org.apache.druid.proxy.avaticaQuery"))
            .andReturn(isJDBCSql ? query : null);
    EasyMock.expect(requestMock.getAttribute("org.apache.druid.proxy.query"))
            .andReturn(isJDBCSql ? null : (isNativeSql ? null : query));
    EasyMock.expect(requestMock.getAttribute("org.apache.druid.proxy.sqlQuery"))
            .andReturn(isJDBCSql ? null : (isNativeSql ? query : null));
    EasyMock.expect(requestMock.getRemoteAddr()).andReturn("0.0.0.0:0").times(isJDBCSql ? 1 : 2);
    requestMock.setAttribute("org.apache.druid.proxy.to.host", "1.2.3.4:9999");
    EasyMock.expectLastCall();
    requestMock.setAttribute("org.apache.druid.proxy.to.host.scheme", "http");
    EasyMock.expectLastCall();
    EasyMock.expect(requestMock.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT)).andReturn(new AuthenticationResult("userA", "basic", "basic", null));
    if (isFailure) {
      EasyMock.expect(requestMock.getRemoteAddr()).andReturn("0.0.0.0:0");
    }

    EasyMock.replay(requestMock);

    final AtomicLong didService = new AtomicLong();
    final Request proxyRequestMock = Mockito.spy(Request.class);
    Response response = new Response()
    {
      @Override
      public Request getRequest()
      {
        return null;
      }

      @Override
      public HttpVersion getVersion()
      {
        return null;
      }

      @Override
      public int getStatus()
      {
        return isFailure ? 500 : 200;
      }

      @Override
      public String getReason()
      {
        return "";
      }

      @Override
      public HttpFields getHeaders()
      {
        HttpFields.Mutable httpFields = HttpFields.build();
        if (isJDBCSql) {
          httpFields.add(new HttpField("X-Druid-SQL-Query-Id", "jdbcDummy"));
        } else if (isNativeSql) {
          httpFields.add(new HttpField("X-Druid-SQL-Query-Id", "dummy"));
        }
        return httpFields;
      }

      @Override
      public HttpFields getTrailers()
      {
        return null;
      }

      @Override
      public CompletableFuture<Boolean> abort(Throwable throwable)
      {
        return null;
      }
    };
    final Result result = new Result(proxyRequestMock, response);
    final StubServiceEmitter stubServiceEmitter = StubServiceEmitter.createStarted();
    final RequestLogger requestLogger = Mockito.mock(RequestLogger.class);
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
        new MapQueryToolChestWarehouse(ImmutableMap.of()),
        jsonMapper,
        TestHelper.makeSmileMapper(),
        hostFinder,
        null,
        null,
        stubServiceEmitter,
        requestLogger,
        new DefaultGenericQueryMetricsFactory(),
        new AuthenticatorMapper(ImmutableMap.of()),
        properties,
        new ServerConfig()
    )
    {
      @Override
      protected void doService(
          final HttpServletRequest request,
          final HttpServletResponse response
      )
      {
        didService.incrementAndGet();
      }
    };

    servlet.service(requestMock, null);

    // NPE is expected since the listener's onComplete calls the parent class' onComplete which fails due to
    // partial state of the servlet. Hence, only catching the exact exception to avoid possible errors.
    // Further, the metric assertions are also done to ensure that the metrics have emitted.
    try {
      if (isFailure) {
        servlet.newProxyResponseListener(requestMock, null).onFailure(response, new Throwable("Proxy failed"));
      } else {
        servlet.newProxyResponseListener(requestMock, null).onComplete(result);
      }
    }
    catch (NullPointerException ignored) {
    }
    stubServiceEmitter.verifyEmitted("query/time", 1);
    if (!isJDBCSql) {
      Assertions.assertEquals("dummy", stubServiceEmitter.getEvents().get(0).toMap().get("id"));
    }
    if (isFailure) {
      Assertions.assertEquals(
          500,
          stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
      );
    } else {
      Assertions.assertEquals(
          200,
          stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
      );
    }
    if (!isJDBCSql) {
      final RequestLogLine logged = assertStatusCodeMatchesMetric(
          requestLogger,
          isNativeSql,
          getEmittedStatusCode(stubServiceEmitter)
      );
      Assertions.assertEquals(
          "router-trace",
          (isNativeSql ? logged.getSqlQueryContext() : logged.getQuery().getContext()).get("traceId")
      );
    }

    // This test is mostly about verifying that the servlet calls the right methods the right number of times.
    EasyMock.verify(hostFinder, requestMock);
    Assertions.assertEquals(1, didService.get());
  }

  private static int getEmittedStatusCode(StubServiceEmitter stubServiceEmitter)
  {
    return (int) stubServiceEmitter.getMetricEvents("query/time").get(0).toMap().get(DruidMetrics.STATUS_CODE);
  }

  private static RequestLogLine assertStatusCodeMatchesMetric(
      RequestLogger requestLogger,
      boolean isSqlQuery,
      int metricStatusCode
  ) throws IOException
  {
    if (isSqlQuery) {
      final ArgumentCaptor<RequestLogLine> requestLogLineCaptor = ArgumentCaptor.forClass(RequestLogLine.class);
      Mockito.verify(requestLogger).logSqlQuery(requestLogLineCaptor.capture());
      assertStatusCode(requestLogLineCaptor.getValue(), metricStatusCode);
      return requestLogLineCaptor.getValue();
    } else {
      return assertNativeQueryStatusCodeMatchesMetric(requestLogger, metricStatusCode);
    }
  }

  private static RequestLogLine assertNativeQueryStatusCodeMatchesMetric(
      RequestLogger requestLogger,
      int metricStatusCode
  ) throws IOException
  {
    final ArgumentCaptor<RequestLogLine> requestLogLineCaptor = ArgumentCaptor.forClass(RequestLogLine.class);
    Mockito.verify(requestLogger).logNativeQuery(requestLogLineCaptor.capture());
    assertStatusCode(requestLogLineCaptor.getValue(), metricStatusCode);
    return requestLogLineCaptor.getValue();
  }

  private static void assertStatusCode(RequestLogLine requestLogLine, int metricStatusCode)
  {
    Assertions.assertEquals(
        metricStatusCode,
        requestLogLine.getQueryStats().getStats().get(DruidMetrics.STATUS_CODE)
    );
  }

  private static Server makeTestDeleteServer(int port, final CountDownLatch latch)
  {
    Server server = new Server(port);
    ServletContextHandler servletContextHandler = new ServletContextHandler();
    servletContextHandler.addServlet(new ServletHolder(new HttpServlet()
    {
      @Override
      protected void doDelete(HttpServletRequest req, HttpServletResponse resp)
      {
        latch.countDown();
        resp.setStatus(200);
      }
    }), "/default/*");

    server.setHandler(servletContextHandler);
    return server;
  }

  @Path("/response-context")
  public static class ResponseContextResource
  {
    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public javax.ws.rs.core.Response get(@Context final HttpServletRequest request)
    {
      return javax.ws.rs.core.Response.ok(DEFAULT_RESPONSE_CONTENT)
                                      .header("X-Druid-Trace-Id", request.getHeader("X-Druid-Trace-Id"))
                                      .header(QueryResource.HEADER_RESPONSE_CONTEXT, RESPONSE_CONTEXT)
                                      .build();
    }
  }

  public static class ProxyJettyServerInit implements JettyServerInitializer
  {

    private final DruidNode node;

    @Inject
    public ProxyJettyServerInit(@Self DruidNode node)
    {
      this.node = node;
    }

    @Override
    public void initialize(Server server, Injector injector)
    {
      final ServletContextHandler root = new ServletContextHandler(ServletContextHandler.SESSIONS);
      root.addServlet(new ServletHolder(new DefaultServlet()), "/*");

      final QueryHostFinder hostFinder = new QueryHostFinder(null, new RendezvousHashAvaticaConnectionBalancer())
      {
        @Override
        public org.apache.druid.client.selector.Server pickServer(Query query)
        {
          return new TestServer("http", "localhost", node.getPlaintextPort());
        }

        @Override
        public org.apache.druid.client.selector.Server pickDefaultServer()
        {
          return new TestServer("http", "localhost", node.getPlaintextPort());
        }

        @Override
        public Collection<org.apache.druid.client.selector.Server> getAllServers()
        {
          return ImmutableList.of(
              new TestServer("http", "localhost", node.getPlaintextPort()),
              new TestServer("http", "localhost", port1),
              new TestServer("http", "localhost", port2)
          );
        }
      };

      ObjectMapper jsonMapper = injector.getInstance(ObjectMapper.class);
      ServletHolder holder = new ServletHolder(
          new AsyncQueryForwardingServlet(
              new MapQueryToolChestWarehouse(ImmutableMap.of()),
              jsonMapper,
              injector.getInstance(Key.get(ObjectMapper.class, Smile.class)),
              hostFinder,
              injector.getProvider(HttpClient.class),
              injector.getInstance(DruidHttpClientConfig.class),
              NoopServiceEmitter.instance(),
              NoopRequestLogger.instance(),
              new DefaultGenericQueryMetricsFactory(),
              new AuthenticatorMapper(ImmutableMap.of()),
              new Properties(),
              new ServerConfig()
          )
          {
            @Override
            protected String rewriteURI(HttpServletRequest request, String scheme, String host)
            {
              String uri = super.rewriteURI(request, scheme, host);
              if (uri.contains("/druid/v2")) {
                return URI.create(StringUtils.replace(uri, "/druid/v2", "/default")).toString();
              }
              return URI.create(StringUtils.replace(uri, "/proxy", "")).toString();
            }
          });
      //NOTE: explicit maxThreads to workaround https://tickets.puppetlabs.com/browse/TK-152
      holder.setInitParameter("maxThreads", "256");
      root.addServlet(holder, "/proxy/*");
      root.addServlet(holder, "/druid/v2/*");
      JettyServerInitUtils.addExtensionFilters(root, injector);
      root.addFilter(GuiceFilter.class, "/slow/*", null);
      root.addFilter(GuiceFilter.class, "/default/*", null);
      root.addFilter(GuiceFilter.class, "/exception/*", null);
      root.addFilter(GuiceFilter.class, "/response-context/*", null);

      final Handler.Sequence handlerList = new Handler.Sequence();
      handlerList.setHandlers(
          JettyServerInitUtils.wrapWithCompressionHandler(
              root,
              HttpServerCompression.DEFAULT,
              List.of()
          )
      );
      server.setHandler(handlerList);
    }
  }

  @Test
  public void testRewriteURI()
  {

    // test params
    Assertions.assertEquals(
        "http://localhost:1234/some/path?param=1",
        AsyncQueryForwardingServlet.makeURI("http", "localhost:1234", "/some/path", "param=1")
    );

    // HttpServletRequest.getQueryString returns encoded form
    // use ascii representation in case URI is using non-ascii characters
    Assertions.assertEquals(
        "http://[2a00:1450:4007:805::1007]:1234/some/path?param=1&param2=%E2%82%AC",
        AsyncQueryForwardingServlet.makeURI(
            "http",
            HostAndPort.fromParts("2a00:1450:4007:805::1007", 1234).toString(),
            "/some/path",
            "param=1&param2=%E2%82%AC"
        )
    );

    // test null query
    Assertions.assertEquals(
        "http://localhost/",
        AsyncQueryForwardingServlet.makeURI("http", "localhost", "/", null)
    );

    // Test reWrite Encoded interval with timezone info
    // decoded parameters 1900-01-01T00:00:00.000+01.00 -> 1900-01-01T00:00:00.000+01:00
    Assertions.assertEquals(
        "http://localhost:1234/some/path?intervals=1900-01-01T00%3A00%3A00.000%2B01%3A00%2F3000-01-01T00%3A00%3A00.000%2B01%3A00",
        AsyncQueryForwardingServlet.makeURI(
            "http",
            "localhost:1234",
            "/some/path",
            "intervals=1900-01-01T00%3A00%3A00.000%2B01%3A00%2F3000-01-01T00%3A00%3A00.000%2B01%3A00"
        )
    );
  }

  @Test
  public void testGetAvaticaConnectionId() throws JsonProcessingException
  {
    final ObjectMapper mapper = new ObjectMapper();
    final String query = "SELECT someColumn FROM druid.someTable WHERE someColumn IS NOT NULL";
    final String connectionId = "000000-0000-0000-00000000";
    final int statementId = 1337;
    final int maxNumRows = 1000;

    final List<? extends Service.Request> jsonRequests = ImmutableList.of(
        new Service.CatalogsRequest(connectionId),
        new Service.SchemasRequest(connectionId, "druid", null),
        new Service.TablesRequest(connectionId, "druid", "druid", null, null),
        new Service.ColumnsRequest(connectionId, "druid", "druid", "someTable", null),
        new Service.PrepareAndExecuteRequest(
            connectionId,
            statementId,
            query,
            maxNumRows
        ),
        new Service.PrepareRequest(connectionId, query, maxNumRows),
        new Service.ExecuteRequest(
            new Meta.StatementHandle(connectionId, statementId, null),
            ImmutableList.of(),
            maxNumRows
        ),
        new Service.CloseStatementRequest(connectionId, statementId),
        new Service.CloseConnectionRequest(connectionId)
    );

    for (Service.Request request : jsonRequests) {
      final String json = mapper.writeValueAsString(request);
      Assertions.assertEquals(
          connectionId,
          AsyncQueryForwardingServlet.getAvaticaConnectionId(asMap(json, mapper)),
          StringUtils.format("Failed %s", json)
      );
    }
  }

  @Test
  public void testGetAvaticaProtobufConnectionId()
  {
    final String query = "SELECT someColumn FROM druid.someTable WHERE someColumn IS NOT NULL";
    final String connectionId = "000000-0000-0000-00000000";
    final int statementId = 1337;
    final int maxNumRows = 1000;

    final List<? extends Service.Request> avaticaRequests = ImmutableList.of(
        new Service.CatalogsRequest(connectionId),
        new Service.SchemasRequest(connectionId, "druid", null),
        new Service.TablesRequest(connectionId, "druid", "druid", null, null),
        new Service.ColumnsRequest(connectionId, "druid", "druid", "someTable", null),
        new Service.PrepareAndExecuteRequest(
            connectionId,
            statementId,
            query,
            maxNumRows
        ),
        new Service.PrepareRequest(connectionId, query, maxNumRows),
        new Service.ExecuteRequest(
            new Meta.StatementHandle(connectionId, statementId, null),
            ImmutableList.of(),
            maxNumRows
        ),
        new Service.CloseStatementRequest(connectionId, statementId),
        new Service.CloseConnectionRequest(connectionId)
    );


    for (Service.Request request : avaticaRequests) {
      Assertions.assertEquals(
          connectionId,
          AsyncQueryForwardingServlet.getAvaticaProtobufConnectionId(request),
          "failed"
      );
    }
  }

  private static Map<String, Object> asMap(String json, ObjectMapper mapper) throws JsonProcessingException
  {
    return mapper.readValue(json, JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT);
  }

  private static class TestServer implements org.apache.druid.client.selector.Server
  {

    private final String scheme;
    private final String address;
    private final int port;

    public TestServer(String scheme, String address, int port)
    {
      this.scheme = scheme;
      this.address = address;
      this.port = port;
    }

    @Override
    public String getScheme()
    {
      return scheme;
    }

    @Override
    public String getHost()
    {
      return address + ":" + port;
    }

    @Override
    public String getAddress()
    {
      return address;
    }

    @Override
    public int getPort()
    {
      return port;
    }
  }
  interface ServletTestAction
  {
    void execute(AsyncQueryForwardingServlet servlet, HttpServletRequest request, HttpServletResponse response, ObjectMapper mapper) throws Exception;
  }

  private ArgumentCaptor<Exception> captureExceptionHandledByServlet(ServerConfig serverConfig, ServletTestAction action) throws Exception
  {
    ObjectMapper mockMapper = Mockito.mock(ObjectMapper.class);
    HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
    ServletOutputStream outputStream = Mockito.mock(ServletOutputStream.class);
    Mockito.when(response.getOutputStream()).thenReturn(outputStream);
    final AsyncQueryForwardingServlet servlet = new AsyncQueryForwardingServlet(
            new MapQueryToolChestWarehouse(ImmutableMap.of()),
            mockMapper,
            TestHelper.makeSmileMapper(),
            null,
            null,
            null,
            NoopServiceEmitter.instance(),
            NoopRequestLogger.instance(),
            new DefaultGenericQueryMetricsFactory(),
            new AuthenticatorMapper(ImmutableMap.of()),
            new Properties(),
            serverConfig
    );
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT)).thenReturn(new AuthenticationResult("userA", "basic", "basic", null));
    action.execute(servlet, request, response, mockMapper);
    ArgumentCaptor<Exception> captor = ArgumentCaptor.forClass(Exception.class);
    Mockito.verify(mockMapper).writeValue(ArgumentMatchers.eq(outputStream), captor.capture());
    return captor;
  }
}
