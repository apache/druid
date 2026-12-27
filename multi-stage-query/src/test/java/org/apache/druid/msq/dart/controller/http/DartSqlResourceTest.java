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

package org.apache.druid.msq.dart.controller.http;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.report.TaskReport;
import org.apache.druid.indexing.common.TaskLockType;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.msq.dart.controller.ControllerThreadPool;
import org.apache.druid.msq.dart.controller.DartControllerRegistry;
import org.apache.druid.msq.dart.controller.sql.DartQueryMaker;
import org.apache.druid.msq.dart.controller.sql.DartSqlClient;
import org.apache.druid.msq.dart.controller.sql.DartSqlClients;
import org.apache.druid.msq.dart.controller.sql.DartSqlEngine;
import org.apache.druid.msq.dart.guice.DartControllerConfig;
import org.apache.druid.msq.exec.Controller;
import org.apache.druid.msq.exec.ControllerContext;
import org.apache.druid.msq.exec.ControllerHolder;
import org.apache.druid.msq.indexing.MSQSpec;
import org.apache.druid.msq.indexing.error.CanceledFault;
import org.apache.druid.msq.indexing.error.InvalidNullByteFault;
import org.apache.druid.msq.indexing.error.MSQErrorReport;
import org.apache.druid.msq.indexing.error.MSQFaultUtils;
import org.apache.druid.msq.indexing.report.MSQStatusReport;
import org.apache.druid.msq.indexing.report.MSQTaskReport;
import org.apache.druid.msq.kernel.controller.ControllerQueryKernelConfig;
import org.apache.druid.msq.querykit.DataSourcePlanners;
import org.apache.druid.msq.querykit.MultiQueryKit;
import org.apache.druid.msq.sql.DartQueryKitSpecFactory;
import org.apache.druid.msq.test.MSQTestBase;
import org.apache.druid.msq.test.MSQTestControllerContext;
import org.apache.druid.msq.test.MSQTestOverlordServiceClient;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextConfig;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.ResponseContextConfig;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.log.NoopRequestLogger;
import org.apache.druid.server.mocks.MockAsyncContext;
import org.apache.druid.server.mocks.MockHttpServletResponse;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.sql.SqlLifecycleManager;
import org.apache.druid.sql.SqlToolbox;
import org.apache.druid.sql.calcite.planner.CalciteRulesManager;
import org.apache.druid.sql.calcite.planner.CatalogResolver;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.planner.PlannerFactory;
import org.apache.druid.sql.calcite.schema.DruidSchemaCatalogProvider;
import org.apache.druid.sql.calcite.schema.NoopDruidSchemaManager;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.calcite.view.NoopViewManager;
import org.apache.druid.sql.hook.DruidHookDispatcher;
import org.apache.druid.sql.http.EngineInfo;
import org.apache.druid.sql.http.GetQueriesResponse;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.sql.http.SqlEngineRegistry;
import org.apache.druid.sql.http.SqlQuery;
import org.apache.druid.sql.http.SqlResource;
import org.apache.druid.sql.http.SqlResourceQueryResultPusherFactory;
import org.apache.druid.sql.http.StandardQueryState;
import org.apache.druid.sql.http.SupportedEnginesResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Functional test of {@link SqlResource}, {@link DartSqlEngine}, and {@link DartQueryMaker}.
 * Other classes are mocked when possible.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class DartSqlResourceTest extends MSQTestBase
{
  private static final DruidNode SELF_NODE = new DruidNode("none", "localhost", false, 8080, -1, true, false);
  private static final String AUTHENTICATOR_NAME = "authn";
  private static final int MAX_CONTROLLERS = 1;

  /**
   * A user that is not a superuser.
   * See {@link CalciteTests#TEST_AUTHORIZER_MAPPER} for how this user is mapped.
   */
  private static final String REGULAR_USER_NAME = "regularUser";

  /**
   * A user that is not a superuser, and is different from {@link #REGULAR_USER_NAME}.
   * See {@link CalciteTests#TEST_AUTHORIZER_MAPPER} for how this user is mapped.
   */
  private static final String DIFFERENT_REGULAR_USER_NAME = "differentRegularUser";

  /**
   * Latch that cancellation tests can use to determine when a query is added to the {@link DartControllerRegistry},
   * and becomes cancelable.
   */
  private final CountDownLatch controllerRegistered = new CountDownLatch(1);

  // Objects created in setUp() below this line.

  private SqlResource sqlResource;
  private MSQTestControllerContext controllerContext;
  private DartControllerRegistry controllerRegistry;
  private ControllerThreadPool controllerThreadPool;
  private final StubServiceEmitter serviceEmitter = new StubServiceEmitter();
  private final StubServiceEmitter sqlServiceEmitter = new StubServiceEmitter();

  // Mocks below this line.

  /**
   * Mock for {@link DartSqlClients}, which is used in tests of {@link SqlResource#doGetRunningQueries}.
   */
  @Mock
  private DartSqlClients dartSqlClients;

  /**
   * Mock for {@link DartSqlClient}, which is used in tests of {@link SqlResource#doGetRunningQueries}.
   */
  @Mock
  private DartSqlClient dartSqlClient;

  /**
   * Mock http request.
   */
  @Mock
  private HttpServletRequest httpServletRequest;

  /**
   * Mock for test cases that need to make two requests.
   */
  @Mock
  private HttpServletRequest httpServletRequest2;

  @BeforeEach
  void setUp()
  {
    final DruidSchemaCatalogProvider schemaProvider = QueryFrameworkUtils.createMockRootSchemaProvider(
        CalciteTests.INJECTOR,
        queryFramework().conglomerate(),
        queryFramework().walker(),
        new PlannerConfig(),
        new NoopViewManager(),
        new NoopDruidSchemaManager(),
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        CatalogResolver.NULL_RESOLVER
    );

    final PlannerFactory plannerFactory = new PlannerFactory(
        schemaProvider,
        queryFramework().operatorTable(),
        queryFramework().macroTable(),
        PLANNER_CONFIG_DEFAULT,
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        objectMapper,
        CalciteTests.DRUID_SCHEMA_NAME,
        new CalciteRulesManager(ImmutableSet.of()),
        CalciteTests.createJoinableFactoryWrapper(),
        CatalogResolver.NULL_RESOLVER,
        new AuthConfig(),
        NoopPolicyEnforcer.instance(),
        new DruidHookDispatcher()
    );

    final SqlLifecycleManager lifecycleManager = new SqlLifecycleManager();
    final SqlToolbox toolbox = new SqlToolbox(
        null,
        plannerFactory,
        sqlServiceEmitter,
        NoopRequestLogger.instance(),
        QueryStackTests.DEFAULT_NOOP_SCHEDULER,
        lifecycleManager
    );

    final DartSqlEngine engine = new DartSqlEngine(
        controllerContext = new MSQTestControllerContext(
            "did2",
            objectMapper,
            injector,
            null /* not used in this test */,
            workerMemoryParameters,
            loadedSegmentsMetadata,
            TaskLockType.APPEND,
            QueryContext.empty(),
            serviceEmitter
        ) {
          @Override
          public String queryId()
          {
            return getQueryContext().get(QueryContextParameters.DART_QUERY_ID);
          }

          @Override
          public ControllerQueryKernelConfig queryKernelConfig(MSQSpec querySpec)
          {
            return super.queryKernelConfig(querySpec).toBuilder().workerIds(ImmutableList.of("some")).build();
          }
        },
        controllerRegistry = new DartControllerRegistry(new DartControllerConfig())
        {
          @Override
          public void register(ControllerHolder holder)
          {
            super.register(holder);
            controllerRegistered.countDown();
          }
        },
        objectMapper.convertValue(ImmutableMap.of(), DartControllerConfig.class),
        controllerThreadPool = new ControllerThreadPool(
            MoreExecutors.listeningDecorator(
                Execs.multiThreaded(
                    MAX_CONTROLLERS,
                    StringUtils.encodeForFormat(getClass().getSimpleName() + "-controller-exec")
                )
            ),
            Executors.newSingleThreadScheduledExecutor(
                Execs.makeThreadFactory(
                    StringUtils.encodeForFormat(getClass().getSimpleName() + "-controller-timeout")
                )
            )
        ),
        new DartQueryKitSpecFactory(new DataSourcePlanners(Map.of())),
        injector.getInstance(MultiQueryKit.class),
        new ServerConfig(),
        new DefaultQueryConfig(ImmutableMap.of("foo", "bar")),
        toolbox,
        dartSqlClients,
        QueryContextConfig.DEFAULT
    );

    sqlResource = new SqlResource(
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        lifecycleManager,
        new SqlEngineRegistry(Set.of(engine)),
        new SqlResourceQueryResultPusherFactory(
            objectMapper,
            new ServerConfig(),
            ResponseContextConfig.newConfig(false),
            SELF_NODE
        ),
        DefaultQueryConfig.NIL,
        new ServerConfig(),
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );

    // Setup mocks
    Mockito.when(dartSqlClients.getAllClients()).thenReturn(Collections.singletonList(dartSqlClient));
  }

  @AfterEach
  void tearDown() throws Exception
  {
    // shutdown(), not shutdownNow(), to ensure controllers stop timely on their own.
    controllerThreadPool.getRunExecutorService().shutdown();

    if (!controllerThreadPool.getRunExecutorService().awaitTermination(1, TimeUnit.MINUTES)) {
      throw new IAE("controllerExecutor.awaitTermination() timed out");
    }

    controllerContext.close();

    // Ensure that controllerRegistry has nothing in it at the conclusion of each test. Verifies that controllers
    // are fully cleaned up.
    Assertions.assertEquals(0, controllerRegistry.getAllControllers().size(), "controllerRegistry.getAllHolders().size()");
  }

  @Test
  public void test_getEnabled()
  {
    Response response = sqlResource.getSupportedEngines(httpServletRequest);
    Set<EngineInfo> supportedEngines = ((SupportedEnginesResponse) response.getEntity()).getEngines();
    Assertions.assertTrue(supportedEngines.contains(new EngineInfo(DartSqlEngine.NAME)));
  }

  /**
   * Test where a superuser calls {@link SqlResource#doGetRunningQueries} with selfOnly enabled.
   */
  @Test
  public void test_getRunningQueries_selfOnly_superUser()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(CalciteTests.TEST_SUPERUSER_NAME));

    final ControllerHolder holder = setUpMockRunningQuery(REGULAR_USER_NAME);

    Assertions.assertEquals(
        new GetQueriesResponse(Collections.singletonList(DartQueryInfo.fromControllerHolder(holder))),
        sqlResource.doGetRunningQueries(null, "", null, httpServletRequest).getEntity()
    );

    controllerRegistry.deregister(holder, null);
  }

  /**
   * Test where {@link #REGULAR_USER_NAME} and {@link #DIFFERENT_REGULAR_USER_NAME} issue queries, and
   * {@link #REGULAR_USER_NAME} calls {@link SqlResource#doGetRunningQueries} with selfOnly enabled.
   */
  @Test
  public void test_getRunningQueries_selfOnly_regularUser()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));

    final ControllerHolder holder = setUpMockRunningQuery(REGULAR_USER_NAME);
    final ControllerHolder holder2 = setUpMockRunningQuery(DIFFERENT_REGULAR_USER_NAME);

    // Regular users can see only their own queries, without authentication details.
    Assertions.assertEquals(2, controllerRegistry.getAllControllers().size());
    Assertions.assertEquals(
        new GetQueriesResponse(
            Collections.singletonList(DartQueryInfo.fromControllerHolder(holder).withoutAuthenticationResult())),
        sqlResource.doGetRunningQueries(null, "", null, httpServletRequest).getEntity()
    );

    controllerRegistry.deregister(holder, null);
    controllerRegistry.deregister(holder2, null);
  }

  /**
   * Test where a superuser calls {@link SqlResource#doGetRunningQueries} with selfOnly disabled.
   */
  @Test
  public void test_getRunningQueries_global_superUser()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(CalciteTests.TEST_SUPERUSER_NAME));

    // REGULAR_USER_NAME runs a query locally.
    final ControllerHolder localHolder = setUpMockRunningQuery(REGULAR_USER_NAME);

    // DIFFERENT_REGULAR_USER_NAME runs a query remotely.
    final DartQueryInfo remoteQueryInfo = new DartQueryInfo(
        "sid",
        "did2",
        "SELECT 2",
        "localhost:1002",
        AUTHENTICATOR_NAME,
        DIFFERENT_REGULAR_USER_NAME,
        DateTimes.of("2001"),
        StandardQueryState.RUNNING,
        null
    );
    Mockito.when(dartSqlClient.getQueries(true, false))
           .thenReturn(Futures.immediateFuture(new GetQueriesResponse(Collections.singletonList(remoteQueryInfo))));

    // With selfOnly = null, the endpoint returns both queries.
    Assertions.assertEquals(
        new GetQueriesResponse(
            ImmutableList.of(
                DartQueryInfo.fromControllerHolder(localHolder),
                remoteQueryInfo
            )
        ),
        sqlResource.doGetRunningQueries(null, null, null, httpServletRequest).getEntity()
    );

    controllerRegistry.deregister(localHolder, null);
  }

  /**
   * Test where a superuser calls {@link SqlResource#doGetRunningQueries} with selfOnly disabled, and where the
   * remote server has a problem.
   */
  @Test
  public void test_getRunningQueries_global_remoteError_superUser()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(CalciteTests.TEST_SUPERUSER_NAME));

    // REGULAR_USER_NAME runs a query locally.
    final ControllerHolder localHolder = setUpMockRunningQuery(REGULAR_USER_NAME);

    // Remote call fails.
    Mockito.when(dartSqlClient.getQueries(true, false))
           .thenReturn(Futures.immediateFailedFuture(new IOException("something went wrong")));

    // We only see local queries, because the remote call failed. (The entire call doesn't fail; we see what we
    // were able to fetch.)
    Assertions.assertEquals(
        new GetQueriesResponse(ImmutableList.of(DartQueryInfo.fromControllerHolder(localHolder))),
        sqlResource.doGetRunningQueries(null, null, null, httpServletRequest).getEntity()
    );

    controllerRegistry.deregister(localHolder, null);
  }

  /**
   * Test where {@link #REGULAR_USER_NAME} and {@link #DIFFERENT_REGULAR_USER_NAME} issue queries, and
   * {@link #REGULAR_USER_NAME} calls {@link SqlResource#doGetRunningQueries} with selfOnly disabled.
   */
  @Test
  public void test_getRunningQueries_global_regularUser()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));

    // REGULAR_USER_NAME runs a query locally.
    final ControllerHolder localHolder = setUpMockRunningQuery(REGULAR_USER_NAME);

    // DIFFERENT_REGULAR_USER_NAME runs a query remotely.
    final DartQueryInfo remoteQueryInfo = new DartQueryInfo(
        "sid",
        "did2",
        "SELECT 2",
        "localhost:1002",
        AUTHENTICATOR_NAME,
        DIFFERENT_REGULAR_USER_NAME,
        DateTimes.of("2000"),
        StandardQueryState.RUNNING,
        null
    );
    Mockito.when(dartSqlClient.getQueries(true, false))
           .thenReturn(Futures.immediateFuture(new GetQueriesResponse(Collections.singletonList(remoteQueryInfo))));

    // The endpoint returns only the query issued by REGULAR_USER_NAME.
    Assertions.assertEquals(
        new GetQueriesResponse(
            ImmutableList.of(DartQueryInfo.fromControllerHolder(localHolder).withoutAuthenticationResult())),
        sqlResource.doGetRunningQueries(null, null, null, httpServletRequest).getEntity()
    );

    controllerRegistry.deregister(localHolder, null);
  }

  /**
   * Test where {@link #REGULAR_USER_NAME} and {@link #DIFFERENT_REGULAR_USER_NAME} issue queries, and
   * {@link #DIFFERENT_REGULAR_USER_NAME} calls {@link SqlResource#doGetRunningQueries} with selfOnly disabled.
   */
  @Test
  public void test_getRunningQueries_global_differentRegularUser()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(DIFFERENT_REGULAR_USER_NAME));

    // REGULAR_USER_NAME runs a query locally.
    final ControllerHolder holder = setUpMockRunningQuery(REGULAR_USER_NAME);

    // DIFFERENT_REGULAR_USER_NAME runs a query remotely.
    final DartQueryInfo remoteQueryInfo = new DartQueryInfo(
        "sid",
        "did2",
        "SELECT 2",
        "localhost:1002",
        AUTHENTICATOR_NAME,
        DIFFERENT_REGULAR_USER_NAME,
        DateTimes.of("2000"),
        StandardQueryState.RUNNING,
        null
    );
    Mockito.when(dartSqlClient.getQueries(true, false))
           .thenReturn(Futures.immediateFuture(new GetQueriesResponse(Collections.singletonList(remoteQueryInfo))));

    // The endpoint returns only the query issued by DIFFERENT_REGULAR_USER_NAME.
    Assertions.assertEquals(
        new GetQueriesResponse(ImmutableList.of(remoteQueryInfo.withoutAuthenticationResult())),
        sqlResource.doGetRunningQueries(null, null, null, httpServletRequest).getEntity()
    );

    controllerRegistry.deregister(holder, null);
  }

  @Test
  public void test_doPost_regularUser()
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT 1 + 1",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());
    Assertions.assertEquals("[[2]]\n", StringUtils.fromUtf8(asyncResponse.baos.toByteArray()));
  }

  @Test
  public void test_doPost_informationSchema()
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(CalciteTests.TEST_SUPERUSER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());
    Assertions.assertEquals(
        "[[\"INFORMATION_SCHEMA\"],[\"druid\"],[\"lookup\"],[\"sys\"]]\n",
        StringUtils.fromUtf8(asyncResponse.baos.toByteArray())
    );
  }

  @Test
  public void test_doPost_sysTableJoinedToDatasource()
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(CalciteTests.TEST_SUPERUSER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        StringUtils.format(
            "SELECT s.segment_id, f.dim1 FROM sys.segments AS s, %s AS f",
            CalciteTests.DATASOURCE1
        ),
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    // 501 Not Implemented.
    final Response response = sqlResource.doPost(sqlQuery, httpServletRequest);
    Assertions.assertEquals(501, response.getStatus());
  }

  @Test
  public void test_doPost_regularUser_unauthorizedTable()
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        StringUtils.format("SELECT * FROM \"%s\"", CalciteTests.FORBIDDEN_DATASOURCE),
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    // 400 Bad Request: the table is not visible to this user, so it cannot be resolved.
    final Response response = sqlResource.doPost(sqlQuery, httpServletRequest);
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());

    final Map<String, Object> e = objectMapper.convertValue(
        response.getEntity(),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );

    Assertions.assertEquals("invalidInput", e.get("errorCode"));
    Assertions.assertEquals("INVALID_INPUT", e.get("category"));
    Assertions.assertTrue(((String) e.get("errorMessage")).startsWith("Object 'forbiddenDatasource' not found"));
  }

  @Test
  public void test_doPost_regularUser_runtimeError() throws IOException
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT U&'\\0000'",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), asyncResponse.getStatus());

    final Map<String, Object> e = objectMapper.readValue(
        asyncResponse.baos.toByteArray(),
        JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
    );

    Assertions.assertEquals("InvalidNullByte", e.get("errorCode"));
    Assertions.assertEquals("INVALID_INPUT", e.get("category"));
    Assertions.assertTrue(((String) e.get("errorMessage")).startsWith("InvalidNullByte: "));
  }

  @Test
  public void test_doPost_regularUser_fullReport() throws Exception
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT 1 + 1",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.FULL_REPORT, true, QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());

    final List<List<TaskReport.ReportMap>> reportMaps = objectMapper.readValue(
        asyncResponse.baos.toByteArray(),
        new TypeReference<>()
        {
        }
    );

    Assertions.assertEquals(1, reportMaps.size());
    final MSQTaskReport report =
        (MSQTaskReport) Iterables.getOnlyElement(Iterables.getOnlyElement(reportMaps)).get(MSQTaskReport.REPORT_KEY);
    final List<Object[]> results = report.getPayload().getResults().getResults();

    Assertions.assertEquals(1, results.size());
    Assertions.assertArrayEquals(new Object[]{2}, results.get(0));
  }

  @Test
  public void test_doPost_regularUser_fullReport_metricsShareQueryId() throws Exception
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT 1 + 1",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.FULL_REPORT, true, QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());

    final List<List<TaskReport.ReportMap>> reportMaps = objectMapper.readValue(
        asyncResponse.baos.toByteArray(),
        new TypeReference<>()
        {
        }
    );
    final MSQTaskReport report =
        (MSQTaskReport) Iterables.getOnlyElement(Iterables.getOnlyElement(reportMaps)).get(MSQTaskReport.REPORT_KEY);
    final String dartQueryId = report.getTaskId();

    // SQL metrics and controller query metrics both carry the dartQueryId as queryId, so they can be correlated.
    final Map<String, Object> sqlEvent =
        Iterables.getOnlyElement(sqlServiceEmitter.getMetricEvents("sqlQuery/time")).getUserDims();
    Assertions.assertEquals(dartQueryId, sqlEvent.get(DruidMetrics.QUERY_ID));

    final Map<String, Object> controllerEvent = Iterables.getOnlyElement(
        serviceEmitter.getMetricEvents("query/time")
                      .stream()
                      .map(ServiceMetricEvent::getUserDims)
                      .filter(dims -> MSQTestOverlordServiceClient.METRIC_CONTROLLER_TASK_TYPE.equals(
                          dims.get(MSQTestOverlordServiceClient.TEST_METRIC_DIMENSION)
                      ))
                      .toList()
    );
    Assertions.assertEquals(dartQueryId, controllerEvent.get(DruidMetrics.ID));
    Assertions.assertEquals(dartQueryId, controllerEvent.get(DruidMetrics.QUERY_ID));
  }

  @Test
  public void test_doPost_queryTimeout() throws Exception
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT 1 + 1",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(
            QueryContextParameters.FULL_REPORT,
            true,
            QueryContextParameters.TIMEOUT,
            1L,
            QueryContextParameters.ENGINE,
            DartSqlEngine.NAME
        ),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());

    final List<List<TaskReport.ReportMap>> reportMaps = objectMapper.readValue(
        asyncResponse.baos.toByteArray(),
        new TypeReference<>()
        {
        }
    );

    Assertions.assertEquals(1, reportMaps.size());
    final MSQTaskReport report =
        (MSQTaskReport) Iterables.getOnlyElement(Iterables.getOnlyElement(reportMaps)).get(MSQTaskReport.REPORT_KEY);
    final MSQStatusReport statusReport = report.getPayload().getStatus();

    Assertions.assertEquals(TaskState.FAILED, statusReport.getStatus());
    Assertions.assertEquals(CanceledFault.timeout(), statusReport.getErrorReport().getFault());
  }

  @Test
  public void test_doPost_regularUser_runtimeError_fullReport() throws Exception
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT U&'\\0000'",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.FULL_REPORT, true, QueryContextParameters.ENGINE, DartSqlEngine.NAME),
        Collections.emptyList()
    );

    Assertions.assertNull(sqlResource.doPost(sqlQuery, httpServletRequest));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());

    final List<List<TaskReport.ReportMap>> reportMaps = objectMapper.readValue(
        asyncResponse.baos.toByteArray(),
        new TypeReference<>()
        {
        }
    );

    Assertions.assertEquals(1, reportMaps.size());
    final MSQTaskReport report =
        (MSQTaskReport) Iterables.getOnlyElement(Iterables.getOnlyElement(reportMaps)).get(MSQTaskReport.REPORT_KEY);
    final MSQErrorReport errorReport = report.getPayload().getStatus().getErrorReport();
    Assertions.assertNotNull(errorReport);
    Assertions.assertInstanceOf(InvalidNullByteFault.class, errorReport.getFault());
  }

  @Test
  public void test_doPost_regularUser_thenCancelQuery() throws Exception
  {
    run_test_doPost_regularUser_fullReport_thenCancelQuery(false);
  }

  @Test
  public void test_doPost_regularUser_fullReport_thenCancelQuery() throws Exception
  {
    run_test_doPost_regularUser_fullReport_thenCancelQuery(true);
  }

  /**
   * Helper for {@link #test_doPost_regularUser_thenCancelQuery()} and
   * {@link #test_doPost_regularUser_fullReport_thenCancelQuery()}. We need to do cancellation tests with and
   * without the "fullReport" parameter, because {@link DartQueryMaker} has a separate pathway for each one.
   */
  private void run_test_doPost_regularUser_fullReport_thenCancelQuery(final boolean fullReport) throws Exception
  {
    final MockAsyncContext asyncContext = new MockAsyncContext();
    final MockHttpServletResponse asyncResponse = new MockHttpServletResponse();
    asyncContext.response = asyncResponse;

    // POST SQL query request.
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));
    Mockito.when(httpServletRequest.startAsync())
           .thenReturn(asyncContext);

    // Cancellation request.
    Mockito.doReturn(makeAuthenticationResult(REGULAR_USER_NAME))
           .when(httpServletRequest2)
           .getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT);

    // Block up the controllerExecutor so the controller runs long enough to cancel it.
    final Future<?> sleepFuture = controllerThreadPool.getRunExecutorService().submit(() -> {
      try {
        Thread.sleep(3_600_000);
      }
      catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    });

    final String sqlQueryId = UUID.randomUUID().toString();
    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT 1 + 1",
        ResultFormat.ARRAY,
        false,
        false,
        false,
        QueryContext.ofMap(
            QueryContextParameters.SQL_QUERY_ID,
            sqlQueryId,
            QueryContextParameters.FULL_REPORT,
            fullReport,
            QueryContextParameters.ENGINE,
            DartSqlEngine.NAME
        ),
        Collections.emptyList()
    );

    final ExecutorService doPostExec = Execs.singleThreaded("do-post-exec-%s");
    final Future<Response> doPostFuture;
    try {
      // Run doPost in a separate thread. There are now three threads:
      // 1) The controllerExecutor thread, which is blocked up by sleepFuture.
      // 2) The doPostExec thread, which has a doPost in there, blocking on controllerExecutor.
      // 3) The current main test thread, which continues on and which will issue the cancellation request.
      doPostFuture = doPostExec.submit(() -> sqlResource.doPost(sqlQuery, httpServletRequest));
      controllerRegistered.await();

      // Issue cancellation request.
      final Response cancellationResponse = sqlResource.cancelQuery(sqlQueryId, httpServletRequest2);
      Assertions.assertEquals(Response.Status.ACCEPTED.getStatusCode(), cancellationResponse.getStatus());

      // Now that the cancellation request has been accepted, we can cancel the sleepFuture and allow the
      // controller to be canceled.
      sleepFuture.cancel(true);
      doPostExec.shutdown();
    }
    catch (Throwable e) {
      doPostExec.shutdownNow();
      throw e;
    }

    if (!doPostExec.awaitTermination(1, TimeUnit.MINUTES)) {
      throw new ISE("doPost timed out");
    }

    // Wait for the SQL POST to come back.
    Assertions.assertNull(doPostFuture.get());

    if (fullReport) {
      // Buffered report path -- should get a cancellation error in the report.
      Assertions.assertEquals(Response.Status.OK.getStatusCode(), asyncResponse.getStatus());

      final List<List<TaskReport.ReportMap>> reportMaps = objectMapper.readValue(
          asyncResponse.baos.toByteArray(),
          new TypeReference<>() {}
      );

      final MSQTaskReport report = (MSQTaskReport) Iterables.getOnlyElement(Iterables.getOnlyElement(reportMaps)).get(MSQTaskReport.REPORT_KEY);
      final MSQStatusReport statusReport = report.getPayload().getStatus();

      Assertions.assertEquals(TaskState.FAILED, statusReport.getStatus());
      Assertions.assertEquals(CanceledFault.userRequest(), statusReport.getErrorReport().getFault());

    } else {
      // Streaming path -- should get a serialized DruidException.
      Assertions.assertEquals(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), asyncResponse.getStatus());

      // Ensure MSQ fault (CanceledFault) is properly translated to a DruidException and then properly serialized.
      final Map<String, Object> e = objectMapper.readValue(
          asyncResponse.baos.toByteArray(),
          JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT
      );
      Assertions.assertEquals("Canceled", e.get("errorCode"));
      Assertions.assertEquals("CANCELED", e.get("category"));
      Assertions.assertEquals(
          MSQFaultUtils.generateMessageWithErrorCode(CanceledFault.userRequest()),
          e.get("errorMessage")
      );
    }
  }

  @Test
  public void test_cancelQuery_regularUser_unknownQuery()
  {
    Mockito.when(httpServletRequest.getAttribute(AuthConfig.DRUID_AUTHENTICATION_RESULT))
           .thenReturn(makeAuthenticationResult(REGULAR_USER_NAME));

    final Response cancellationResponse = sqlResource.cancelQuery("nonexistent", httpServletRequest);
    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), cancellationResponse.getStatus());
  }

  /**
   * Add a mock {@link ControllerHolder} to {@link #controllerRegistry}, with a query run by the given user.
   * Used by methods that test {@link SqlResource#doGetRunningQueries}.
   *
   * @return the mock holder
   */
  private ControllerHolder setUpMockRunningQuery(final String identity)
  {
    final Controller controller = Mockito.mock(Controller.class);
    final ControllerContext controllerContext = Mockito.mock(ControllerContext.class);
    Mockito.when(controller.queryId()).thenReturn("did_" + identity);
    Mockito.when(controller.getControllerContext()).thenReturn(controllerContext);
    Mockito.when(controllerContext.selfNode()).thenReturn(Mockito.mock(DruidNode.class));

    final AuthenticationResult authenticationResult = makeAuthenticationResult(identity);
    final ControllerHolder holder = new ControllerHolder(
        controller,
        "sid",
        "SELECT 1",
        authenticationResult,
        DateTimes.of("2000")
    );

    controllerRegistry.register(holder);
    return holder;
  }

  /**
   * Create an {@link AuthenticationResult} with {@link AuthenticationResult#getAuthenticatedBy()} set to
   * {@link #AUTHENTICATOR_NAME}.
   */
  private static AuthenticationResult makeAuthenticationResult(final String identity)
  {
    return new AuthenticationResult(identity, null, AUTHENTICATOR_NAME, Collections.emptyMap());
  }
}
