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

package org.apache.druid.sql.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.calcite.avatica.SqlType;
import org.apache.druid.common.exception.AllowedRegexErrorResponseTransformStrategy;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.common.exception.NoErrorResponseTransformStrategy;
import org.apache.druid.common.guava.SettableSupplier;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.error.ErrorResponse;
import org.apache.druid.error.QueryExceptionCompat;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.NonnullPair;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.guava.LazySequence;
import org.apache.druid.java.util.common.guava.Sequence;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.DruidMetrics;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryCapacityExceededException;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.QueryException;
import org.apache.druid.query.QueryRunnerFactoryConglomerate;
import org.apache.druid.query.QueryTimeoutException;
import org.apache.druid.query.QueryUnsupportedException;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.context.QueryContextConfig;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.policy.NoopPolicyEnforcer;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.QueryResource;
import org.apache.druid.server.QueryResponse;
import org.apache.druid.server.QueryScheduler;
import org.apache.druid.server.QueryStackTests;
import org.apache.druid.server.ResponseContextConfig;
import org.apache.druid.server.RunningQueryRegistry;
import org.apache.druid.server.SpecificSegmentsQuerySegmentWalker;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.server.log.TestRequestLogger;
import org.apache.druid.server.mocks.MockHttpServletRequest;
import org.apache.druid.server.mocks.MockHttpServletResponse;
import org.apache.druid.server.scheduling.HiLoQueryLaningStrategy;
import org.apache.druid.server.scheduling.ManualQueryPrioritizationStrategy;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.ForbiddenException;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.sql.DirectStatement;
import org.apache.druid.sql.HttpStatement;
import org.apache.druid.sql.PreparedStatement;
import org.apache.druid.sql.SqlLifecycleManager;
import org.apache.druid.sql.SqlQueryPlus;
import org.apache.druid.sql.SqlStatementFactory;
import org.apache.druid.sql.SqlToolbox;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.planner.CalciteRulesManager;
import org.apache.druid.sql.calcite.planner.CatalogResolver;
import org.apache.druid.sql.calcite.planner.DruidOperatorTable;
import org.apache.druid.sql.calcite.planner.DruidPlanner;
import org.apache.druid.sql.calcite.planner.PlannerConfig;
import org.apache.druid.sql.calcite.planner.PlannerFactory;
import org.apache.druid.sql.calcite.planner.PlannerResult;
import org.apache.druid.sql.calcite.run.NativeSqlEngine;
import org.apache.druid.sql.calcite.schema.DruidSchemaCatalogProvider;
import org.apache.druid.sql.calcite.util.CalciteTestBase;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.hook.DruidHookDispatcher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.StreamingOutput;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@SuppressWarnings("ALL")
public class SqlResourceTest extends CalciteTestBase
{
  public static final DruidNode DUMMY_DRUID_NODE = new DruidNode("dummy", "dummy", false, 1, null, true, false);
  public static final ResponseContextConfig TEST_RESPONSE_CONTEXT_CONFIG = ResponseContextConfig.newConfig(false);

  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();
  private static final String DUMMY_SQL_QUERY_ID = "dummy";
  // Timeout to allow (rapid) debugging, while not blocking tests with errors.
  private static final int WAIT_TIMEOUT_SECS = 60;
  private static final AuthenticationResult AUTHENTICATED_USER_AUTH_RESULT =
      new AuthenticationResult("authenticatedUser", AuthConfig.ALLOW_ALL_NAME, AuthConfig.ALLOW_ALL_NAME, null);
  private static final Consumer<DirectStatement> NULL_ACTION = s -> {
  };

  private static final List<String> EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS =
      Arrays.asList("__time", "dim1", "dim2", "dim3", "cnt", "m1", "m2", "unique_dim1", "EXPR$8");

  private static final List<String> EXPECTED_TYPES_FOR_RESULT_FORMAT_TESTS =
      Arrays.asList("LONG", "STRING", "STRING", "STRING", "LONG", "FLOAT", "DOUBLE", "COMPLEX<hyperUnique>", "STRING");

  private static final List<String> EXPECTED_SQL_TYPES_FOR_RESULT_FORMAT_TESTS =
      Arrays.asList("TIMESTAMP", "VARCHAR", "VARCHAR", "VARCHAR", "BIGINT", "FLOAT", "DOUBLE", "OTHER", "VARCHAR");

  private static Closer staticCloser = Closer.create();
  private static QueryRunnerFactoryConglomerate conglomerate;

  private static SpecificSegmentsQuerySegmentWalker walker;
  private static QueryScheduler scheduler;

  private Closer resourceCloser;
  private TestRequestLogger testRequestLogger;
  private SqlResource resource;
  private MockHttpServletRequest req;
  private ListeningExecutorService executorService;
  private SqlLifecycleManager lifecycleManager;
  private NativeSqlEngine engine;
  private SqlStatementFactory sqlStatementFactory;
  private ErrorResponseTransformStrategy errorResponseTransformStrategy;
  private StubServiceEmitter stubServiceEmitter;

  private CountDownLatch lifecycleAddLatch;
  private final SettableSupplier<NonnullPair<CountDownLatch, Boolean>> validateAndAuthorizeLatchSupplier = new SettableSupplier<>();
  private final SettableSupplier<NonnullPair<CountDownLatch, Boolean>> planLatchSupplier = new SettableSupplier<>();
  private final SettableSupplier<NonnullPair<CountDownLatch, Boolean>> executeLatchSupplier = new SettableSupplier<>();
  private final SettableSupplier<Function<Sequence<Object[]>, Sequence<Object[]>>> sequenceMapFnSupplier = new SettableSupplier<>();
  private final SettableSupplier<ResponseContext> responseContextSupplier = new SettableSupplier<>();
  private Consumer<DirectStatement> onExecute = NULL_ACTION;

  private static final AtomicReference<Supplier<Void>> SCHEDULER_BAGGAGE = new AtomicReference<>();

  @BeforeAll
  public static void setupClass(@TempDir File tempDir)
  {
    conglomerate = QueryStackTests.createQueryRunnerFactoryConglomerate(staticCloser);
    scheduler = new QueryScheduler(
        5,
        ManualQueryPrioritizationStrategy.INSTANCE,
        new HiLoQueryLaningStrategy(40),
        // Enable total laning
        new ServerConfig(false)
    )
    {
      @Override
      public <T> Sequence<T> run(Query<?> query, Sequence<T> resultSequence)
      {
        return super.run(
            query,
            new LazySequence<>(() -> {
              SCHEDULER_BAGGAGE.get().get();
              return resultSequence;
            })
        );
      }
    };
    walker = CalciteTests.createMockWalker(conglomerate, tempDir, scheduler);
    staticCloser.register(walker);
  }

  @AfterAll
  public static void teardownClass() throws Exception
  {
    staticCloser.close();
  }

  @BeforeEach
  public void setUp() throws Exception
  {
    SCHEDULER_BAGGAGE.set(() -> null);
    resourceCloser = Closer.create();

    executorService = MoreExecutors.listeningDecorator(Execs.multiThreaded(8, "test_sql_resource_%s"));

    final PlannerConfig plannerConfig = PlannerConfig.builder().build();
    final DruidSchemaCatalogProvider schemaProvider = CalciteTests.createMockRootSchemaProvider(
        conglomerate,
        walker,
        plannerConfig,
        CalciteTests.TEST_AUTHORIZER_MAPPER
    );
    final DruidOperatorTable operatorTable = CalciteTests.createOperatorTable();
    final ExprMacroTable macroTable = CalciteTests.createExprMacroTable();

    req = request();

    testRequestLogger = new TestRequestLogger();

    final PlannerFactory plannerFactory = new PlannerFactory(
        schemaProvider,
        operatorTable,
        macroTable,
        plannerConfig,
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        CalciteTests.getJsonMapper(),
        CalciteTests.DRUID_SCHEMA_NAME,
        new CalciteRulesManager(ImmutableSet.of()),
        CalciteTests.createJoinableFactoryWrapper(),
        CatalogResolver.NULL_RESOLVER,
        // Authorize context keys, so tests can check denials of keys the test authorizer forbids.
        AuthConfig.newBuilder().setAuthorizeQueryContextParams(true).build(),
        NoopPolicyEnforcer.instance(),
        new DruidHookDispatcher()
    );

    lifecycleManager = new SqlLifecycleManager()
    {
      @Override
      public void add(String sqlQueryId, Cancelable lifecycle)
      {
        super.add(sqlQueryId, lifecycle);
        if (lifecycleAddLatch != null) {
          lifecycleAddLatch.countDown();
        }
      }
    };
    stubServiceEmitter = StubServiceEmitter.createStarted();
    final AuthConfig authConfig = new AuthConfig();
    final DefaultQueryConfig defaultQueryConfig = new DefaultQueryConfig(ImmutableMap.of());
    errorResponseTransformStrategy = NoErrorResponseTransformStrategy.INSTANCE;
    sqlStatementFactory = new SqlStatementFactory(null)
    {
      @Override
      public HttpStatement httpStatement(
          final SqlQueryPlus sqlQueryPlus,
          final HttpServletRequest req
      )
      {
        final SqlToolbox sqlToolbox = new SqlToolbox(
            null,
            plannerFactory,
            stubServiceEmitter,
            testRequestLogger,
            scheduler,
            lifecycleManager,
            errorResponseTransformStrategy
        );
        TestHttpStatement stmt = new TestHttpStatement(
            sqlToolbox.withEngine(engine),
            sqlQueryPlus,
            req,
            validateAndAuthorizeLatchSupplier,
            planLatchSupplier,
            executeLatchSupplier,
            sequenceMapFnSupplier,
            responseContextSupplier,
            onExecute
        );
        onExecute = NULL_ACTION;
        return stmt;
      }

      @Override
      public DirectStatement directStatement(SqlQueryPlus sqlRequest)
      {
        throw new UnsupportedOperationException();
      }

      @Override
      public PreparedStatement preparedStatement(SqlQueryPlus sqlRequest)
      {
        throw new UnsupportedOperationException();
      }
    };
    engine = CalciteTests.createMockSqlEngine(walker, conglomerate, sqlStatementFactory);
    resource = createResource(QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG);
  }

  private SqlResource createResource(final QueryContextConfig queryContextConfig)
  {
    return new SqlResource(
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        lifecycleManager,
        new SqlEngineRegistry(Set.of(engine)),
        new SqlResourceQueryResultPusherFactory(
            JSON_MAPPER,
            new ServerConfig(),
            TEST_RESPONSE_CONTEXT_CONFIG,
            DUMMY_DRUID_NODE
        ),
        DefaultQueryConfig.NIL,
        new ServerConfig(),
        queryContextConfig
    );
  }

  MockHttpServletRequest request()
  {
    return makeExpectedReq(CalciteTests.REGULAR_USER_AUTH_RESULT);
  }

  @AfterEach
  public void tearDown() throws Exception
  {
    SCHEDULER_BAGGAGE.set(() -> null);

    executorService.shutdownNow();
    executorService.awaitTermination(2, TimeUnit.SECONDS);
    resourceCloser.close();
  }

  @Test
  public void testUnauthorized() throws Exception
  {
    // Unauthorized tables are validation errors ("not found") because DruidSchemaProvider filters them out.
    ErrorResponse errorResponse =
        postSyncForException("select count(*) from forbiddenDatasource", Status.BAD_REQUEST.getStatusCode());

    validateInvalidSqlError(
        errorResponse,
        "Object 'forbiddenDatasource' not found"
    );

    Assertions.assertEquals(1, testRequestLogger.getSqlQueryLogs().size());
  }

  @Test
  public void testForbiddenContextKey()
  {
    ForbiddenException e = Assertions.assertThrows(
        ForbiddenException.class,
        () -> postForAsyncResponse(createForbiddenContextKeyQuery(), request())
    );
    Assertions.assertEquals(
        "Unauthorized: user[allowAll] has no WRITE permission on resource type[QUERY_CONTEXT] name[forbiddenKey] "
        + "in authorizer[allowAll]. Ask your administrator to grant this permission to you or your roles.",
        e.getMessage()
    );
    Assertions.assertEquals(1, testRequestLogger.getSqlQueryLogs().size());
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testForbiddenContextKey_emptyAllowlistHidesDetail()
  {
    // ForbiddenException is rethrown by the result pusher and mapped as-is, so the statement must sanitize it.
    errorResponseTransformStrategy = new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of());
    ForbiddenException e = Assertions.assertThrows(
        ForbiddenException.class,
        () -> postForAsyncResponse(createForbiddenContextKeyQuery(), request())
    );
    Assertions.assertEquals("Unauthorized", e.getMessage());
  }

  /**
   * Creates a query that sets a context key the test authorizer denies.
   * Unknown context keys are accepted, so the key reaches authorization instead of failing validation.
   */
  private SqlQuery createForbiddenContextKeyQuery()
  {
    resource = createResource(new QueryContextConfig(false));
    return new SqlQuery(
        "select count(*) from foo",
        null,
        false,
        false,
        false,
        ImmutableMap.of(QueryContextParameters.SQL_QUERY_ID.getName(), "id", "forbiddenKey", "value"),
        null
    );
  }

  @Test
  public void testRestricted() throws Exception
  {
    req = makeSuperUserReq();
    final List<Map<String, Object>> resultAsSuperUser = doPost(createSimpleQueryWithId(
        "id",
        "select count(*) as cnt from restrictedDatasource_m1_is_6"
    )).rhs;
    Assertions.assertEquals(ImmutableList.of(ImmutableMap.of("cnt", 6)), resultAsSuperUser);

    checkSqlRequestLog(true, CalciteTests.TEST_SUPERUSER_NAME);
    testRequestLogger.clear();
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());

    req = makeRegularUserReq();
    final List<Map<String, Object>> resultAsRegularUser = doPost(createSimpleQueryWithId(
        "id",
        "select count(*) as cnt from restrictedDatasource_m1_is_6"
    )).rhs;
    Assertions.assertEquals(ImmutableList.of(ImmutableMap.of("cnt", 1)), resultAsRegularUser);
    checkSqlRequestLog(true);
    testRequestLogger.clear();
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testCountStar() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        createSimpleQueryWithId("id", "SELECT COUNT(*) AS cnt, 'foo' AS TheFoo FROM druid.foo")
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("cnt", 6, "TheFoo", "foo")
        ),
        rows
    );
    checkSqlRequestLog(true);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(200, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void test_getEnabled()
  {
    Response response = resource.getSupportedEngines(req);
    Set<EngineInfo> supportedEngines = ((SupportedEnginesResponse) response.getEntity()).getEngines();
    Assertions.assertTrue(supportedEngines.contains(new EngineInfo(NativeSqlEngine.NAME)));
  }

  @Test
  public void testCountStarWithMissingIntervalsContext() throws Exception
  {
    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT COUNT(*) AS cnt, 'foo' AS TheFoo FROM druid.foo",
        null,
        false,
        false,
        false,
        // We set uncoveredIntervalsLimit more for the funzies than anything.  The underlying setup of the test doesn't
        // actually look at it or operate with it.  Instead, we set the supplier of the ResponseContext to mock what
        // we would expect from the normal query pipeline
        ImmutableMap.of(QueryContextParameters.SQL_QUERY_ID.getName(), "id", "uncoveredIntervalsLimit", 1),
        null
    );

    final ResponseContext mockRespContext = ResponseContext.createEmpty();
    mockRespContext.put(ResponseContext.Keys.instance().keyOf("uncoveredIntervals"), "2030-01-01/78149827981274-01-01");
    mockRespContext.put(ResponseContext.Keys.instance().keyOf("uncoveredIntervalsOverflowed"), "true");
    responseContextSupplier.set(mockRespContext);

    final MockHttpServletResponse response = postForAsyncResponse(sqlQuery, makeRegularUserReq());

    final Object expectedMissingHeaders = ImmutableList.of(
        ImmutableMap.of(
            "uncoveredIntervals", "2030-01-01/78149827981274-01-01",
            "uncoveredIntervalsOverflowed", "true"
        )
    );
    final Object observedMissingHeaders = response.headers.get("X-Druid-Response-Context").stream()
                                                          .map(s -> {
                                                            try {
                                                              return JSON_MAPPER.readValue(
                                                                  s,
                                                                  new TypeReference<Map<String, String>>()
                                                                  {
                                                                  }
                                                              );
                                                            }
                                                            catch (JsonProcessingException e) {
                                                              throw new RuntimeException(e);
                                                            }
                                                          })
                                                          .collect(Collectors.toList());

    Assertions.assertEquals(expectedMissingHeaders, observedMissingHeaders);

    Object results = JSON_MAPPER.readValue(response.baos.toByteArray(), Object.class);

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("cnt", 6, "TheFoo", "foo")
        ),
        results
    );
    checkSqlRequestLog(true);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testSqlLifecycleMetrics() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        createSimpleQueryWithId("id", "SELECT COUNT(*) AS cnt, 'foo' AS TheFoo FROM druid.foo")
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("cnt", 6, "TheFoo", "foo")
        ),
        rows
    );
    checkSqlRequestLog(true);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    stubServiceEmitter.verifyValue("sqlQuery/bytes", 27L);
    stubServiceEmitter.verifyEmitted("sqlQuery/planningTimeMs", 1);
    Assertions.assertEquals(200, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));

    // queryId is the auto-generated ID of the single native query.
    final Map<String, Object> event = stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap();
    Assertions.assertEquals("id", event.get(DruidMetrics.ID));
    Assertions.assertNotNull(event.get(DruidMetrics.QUERY_ID));
    Assertions.assertEquals("[" + event.get(DruidMetrics.QUERY_ID) + "]", event.get("nativeQueryIds"));
  }

  @Test
  public void testSqlLifecycleMetricsWithMultipleNativeQueries() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        createSimpleQueryWithId("id", "SELECT COUNT(*) AS cnt FROM foo UNION ALL SELECT SUM(cnt) FROM foo")
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("cnt", 6),
            ImmutableMap.of("cnt", 6)
        ),
        rows
    );

    // queryId is omitted, since each native query has its own auto-generated ID.
    final Map<String, Object> event = stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap();
    Assertions.assertEquals("id", event.get(DruidMetrics.ID));
    Assertions.assertEquals(2, ((String) event.get("nativeQueryIds")).split(",").length);
    Assertions.assertFalse(event.containsKey(DruidMetrics.QUERY_ID));
  }

  @Test
  public void testSqlLifecycleMetricsWithQueryId() throws Exception
  {
    final SqlQuery query = new SqlQuery(
        "SELECT COUNT(*) AS cnt FROM druid.foo",
        null,
        false,
        false,
        false,
        ImmutableMap.of(
            QueryContextParameters.SQL_QUERY_ID.getName(), "sqlId",
            QueryContextParameters.QUERY_ID.getName(), "nativeId"
        ),
        null
    );

    // Call doPost directly, since postForAsyncResponse expects the X-Druid-Query-Id header to carry the context
    // queryId, but SQL sets it to the sqlQueryId.
    MockHttpServletResponse.forRequest(req);
    Assertions.assertNull(resource.doPost(query, req));

    final Map<String, Object> event = stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap();
    Assertions.assertEquals("sqlId", event.get(DruidMetrics.ID));
    Assertions.assertEquals("nativeId", event.get(DruidMetrics.QUERY_ID));
  }


  @Test
  public void testCountStarExtendedCharacters() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        createSimpleQueryWithId(
            "id",
            "SELECT COUNT(*) AS cnt FROM druid.lotsocolumns WHERE dimMultivalEnumerated = 'ㅑ ㅓ ㅕ ㅗ ㅛ ㅜ ㅠ ㅡ ㅣ'"
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("cnt", 1)
        ),
        rows
    );
    checkSqlRequestLog(true);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testTimestampsInResponse() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT __time, CAST(__time AS DATE) AS t2 FROM druid.foo LIMIT 1",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("__time", "2000-01-01T00:00:00.000Z", "t2", "2000-01-01T00:00:00.000Z")
        ),
        rows
    );
  }

  @Test
  public void testTimestampsInResponseWithParameterizedLimit() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT __time, CAST(__time AS DATE) AS t2 FROM druid.foo LIMIT ?",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            ImmutableList.of(new SqlParameter(SqlType.INTEGER, 1))
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("__time", "2000-01-01T00:00:00.000Z", "t2", "2000-01-01T00:00:00.000Z")
        ),
        rows
    );
  }

  @Test
  public void testTimestampsInResponseLosAngelesTimeZone() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT __time, CAST(__time AS DATE) AS t2 FROM druid.foo LIMIT 1",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            QueryContext.ofMap(QueryContextParameters.SQL_TIME_ZONE, "America/Los_Angeles"),
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("__time", "1999-12-31T16:00:00.000-08:00", "t2", "1999-12-31T00:00:00.000-08:00")
        ),
        rows
    );
  }

  @Test
  public void testTimestampsInResponseLosAngelesTimeZone_setViaDefaultQueryConfig() throws Exception
  {
    // Create a new SqlResource with a DefaultQueryConfig that sets sqlTimeZone
    final DefaultQueryConfig queryConfigWithTimezone = new DefaultQueryConfig(
        QueryContext.ofMap(QueryContextParameters.SQL_TIME_ZONE, "America/Los_Angeles")
    );

    // We need to create a new SqlResource instance with our custom DefaultQueryConfig
    resource = new SqlResource(
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        lifecycleManager,
        new SqlEngineRegistry(Set.of(engine)),
        new SqlResourceQueryResultPusherFactory(
            JSON_MAPPER,
            new ServerConfig(),
            TEST_RESPONSE_CONTEXT_CONFIG,
            DUMMY_DRUID_NODE
        ),
        queryConfigWithTimezone,
        new ServerConfig(),
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );

    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT __time, CAST(__time AS DATE) AS t2 FROM druid.foo LIMIT 1",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("__time", "1999-12-31T16:00:00.000-08:00", "t2", "1999-12-31T00:00:00.000-08:00")
        ),
        rows
    );
  }

  @Test
  public void testTimestampsInResponseWithNulls() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT MAX(__time) as t1, MAX(__time) FILTER(WHERE dim1 = 'non_existing') as t2 FROM druid.foo",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            Maps.transformValues(
                ImmutableMap.of("t1", "2001-01-03T00:00:00.000Z", "t2", ""),
                (val) -> "".equals(val) ? null : val
            )
        ),
        rows
    );
  }

  @Test
  public void testFieldAliasingSelect() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT dim2 \"x\", dim2 \"y\" FROM druid.foo LIMIT 1",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("x", "a", "y", "a")
        ),
        rows
    );
  }

  @Test
  public void testFieldAliasingGroupBy() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT dim2 \"x\", dim2 \"y\" FROM druid.foo GROUP BY dim2",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            // x and y both should be null instead of empty string
            Maps.transformValues(ImmutableMap.of("x", "", "y", ""), (val) -> null),
            ImmutableMap.of("x", "", "y", ""),
            ImmutableMap.of("x", "a", "y", "a"),
            ImmutableMap.of("x", "abc", "y", "abc")
        ),
        rows
    );
  }


  @Test
  public void testPivotRowTypePreservedInDecoupledPlanner() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SET plannerStrategy='DECOUPLED';" +
            " WITH t1 AS (\n" +
            "  SELECT *\n" +
            "  FROM (\n" +
            "    VALUES\n" +
            "    ('18-19', 'female', 84),\n" +
            "    ('18-19', 'male', 217),\n" +
            "    ('20-29', 'female', 321),\n" +
            "    ('20-29', 'male', 820),\n" +
            "    ('30-39', 'female', 63),\n" +
            "    ('30-39', 'male', 449),\n" +
            "    ('40-49', 'female', 10),\n" +
            "    ('40-49', 'male', 83),\n" +
            "    ('50-59', 'female', 2),\n" +
            "    ('50-59', 'male', 13)\n" +
            "  ) AS data(Age, Gender, Visitors)\n" +
            "),\n" +
            "t2 AS (\n" +
            "  SELECT Age, Gender, CAST(SUM(Visitors) AS double) / (SELECT SUM(Visitors) FROM t1) AS Share\n" +
            "  FROM t1\n" +
            "  GROUP BY 1, 2\n" +
            ")\n" +
            "SELECT *\n" +
            "FROM t2\n" +
            "PIVOT (MAX(Share) FOR Gender IN ('female' AS Women, 'male' AS Men));",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("Age", "18-19", "Women", 0.040737148399612025, "Men", 0.1052376333656644),
            ImmutableMap.of("Age", "20-29", "Women", 0.1556741028128031, "Men", 0.3976721629485936),
            ImmutableMap.of("Age", "30-39", "Women", 0.030552861299709022, "Men", 0.2177497575169738),
            ImmutableMap.of("Age", "40-49", "Women", 0.004849660523763337, "Men", 0.040252182347235696),
            ImmutableMap.of("Age", "50-59", "Women", 0.0009699321047526673, "Men", 0.006304558680892337)
        ),
        rows
    );
  }

  @Test
  public void testPivotRowTypePreservedInCoupledPlanner() throws Exception
  {
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SET plannerStrategy='COUPLED';" +
            " WITH t1 AS (\n" +
            "  SELECT *\n" +
            "  FROM (\n" +
            "    VALUES\n" +
            "    ('18-19', 'female', 84),\n" +
            "    ('18-19', 'male', 217),\n" +
            "    ('20-29', 'female', 321),\n" +
            "    ('20-29', 'male', 820),\n" +
            "    ('30-39', 'female', 63),\n" +
            "    ('30-39', 'male', 449),\n" +
            "    ('40-49', 'female', 10),\n" +
            "    ('40-49', 'male', 83),\n" +
            "    ('50-59', 'female', 2),\n" +
            "    ('50-59', 'male', 13)\n" +
            "  ) AS data(Age, Gender, Visitors)\n" +
            "),\n" +
            "t2 AS (\n" +
            "  SELECT Age, Gender, CAST(SUM(Visitors) AS double) / (SELECT SUM(Visitors) FROM t1) AS Share\n" +
            "  FROM t1\n" +
            "  GROUP BY 1, 2\n" +
            ")\n" +
            "SELECT *\n" +
            "FROM t2\n" +
            "PIVOT (MAX(Share) FOR Gender IN ('female' AS Women, 'male' AS Men));",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            null,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.of("Age", "18-19", "Women", 0.040737148399612025, "Men", 0.1052376333656644),
            ImmutableMap.of("Age", "20-29", "Women", 0.1556741028128031, "Men", 0.3976721629485936),
            ImmutableMap.of("Age", "30-39", "Women", 0.030552861299709022, "Men", 0.2177497575169738),
            ImmutableMap.of("Age", "40-49", "Women", 0.004849660523763337, "Men", 0.040252182347235696),
            ImmutableMap.of("Age", "50-59", "Women", 0.0009699321047526673, "Men", 0.006304558680892337)
        ),
        rows
    );
  }

  @Test
  public void testArrayResultFormat() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";

    Assertions.assertEquals(
        ImmutableList.of(
            Arrays.asList(
                "2000-01-01T00:00:00.000Z",
                "",
                "a",
                "[\"a\",\"b\"]",
                1,
                1.0,
                1.0,
                "\"AQAAAEAAAA==\"",
                null
            ),
            Arrays.asList(
                "2000-01-02T00:00:00.000Z",
                "10.1",
                null,
                "[\"b\",\"c\"]",
                1,
                2.0,
                2.0,
                "\"AQAAAQAAAAHNBA==\"",
                null
            )
        ),
        doPost(
            new SqlQuery(query, ResultFormat.ARRAY, false, false, false, null, null),
            new TypeReference<List<List<Object>>>()
            {
            }
        ).rhs
    );
  }

  @Test
  public void testArrayResultFormatWithErrorAfterSecondRow() throws Exception
  {
    sequenceMapFnSupplier.set(errorAfterSecondRowMapFn());

    final String query = "SELECT cnt FROM foo";
    final Pair<ErrorResponse, String> response =
        doPostRaw(new SqlQuery(query, ResultFormat.ARRAY, false, false, false, null, null), req);

    // Truncated response: missing final ]
    Assertions.assertNull(response.lhs);
    Assertions.assertEquals("[[1],[1]", response.rhs);
  }

  @Test
  public void testObjectResultFormatWithErrorAfterFirstRow() throws Exception
  {
    sequenceMapFnSupplier.set(errorAfterSecondRowMapFn());

    final String query = "SELECT cnt FROM foo";
    final Pair<ErrorResponse, String> response =
        doPostRaw(new SqlQuery(query, ResultFormat.OBJECT, false, false, false, null, null), req);

    // Truncated response: missing final ]
    Assertions.assertNull(response.lhs);
    Assertions.assertEquals("[{\"cnt\":1},{\"cnt\":1}", response.rhs);
  }

  @Test
  public void testArrayLinesResultFormatWithErrorAfterFirstRow() throws Exception
  {
    sequenceMapFnSupplier.set(errorAfterSecondRowMapFn());

    final String query = "SELECT cnt FROM foo";
    final Pair<ErrorResponse, String> response =
        doPostRaw(new SqlQuery(query, ResultFormat.ARRAYLINES, false, false, false, null, null), req);

    // Truncated response: missing final LFLF
    Assertions.assertNull(response.lhs);
    Assertions.assertEquals("[1]\n[1]", response.rhs);
  }

  @Test
  public void testObjectLinesResultFormatWithErrorAfterFirstRow() throws Exception
  {
    sequenceMapFnSupplier.set(errorAfterSecondRowMapFn());

    final String query = "SELECT cnt FROM foo";
    final Pair<ErrorResponse, String> response =
        doPostRaw(new SqlQuery(query, ResultFormat.OBJECTLINES, false, false, false, null, null), req);

    // Truncated response: missing final LFLF
    Assertions.assertNull(response.lhs);
    Assertions.assertEquals("{\"cnt\":1}\n{\"cnt\":1}", response.rhs);
  }

  @Test
  public void testCsvResultFormatWithErrorAfterFirstRow() throws Exception
  {
    sequenceMapFnSupplier.set(errorAfterSecondRowMapFn());

    final String query = "SELECT cnt FROM foo";
    final Pair<ErrorResponse, String> response =
        doPostRaw(new SqlQuery(query, ResultFormat.CSV, false, false, false, null, null), req);

    // Truncated response: missing final LFLF
    Assertions.assertNull(response.lhs);
    Assertions.assertEquals("1\n1\n", response.rhs);
  }

  @Test
  @SuppressWarnings("rawtypes")
  public void testArrayResultFormatWithHeader() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";

    List[] expectedQueryResults = new List[]{
        Arrays.asList("2000-01-01T00:00:00.000Z", "", "a", "[\"a\",\"b\"]", 1, 1.0, 1.0, "\"AQAAAEAAAA==\"", null),
        Arrays.asList("2000-01-02T00:00:00.000Z", "10.1", null, "[\"b\",\"c\"]", 1, 2.0, 2.0, "\"AQAAAQAAAAHNBA==\"", null)
    };

    MockHttpServletResponse response = postForAsyncResponse(
        new SqlQuery(query, ResultFormat.ARRAY, true, true, true, null, null),
        req.mimic()
    );

    Assertions.assertEquals(200, response.getStatus());
    Assertions.assertEquals("yes", response.getHeader("X-Druid-SQL-Header-Included"));
    Assertions.assertEquals(
        ImmutableList.builder()
                     .add(EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS)
                     .add(EXPECTED_TYPES_FOR_RESULT_FORMAT_TESTS)
                     .add(EXPECTED_SQL_TYPES_FOR_RESULT_FORMAT_TESTS)
                     .addAll(Arrays.asList(expectedQueryResults))
                     .build(),
        JSON_MAPPER.readValue(response.baos.toByteArray(), Object.class)
    );

    MockHttpServletResponse responseNoSqlTypesHeader = postForAsyncResponse(
        new SqlQuery(query, ResultFormat.ARRAY, true, true, false, null, null),
        req.mimic()
    );

    Assertions.assertEquals(200, responseNoSqlTypesHeader.getStatus());
    Assertions.assertEquals("yes", responseNoSqlTypesHeader.getHeader("X-Druid-SQL-Header-Included"));
    Assertions.assertEquals(
        ImmutableList.builder()
                     .add(EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS)
                     .add(EXPECTED_TYPES_FOR_RESULT_FORMAT_TESTS)
                     .addAll(Arrays.asList(expectedQueryResults))
                     .build(),
        JSON_MAPPER.readValue(responseNoSqlTypesHeader.baos.toByteArray(), Object.class)
    );

    MockHttpServletResponse responseNoTypesHeader = postForAsyncResponse(
        new SqlQuery(query, ResultFormat.ARRAY, true, false, true, null, null),
        req.mimic()
    );

    Assertions.assertEquals(200, responseNoTypesHeader.getStatus());
    Assertions.assertEquals("yes", responseNoTypesHeader.getHeader("X-Druid-SQL-Header-Included"));
    Assertions.assertEquals(
        ImmutableList.builder()
                     .add(EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS)
                     .add(EXPECTED_SQL_TYPES_FOR_RESULT_FORMAT_TESTS)
                     .addAll(Arrays.asList(expectedQueryResults))
                     .build(),
        JSON_MAPPER.readValue(responseNoTypesHeader.baos.toByteArray(), Object.class)
    );

    MockHttpServletResponse responseNoTypes = postForAsyncResponse(
        new SqlQuery(query, ResultFormat.ARRAY, true, false, false, null, null),
        req.mimic()
    );

    Assertions.assertEquals(200, responseNoTypes.getStatus());
    Assertions.assertEquals("yes", responseNoTypes.getHeader("X-Druid-SQL-Header-Included"));
    Assertions.assertEquals(
        ImmutableList.builder()
                     .add(EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS)
                     .addAll(Arrays.asList(expectedQueryResults))
                     .build(),
        JSON_MAPPER.readValue(responseNoTypes.baos.toByteArray(), Object.class)
    );

    MockHttpServletResponse responseNoHeader = postForAsyncResponse(
        new SqlQuery(query, ResultFormat.ARRAY, false, false, false, null, null),
        req.mimic()
    );

    Assertions.assertEquals(200, responseNoHeader.getStatus());
    Assertions.assertNull(responseNoHeader.getHeader("X-Druid-SQL-Header-Included"));
    Assertions.assertEquals(
        Arrays.asList(expectedQueryResults),
        JSON_MAPPER.readValue(responseNoHeader.baos.toByteArray(), Object.class)
    );

  }

  @Test
  public void testArrayResultFormatWithHeader_nullColumnType() throws Exception
  {
    // Test a query that returns null header for some of the columns
    final String query = "SELECT (1, 2) FROM INFORMATION_SCHEMA.COLUMNS LIMIT 1";

    MockHttpServletResponse response = postForAsyncResponse(
        new SqlQuery(query, ResultFormat.ARRAY, true, true, true, null, null),
        req
    );

    Assertions.assertEquals(200, response.getStatus());
    Assertions.assertEquals("yes", response.getHeader("X-Druid-SQL-Header-Included"));

    Assertions.assertEquals(
        ImmutableList.of(
            Collections.singletonList("EXPR$0"),
            Collections.singletonList(null),
            Collections.singletonList("ROW"),
            Collections.singletonList(
                Arrays.asList(
                    1,
                    2
                )
            )
        ),
        JSON_MAPPER.readValue(response.baos.toByteArray(), Object.class)
    );
  }

  @Test
  public void testArrayLinesResultFormat() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.ARRAYLINES, false, false, false, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(4, lines.size());
    Assertions.assertEquals(
        Arrays.asList(
            "2000-01-01T00:00:00.000Z",
            "",
            "a",
            "[\"a\",\"b\"]",
            1,
            1.0,
            1.0,
            "\"AQAAAEAAAA==\"",
            null
        ),
        JSON_MAPPER.readValue(lines.get(0), List.class)
    );
    Assertions.assertEquals(
        Arrays.asList(
            "2000-01-02T00:00:00.000Z",
            "10.1",
            null,
            "[\"b\",\"c\"]",
            1,
            2.0,
            2.0,
            "\"AQAAAQAAAAHNBA==\"",
            null
        ),
        JSON_MAPPER.readValue(lines.get(1), List.class)
    );
    Assertions.assertEquals("", lines.get(2));
    Assertions.assertEquals("", lines.get(3));
  }

  @Test
  public void testArrayLinesResultFormatWithHeader() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.ARRAYLINES, true, true, true, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(7, lines.size());
    Assertions.assertEquals(EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS, JSON_MAPPER.readValue(lines.get(0), List.class));
    Assertions.assertEquals(EXPECTED_TYPES_FOR_RESULT_FORMAT_TESTS, JSON_MAPPER.readValue(lines.get(1), List.class));
    Assertions.assertEquals(EXPECTED_SQL_TYPES_FOR_RESULT_FORMAT_TESTS, JSON_MAPPER.readValue(lines.get(2), List.class));
    Assertions.assertEquals(
        Arrays.asList(
            "2000-01-01T00:00:00.000Z",
            "",
            "a",
            "[\"a\",\"b\"]",
            1,
            1.0,
            1.0,
            "\"AQAAAEAAAA==\"",
            null
        ),
        JSON_MAPPER.readValue(lines.get(3), List.class)
    );
    Assertions.assertEquals(
        Arrays.asList(
            "2000-01-02T00:00:00.000Z",
            "10.1",
            null,
            "[\"b\",\"c\"]",
            1,
            2.0,
            2.0,
            "\"AQAAAQAAAAHNBA==\"",
            null
        ),
        JSON_MAPPER.readValue(lines.get(4), List.class)
    );
    Assertions.assertEquals("", lines.get(5));
    Assertions.assertEquals("", lines.get(6));
  }

  @Test
  public void testArrayLinesResultFormatWithHeader_nullColumnType() throws Exception
  {
    final String query = "SELECT (1, 2) FROM INFORMATION_SCHEMA.COLUMNS LIMIT 1";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.ARRAYLINES, true, true, true, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(6, lines.size());
    Assertions.assertEquals(Collections.singletonList("EXPR$0"), JSON_MAPPER.readValue(lines.get(0), List.class));
    Assertions.assertEquals(Collections.singletonList(null), JSON_MAPPER.readValue(lines.get(1), List.class));
    Assertions.assertEquals(Collections.singletonList("ROW"), JSON_MAPPER.readValue(lines.get(2), List.class));
    Assertions.assertEquals(
        Collections.singletonList(
            Arrays.asList(
                1,
                2
            )
        ),
        JSON_MAPPER.readValue(lines.get(3), List.class)
    );
    Assertions.assertEquals("", lines.get(4));
    Assertions.assertEquals("", lines.get(5));
  }

  @Test
  public void testObjectResultFormat() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo  LIMIT 2";
    final Function<Map<String, Object>, Map<String, Object>> transformer = m -> Maps.transformEntries(
        m,
        (k, v) -> "EXPR$8".equals(k) || ("dim2".equals(k) && v.toString().isEmpty()) ? null : v
    );

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-01T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "")
                .put("dim2", "a")
                .put("dim3", "[\"a\",\"b\"]")
                .put("m1", 1.0)
                .put("m2", 1.0)
                .put("unique_dim1", "\"AQAAAEAAAA==\"")
                .put("EXPR$8", "")
                .build(),
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-02T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "10.1")
                .put("dim2", "")
                .put("dim3", "[\"b\",\"c\"]")
                .put("m1", 2.0)
                .put("m2", 2.0)
                .put("unique_dim1", "\"AQAAAQAAAAHNBA==\"")
                .put("EXPR$8", "")
                .build()
        ).stream().map(transformer).collect(Collectors.toList()),
        doPost(
            new SqlQuery(query, ResultFormat.OBJECT, false, false, false, null, null),
            new TypeReference<List<Map<String, Object>>>()
            {
            }
        ).rhs
    );
  }

  @Test
  public void testObjectLinesResultFormat() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.OBJECTLINES, false, false, false, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final Function<Map<String, Object>, Map<String, Object>> transformer = m -> {
      return Maps.transformEntries(
          m,
          (k, v) -> "EXPR$8".equals(k) || ("dim2".equals(k) && v.toString().isEmpty()) ? null : v
      );
    };
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(4, lines.size());
    Assertions.assertEquals(
        transformer.apply(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-01T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "")
                .put("dim2", "a")
                .put("dim3", "[\"a\",\"b\"]")
                .put("m1", 1.0)
                .put("m2", 1.0)
                .put("unique_dim1", "\"AQAAAEAAAA==\"")
                .put("EXPR$8", "")
                .build()
        ),
        JSON_MAPPER.readValue(lines.get(0), Object.class)
    );
    Assertions.assertEquals(
        transformer.apply(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-02T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "10.1")
                .put("dim2", "")
                .put("dim3", "[\"b\",\"c\"]")
                .put("m1", 2.0)
                .put("m2", 2.0)
                .put("unique_dim1", "\"AQAAAQAAAAHNBA==\"")
                .put("EXPR$8", "")
                .build()
        ),
        JSON_MAPPER.readValue(lines.get(1), Object.class)
    );
    Assertions.assertEquals("", lines.get(2));
    Assertions.assertEquals("", lines.get(3));
  }

  @Test
  public void testObjectLinesResultFormatWithMinimalHeader() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair =
        doPostRaw(new SqlQuery(query, ResultFormat.OBJECTLINES, true, false, false, null, null));
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final Function<Map<String, Object>, Map<String, Object>> transformer = m -> Maps.transformEntries(
        m,
        (k, v) -> "EXPR$8".equals(k) || ("dim2".equals(k) && v.toString().isEmpty()) ? null : v
    );
    final List<String> lines = Splitter.on('\n').splitToList(response);

    final Map<String, Object> expectedHeader = new HashMap<>();
    for (final String column : EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS) {
      expectedHeader.put(column, null);
    }

    Assertions.assertEquals(5, lines.size());
    Assertions.assertEquals(expectedHeader, JSON_MAPPER.readValue(lines.get(0), Object.class));
    Assertions.assertEquals(
        transformer.apply(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-01T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "")
                .put("dim2", "a")
                .put("dim3", "[\"a\",\"b\"]")
                .put("m1", 1.0)
                .put("m2", 1.0)
                .put("unique_dim1", "\"AQAAAEAAAA==\"")
                .put("EXPR$8", "")
                .build()
        ),
        JSON_MAPPER.readValue(lines.get(1), Object.class)
    );
    Assertions.assertEquals(
        transformer.apply(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-02T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "10.1")
                .put("dim2", "")
                .put("dim3", "[\"b\",\"c\"]")
                .put("m1", 2.0)
                .put("m2", 2.0)
                .put("unique_dim1", "\"AQAAAQAAAAHNBA==\"")
                .put("EXPR$8", "")
                .build()
        ),
        JSON_MAPPER.readValue(lines.get(2), Object.class)
    );
    Assertions.assertEquals("", lines.get(3));
    Assertions.assertEquals("", lines.get(4));
  }

  @Test
  public void testObjectLinesResultFormatWithFullHeader() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair =
        doPostRaw(new SqlQuery(query, ResultFormat.OBJECTLINES, true, true, true, null, null));
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final Function<Map<String, Object>, Map<String, Object>> transformer = m -> Maps.transformEntries(
        m,
        (k, v) -> "EXPR$8".equals(k) || ("dim2".equals(k) && v.toString().isEmpty()) ? null : v
    );
    final List<String> lines = Splitter.on('\n').splitToList(response);

    final Map<String, Object> expectedHeader = new HashMap<>();
    for (int i = 0; i < EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS.size(); i++) {
      expectedHeader.put(
          EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS.get(i),
          ImmutableMap.of(
              ObjectWriter.TYPE_HEADER_NAME, EXPECTED_TYPES_FOR_RESULT_FORMAT_TESTS.get(i),
              ObjectWriter.SQL_TYPE_HEADER_NAME, EXPECTED_SQL_TYPES_FOR_RESULT_FORMAT_TESTS.get(i)
          )
      );
    }

    Assertions.assertEquals(5, lines.size());
    Assertions.assertEquals(expectedHeader, JSON_MAPPER.readValue(lines.get(0), Object.class));
    Assertions.assertEquals(
        transformer.apply(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-01T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "")
                .put("dim2", "a")
                .put("dim3", "[\"a\",\"b\"]")
                .put("m1", 1.0)
                .put("m2", 1.0)
                .put("unique_dim1", "\"AQAAAEAAAA==\"")
                .put("EXPR$8", "")
                .build()
        ),
        JSON_MAPPER.readValue(lines.get(1), Object.class)
    );
    Assertions.assertEquals(
        transformer.apply(
            ImmutableMap
                .<String, Object>builder()
                .put("__time", "2000-01-02T00:00:00.000Z")
                .put("cnt", 1)
                .put("dim1", "10.1")
                .put("dim2", "")
                .put("dim3", "[\"b\",\"c\"]")
                .put("m1", 2.0)
                .put("m2", 2.0)
                .put("unique_dim1", "\"AQAAAQAAAAHNBA==\"")
                .put("EXPR$8", "")
                .build()
        ),
        JSON_MAPPER.readValue(lines.get(2), Object.class)
    );
    Assertions.assertEquals("", lines.get(3));
    Assertions.assertEquals("", lines.get(4));
  }

  @Test
  public void testObjectLinesResultFormatWithFullHeader_nullColumnType() throws Exception
  {
    final String query = "SELECT (1, 2) FROM INFORMATION_SCHEMA.COLUMNS LIMIT 1";
    final Pair<ErrorResponse, String> pair =
        doPostRaw(new SqlQuery(query, ResultFormat.OBJECTLINES, true, true, true, null, null));
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    final Map<String, String> typeMap = new HashMap<>();
    typeMap.put(ObjectWriter.TYPE_HEADER_NAME, null);
    typeMap.put(ObjectWriter.SQL_TYPE_HEADER_NAME, "ROW");
    final Map<String, Object> expectedHeader = ImmutableMap.of("EXPR$0", typeMap);

    Assertions.assertEquals(4, lines.size());
    Assertions.assertEquals(expectedHeader, JSON_MAPPER.readValue(lines.get(0), Object.class));
    Assertions.assertEquals(
        ImmutableMap
            .<String, Object>builder()
            .put("EXPR$0", Arrays.asList(1, 2))
            .build(),
        JSON_MAPPER.readValue(lines.get(1), Object.class)
    );

    Assertions.assertEquals("", lines.get(2));
    Assertions.assertEquals("", lines.get(3));
  }

  @Test
  public void testCsvResultFormat() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.CSV, false, false, false, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(
        ImmutableList.of(
            "2000-01-01T00:00:00.000Z,,a,\"[\"\"a\"\",\"\"b\"\"]\",1,1.0,1.0,\"\"\"AQAAAEAAAA==\"\"\",",
            "2000-01-02T00:00:00.000Z,10.1,,\"[\"\"b\"\",\"\"c\"\"]\",1,2.0,2.0,\"\"\"AQAAAQAAAAHNBA==\"\"\",",
            "",
            ""
        ),
        lines
    );
  }

  @Test
  public void testCsvResultFormatWithHeaders() throws Exception
  {
    final String query = "SELECT *, CASE dim2 WHEN '' THEN dim2 END FROM foo LIMIT 2";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.CSV, true, true, true, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(
        ImmutableList.of(
            String.join(",", EXPECTED_COLUMNS_FOR_RESULT_FORMAT_TESTS),
            String.join(",", EXPECTED_TYPES_FOR_RESULT_FORMAT_TESTS),
            String.join(",", EXPECTED_SQL_TYPES_FOR_RESULT_FORMAT_TESTS),
            "2000-01-01T00:00:00.000Z,,a,\"[\"\"a\"\",\"\"b\"\"]\",1,1.0,1.0,\"\"\"AQAAAEAAAA==\"\"\",",
            "2000-01-02T00:00:00.000Z,10.1,,\"[\"\"b\"\",\"\"c\"\"]\",1,2.0,2.0,\"\"\"AQAAAQAAAAHNBA==\"\"\",",
            "",
            ""
        ),
        lines
    );
  }

  @Test
  public void testCsvResultFormatWithHeaders_nullColumnType() throws Exception
  {
    final String query = "SELECT (1, 2) FROM INFORMATION_SCHEMA.COLUMNS LIMIT 1";
    final Pair<ErrorResponse, String> pair = doPostRaw(
        new SqlQuery(query, ResultFormat.CSV, true, true, true, null, null)
    );
    Assertions.assertNull(pair.lhs);
    final String response = pair.rhs;
    final List<String> lines = Splitter.on('\n').splitToList(response);

    Assertions.assertEquals(
        ImmutableList.of(
            "EXPR$0",
            "",
            "ROW"
        ),
        lines.subList(0, 3)
    );
  }

  @Test
  public void testExplainCountStar() throws Exception
  {
    Map<String, Object> queryContext = QueryContext.builder()
        .put(QueryContextParameters.SQL_QUERY_ID, DUMMY_SQL_QUERY_ID)
        .putRaw(QueryContextParameters.USE_NATIVE_QUERY_EXPLAIN.getName(), "false")
        .toMap();
    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "EXPLAIN PLAN FOR SELECT COUNT(*) AS cnt FROM druid.foo",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            queryContext,
            null
        )
    ).rhs;

    Assertions.assertEquals(
        ImmutableList.of(
            ImmutableMap.<String, Object>of(
                "PLAN",
                StringUtils.format(
                    "DruidQueryRel(query=[{\"queryType\":\"timeseries\",\"dataSource\":{\"type\":\"table\",\"name\":\"foo\"},\"intervals\":{\"type\":\"intervals\",\"intervals\":[\"-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z\"]},\"granularity\":{\"type\":\"all\"},\"aggregations\":[{\"type\":\"count\",\"name\":\"a0\"}],\"context\":{\"sqlQueryId\":\"%s\",\"%s\":\"%s\"}}], signature=[{a0:LONG}])\n",
                    DUMMY_SQL_QUERY_ID,
                    QueryContextParameters.USE_NATIVE_QUERY_EXPLAIN.getName(),
                    "false"
                ),
                "RESOURCES",
                "[{\"name\":\"foo\",\"type\":\"DATASOURCE\"}]",
                "ATTRIBUTES",
                "{\"statementType\":\"SELECT\"}"
            )
        ),
        rows
    );
  }

  @Test
  public void testCannotParse() throws Exception
  {
    ErrorResponse errorResponse = postSyncForException("FROM druid.foo", Status.BAD_REQUEST.getStatusCode());

    validateInvalidSqlError(
        errorResponse,
        "Pipe syntax is not allowed under the current SQL conformance level"
    );
    Assertions.assertEquals(0, testRequestLogger.getSqlQueryLogs().size()); // Invalid queries are not logged
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testInvalidSetParameterReturnsBadRequest() throws Exception
  {
    final ErrorResponse errorResponse = postSyncForException(
        "SET maxRowsQueuedForOrdering = 0; SELECT 1",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(
        errorResponse,
        "Query context parameter [maxRowsQueuedForOrdering] must be within the range [1, 2147483647], but was [0]"
    );
    Assertions.assertEquals(0, testRequestLogger.getSqlQueryLogs().size()); // Invalid queries are not logged
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testInvalidSetParameterReadBeforePlanningReturnsBadRequest() throws Exception
  {
    // The engine is read before the statement is created, so its value must already be validated.
    final ErrorResponse errorResponse = postSyncForException(
        "SET engine = 1; SELECT 1",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(errorResponse, "Query context parameter [engine] should be a string, but got [1]");
    Assertions.assertEquals(0, testRequestLogger.getSqlQueryLogs().size()); // Invalid queries are not logged
  }

  @Test
  public void testInvalidSqlQueryIdReturnsBadRequest() throws Exception
  {
    // The error response itself must not parse the invalid sqlQueryId, nor return it as a header
    final Response response = resource.doPost(
        new SqlQuery(
            "SELECT 1",
            null,
            false,
            false,
            false,
            ImmutableMap.of(QueryContextParameters.SQL_QUERY_ID.getName(), 1),
            null
        ),
        req
    );

    Assertions.assertEquals(Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    validateInvalidSqlError(
        deserializeResponse(response, ErrorResponse.class),
        "Query context parameter [sqlQueryId] should be a string, but got [1]"
    );
  }

  @Test
  public void testUnknownContextParameterReturnsBadRequest() throws Exception
  {
    final ErrorResponse errorResponse = postSyncForException(
        new SqlQuery(
            "SELECT 1",
            null,
            false,
            false,
            false,
            ImmutableMap.of(QueryContextParameters.SQL_QUERY_ID.getName(), "id", "useCahce", false),
            null
        ),
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(errorResponse, "Unknown query context parameter [useCahce]. Did you mean [useCache]?");
    Assertions.assertEquals(0, testRequestLogger.getSqlQueryLogs().size()); // Invalid queries are not logged
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testUnknownContextParameterAcceptedIfNotRejected() throws Exception
  {
    resource = createResource(QueryContextConfig.DEFAULT);

    final List<Map<String, Object>> rows = doPost(
        new SqlQuery(
            "SELECT COUNT(*) AS cnt FROM druid.foo",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            ImmutableMap.of("myTraceId", "abc-123"),
            null
        )
    ).rhs;

    Assertions.assertEquals(List.of(Map.of("cnt", 6)), rows);
  }

  @Test
  public void testCannotValidate() throws Exception
  {
    ErrorResponse errorResponse = postSyncForException(
        "SELECT dim4 FROM druid.foo",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(
        errorResponse,
        "Column 'dim4' not found in any table"
    );
    checkSqlRequestLog(false);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(400, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void testCannotConvert() throws Exception
  {
    // SELECT + ORDER unsupported
    final SqlQuery unsupportedQuery = createSimpleQueryWithId("id", "SELECT dim1 FROM druid.foo ORDER BY dim1");
    ErrorResponse exception = postSyncForException(unsupportedQuery, Status.BAD_REQUEST.getStatusCode());

    Assertions.assertTrue((Boolean) req.getAttribute(AuthConfig.DRUID_AUTHORIZATION_CHECKED));

    validateErrorResponse(
        exception,
        "general",
        DruidException.Persona.USER,
        DruidException.Category.INVALID_INPUT,
        "Query could not be planned. A possible reason is "
        + "[SQL query requires ordering a table by non-time column [[dim1]], which is not supported.]"
    );
    checkSqlRequestLog(false);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(400, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  /**
   * This test is for {@link org.apache.druid.error.InvalidSqlInput} exceptions that are thrown by druid rules during query
   * planning. e.g. doing max aggregation on string type. The test checks that the API returns correct error messages
   * for such planning errors.
   */
  @Test
  public void testCannotConvert_InvalidSQL() throws Exception
  {
    // max(array) unsupported
    ErrorResponse errorResponse = postSyncForException(
        "SELECT max(ARRAY['a', 'b']) FROM druid.foo",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(
        errorResponse,
        "Aggregation [MAX] does not support type [ARRAY<STRING>], column [v0]"
    );
    checkSqlRequestLog(false);
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(400, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void testInvalidTimestampLiteral() throws Exception
  {
    final ErrorResponse errorResponse = postSyncForException(
        "SELECT * FROM druid.foo WHERE __time BETWEEN '2026-09-10 00:00:00' AND '20260-09-11 00:00:00' LIMIT 1",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(
        errorResponse,
        "Invalid TIMESTAMP value [20260-09-11 00:00:00]"
    );
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(
        Status.BAD_REQUEST.getStatusCode(),
        stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
    );
  }

  @Test
  public void testInvalidTimestampExpressionWithoutCast() throws Exception
  {
    final ErrorResponse errorResponse = postSyncForException(
        "SELECT MILLIS_TO_TIMESTAMP(253402300800000)",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(
        errorResponse,
        "Invalid TIMESTAMP value [MILLIS_TO_TIMESTAMP(253402300800000:BIGINT)]"
    );
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(
        Status.BAD_REQUEST.getStatusCode(),
        stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
    );
  }

  @Test
  public void testInvalidTimestampLiteralWithExplicitCast() throws Exception
  {
    final ErrorResponse errorResponse = postSyncForException(
        "SELECT CAST('20260-09-11 00:00:00' AS TIMESTAMP)",
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidSqlError(
        errorResponse,
        "Invalid TIMESTAMP value [20260-09-11 00:00:00]"
    );
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(
        Status.BAD_REQUEST.getStatusCode(),
        stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE)
    );
  }

  @Test
  public void testResourceLimitExceeded() throws Exception
  {
    final ErrorResponse errorResponse = doPost(
        new SqlQuery(
            "SELECT DISTINCT dim1 FROM foo",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            QueryContext.builder().put(QueryContextParameters.BUFFER_GROUPER_MAX_SIZE, 1).put(QueryContextParameters.SQL_QUERY_ID, "id").toMap(),
            null
        )
    ).lhs;

    validateLegacyQueryExceptionErrorResponse(
        errorResponse,
        QueryException.RESOURCE_LIMIT_EXCEEDED_ERROR_CODE,
        ResourceLimitExceededException.class.getName(),
        ""
    );
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  private void failOnExecute(String errorMessage)
  {
    onExecute = s -> {
      throw new QueryUnsupportedException(errorMessage);
    };
  }

  @Test
  public void testUnsupportedQueryThrowsException() throws Exception
  {
    String errorMessage = "This will be supported in Druid 9999";
    failOnExecute(errorMessage);
    ErrorResponse exception = postSyncForException(
        new SqlQuery(
            "SELECT ANSWER TO LIFE",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            ImmutableMap.of(QueryContextParameters.SQL_QUERY_ID.getName(), "id"),
            null
        ),
        DruidException.Category.INVALID_INPUT.getExpectedStatus()
    );

    validateInvalidSqlError(exception, "Incorrect syntax near the keyword 'TO'");
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  @Test
  public void testErrorResponseReturnSameQueryIdWhenSetInContext()
  {
    String queryId = "id123";
    String errorMessage = "This will be supported in Druid 9999";
    failOnExecute(errorMessage);
    final Response response = postForSyncResponse(
        new SqlQuery(
            "SELECT ANSWER TO LIFE",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            ImmutableMap.of("sqlQueryId", queryId),
            null
        ),
        req
    );

    // This is checked in the common method that returns the response, but checking it again just protects
    // from changes there breaking the checks, so doesn't hurt.
    assertStatusAndCommonHeaders(response, DruidException.Category.INVALID_INPUT.getExpectedStatus());
    Assertions.assertEquals(queryId, getHeader(response, QueryResource.QUERY_ID_RESPONSE_HEADER));
    Assertions.assertEquals(queryId, getHeader(response, SqlResource.SQL_QUERY_ID_RESPONSE_HEADER));
  }

  @Test
  public void testErrorResponseReturnNoQueryIdWhenNotSetInContext()
  {
    String errorMessage = "This will be supported in Druid 9999";
    failOnExecute(errorMessage);
    final SqlQuery sqlQuery = new SqlQuery(
        "SELECT ANSWER TO LIFE",
        ResultFormat.OBJECT,
        false,
        false,
        false,
        ImmutableMap.of(),
        null
    );

    final Response response = resource.doPost(sqlQuery, req);

    // Query ID won't be set, but we can look for other aspects of the response that we expect.
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT.getExpectedStatus(), response.getStatus());
    Assertions.assertEquals("application/json", getContentType(response));
  }

  @Test
  public void testUnsupportedQueryThrowsExceptionWithFilterResponse() throws Exception
  {
    resource = new SqlResource(
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        lifecycleManager,
        new SqlEngineRegistry(Set.of(engine)),
        new SqlResourceQueryResultPusherFactory(
            JSON_MAPPER,
            new ServerConfig()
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
            },
            TEST_RESPONSE_CONTEXT_CONFIG,
            DUMMY_DRUID_NODE
        ),
        DefaultQueryConfig.NIL,
        new ServerConfig(),
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );

    String errorMessage = "This will be supported in Druid 9999";
    failOnExecute(errorMessage);
    ErrorResponse exception = postSyncForException(
        new SqlQuery(
            "SELECT 1",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            ImmutableMap.of("sqlQueryId", "id"),
            null
        ),
        501
    );

    validateLegacyQueryExceptionErrorResponse(
        exception,
        QueryException.QUERY_UNSUPPORTED_ERROR_CODE,
        "org.apache.druid.query.QueryUnsupportedException",
        "This will be supported in Druid 9999"
    );
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
  }

  /**
   * See class-level javadoc for {@link org.apache.druid.sql.calcite.util.testoperator.AssertionErrorOperatorConversion}
   * for rationale as to why this test exists.
   * <p>
   * If this test starts failing, it could be indicative of us not handling the AssertionErrors well anymore,
   * OR it could be indicative of this specific code path not throwing an AssertionError anymore.  If we run
   * into the latter case, we should seek out a new code path that generates the error from Calcite.  In the best
   * world, this test starts failing because Calcite has moved all of its execptions away from AssertionErrors
   * and we can no longer reproduce the behavior through Calcite, in that world, we should remove our own handling
   * and this test at the same time.
   */
  @Test
  public void testAssertionErrorThrowsErrorWithFilterResponse() throws Exception
  {
    ErrorResponse exception = postSyncForException(
        new SqlQuery(
            "SELECT assertion_error() FROM foo LIMIT 2",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            ImmutableMap.of("sqlQueryId", "id"),
            null
        ),
        Status.BAD_REQUEST.getStatusCode()
    );

    BaseCalciteQueryTest.assertDruidException(
        exception.getUnderlyingException(),
        DruidExceptionMatcher
            .invalidSqlInput()
            .expectMessageIs("Calcite assertion violated: [not a literal: assertion_error()]")
    );
    Assertions.assertTrue(lifecycleManager.getAll("id").isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(400, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void testTooManyRequestsAfterTotalLaning() throws Exception
  {
    final int numQueries = 3;
    CountDownLatch queriesScheduledLatch = new CountDownLatch(numQueries - 1);
    CountDownLatch runQueryLatch = new CountDownLatch(1);

    SCHEDULER_BAGGAGE.set(() -> {
      queriesScheduledLatch.countDown();
      try {
        runQueryLatch.await();
      }
      catch (InterruptedException e) {
        throw new RE(e);
      }
      return null;
    });

    final String sqlQueryId = "tooManyRequestsTest";

    List<Future<Object>> futures = new ArrayList<>(numQueries);
    for (int i = 0; i < numQueries - 1; i++) {
      futures.add(executorService.submit(() -> {
        try {
          return postForAsyncResponse(
              new SqlQuery(
                  "SELECT COUNT(*) AS cnt, 'foo' AS TheFoo FROM druid.foo",
                  null,
                  false,
                  false,
                  false,
                  ImmutableMap.of("priority", -5, QueryContextParameters.SQL_QUERY_ID.getName(), sqlQueryId),
                  null
              ),
              makeRegularUserReq()
          );
        }
        catch (Exception e) {
          throw new RuntimeException(e);
        }
      }));
    }

    queriesScheduledLatch.await();
    SCHEDULER_BAGGAGE.set(() -> null);
    futures.add(executorService.submit(() -> {
      try {
        final Response retVal = postForSyncResponse(
            new SqlQuery(
                "SELECT COUNT(*) AS cnt, 'foo' AS TheFoo FROM druid.foo",
                null,
                false,
                false,
                false,
                ImmutableMap.of("priority", -5, QueryContextParameters.SQL_QUERY_ID.getName(), sqlQueryId),
                null
            ),
            makeRegularUserReq()
        );
        runQueryLatch.countDown();
        return retVal;
      }
      catch (Exception e) {
        throw new RuntimeException(e);
      }
    }));

    int success = 0;
    int limited = 0;
    for (int i = 0; i < numQueries; i++) {
      if (i == 2) {
        Response response = (Response) futures.get(i).get();
        assertStatusAndCommonHeaders(response, 429);
        QueryException interruped = deserializeResponse(response, QueryException.class);
        Assertions.assertEquals(QueryException.QUERY_CAPACITY_EXCEEDED_ERROR_CODE, interruped.getErrorCode());
        Assertions.assertEquals(
            QueryCapacityExceededException.makeLaneErrorMessage(HiLoQueryLaningStrategy.LOW, 2),
            interruped.getMessage()
        );
        limited++;
      } else {
        MockHttpServletResponse response = (MockHttpServletResponse) futures.get(i).get();
        assertStatusAndCommonHeaders(response, 200);
        Assertions.assertEquals(
            ImmutableList.of(ImmutableMap.of("cnt", 6, "TheFoo", "foo")),
            deserializeResponse(response, Object.class)
        );
        success++;
      }
    }
    Assertions.assertEquals(2, success);
    Assertions.assertEquals(1, limited);
    Assertions.assertEquals(3, testRequestLogger.getSqlQueryLogs().size());
    Assertions.assertTrue(lifecycleManager.getAll(sqlQueryId).isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 3);
    Map<Integer, Long> codeFrequencies = stubServiceEmitter.getMetricEvents("sqlQuery/time").stream()
                                                           .map(event -> event.toMap())
                                                           .map(map -> (int) map.get(DruidMetrics.STATUS_CODE))
                                                           .collect(Collectors.groupingBy(
                                                               code -> code,
                                                               Collectors.counting()
                                                           ));
    Assertions.assertEquals(Map.of(200, 2L, 429, 1L), codeFrequencies);
  }

  @Test
  public void testQueryTimeoutException() throws Exception
  {
    final String sqlQueryId = "timeoutTest";
    Map<String, Object> queryContext = QueryContext.ofMap(QueryContextParameters.TIMEOUT, 1L,
                                                           QueryContextParameters.SQL_QUERY_ID, sqlQueryId);

    ErrorResponse exception = postSyncForException(
        new SqlQuery(
            "SELECT CAST(__time AS DATE), dim1, dim2, dim3 FROM druid.foo GROUP by __time, dim1, dim2, dim3 ORDER BY dim2 DESC",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            queryContext,
            null
        ),
        504
    );

    validateLegacyQueryExceptionErrorResponse(
        exception,
        QueryException.QUERY_TIMEOUT_ERROR_CODE,
        QueryTimeoutException.class.getName(),
        ""
    );
    Assertions.assertTrue(lifecycleManager.getAll(sqlQueryId).isEmpty());
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(504, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void testCancelBetweenValidateAndPlan() throws Exception
  {
    final String sqlQueryId = "toCancel";
    lifecycleAddLatch = new CountDownLatch(1);
    CountDownLatch validateAndAuthorizeLatch = new CountDownLatch(1);
    validateAndAuthorizeLatchSupplier.set(new NonnullPair<>(validateAndAuthorizeLatch, true));
    CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, false));
    Future<Response> future = executorService.submit(
        () -> postForSyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT DISTINCT dim1 FROM foo"),
            makeRegularUserReq()
        )
    );
    Assertions.assertTrue(validateAndAuthorizeLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    Assertions.assertTrue(lifecycleAddLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    Response cancelResponse = resource.cancelQuery(sqlQueryId, makeSuperUserReq());
    planLatch.countDown();
    Assertions.assertEquals(Status.ACCEPTED.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertTrue(lifecycleManager.getAll(sqlQueryId).isEmpty());

    Response queryResponse = future.get();
    assertStatusAndCommonHeaders(queryResponse, Status.INTERNAL_SERVER_ERROR.getStatusCode());

    ErrorResponse exception = deserializeResponse(queryResponse, ErrorResponse.class);
    validateLegacyQueryExceptionErrorResponse(
        exception,
        "Query cancelled",
        null,
        ""
    );
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(500, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void testCancelBetweenPlanAndExecute() throws Exception
  {
    final String sqlQueryId = "toCancel";
    CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    Future<Response> future = executorService.submit(
        () -> postForSyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT DISTINCT dim1 FROM foo"),
            makeRegularUserReq()
        )
    );
    Assertions.assertTrue(planLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    Response cancelResponse = resource.cancelQuery(sqlQueryId, makeSuperUserReq());
    execLatch.countDown();
    Assertions.assertEquals(Status.ACCEPTED.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertTrue(lifecycleManager.getAll(sqlQueryId).isEmpty());

    Response queryResponse = future.get();
    assertStatusAndCommonHeaders(queryResponse, Status.INTERNAL_SERVER_ERROR.getStatusCode());

    ErrorResponse exception = deserializeResponse(queryResponse, ErrorResponse.class);
    validateLegacyQueryExceptionErrorResponse(exception, "Query cancelled", null, "");
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(500, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  @Test
  public void testCancelInvalidQuery() throws Exception
  {
    final String sqlQueryId = "validQuery";
    CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    Future<MockHttpServletResponse> future = executorService.submit(
        () -> postForAsyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT DISTINCT dim1 FROM foo"),
            makeRegularUserReq()
        )
    );
    Assertions.assertTrue(planLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    Response cancelResponse = resource.cancelQuery("invalidQuery", makeRequestForCancel());
    Assertions.assertEquals(Status.NOT_FOUND.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertFalse(lifecycleManager.getAll(sqlQueryId).isEmpty());

    execLatch.countDown();
    MockHttpServletResponse queryResponse = future.get();
    Assertions.assertEquals(Status.OK.getStatusCode(), queryResponse.getStatus());
  }

  @Test
  public void testCancelForbidden() throws Exception
  {
    final String sqlQueryId = "toCancel";
    CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    Future<MockHttpServletResponse> future = executorService.submit(
        () -> postForAsyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT DISTINCT dim1 FROM forbiddenDatasource"),
            makeSuperUserReq()
        )
    );
    Assertions.assertTrue(planLatch.await(3, TimeUnit.SECONDS));
    Response cancelResponse = resource.cancelQuery(sqlQueryId, makeRequestForCancel());
    Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertFalse(lifecycleManager.getAll(sqlQueryId).isEmpty());

    execLatch.countDown();
    MockHttpServletResponse queryResponse = future.get();
    Assertions.assertEquals(Status.OK.getStatusCode(), queryResponse.getStatus());
  }

  @Test
  public void testCancelOwnQueryWithoutStateWrite() throws Exception
  {
    final String sqlQueryId = "toCancel";
    final CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    final CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    final Future<Response> future = executorService.submit(
        () -> postForSyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT COUNT(*) FROM " + CalciteTests.DATASOURCE1),
            makeExpectedReq(AUTHENTICATED_USER_AUTH_RESULT)
        )
    );
    Assertions.assertTrue(planLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    final MockHttpServletRequest cancelReq = makeExpectedReq(AUTHENTICATED_USER_AUTH_RESULT);
    final Response cancelResponse = resource.cancelQuery(sqlQueryId, cancelReq);
    execLatch.countDown();
    Assertions.assertEquals(Status.ACCEPTED.getStatusCode(), cancelResponse.getStatus());
    Assertions.assertEquals(true, cancelReq.getAttribute(AuthConfig.DRUID_AUTHORIZATION_CHECKED));

    Assertions.assertTrue(lifecycleManager.getAll(sqlQueryId).isEmpty());

    final Response queryResponse = future.get();
    assertStatusAndCommonHeaders(queryResponse, Status.INTERNAL_SERVER_ERROR.getStatusCode());
  }

  @Test
  public void testCancelOtherUsersQueryWithoutStateWriteForbidden() throws Exception
  {
    final String sqlQueryId = "toCancel";
    final CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    final CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    final Future<MockHttpServletResponse> future = executorService.submit(
        () -> postForAsyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT COUNT(*) FROM " + CalciteTests.DATASOURCE1),
            makeExpectedReq(
                new AuthenticationResult("otherUser", AuthConfig.ALLOW_ALL_NAME, AuthConfig.ALLOW_ALL_NAME, null)
            )
        )
    );
    Assertions.assertTrue(planLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    final Response cancelResponse = resource.cancelQuery(sqlQueryId, makeExpectedReq(AUTHENTICATED_USER_AUTH_RESULT));
    Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertFalse(lifecycleManager.getAll(sqlQueryId).isEmpty());

    execLatch.countDown();
    final MockHttpServletResponse queryResponse = future.get();
    Assertions.assertEquals(Status.OK.getStatusCode(), queryResponse.getStatus());
  }

  @Test
  public void testCancelSameIdentityFromOtherAuthenticatorForbidden() throws Exception
  {
    final String sqlQueryId = "toCancel";
    final CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    final CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    final Future<MockHttpServletResponse> future = executorService.submit(
        () -> postForAsyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT COUNT(*) FROM " + CalciteTests.DATASOURCE1),
            makeExpectedReq(AUTHENTICATED_USER_AUTH_RESULT)
        )
    );
    Assertions.assertTrue(planLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    final Response cancelResponse = resource.cancelQuery(
        sqlQueryId,
        makeExpectedReq(
            new AuthenticationResult(AUTHENTICATED_USER_AUTH_RESULT.getIdentity(), AuthConfig.ALLOW_ALL_NAME, "other", null)
        )
    );
    Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertFalse(lifecycleManager.getAll(sqlQueryId).isEmpty());

    execLatch.countDown();
    final MockHttpServletResponse queryResponse = future.get();
    Assertions.assertEquals(Status.OK.getStatusCode(), queryResponse.getStatus());
  }

  @Test
  public void testCancelSameIdentityWithoutAuthenticatorForbidden() throws Exception
  {
    final String sqlQueryId = "toCancel";
    final AuthenticationResult unauthenticatedUser =
        new AuthenticationResult(AUTHENTICATED_USER_AUTH_RESULT.getIdentity(), AuthConfig.ALLOW_ALL_NAME, null, null);
    final CountDownLatch planLatch = new CountDownLatch(1);
    planLatchSupplier.set(new NonnullPair<>(planLatch, true));
    final CountDownLatch execLatch = new CountDownLatch(1);
    executeLatchSupplier.set(new NonnullPair<>(execLatch, false));
    final Future<MockHttpServletResponse> future = executorService.submit(
        () -> postForAsyncResponse(
            createSimpleQueryWithId(sqlQueryId, "SELECT COUNT(*) FROM " + CalciteTests.DATASOURCE1),
            makeExpectedReq(unauthenticatedUser)
        )
    );
    Assertions.assertTrue(planLatch.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS));
    final Response cancelResponse = resource.cancelQuery(sqlQueryId, makeExpectedReq(unauthenticatedUser));
    Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertFalse(lifecycleManager.getAll(sqlQueryId).isEmpty());

    execLatch.countDown();
    final MockHttpServletResponse queryResponse = future.get();
    Assertions.assertEquals(Status.OK.getStatusCode(), queryResponse.getStatus());
  }

  @Test
  public void testCancelQueryIdSharedWithOtherUsersQueryForbidden()
  {
    final String sqlQueryId = "sharedId";
    final TestCancelable ownQuery = new TestCancelable(AUTHENTICATED_USER_AUTH_RESULT);
    final TestCancelable otherUsersQuery = new TestCancelable(
        new AuthenticationResult("otherUser", AuthConfig.ALLOW_ALL_NAME, AuthConfig.ALLOW_ALL_NAME, null)
    );
    lifecycleManager.add(sqlQueryId, ownQuery);
    lifecycleManager.add(sqlQueryId, otherUsersQuery);

    final Response cancelResponse = resource.cancelQuery(sqlQueryId, makeExpectedReq(AUTHENTICATED_USER_AUTH_RESULT));
    Assertions.assertEquals(Status.FORBIDDEN.getStatusCode(), cancelResponse.getStatus());

    Assertions.assertFalse(ownQuery.canceled.get());
    Assertions.assertFalse(otherUsersQuery.canceled.get());
    Assertions.assertEquals(2, lifecycleManager.getAll(sqlQueryId).size());
  }

  @Test
  public void testQueryContextException() throws Exception
  {
    final String sqlQueryId = "badQueryContextTimeout";
    Map<String, Object> queryContext = ImmutableMap.of(
        QueryContextParameters.TIMEOUT.getName(),
        "2000'",
        QueryContextParameters.SQL_QUERY_ID.getName(),
        sqlQueryId
    );
    // The values of the context are validated when the request is parsed, so the error is returned before the response
    // starts.
    final ErrorResponse errorResponse = postSyncForException(
        new SqlQuery(
            "SELECT 1337",
            ResultFormat.OBJECT,
            false,
            false,
            false,
            queryContext,
            null
        ),
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidInputError(errorResponse, "Query context parameter [timeout] should be a valid duration within the supported range, but got [2000']");
    Assertions.assertEquals(0, testRequestLogger.getSqlQueryLogs().size()); // Invalid queries are not logged
    Assertions.assertTrue(lifecycleManager.getAll(sqlQueryId).isEmpty());
  }

  @Test
  public void testQueryContextKeyNotAllowed() throws Exception
  {
    Map<String, Object> queryContext = QueryContext.ofMap(QueryContextParameters.SQL_INSERT_SEGMENT_GRANULARITY, "all");
    ErrorResponse exception = postSyncForException(
        new SqlQuery("SELECT 1337", ResultFormat.OBJECT, false, false, false, queryContext, null),
        Status.BAD_REQUEST.getStatusCode()
    );

    validateInvalidInputError(
        exception,
        "Query context parameter [sqlInsertSegmentGranularity] is not allowed"
    );
    checkSqlRequestLog(false);
    stubServiceEmitter.verifyEmitted("sqlQuery/time", 1);
    Assertions.assertEquals(400, stubServiceEmitter.getMetricEvents("sqlQuery/time").get(0).toMap().get(DruidMetrics.STATUS_CODE));
  }

  private void checkSqlRequestLog(boolean success)
  {
    checkSqlRequestLog(success, CalciteTests.REGULAR_USER_AUTH_RESULT.getIdentity());
  }

  @SuppressWarnings("unchecked")
  private void checkSqlRequestLog(boolean success, String user)
  {
    Assertions.assertEquals(1, testRequestLogger.getSqlQueryLogs().size());

    final Map<String, Object> stats = testRequestLogger.getSqlQueryLogs().get(0).getQueryStats().getStats();
    final Map<String, Object> queryContext = (Map<String, Object>) testRequestLogger.getSqlQueryLogs()
                                                                                    .get(0)
                                                                                    .getSqlQueryContext();
    Assertions.assertEquals(success, stats.get("success"));
    Assertions.assertEquals(user, stats.get("identity"));
    Assertions.assertTrue(stats.containsKey("sqlQuery/time"));
    Assertions.assertTrue(stats.containsKey("sqlQuery/planningTimeMs"));
    Assertions.assertTrue(queryContext.containsKey(QueryContextParameters.SQL_QUERY_ID.getName()));
    if (success) {
      Assertions.assertTrue(stats.containsKey("sqlQuery/bytes"));
      Assertions.assertTrue(queryContext.containsKey("nativeQueryIds"));
    } else {
      Assertions.assertTrue(stats.containsKey("exception"));
    }
  }

  private static SqlQuery createSimpleQueryWithId(String sqlQueryId, String sql)
  {
    return new SqlQuery(sql, null, false, false, false, ImmutableMap.of(QueryContextParameters.SQL_QUERY_ID.getName(), sqlQueryId), null);
  }

  private Pair<ErrorResponse, List<Map<String, Object>>> doPost(final SqlQuery query) throws Exception
  {
    return doPost(query, new TypeReference<List<Map<String, Object>>>()
    {
    });
  }

  // Returns either an error or a result, assuming the result is a JSON object.
  private <T> Pair<ErrorResponse, T> doPost(
      final SqlQuery query,
      final TypeReference<T> typeReference
  ) throws Exception
  {
    return doPost(query, req, typeReference);
  }

  private Pair<ErrorResponse, String> doPostRaw(final SqlQuery query) throws Exception
  {
    return doPostRaw(query, req);
  }

  // Returns either an error or a result, assuming the result is a JSON object.
  @SuppressWarnings("unchecked")
  private <T> Pair<ErrorResponse, T> doPost(
      final SqlQuery query,
      final MockHttpServletRequest req,
      final TypeReference<T> typeReference
  ) throws Exception
  {
    final Pair<ErrorResponse, String> pair = doPostRaw(query, req);
    if (pair.rhs == null) {
      //noinspection unchecked
      return (Pair<ErrorResponse, T>) pair;
    } else {
      return Pair.of(pair.lhs, JSON_MAPPER.readValue(pair.rhs, typeReference));
    }
  }

  // Returns either an error or a result.
  private Pair<ErrorResponse, String> doPostRaw(final SqlQuery query, final MockHttpServletRequest req)
      throws Exception
  {
    MockHttpServletResponse response = postForAsyncResponse(query, req);

    if (response.getStatus() == 200) {
      return Pair.of(null, new String(response.baos.toByteArray(), StandardCharsets.UTF_8));
    } else {
      return Pair.of(JSON_MAPPER.readValue(response.baos.toByteArray(), ErrorResponse.class), null);
    }
  }

  @Nonnull
  private MockHttpServletResponse postForAsyncResponse(SqlQuery query, MockHttpServletRequest req)
  {
    MockHttpServletResponse response = MockHttpServletResponse.forRequest(req);

    final Object explicitQueryId = query.getContext().get(QueryContextParameters.QUERY_ID.getName());
    final Object explicitSqlQueryId = query.getContext().get(QueryContextParameters.SQL_QUERY_ID.getName());
    Assertions.assertNull(resource.doPost(query, req));

    final Object actualQueryId = response.getHeader(QueryResource.QUERY_ID_RESPONSE_HEADER);
    final Object actualSqlQueryId = response.getHeader(SqlResource.SQL_QUERY_ID_RESPONSE_HEADER);
    validateQueryIds(explicitQueryId, explicitSqlQueryId, actualQueryId, actualSqlQueryId);

    return response;
  }

  private void assertStatusAndCommonHeaders(MockHttpServletResponse queryResponse, int statusCode)
  {
    Assertions.assertEquals(statusCode, queryResponse.getStatus());
    Assertions.assertEquals("application/json", queryResponse.getContentType());
    Assertions.assertNotNull(queryResponse.getHeader(QueryResource.QUERY_ID_RESPONSE_HEADER));
    Assertions.assertNotNull(queryResponse.getHeader(SqlResource.SQL_QUERY_ID_RESPONSE_HEADER));
  }

  private <T> T deserializeResponse(MockHttpServletResponse resp, Class<T> clazz) throws IOException
  {
    return JSON_MAPPER.readValue(resp.baos.toByteArray(), clazz);
  }

  private Response postForSyncResponse(SqlQuery query, MockHttpServletRequest req)
  {
    final Object explicitQueryId = query.getContext().get(QueryContextParameters.QUERY_ID.getName());
    final Object explicitSqlQueryId = query.getContext().get(QueryContextParameters.SQL_QUERY_ID.getName());

    final Response response = resource.doPost(query, req);

    final Object actualQueryId = getHeader(response, QueryResource.QUERY_ID_RESPONSE_HEADER);
    final Object actualSqlQueryId = getHeader(response, SqlResource.SQL_QUERY_ID_RESPONSE_HEADER);

    validateQueryIds(explicitQueryId, explicitSqlQueryId, actualQueryId, actualSqlQueryId);

    return response;
  }

  private ErrorResponse postSyncForException(String s, int expectedStatus) throws IOException
  {
    return postSyncForException(createSimpleQueryWithId("id", s), expectedStatus);
  }

  private ErrorResponse postSyncForException(SqlQuery query, int expectedStatus) throws IOException
  {
    final Response response = postForSyncResponse(query, req);
    assertStatusAndCommonHeaders(response, expectedStatus);
    return deserializeResponse(response, ErrorResponse.class);
  }

  private <T> T deserializeResponse(Response resp, Class<T> clazz) throws IOException
  {
    return JSON_MAPPER.readValue(responseToByteArray(resp), clazz);
  }

  public static byte[] responseToByteArray(Response resp) throws IOException
  {
    if (resp.getEntity() instanceof StreamingOutput) {
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      ((StreamingOutput) resp.getEntity()).write(baos);
      return baos.toByteArray();
    } else {
      return JSON_MAPPER.writeValueAsBytes(resp.getEntity());
    }
  }

  private String getContentType(Response resp)
  {
    return getHeader(resp, HttpHeaders.CONTENT_TYPE).toString();
  }

  @Nullable
  private Object getHeader(Response resp, String header)
  {
    final List<Object> objects = resp.getMetadata().get(header);
    if (objects == null) {
      return null;
    }
    return Iterables.getOnlyElement(objects);
  }

  private void assertStatusAndCommonHeaders(Response queryResponse, int statusCode)
  {
    Assertions.assertEquals(statusCode, queryResponse.getStatus());
    Assertions.assertEquals("application/json", getContentType(queryResponse));
    Assertions.assertNotNull(getHeader(queryResponse, QueryResource.QUERY_ID_RESPONSE_HEADER));
    Assertions.assertNotNull(getHeader(queryResponse, SqlResource.SQL_QUERY_ID_RESPONSE_HEADER));
  }

  private void validateQueryIds(
      Object explicitQueryId,
      Object explicitSqlQueryId,
      Object actualQueryId,
      Object actualSqlQueryId
  )
  {
    if (explicitQueryId == null) {
      if (null != explicitSqlQueryId) {
        Assertions.assertEquals(explicitSqlQueryId, actualQueryId);
        Assertions.assertEquals(explicitSqlQueryId, actualSqlQueryId);
      } else {
        Assertions.assertNotNull(actualQueryId);
        Assertions.assertNotNull(actualSqlQueryId);
      }
    } else {
      if (explicitSqlQueryId == null) {
        Assertions.assertEquals(explicitQueryId, actualQueryId);
        Assertions.assertEquals(explicitQueryId, actualSqlQueryId);
      } else {
        Assertions.assertEquals(explicitQueryId, actualQueryId);
        Assertions.assertEquals(explicitSqlQueryId, actualSqlQueryId);
      }
    }
  }

  @Test
  public void testListRunningQueries()
  {
    final RunningQueryRegistry registry = new RunningQueryRegistry();

    final Query<?> ownQuery = Mockito.mock(Query.class);
    Mockito.when(ownQuery.getId()).thenReturn("query-1");
    Mockito.when(ownQuery.getType()).thenReturn("timeseries");
    Mockito.when(ownQuery.getSqlQueryId()).thenReturn("sql-1");
    Mockito.when(ownQuery.getDataSource()).thenReturn(new TableDataSource(CalciteTests.DATASOURCE1));
    final AuthenticationResult regularUser =
        new AuthenticationResult("regularUser", "testAuthorizer", "testAuthenticator", null);
    registry.register(ownQuery, null, regularUser);

    final Query<?> otherQuery = Mockito.mock(Query.class);
    Mockito.when(otherQuery.getId()).thenReturn("query-2");
    Mockito.when(otherQuery.getType()).thenReturn("groupBy");
    Mockito.when(otherQuery.getDataSource()).thenReturn(new TableDataSource(CalciteTests.DATASOURCE1));
    registry.register(otherQuery, null, CalciteTests.SUPER_USER_AUTH_RESULT);

    final NativeSqlEngine nativeEngine =
        new NativeSqlEngine(null, JSON_MAPPER, (SqlStatementFactory) null, registry);
    final SqlResource nativeResource = new SqlResource(
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        lifecycleManager,
        new SqlEngineRegistry(Set.of(nativeEngine)),
        new SqlResourceQueryResultPusherFactory(
            JSON_MAPPER,
            new ServerConfig(),
            TEST_RESPONSE_CONTEXT_CONFIG,
            DUMMY_DRUID_NODE
        ),
        DefaultQueryConfig.NIL,
        new ServerConfig(),
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );

    // Users with STATE READ permission see all running queries.
    final GetQueriesResponse superUserResult =
        (GetQueriesResponse) nativeResource.doGetRunningQueries(null, null, null, makeSuperUserReq()).getEntity();
    Assertions.assertEquals(2, superUserResult.getQueries().size());

    // Other users see only their own running queries.
    final GetQueriesResponse regularUserResult =
        (GetQueriesResponse) nativeResource.doGetRunningQueries(null, null, null, makeExpectedReq(regularUser)).getEntity();
    Assertions.assertEquals(1, regularUserResult.getQueries().size());
    Assertions.assertEquals("query-1", regularUserResult.getQueries().get(0).executionId());

    // The engine parameter limits the response to the engines that the caller asked for.
    final GetQueriesResponse nativeOnlyResult =
        (GetQueriesResponse) nativeResource.doGetRunningQueries(NativeSqlEngine.NAME, null, null, makeSuperUserReq())
                                                                  .getEntity();
    Assertions.assertEquals(2, nativeOnlyResult.getQueries().size());

    final GetQueriesResponse dartOnlyResult =
        (GetQueriesResponse) nativeResource.doGetRunningQueries("msq-dart", null, null, makeSuperUserReq())
                                                                  .getEntity();
    Assertions.assertTrue(dartOnlyResult.getQueries().isEmpty());

    // Requests from Brokers that predate the engine parameter (selfOnly without engine) only receive the Dart engine,
    // because their parsers do not know the native query info.
    final GetQueriesResponse legacyPeerResult =
        (GetQueriesResponse) nativeResource.doGetRunningQueries(null, "true", null, makeSuperUserReq()).getEntity();
    Assertions.assertTrue(legacyPeerResult.getQueries().isEmpty());
  }

  @Test
  public void testGetRunningQueryReport() throws Exception
  {
    final RunningQueryRegistry registry = new RunningQueryRegistry();

    final Query<?> ownQuery = Mockito.mock(Query.class);
    Mockito.when(ownQuery.getId()).thenReturn("query-1");
    Mockito.when(ownQuery.getType()).thenReturn("timeseries");
    Mockito.when(ownQuery.getSqlQueryId()).thenReturn("sql-1");
    Mockito.when(ownQuery.getDataSource()).thenReturn(new TableDataSource(CalciteTests.DATASOURCE1));
    final AuthenticationResult regularUser =
        new AuthenticationResult("regularUser", "testAuthorizer", "testAuthenticator", null);
    registry.register(ownQuery, "SELECT COUNT(*) AS c FROM foo", regularUser);

    final ObjectMapper jsonMapper = Mockito.mock(ObjectMapper.class);
    Mockito.when(jsonMapper.writeValueAsString(Mockito.any())).thenReturn("{\"queryType\":\"timeseries\"}");

    final NativeSqlEngine nativeEngine =
        new NativeSqlEngine(null, jsonMapper, (SqlStatementFactory) null, registry);
    final SqlResource nativeResource = new SqlResource(
        CalciteTests.TEST_AUTHORIZER_MAPPER,
        lifecycleManager,
        new SqlEngineRegistry(Set.of(nativeEngine)),
        new SqlResourceQueryResultPusherFactory(
            JSON_MAPPER,
            new ServerConfig(),
            TEST_RESPONSE_CONTEXT_CONFIG,
            DUMMY_DRUID_NODE
        ),
        DefaultQueryConfig.NIL,
        new ServerConfig(),
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );

    // The list API does not include query text.
    final GetQueriesResponse listResult =
        (GetQueriesResponse) nativeResource.doGetRunningQueries(null, null, null, makeSuperUserReq()).getEntity();
    Assertions.assertEquals(1, listResult.getQueries().size());
    Assertions.assertNull(((NativeQueryInfo) listResult.getQueries().get(0)).getSql());

    // The report API returns the query text for a known query ID.
    final Response reportResponse =
        nativeResource.doGetQueryReport("sql-1", NativeSqlEngine.NAME, null, makeSuperUserReq());
    Assertions.assertEquals(200, reportResponse.getStatus());
    final GetQueryReportResponse report = (GetQueryReportResponse) reportResponse.getEntity();
    final NativeQueryInfo reportQuery = (NativeQueryInfo) report.getQueryInfo();
    Assertions.assertEquals("SELECT COUNT(*) AS c FROM foo", reportQuery.getSql());
    Assertions.assertEquals("{\"queryType\":\"timeseries\"}", reportQuery.getNativeQuery());

    // Unknown query IDs return 404.
    Assertions.assertEquals(
        404,
        nativeResource.doGetQueryReport("unknown", NativeSqlEngine.NAME, null, makeSuperUserReq()).getStatus()
    );

    // Without an engine name, reports are only looked up in the Dart engine, because query IDs are not unique across
    // engines. Callers that want a native report must name the engine.
    Assertions.assertEquals(404, nativeResource.doGetQueryReport("sql-1", null, null, makeSuperUserReq()).getStatus());

    // Requests from Brokers that predate the engine parameter (selfOnly without engine) only check the Dart engine.
    Assertions.assertEquals(
        404,
        nativeResource.doGetQueryReport("sql-1", null, "true", makeSuperUserReq()).getStatus()
    );
  }

  private MockHttpServletRequest makeSuperUserReq()
  {
    return makeExpectedReq(CalciteTests.SUPER_USER_AUTH_RESULT);
  }

  private MockHttpServletRequest makeRegularUserReq()
  {
    return makeExpectedReq(CalciteTests.REGULAR_USER_AUTH_RESULT);
  }

  private MockHttpServletRequest makeExpectedReq(AuthenticationResult authenticationResult)
  {
    MockHttpServletRequest req = new MockHttpServletRequest();
    req.attributes.put(AuthConfig.DRUID_AUTHENTICATION_RESULT, authenticationResult);
    req.remoteAddr = "1.2.3.4";
    return req;
  }

  private MockHttpServletRequest makeRequestForCancel()
  {
    MockHttpServletRequest req = new MockHttpServletRequest();
    req.attributes.put(AuthConfig.DRUID_AUTHENTICATION_RESULT, CalciteTests.REGULAR_USER_AUTH_RESULT);
    return req;
  }

  private static Function<Sequence<Object[]>, Sequence<Object[]>> errorAfterSecondRowMapFn()
  {
    return results -> {
      final AtomicLong rows = new AtomicLong();
      return results
          .flatMap(
              row -> Sequences.simple(new AbstractList<Object[]>()
              {
                @Override
                public Object[] get(int index)
                {
                  return row;
                }

                @Override
                public int size()
                {
                  return 1000;
                }
              })
          )
          .map(row -> {
            if (rows.incrementAndGet() == 3) {
              throw new ISE("Oh no!");
            } else {
              return row;
            }
          });
    };
  }

  private static class TestCancelable implements SqlLifecycleManager.Cancelable
  {
    private final AuthenticationResult owner;
    private final AtomicBoolean canceled = new AtomicBoolean();

    private TestCancelable(final AuthenticationResult owner)
    {
      this.owner = owner;
    }

    @Override
    public AuthenticationResult owner()
    {
      return owner;
    }

    @Override
    public void cancel()
    {
      canceled.set(true);
    }
  }

  private static class TestHttpStatement extends HttpStatement
  {
    private final SettableSupplier<NonnullPair<CountDownLatch, Boolean>> validateAndAuthorizeLatchSupplier;
    private final SettableSupplier<NonnullPair<CountDownLatch, Boolean>> planLatchSupplier;
    private final SettableSupplier<NonnullPair<CountDownLatch, Boolean>> executeLatchSupplier;
    private final SettableSupplier<Function<Sequence<Object[]>, Sequence<Object[]>>> sequenceMapFnSupplier;
    private final SettableSupplier<ResponseContext> responseContextSupplier;
    private final Consumer<DirectStatement> onExecute;

    private TestHttpStatement(
        final SqlToolbox lifecycleContext,
        final SqlQueryPlus sqlQueryPlus,
        final HttpServletRequest req,
        SettableSupplier<NonnullPair<CountDownLatch, Boolean>> validateAndAuthorizeLatchSupplier,
        SettableSupplier<NonnullPair<CountDownLatch, Boolean>> planLatchSupplier,
        SettableSupplier<NonnullPair<CountDownLatch, Boolean>> executeLatchSupplier,
        SettableSupplier<Function<Sequence<Object[]>, Sequence<Object[]>>> sequenceMapFnSupplier,
        SettableSupplier<ResponseContext> responseContextSupplier,
        final Consumer<DirectStatement> onAuthorize
    )
    {
      super(lifecycleContext, sqlQueryPlus, req);
      this.validateAndAuthorizeLatchSupplier = validateAndAuthorizeLatchSupplier;
      this.planLatchSupplier = planLatchSupplier;
      this.executeLatchSupplier = executeLatchSupplier;
      this.sequenceMapFnSupplier = sequenceMapFnSupplier;
      this.responseContextSupplier = responseContextSupplier;
      this.onExecute = onAuthorize;
    }

    @Override
    protected void authorize(
        DruidPlanner planner,
        Function<Set<ResourceAction>, AuthorizationResult> authorizer
    )
    {
      if (validateAndAuthorizeLatchSupplier.get() != null) {
        if (validateAndAuthorizeLatchSupplier.get().rhs) {
          super.authorize(planner, authorizer);
          validateAndAuthorizeLatchSupplier.get().lhs.countDown();
        } else {
          try {
            if (!validateAndAuthorizeLatchSupplier.get().lhs.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS)) {
              throw new RuntimeException("Latch timed out");
            }
          }
          catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
          super.authorize(planner, authorizer);
        }
      } else {
        super.authorize(planner, authorizer);
      }
    }

    @Override
    public PlannerResult createPlan(DruidPlanner planner)
    {
      final NonnullPair<CountDownLatch, Boolean> planLatch = planLatchSupplier.get();
      if (planLatch != null) {
        if (planLatch.rhs) {
          PlannerResult result = super.createPlan(planner);
          planLatch.lhs.countDown();
          return result;
        } else {
          try {
            if (!planLatch.lhs.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS)) {
              throw new RuntimeException("Latch timed out");
            }
          }
          catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
          return super.createPlan(planner);
        }
      } else {
        return super.createPlan(planner);
      }
    }

    @Override
    public ResultSet plan()
    {
      onExecute.accept(this);
      return super.plan();
    }

    @Override
    public ResultSet createResultSet(PlannerResult plannerResult)
    {
      return new ResultSet(plannerResult)
      {
        @Override
        public QueryResponse<Object[]> run()
        {
          final Function<Sequence<Object[]>, Sequence<Object[]>> sequenceMapFn =
              Optional.ofNullable(sequenceMapFnSupplier.get()).orElse(Function.identity());

          final NonnullPair<CountDownLatch, Boolean> executeLatch = executeLatchSupplier.get();
          if (executeLatch != null) {
            if (executeLatch.rhs) {
              final QueryResponse<Object[]> resp = super.run();
              Sequence<Object[]> sequence = sequenceMapFn.apply(resp.getResults());
              executeLatch.lhs.countDown();
              final ResponseContext respContext = resp.getResponseContext();
              respContext.merge(responseContextSupplier.get());
              return new QueryResponse<>(sequence, respContext);
            } else {
              try {
                if (!executeLatch.lhs.await(WAIT_TIMEOUT_SECS, TimeUnit.SECONDS)) {
                  throw new RuntimeException("Latch timed out");
                }
              }
              catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            }
          }

          final QueryResponse<Object[]> resp = super.run();
          Sequence<Object[]> sequence = sequenceMapFn.apply(resp.getResults());
          final ResponseContext respContext = resp.getResponseContext();
          respContext.merge(responseContextSupplier.get());
          return new QueryResponse<>(sequence, respContext);
        }
      };
    }
  }

  private DruidException validateErrorResponse(
      ErrorResponse errorResponse,
      String errorCode,
      DruidException.Persona targetPersona,
      DruidException.Category category,
      String messageContainsString
  )
  {
    Assertions.assertNotNull(errorResponse);

    DruidException exception = errorResponse.getUnderlyingException();

    Assertions.assertEquals(errorCode, exception.getErrorCode());
    Assertions.assertEquals(targetPersona, exception.getTargetPersona());
    Assertions.assertEquals(category, exception.getCategory());
    if (messageContainsString == null) {
      Assertions.assertNull(exception.getMessage());
    } else {
      Assertions.assertTrue(exception.getMessage().contains(messageContainsString));
    }

    return exception;
  }

  private DruidException validateInvalidSqlError(
      ErrorResponse response,
      String containsString
  )
  {
    final DruidException exception = validateInvalidInputError(response, containsString);
    Assertions.assertEquals("sql", exception.getContextValue("sourceType"));

    return exception;
  }

  @Nonnull
  private DruidException validateInvalidInputError(ErrorResponse response, String containsString)
  {
    return validateErrorResponse(
        response,
        "invalidInput",
        DruidException.Persona.USER,
        DruidException.Category.INVALID_INPUT,
        containsString
    );
  }

  private DruidException validateLegacyQueryExceptionErrorResponse(
      ErrorResponse errorResponse,
      String legacyCode,
      String errorClass,
      String messageContainsString
  )
  {
    DruidException exception = validateErrorResponse(
        errorResponse,
        QueryExceptionCompat.ERROR_CODE,
        DruidException.Persona.OPERATOR,
        convertToCategory(legacyCode),
        messageContainsString
    );

    Assertions.assertEquals(legacyCode, exception.getContextValue("legacyErrorCode"));
    Assertions.assertEquals(errorClass, exception.getContextValue("errorClass"));

    return exception;
  }

  private static DruidException.Category convertToCategory(String legacyErrorCode)
  {
    // This code is copied from QueryExceptionCompat at the time of writing.  This is because these mappings
    // are fundamentally part of the API, so reusing the code from there runs the risk that changes in the mapping
    // would change the API but not break the unit tests.  So, the unit test uses its own mapping to ensure
    // that we are validating and aware of API-affecting changes.
    switch (QueryException.fromErrorCode(legacyErrorCode)) {
      case USER_ERROR:
        return DruidException.Category.INVALID_INPUT;
      case UNAUTHORIZED:
        return DruidException.Category.UNAUTHORIZED;
      case CAPACITY_EXCEEDED:
        return DruidException.Category.CAPACITY_EXCEEDED;
      case QUERY_RUNTIME_FAILURE:
        return DruidException.Category.RUNTIME_FAILURE;
      case CANCELED:
        return DruidException.Category.CANCELED;
      case UNKNOWN:
        return DruidException.Category.UNCATEGORIZED;
      case UNSUPPORTED:
        return DruidException.Category.UNSUPPORTED;
      case TIMEOUT:
        return DruidException.Category.TIMEOUT;
      default:
        return DruidException.Category.UNCATEGORIZED;
    }
  }
}
