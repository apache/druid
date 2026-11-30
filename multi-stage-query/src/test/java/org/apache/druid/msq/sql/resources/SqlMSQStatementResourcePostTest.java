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

package org.apache.druid.msq.sql.resources;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.common.exception.AllowedRegexErrorResponseTransformStrategy;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.common.exception.PersonaBasedErrorTransformStrategy;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.error.ErrorResponse;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.java.util.common.guava.Yielders;
import org.apache.druid.msq.indexing.MSQControllerTask;
import org.apache.druid.msq.indexing.destination.MSQSelectDestination;
import org.apache.druid.msq.indexing.error.InsertCannotBeEmptyFault;
import org.apache.druid.msq.indexing.error.MSQException;
import org.apache.druid.msq.sql.SqlStatementState;
import org.apache.druid.msq.sql.entity.ColumnNameAndTypes;
import org.apache.druid.msq.sql.entity.PageInformation;
import org.apache.druid.msq.sql.entity.ResultSetInformation;
import org.apache.druid.msq.sql.entity.SqlStatementResult;
import org.apache.druid.msq.test.MSQTestBase;
import org.apache.druid.msq.test.MSQTestOverlordServiceClient;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.ExecutionMode;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.http.ResultFormat;
import org.apache.druid.sql.http.SqlQuery;
import org.apache.druid.storage.NilStorageConnector;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SqlMSQStatementResourcePostTest extends MSQTestBase
{
  /**
   * The test authorizer allows reading this datasource but denies writing it.
   */
  private static final String READ_ONLY_DATASOURCE = "readOnlyDatasource";
  private static final String FORBIDDEN_INSERT_MESSAGE = StringUtils.format(
      "Unauthorized: user[allowAll] has no WRITE permission on resource type[DATASOURCE] name[%s] "
      + "in authorizer[allowAll]. Ask your administrator to grant this permission to you or your roles.",
      READ_ONLY_DATASOURCE
  );

  private SqlStatementResource resource;


  @BeforeEach
  public void init()
  {
    resource = new SqlStatementResource(
        sqlStatementFactory,
        objectMapper,
        indexingServiceClient,
        s -> localFileStorageConnector,
        authorizerMapper,
        new DefaultQueryConfig(Map.of("debug", "false")),
        new ServerConfig(),
        null,
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );
  }

  @Test
  public void testMSQSelectQueryTest() throws IOException
  {
    List<Object[]> results = ImmutableList.of(
        new Object[]{1L, ""},
        new Object[]{
            1L,
            "10.1"
        },
        new Object[]{1L, "2"},
        new Object[]{1L, "1"},
        new Object[]{1L, "def"},
        new Object[]{1L, "abc"}
    );

    Response response = resource.doPost(new SqlQuery(
        "select cnt,dim1 from foo",
        null,
        false,
        false,
        false,
        defaultAsyncContext(),
        null
    ), SqlStatementResourceTest.makeOkRequest());


    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    String taskId = ((SqlStatementResult) response.getEntity()).getQueryId();

    SqlStatementResult expected =
        new SqlStatementResult(taskId, SqlStatementState.SUCCESS,
                               MSQTestOverlordServiceClient.CREATED_TIME,
                               ImmutableList.of(
                                   new ColumnNameAndTypes(
                                       "cnt",
                                       SqlTypeName.BIGINT.getName(),
                                       ValueType.LONG.name()
                                   ),
                                   new ColumnNameAndTypes(
                                       "dim1",
                                       SqlTypeName.VARCHAR.getName(),
                                       ValueType.STRING.name()
                                   )
                               ),
                               MSQTestOverlordServiceClient.DURATION,
                               new ResultSetInformation(
                                   6L,
                                   316L,
                                   null,
                                   MSQControllerTask.DUMMY_DATASOURCE_FOR_SELECT,
                                   results,
                                   ImmutableList.of(new PageInformation(0, 6L, 316L))
                               ),
                               null
        );

    Assertions.assertEquals(
        objectMapper.writeValueAsString(expected),
        objectMapper.writeValueAsString(response.getEntity())
    );
  }


  @Test
  public void nonSupportedModes()
  {
    SqlStatementResourceTest.assertExceptionMessage(
        resource.doPost(new SqlQuery(
            "select * from foo",
            null,
            false,
            false,
            false,
            ImmutableMap.of(),
            null
        ), SqlStatementResourceTest.makeOkRequest()),
        "Execution mode is not provided to the sql statement api. "
        + "Please set [executionMode] to [ASYNC] in the query context",
        Response.Status.BAD_REQUEST
    );

    SqlStatementResourceTest.assertExceptionMessage(
        resource.doPost(new SqlQuery(
            "select * from foo",
            null,
            false,
            false,
            false,
            QueryContext.ofMap(QueryContextParameters.EXECUTION_MODE, ExecutionMode.SYNC),
            null
        ), SqlStatementResourceTest.makeOkRequest()),
        "The sql statement api currently does not support the provided execution mode [SYNC]. "
        + "Please set [executionMode] to [ASYNC] in the query context",
        Response.Status.BAD_REQUEST
    );
  }

  @Test
  public void testInvalidContextReturnsBadRequest()
  {
    SqlStatementResourceTest.assertExceptionMessage(
        resource.doPost(asyncQuery("SET debug = 2; select * from foo"), SqlStatementResourceTest.makeOkRequest()),
        "Context parameter [debug] is boolean, which allows only 0/1, '0'/'1', true/false, or 'true'/'false' (in any case), but was given [2]",
        Response.Status.BAD_REQUEST
    );
    // The resource rejects unknown parameters as configured
    SqlStatementResourceTest.assertExceptionMessage(
        resource.doPost(asyncQuery("SET useCahce = false; select * from foo"), SqlStatementResourceTest.makeOkRequest()),
        "Unknown query context parameter [useCahce]. Did you mean [useCache]?",
        Response.Status.BAD_REQUEST
    );
  }

  private static SqlQuery asyncQuery(final String sql)
  {
    return new SqlQuery(
        sql,
        null,
        false,
        false,
        false,
        QueryContext.ofMap(QueryContextParameters.EXECUTION_MODE, ExecutionMode.ASYNC),
        null
    );
  }

  @Test
  public void emptyInsert()
  {
    Response response = resource.doPost(new SqlQuery(
        "insert into foo1 select  __time, dim1 , count(*) as cnt from foo where dim1 is not null and __time < TIMESTAMP '1971-01-01 00:00:00' group by 1, 2 PARTITIONED by day clustered by dim1",
        null,
        false,
        false,
        false,
        QueryContext.builder()
                    .putAll(defaultAsyncContext())
                    .toMap(),
        null
    ), SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    SqlStatementResult actual = (SqlStatementResult) response.getEntity();

    SqlStatementResult expected = new SqlStatementResult(
        actual.getQueryId(),
        SqlStatementState.SUCCESS,
        MSQTestOverlordServiceClient.CREATED_TIME,
        null,
        MSQTestOverlordServiceClient.DURATION,
        new ResultSetInformation(0L, 0L, null, "foo1", null, null),
        null
    );
    assertSqlStatementResult(expected, actual);
  }

  @Test
  public void emptyReplace()
  {
    Response response = resource.doPost(new SqlQuery(
        "replace into foo1 overwrite all select  __time, dim1 , count(*) as cnt from foo where dim1 is not null and __time < TIMESTAMP '1971-01-01 00:00:00' group by 1, 2 PARTITIONED by day clustered by dim1",
        null,
        false,
        false,
        false,
        QueryContext.builder()
                    .putAll(defaultAsyncContext())
                    .toMap(),
        null
    ), SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    SqlStatementResult actual = (SqlStatementResult) response.getEntity();

    SqlStatementResult expected = new SqlStatementResult(
        actual.getQueryId(),
        SqlStatementState.SUCCESS,
        MSQTestOverlordServiceClient.CREATED_TIME,
        null,
        MSQTestOverlordServiceClient.DURATION,
        new ResultSetInformation(0L, 0L, null, "foo1", null, null),
        null
    );
    assertSqlStatementResult(expected, actual);
  }

  @Test
  public void insertCannotBeEmptyFaultTest()
  {
    Response response = resource.doPost(new SqlQuery(
        "insert into foo1 select  __time, dim1 , count(*) as cnt from foo where dim1 is not null and __time < TIMESTAMP '1971-01-01 00:00:00' group by 1, 2 PARTITIONED by day clustered by dim1",
        null,
        false,
        false,
        false,
        QueryContext.builder()
                    .putAll(defaultAsyncContext())
                    .put(QueryContextParameters.FAIL_ON_EMPTY_INSERT, true)
                    .toMap(),
        null
    ), SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    SqlStatementResult actual = (SqlStatementResult) response.getEntity();

    InsertCannotBeEmptyFault insertCannotBeEmptyFault = new InsertCannotBeEmptyFault("foo1");

    MSQException insertCannotBeEmpty = new MSQException(insertCannotBeEmptyFault);

    SqlStatementResult expected = new SqlStatementResult(
        actual.getQueryId(),
        SqlStatementState.FAILED,
        MSQTestOverlordServiceClient.CREATED_TIME,
        null,
        MSQTestOverlordServiceClient.DURATION,
        null,
        DruidException.fromFailure(new DruidException.Failure(InsertCannotBeEmptyFault.CODE)
        {
          @Override
          protected DruidException makeException(DruidException.DruidExceptionBuilder bob)
          {
            DruidException e = bob.forPersona(DruidException.Persona.USER)
                                  .ofCategory(DruidException.Category.UNCATEGORIZED)
                                  .build(insertCannotBeEmpty.getFault().getErrorMessage());
            e.withContext("dataSource", insertCannotBeEmptyFault.getDataSource());
            return e;
          }
        }).toErrorResponse()
    );
    assertSqlStatementResult(expected, actual);
  }

  @Test
  public void testExplain() throws IOException
  {
    Map<String, Object> context = defaultAsyncContext();
    QueryContextParameters.SQL_QUERY_ID.set(context, "queryId");
    Response response = resource.doPost(new SqlQuery(
        "explain plan for select * from foo",
        null,
        false,
        false,
        false,
        context,
        null
    ), SqlStatementResourceTest.makeOkRequest());

    Assertions.assertEquals(
        "{PLAN=[{\"query\":{\"queryType\":\"scan\",\"dataSource\":{\"type\":\"table\",\"name\":\"foo\"},\"intervals\":{\"type\":\"intervals\",\"intervals\":[\"-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z\"]},\"resultFormat\":\"compactedList\",\"columns\":[\"__time\",\"dim1\",\"dim2\",\"dim3\",\"cnt\",\"m1\",\"m2\",\"unique_dim1\"],\"context\":{\"__resultFormat\":\"object\",\"debug\":\"false\",\"executionMode\":\"ASYNC\",\"sqlQueryId\":\"queryId\"},\"columnTypes\":[\"LONG\",\"STRING\",\"STRING\",\"STRING\",\"LONG\",\"FLOAT\",\"DOUBLE\",\"COMPLEX<hyperUnique>\"],\"granularity\":{\"type\":\"all\"},\"legacy\":false},\"signature\":[{\"name\":\"__time\",\"type\":\"LONG\"},{\"name\":\"dim1\",\"type\":\"STRING\"},{\"name\":\"dim2\",\"type\":\"STRING\"},{\"name\":\"dim3\",\"type\":\"STRING\"},{\"name\":\"cnt\",\"type\":\"LONG\"},{\"name\":\"m1\",\"type\":\"FLOAT\"},{\"name\":\"m2\",\"type\":\"DOUBLE\"},{\"name\":\"unique_dim1\",\"type\":\"COMPLEX<hyperUnique>\"}],\"columnMappings\":[{\"queryColumn\":\"__time\",\"outputColumn\":\"__time\"},{\"queryColumn\":\"dim1\",\"outputColumn\":\"dim1\"},{\"queryColumn\":\"dim2\",\"outputColumn\":\"dim2\"},{\"queryColumn\":\"dim3\",\"outputColumn\":\"dim3\"},{\"queryColumn\":\"cnt\",\"outputColumn\":\"cnt\"},{\"queryColumn\":\"m1\",\"outputColumn\":\"m1\"},{\"queryColumn\":\"m2\",\"outputColumn\":\"m2\"},{\"queryColumn\":\"unique_dim1\",\"outputColumn\":\"unique_dim1\"}]}], RESOURCES=[{\"name\":\"foo\",\"type\":\"DATASOURCE\"}], ATTRIBUTES={\"statementType\":\"SELECT\"}}",
        String.valueOf(SqlStatementResourceTest.getResultRowsFromResponse(response).get(0))
    );
  }

  @Test
  public void forbiddenTest()
  {
    // The datasource is not visible to this user, so it cannot be resolved.
    final Response response = resource.doPost(
        new SqlQuery(
            StringUtils.format("select * from %s", CalciteTests.FORBIDDEN_DATASOURCE),
            null,
            false,
            false,
            false,
            defaultAsyncContext(),
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    );

    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());

    final DruidException e = ((ErrorResponse) response.getEntity()).getUnderlyingException();
    DruidExceptionMatcher.assertThat(
        e,
        DruidExceptionMatcher.invalidInput().expectMessageContains(
            StringUtils.format("Object '%s' not found", CalciteTests.FORBIDDEN_DATASOURCE)
        )
    );
  }

  @Test
  public void forbiddenTest_namesDeniedResource()
  {
    // The target is visible (READ is allowed) but not writable, so the denial reaches the caller as a 403.
    SqlStatementResourceTest.assertExceptionMessage(
        postForbiddenInsert(resource),
        FORBIDDEN_INSERT_MESSAGE,
        Response.Status.FORBIDDEN
    );
  }

  @Test
  public void forbiddenTest_emptyAllowlistHidesDetail()
  {
    // Statements sanitize the detail themselves; the MSQ resource passes the message through.
    final SqlStatementResource resourceWithOpaqueErrors = new SqlStatementResource(
        makeSqlStatementFactory(new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of())),
        objectMapper,
        indexingServiceClient,
        s -> localFileStorageConnector,
        authorizerMapper,
        new DefaultQueryConfig(Map.of("debug", "false")),
        new ServerConfig(),
        null,
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );
    SqlStatementResourceTest.assertExceptionMessage(
        postForbiddenInsert(resourceWithOpaqueErrors),
        "Unauthorized",
        Response.Status.FORBIDDEN
    );
  }

  @Test
  public void forbiddenTest_personaStrategyReturns403()
  {
    // The persona strategy throws from its message function; a denial must still be a 403, not a 500.
    final SqlStatementResource resourceWithPersona = new SqlStatementResource(
        makeSqlStatementFactory(PersonaBasedErrorTransformStrategy.INSTANCE),
        objectMapper,
        indexingServiceClient,
        s -> localFileStorageConnector,
        authorizerMapper,
        new DefaultQueryConfig(Map.of("debug", "false")),
        new ServerConfig()
        {
          @Override
          public ErrorResponseTransformStrategy getErrorResponseTransformStrategy()
          {
            return PersonaBasedErrorTransformStrategy.INSTANCE;
          }
        },
        null,
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );
    SqlStatementResourceTest.assertExceptionMessage(
        postForbiddenInsert(resourceWithPersona),
        FORBIDDEN_INSERT_MESSAGE,
        Response.Status.FORBIDDEN
    );
  }

  /**
   * Posts an INSERT into {@link #READ_ONLY_DATASOURCE}, which the test authorizer lets the caller read but not write.
   */
  private Response postForbiddenInsert(SqlStatementResource statementResource)
  {
    return statementResource.doPost(
        new SqlQuery(
            StringUtils.format("INSERT INTO %s SELECT * FROM foo PARTITIONED BY ALL", READ_ONLY_DATASOURCE),
            null,
            false,
            false,
            false,
            defaultAsyncContext(),
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    );
  }

  @Test
  public void durableStorageDisabledTest()
  {
    SqlStatementResource resourceWithDurableStorage = new SqlStatementResource(
        sqlStatementFactory,
        objectMapper,
        indexingServiceClient,
        s -> NilStorageConnector.getInstance(),
        authorizerMapper,
        DefaultQueryConfig.NIL,
        new ServerConfig(),
        null,
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );

    String errorMessage = "The sql statement api cannot read from the select destination [durableStorage] provided in "
                          + "the query context [selectDestination] since it is not configured on the broker. It is recommended to "
                          + "configure durable storage as it allows the user to fetch large result sets. "
                          + "Please contact your cluster admin to configure durable storage.";
    Map<String, Object> context = defaultAsyncContext();
    QueryContextParameters.SELECT_DESTINATION.set(context, MSQSelectDestination.DURABLESTORAGE.getName());

    SqlStatementResourceTest.assertExceptionMessage(resourceWithDurableStorage.doPost(
                                                        new SqlQuery(
                                                            "select * from foo",
                                                            null,
                                                            false,
                                                            false,
                                                            false,
                                                            context,
                                                            null
                                                        ),
                                                        SqlStatementResourceTest.makeOkRequest()
                                                    ), errorMessage,
                                                    Response.Status.BAD_REQUEST
    );
  }

  @Test
  public void testWithDurableStorage() throws IOException
  {
    Map<String, Object> context = defaultAsyncContext();
    QueryContextParameters.SELECT_DESTINATION.set(context, MSQSelectDestination.DURABLESTORAGE.getName());
    QueryContextParameters.ROWS_PER_PAGE.set(context, 2);

    SqlStatementResult sqlStatementResult = (SqlStatementResult) resource.doPost(
        new SqlQuery(
            "select cnt,dim1 from foo",
            null,
            false,
            false,
            false,
            context,
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    ).getEntity();

    Assertions.assertEquals(ImmutableList.of(
        new PageInformation(0, 2L, 120L, 0, 0),
        new PageInformation(1, 2L, 118L, 0, 1),
        new PageInformation(2, 2L, 122L, 0, 2)
    ), sqlStatementResult.getResultSetInformation().getPages());

    assertExpectedResults(
        "{\"cnt\":1,\"dim1\":\"\"}\n"
        + "{\"cnt\":1,\"dim1\":\"10.1\"}\n"
        + "{\"cnt\":1,\"dim1\":\"2\"}\n"
        + "{\"cnt\":1,\"dim1\":\"1\"}\n"
        + "{\"cnt\":1,\"dim1\":\"def\"}\n"
        + "{\"cnt\":1,\"dim1\":\"abc\"}\n"
        + "\n",
        resource.doGetResults(
            sqlStatementResult.getQueryId(),
            null,
            ResultFormat.OBJECTLINES.name(),
            null,
            SqlStatementResourceTest.makeOkRequest()
        ),
        objectMapper
    );

    assertExpectedResults(
        "{\"cnt\":1,\"dim1\":\"\"}\n"
        + "{\"cnt\":1,\"dim1\":\"10.1\"}\n"
        + "\n",
        resource.doGetResults(
            sqlStatementResult.getQueryId(),
            0L,
            ResultFormat.OBJECTLINES.name(),
            null,
            SqlStatementResourceTest.makeOkRequest()
        ),
        objectMapper
    );

    assertExpectedResults(
        "{\"cnt\":1,\"dim1\":\"def\"}\n"
        + "{\"cnt\":1,\"dim1\":\"abc\"}\n"
        + "\n",
        resource.doGetResults(
            sqlStatementResult.getQueryId(),
            2L,
            ResultFormat.OBJECTLINES.name(),
            null,
            SqlStatementResourceTest.makeOkRequest()
        ),
        objectMapper
    );
  }


  @Test
  public void testMultipleWorkersWithPageSizeLimiting() throws IOException
  {
    Map<String, Object> context = defaultAsyncContext();
    QueryContextParameters.SELECT_DESTINATION.set(context, MSQSelectDestination.DURABLESTORAGE.getName());
    QueryContextParameters.ROWS_PER_PAGE.set(context, 2);
    QueryContextParameters.MAX_NUM_TASKS.set(context, 3);

    final File toRead = getResourceAsTemporaryFile("/wikipedia-sampled.json");
    final String toReadAsJson = queryFramework().queryJsonMapper().writeValueAsString(toRead.getAbsolutePath());


    SqlStatementResult sqlStatementResult = (SqlStatementResult) resource.doPost(
        new SqlQuery(
            "SELECT\n"
            + "  floor(TIME_PARSE(\"timestamp\") to day) AS __time,\n"
            + "  user\n"
            + "FROM TABLE(\n"
            + "  EXTERN(\n"
            + "    '{ \"files\": [" + toReadAsJson + "," + toReadAsJson + "],\"type\":\"local\"}',\n"
            + "    '{\"type\": \"json\"}',\n"
            + "    '[{\"name\": \"timestamp\", \"type\": \"string\"}, {\"name\": \"page\", \"type\": \"string\"}, {\"name\": \"user\", \"type\": \"string\"}]'\n"
            + "  )\n"
            + ") where user like '%ot%'",
            null,
            false,
            false,
            false,
            context,
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    ).getEntity();

    Assertions.assertEquals(ImmutableList.of(
        new PageInformation(0, 2L, 128L, 0, 0),
        new PageInformation(1, 2L, 132L, 1, 1),
        new PageInformation(2, 2L, 128L, 0, 2),
        new PageInformation(3, 2L, 132L, 1, 3),
        new PageInformation(4, 2L, 130L, 0, 4)
    ), sqlStatementResult.getResultSetInformation().getPages());


    List<List<Object>> rows = new ArrayList<>();
    rows.add(ImmutableList.of(1466985600000L, "Lsjbot"));
    rows.add(ImmutableList.of(1466985600000L, "Lsjbot"));
    rows.add(ImmutableList.of(1466985600000L, "Beau.bot"));
    rows.add(ImmutableList.of(1466985600000L, "Beau.bot"));
    rows.add(ImmutableList.of(1466985600000L, "Lsjbot"));
    rows.add(ImmutableList.of(1466985600000L, "Lsjbot"));
    rows.add(ImmutableList.of(1466985600000L, "TaxonBot"));
    rows.add(ImmutableList.of(1466985600000L, "TaxonBot"));
    rows.add(ImmutableList.of(1466985600000L, "GiftBot"));
    rows.add(ImmutableList.of(1466985600000L, "GiftBot"));

    Assertions.assertEquals(rows, SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        null,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));

    Assertions.assertEquals(rows.subList(0, 2), SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        0L,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));

    Assertions.assertEquals(rows.subList(2, 4), SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        1L,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));

    Assertions.assertEquals(rows.subList(4, 6), SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        2L,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));

    Assertions.assertEquals(rows.subList(6, 8), SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        3L,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));

    Assertions.assertEquals(rows.subList(8, 10), SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        4L,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));
  }

  @Test
  public void testResultFormat() throws Exception
  {
    Map<String, Object> context = defaultAsyncContext();
    QueryContextParameters.SELECT_DESTINATION.set(context, MSQSelectDestination.DURABLESTORAGE.name());

    SqlStatementResult sqlStatementResult = (SqlStatementResult) resource.doPost(
        new SqlQuery(
            "select cnt,dim1 from foo",
            null,
            false,
            false,
            false,
            context,
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    ).getEntity();

    final List<ColumnNameAndTypes> columnNameAndTypes = ImmutableList.of(
        new ColumnNameAndTypes("cnt", "cnt", "cnt"),
        new ColumnNameAndTypes("dim1", "dim1", "dim1")
    );

    List<Object[]> expectedRows = ImmutableList.of(
        new Object[]{1, ""},
        new Object[]{1, "10.1"},
        new Object[]{1, "2"},
        new Object[]{1, "1"},
        new Object[]{1, "def"},
        new Object[]{1, "abc"}
    );

    for (ResultFormat resultFormat : ResultFormat.values()) {
      Assertions.assertArrayEquals(
          createExpectedResultsInFormat(resultFormat, expectedRows, columnNameAndTypes, objectMapper),
          responseToByteArray(
              resource.doGetResults(
                  sqlStatementResult.getQueryId(),
                  null,
                  resultFormat.name(),
                  null,
                  SqlStatementResourceTest.makeOkRequest()
              ), objectMapper
          )
      );

      Assertions.assertArrayEquals(
          createExpectedResultsInFormat(resultFormat, expectedRows, columnNameAndTypes, objectMapper),
          responseToByteArray(
              resource.doGetResults(
                  sqlStatementResult.getQueryId(),
                  0L,
                  resultFormat.name(),
                  null,
                  SqlStatementResourceTest.makeOkRequest()
              ), objectMapper
          )
      );
    }
  }

  @Test
  public void testResultFormatWithParamInSelect() throws IOException
  {
    Map<String, Object> context = defaultAsyncContext();
    QueryContextParameters.SELECT_DESTINATION.set(context, MSQSelectDestination.DURABLESTORAGE.name());

    SqlStatementResult sqlStatementResult = (SqlStatementResult) resource.doPost(
        new SqlQuery(
            "select cnt,dim1 from foo",
            ResultFormat.OBJECTLINES,
            false,
            false,
            false,
            context,
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    ).getEntity();


    List<List<Object>> rows = new ArrayList<>();
    rows.add(ImmutableList.of(1, ""));
    rows.add(ImmutableList.of(1, "10.1"));
    rows.add(ImmutableList.of(1, "2"));
    rows.add(ImmutableList.of(1, "1"));
    rows.add(ImmutableList.of(1, "def"));
    rows.add(ImmutableList.of(1, "abc"));

    Assertions.assertEquals(rows, SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        null,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));

    Assertions.assertEquals(rows, SqlStatementResourceTest.getResultRowsFromResponse(resource.doGetResults(
        sqlStatementResult.getQueryId(),
        0L,
        ResultFormat.ARRAY.name(),
        null,
        SqlStatementResourceTest.makeOkRequest()
    )));
  }

  private byte[] createExpectedResultsInFormat(
      ResultFormat resultFormat,
      List<Object[]> resultsList,
      List<ColumnNameAndTypes> rowSignature,
      ObjectMapper jsonMapper
  ) throws Exception
  {
    ByteArrayOutputStream os = new ByteArrayOutputStream();
    try (final ResultFormat.Writer writer = resultFormat.createFormatter(os, jsonMapper)) {
      SqlStatementResource.resultPusherInternal(writer, Yielders.each(Sequences.simple(resultsList)), rowSignature);
    }
    return os.toByteArray();
  }

  private void assertExpectedResults(String expectedResult, Response resultsResponse, ObjectMapper objectMapper)
      throws IOException
  {
    byte[] bytes = responseToByteArray(resultsResponse, objectMapper);
    Assertions.assertEquals(expectedResult, new String(bytes, StandardCharsets.UTF_8));
  }

  public static byte[] responseToByteArray(Response resp, ObjectMapper objectMapper) throws IOException
  {
    if (resp.getEntity() instanceof StreamingOutput) {
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      ((StreamingOutput) resp.getEntity()).write(baos);
      return baos.toByteArray();
    } else {
      return objectMapper.writeValueAsBytes(resp.getEntity());
    }
  }

  @Test
  public void testInsert()
  {
    Response response = resource.doPost(new SqlQuery(
        "insert into foo1 select  __time, dim1 , count(*) as cnt from foo where dim1 is not null group by 1, 2 PARTITIONED by day clustered by dim1",
        null,
        false,
        false,
        false,
        defaultAsyncContext(),
        null
    ), SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    SqlStatementResult actual = (SqlStatementResult) response.getEntity();


    SqlStatementResult expected = new SqlStatementResult(
        actual.getQueryId(),
        SqlStatementState.SUCCESS,
        MSQTestOverlordServiceClient.CREATED_TIME,
        null,
        MSQTestOverlordServiceClient.DURATION,
        new ResultSetInformation(6L, 0L, null, "foo1", null, null),
        null
    );
    assertSqlStatementResult(expected, actual);

    Response getResponse = resource.doGetStatus(actual.getQueryId(), false, SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), getResponse.getStatus());
    assertSqlStatementResult(expected, (SqlStatementResult) getResponse.getEntity());

    Response resultsResponse = resource.doGetResults(
        actual.getQueryId(),
        0L,
        null,
        null,
        SqlStatementResourceTest.makeOkRequest()
    );
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resultsResponse.getStatus());
    Assertions.assertNull(resultsResponse.getEntity());
  }


  @Test
  public void testReplaceAll()
  {
    Response response = resource.doPost(new SqlQuery(
        "replace into foo1 overwrite all select  __time, dim1 , count(*) as cnt from foo where dim1 is not null group by 1, 2 PARTITIONED by day clustered by dim1",
        null,
        false,
        false,
        false,
        defaultAsyncContext(),
        null
    ), SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());

    SqlStatementResult actual = (SqlStatementResult) response.getEntity();


    SqlStatementResult expected = new SqlStatementResult(
        actual.getQueryId(),
        SqlStatementState.SUCCESS,
        MSQTestOverlordServiceClient.CREATED_TIME,
        null,
        MSQTestOverlordServiceClient.DURATION,
        new ResultSetInformation(6L, 0L, null, "foo1", null, null),
        null
    );
    assertSqlStatementResult(expected, actual);

    Response getResponse = resource.doGetStatus(actual.getQueryId(), false, SqlStatementResourceTest.makeOkRequest());
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), getResponse.getStatus());
    assertSqlStatementResult(expected, (SqlStatementResult) getResponse.getEntity());

    Response resultsResponse = resource.doGetResults(
        actual.getQueryId(),
        0L,
        null,
        null,
        SqlStatementResourceTest.makeOkRequest()
    );
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resultsResponse.getStatus());
    Assertions.assertNull(resultsResponse.getEntity());
  }


  private static Map<String, Object> defaultAsyncContext()
  {
    Map<String, Object> context = new HashMap<>();
    context.put(QueryContextParameters.EXECUTION_MODE.getName(), ExecutionMode.ASYNC.name());
    return context;
  }

  private void assertSqlStatementResult(SqlStatementResult expected, SqlStatementResult actual)
  {
    Assertions.assertEquals(expected.getQueryId(), actual.getQueryId());
    Assertions.assertEquals(expected.getCreatedAt(), actual.getCreatedAt());
    Assertions.assertEquals(expected.getSqlRowSignature(), actual.getSqlRowSignature());
    Assertions.assertEquals(expected.getDurationMs(), actual.getDurationMs());
    Assertions.assertEquals(expected.getStages(), actual.getStages());
    Assertions.assertEquals(expected.getState(), actual.getState());
    Assertions.assertEquals(expected.getWarnings(), actual.getWarnings());
    Assertions.assertEquals(expected.getResultSetInformation(), actual.getResultSetInformation());

    if (actual.getCounters() == null || expected.getCounters() == null) {
      Assertions.assertEquals(expected.getCounters(), actual.getCounters());
    } else {
      Assertions.assertEquals(expected.getCounters().toString(), actual.getCounters().toString());
    }

    if (actual.getErrorResponse() == null || expected.getErrorResponse() == null) {
      Assertions.assertEquals(expected.getErrorResponse(), actual.getErrorResponse());
    } else {
      Assertions.assertEquals(expected.getErrorResponse().getAsMap(), actual.getErrorResponse().getAsMap());
    }
  }
}
