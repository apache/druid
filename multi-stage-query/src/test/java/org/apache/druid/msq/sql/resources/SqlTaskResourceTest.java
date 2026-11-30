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

import com.google.common.collect.ImmutableList;
import org.apache.druid.common.exception.AllowedRegexErrorResponseTransformStrategy;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.common.exception.NoErrorResponseTransformStrategy;
import org.apache.druid.common.exception.PersonaBasedErrorTransformStrategy;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.msq.test.MSQTestBase;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.server.initialization.ServerConfig;
import org.apache.druid.sql.calcite.util.QueryFrameworkUtils;
import org.apache.druid.sql.http.SqlQuery;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.ws.rs.core.Response;

/**
 * Forbidden responses from {@link SqlTaskResource}, which returns the message produced by SQL authorization.
 */
public class SqlTaskResourceTest extends MSQTestBase
{
  /**
   * The test authorizer allows reading this datasource but denies writing it.
   */
  private static final String READ_ONLY_DATASOURCE = "readOnlyDatasource";

  @Test
  public void testForbidden_namesDeniedResource()
  {
    Assertions.assertEquals(
        StringUtils.format(
            "Unauthorized: user[allowAll] has no WRITE permission on resource type[DATASOURCE] name[%s] "
            + "in authorizer[allowAll]. Ask your administrator to grant this permission to you or your roles.",
            READ_ONLY_DATASOURCE
        ),
        postForbiddenQuery(NoErrorResponseTransformStrategy.INSTANCE)
    );
  }

  @Test
  public void testForbidden_emptyAllowlistHidesDetail()
  {
    Assertions.assertEquals(
        "Unauthorized",
        postForbiddenQuery(new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of()))
    );
  }

  @Test
  public void testForbidden_personaStrategyKeepsDetail()
  {
    final String message = postForbiddenQuery(PersonaBasedErrorTransformStrategy.INSTANCE);
    Assertions.assertTrue(message.contains("name[" + READ_ONLY_DATASOURCE + "]"), message);
  }

  /**
   * Posts an INSERT into a datasource the caller can read but not write, checks that it is a 403, and returns the
   * error message.
   */
  private String postForbiddenQuery(ErrorResponseTransformStrategy strategy)
  {
    final SqlTaskResource resource = new SqlTaskResource(
        makeSqlStatementFactory(strategy),
        DefaultQueryConfig.NIL,
        objectMapper,
        new ServerConfig(),
        QueryFrameworkUtils.TEST_QUERY_CONTEXT_CONFIG
    );
    final Response response = resource.doPost(
        new SqlQuery(
            StringUtils.format("INSERT INTO %s SELECT * FROM foo PARTITIONED BY ALL", READ_ONLY_DATASOURCE),
            null,
            false,
            false,
            false,
            null,
            null
        ),
        SqlStatementResourceTest.makeOkRequest()
    );
    Assertions.assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
    return ((SqlTaskStatus) response.getEntity()).getError().getUnderlyingException().getMessage();
  }
}
