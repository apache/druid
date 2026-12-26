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

package org.apache.druid.server.system.table;

import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class SystemTableAuthorizationTest
{
  private static final AuthenticationResult AUTHENTICATION_RESULT =
      new AuthenticationResult("test-user", AuthConfig.ALLOW_ALL_NAME, null, null);

  /**
   * Rows are filtered by READ permission on their datasource, and the authorizer is asked once per datasource.
   * A row without a datasource, such as a task without one, has no resource to authorize, so it is hidden without
   * asking the authorizer.
   * The authorizer isn't an {@link AllowAllAuthorizer}, which would skip row authorization altogether.
   */
  @Test
  public void testDataSourceReadRowAuthorizerAsksOncePerDatasource()
  {
    final List<String> authorizedDataSources = new ArrayList<>();
    final Authorizer authorizer = (authenticationResult, resource, action) -> {
      authorizedDataSources.add(resource.getName());
      return "allowed".equals(resource.getName()) ? Access.OK : Access.DENIED;
    };
    final List<Object[]> rows = List.of(
        new Object[]{"s1", "allowed"},
        new Object[]{"s2", "denied"},
        new Object[]{"s3", "allowed"},
        new Object[]{"s4", "denied"},
        new Object[]{"s5", null}
    );

    final SystemTableAccess access = SystemTableAuthorization.dataSourceReadRowAuthorizer(1)
                                                             .authorize(AUTHENTICATION_RESULT, mapper(authorizer));

    final List<Object> segmentIds = new ArrayList<>();
    access.apply(rows, SegmentsTableDescriptor.ROW_SIGNATURE).forEach(row -> segmentIds.add(row[0]));
    Assertions.assertEquals(List.of("s1", "s3"), segmentIds);
    Assertions.assertEquals(List.of("allowed", "denied"), authorizedDataSources);
  }

  /**
   * The allow-all authorizer allows every row without checking rows one by one.
   */
  @Test
  public void testDataSourceReadRowAuthorizerAllowsAllRowsForAllowAllAuthorizer()
  {
    Assertions.assertSame(
        SystemTableAccess.ALL_ROWS,
        SystemTableAuthorization.dataSourceReadRowAuthorizer(1)
                                .authorize(AUTHENTICATION_RESULT, mapper(new AllowAllAuthorizer(null)))
    );
  }

  private static AuthorizerMapper mapper(final Authorizer authorizer)
  {
    return new AuthorizerMapper(null)
    {
      @Override
      public Authorizer getAuthorizer(final String name)
      {
        return authorizer;
      }
    };
  }
}
