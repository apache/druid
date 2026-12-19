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

import com.google.common.collect.Lists;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class SystemTableAuthorizationTest
{
  private static final int DATASOURCE_COLUMN = 1;

  /**
   * Rows are filtered by READ permission on their datasource, and the authorizer is asked once per datasource.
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
        new Object[]{"s4", "denied"}
    );

    final List<Object> ids = new ArrayList<>();
    SystemTableAuthorization.dataSourceReadRowAuthorizer(DATASOURCE_COLUMN)
                            .authorize(
                                new AuthenticationResult("test", "authorizer", "test", null),
                                new AuthorizerMapper(Map.of("authorizer", authorizer))
                            )
                            .apply(rows, SupervisorTableDescriptor.ROW_SIGNATURE)
                            .forEach(row -> ids.add(row[0]));

    Assertions.assertEquals(List.of("s1", "s3"), ids);
    Assertions.assertEquals(List.of("allowed", "denied"), authorizedDataSources);
  }

  /**
   * A row without a datasource has no resource whose permission can be checked, so it is hidden from every caller.
   * Allow-all authorization takes a shortcut that skips the permission check, so it is tested along with an authorizer
   * that allows every datasource.
   */
  @Test
  public void testDataSourceReadRowAuthorizerDropsRowsWithoutDatasource()
  {
    final Authorizer allowsEveryDatasource = (authenticationResult, resource, action) -> Access.OK;
    final Object[] rowWithoutDatasource = new Object[]{"supervisor-none", null};
    final Object[] rowWithDatasource = new Object[]{"supervisor-wikipedia", "wikipedia"};

    for (final Authorizer authorizer : List.of(new AllowAllAuthorizer(null), allowsEveryDatasource)) {
      final List<Object[]> result = Lists.newArrayList(
          SystemTableAuthorization.dataSourceReadRowAuthorizer(DATASOURCE_COLUMN)
                                  .authorize(
                                      new AuthenticationResult("test", "authorizer", "test", null),
                                      new AuthorizerMapper(Map.of("authorizer", authorizer))
                                  )
                                  .apply(
                                      List.of(rowWithoutDatasource, rowWithDatasource),
                                      SupervisorTableDescriptor.ROW_SIGNATURE
                                  )
      );

      Assertions.assertEquals(1, result.size());
      Assertions.assertSame(rowWithDatasource, result.getFirst());
    }
  }
}
