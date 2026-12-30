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
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

public class SupervisorTableDescriptorTest
{
  private static final int SUPERVISOR_ID_COLUMN = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("supervisor_id");
  private static final int DATASOURCE_COLUMN = SupervisorTableDescriptor.ROW_SIGNATURE.indexOf("datasource");

  /**
   * The table has the columns of the SQL sys.supervisors table and no others, so no column used only for authorization
   * can reach query results.
   */
  @Test
  public void testRowSignatureHasOnlyPublicColumns()
  {
    Assertions.assertEquals(
        List.of(
            "supervisor_id",
            "datasource",
            "state",
            "detailed_state",
            "healthy",
            "type",
            "source",
            "suspended",
            "spec"
        ),
        SupervisorTableDescriptor.ROW_SIGNATURE.getColumnNames()
    );
  }

  /**
   * Each row needs DATASOURCE READ on the datasource in its own datasource column, matching the SQL sys.supervisors
   * table.
   * Each supervisor is named after the other's datasource, so reading the wrong column would keep the wrong row.
   */
  @Test
  public void testRowAuthorizerReadsDatasourceColumn()
  {
    final Authorizer readsWikipediaOnly = (authenticationResult, resource, action) ->
        ResourceType.DATASOURCE.equals(resource.getType())
        && "wikipedia".equals(resource.getName())
        && Action.READ.equals(action) ? Access.OK : Access.DENIED;
    final Object[] readableRow = supervisorRow("koalas", "wikipedia");

    final List<Object[]> result = Lists.newArrayList(
        new SupervisorTableDescriptor().getRowAuthorizer()
                                       .authorize(
                                           new AuthenticationResult("test", "wikipediaOnly", "test", null),
                                           new AuthorizerMapper(Map.of("wikipediaOnly", readsWikipediaOnly))
                                       )
                                       .apply(
                                           List.of(readableRow, supervisorRow("wikipedia", "koalas")),
                                           SupervisorTableDescriptor.ROW_SIGNATURE
                                       )
    );

    Assertions.assertEquals(1, result.size());
    Assertions.assertSame(readableRow, result.getFirst());
  }

  /**
   * sys.supervisors is read from the leader Overlord only, and its rows are authorized one by one.
   */
  @Test
  public void testReadFromLeaderOverlordOnly()
  {
    final SupervisorTableDescriptor descriptor = new SupervisorTableDescriptor();
    Assertions.assertEquals(SystemTableTargetNodes.LEADER_ONLY, descriptor.getTargetNodes());
    Assertions.assertEquals(Set.of(NodeRole.OVERLORD), descriptor.getNodeRoles());
    Assertions.assertTrue(descriptor.hasRowLevelAuthorization());
  }

  private static Object[] supervisorRow(final String supervisorId, final String dataSource)
  {
    final Object[] row = new Object[SupervisorTableDescriptor.ROW_SIGNATURE.size()];
    row[SUPERVISOR_ID_COLUMN] = supervisorId;
    row[DATASOURCE_COLUMN] = dataSource;
    return row;
  }
}
