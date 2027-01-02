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

package org.apache.druid.testing.embedded.query.sys.segments;

import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.http.client.CredentialedHttpClient;
import org.apache.druid.java.util.http.client.HttpClient;
import org.apache.druid.java.util.http.client.auth.BasicCredentials;
import org.apache.druid.server.coordinator.CreateDataSegments;
import org.apache.druid.server.security.Action;
import org.apache.druid.server.security.Resource;
import org.apache.druid.server.security.ResourceAction;
import org.apache.druid.server.security.ResourceType;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.auth.EmbeddedBasicAuthResource;
import org.apache.druid.testing.embedded.auth.HttpUtil;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * {@code sys.unused_segments} with SQL, read by the Broker from the metadata store through a Coordinator.
 * The queries don't set {@code useDruidEngineForSystemTables}, since the table needs no context parameter.
 */
public class NativeSysUnusedSegmentsTest extends EmbeddedClusterTestBase
{
  private static final String ALLOWED_DATASOURCE = "allowed_datasource";
  private static final String OTHER_DATASOURCE = "other_datasource";
  private static final String PASSWORD = "helloworld";

  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedBroker broker = new EmbeddedBroker();

  private HttpClient adminClient;
  private HttpClient datasourceUser;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster.withEmbeddedDerbyAndZookeeper()
                               .addResource(new EmbeddedBasicAuthResource())
                               .addCommonProperty("druid.query.enableDruidEngineForSystemTables", "true")
                               .addServer(coordinator)
                               .addServer(overlord)
                               .addServer(broker);
  }

  @BeforeAll
  public void setupUsersAndSegments()
  {
    adminClient = client(EmbeddedBasicAuthResource.ADMIN_USER, EmbeddedBasicAuthResource.ADMIN_PASSWORD);
    EmbeddedBasicAuthResource.createUserWithPermissions(
        adminClient,
        coordinator,
        "datasourceUser",
        PASSWORD,
        "datasourceUserRole",
        List.of(new ResourceAction(new Resource(ALLOWED_DATASOURCE, ResourceType.DATASOURCE), Action.READ))
    );
    datasourceUser = client("datasourceUser", PASSWORD);
    addUnusedSegments(ALLOWED_DATASOURCE, 3);
    addUnusedSegments(OTHER_DATASOURCE, 2);
  }

  /**
   * Filters, limits, aggregations and sorts return the unused segments of every datasource.
   */
  @Test
  public void testReadsUnusedSegments()
  {
    assertSql(adminClient, "5", "SELECT COUNT(*) FROM sys.unused_segments");
    assertSql(
        adminClient,
        """
        allowed_datasource,3
        other_datasource,2""",
        "SELECT datasource, COUNT(*) FROM sys.unused_segments GROUP BY 1 ORDER BY 1"
    );
    assertSql(
        adminClient,
        "other_datasource,2026-01-02T00:00:00.000Z",
        """
        SELECT datasource, "start" FROM sys.unused_segments
        WHERE datasource = 'other_datasource' AND "start" >= '2026-01-02'
        LIMIT 10
        """
    );
    Assertions.assertEquals(2, sql(adminClient, "SELECT segment_id FROM sys.unused_segments LIMIT 2").lines().count());
  }

  /**
   * The time columns are timestamps, and comparisons with a time find the segments that were marked unused just now.
   */
  @Test
  public void testFiltersByTimeColumns()
  {
    assertSql(
        adminClient,
        "5",
        """
        SELECT COUNT(*) FROM sys.unused_segments
        WHERE used_status_last_updated >= CURRENT_TIMESTAMP - INTERVAL '1' DAY
        """
    );
    assertSql(
        adminClient,
        "0",
        "SELECT COUNT(*) FROM sys.unused_segments WHERE used_status_last_updated < '2020-01-01'"
    );
  }

  /**
   * A user sees only the segments of the datasources it may read, even when a limit stops the read early.
   */
  @Test
  public void testReturnsOnlySegmentsOfReadableDatasources()
  {
    assertSql(datasourceUser, "3", "SELECT COUNT(*) FROM sys.unused_segments");
    assertSql(
        datasourceUser,
        """
        allowed_datasource
        allowed_datasource
        allowed_datasource""",
        "SELECT datasource FROM sys.unused_segments LIMIT 4"
    );
    assertSql(datasourceUser, "", "SELECT datasource FROM sys.unused_segments WHERE datasource = 'other_datasource'");
  }

  private void addUnusedSegments(final String dataSource, final int numSegments)
  {
    final List<DataSegment> segments = CreateDataSegments.ofDatasource(dataSource)
                                                         .forIntervals(numSegments, Granularities.DAY)
                                                         .startingAt("2026-01-01")
                                                         .eachOfSizeInMb(100);
    overlord.bindings().segmentsMetadataStorage().commitSegments(Set.copyOf(segments), null);
    overlord.bindings().segmentsMetadataStorage().markAllSegmentsAsUnused(dataSource);
  }

  private void assertSql(final HttpClient client, final String expectedCsv, final String sql)
  {
    Assertions.assertEquals(expectedCsv, sql(client, sql), sql);
  }

  /**
   * Sends SQL to the Broker, and returns the CSV rows.
   */
  private String sql(final HttpClient client, final String sql)
  {
    return HttpUtil.makeRequest(
        client,
        HttpMethod.POST,
        getServerUrl(broker) + "/druid/v2/sql",
        Map.of("query", sql, "resultFormat", "csv"),
        HttpResponseStatus.OK
    ).getContent().trim();
  }

  private HttpClient client(final String user, final String password)
  {
    return new CredentialedHttpClient(new BasicCredentials(user, password), broker.bindings().globalHttpClient());
  }
}
