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

package org.apache.druid.testing.embedded.msq;

import org.apache.druid.data.input.parquet.ParquetExtensionsModule;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.hdfs.HdfsStorageResource;
import org.apache.druid.testing.embedded.indexing.Resources;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;

/**
 * Ingests a file from HDFS (an in-process {@link org.apache.hadoop.hdfs.MiniDFSCluster}) through an MSQ task which names
 * it with the {@code HDFS} table function.
 */
public class EmbeddedHdfsTableFunctionTest extends EmbeddedClusterTestBase
{
  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer()
      .setServerMemory(300_000_000L)
      .addProperty("druid.worker.capacity", "2");
  private final EmbeddedBroker broker = new EmbeddedBroker().setServerMemory(200_000_000);
  private final HdfsStorageResource hdfs = new HdfsStorageResource(false);

  private EmbeddedMSQApis msqApis;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withEmbeddedDerbyAndZookeeper()
        .useLatchableEmitter()
        .addExtension(ParquetExtensionsModule.class)
        .addResource(hdfs)
        .addServer(overlord)
        .addServer(coordinator)
        .addServer(indexer)
        .addServer(broker)
        .addServer(new EmbeddedHistorical());
  }

  @BeforeAll
  public void copyFileToHdfs() throws IOException
  {
    msqApis = new EmbeddedMSQApis(cluster, overlord);
    hdfs.getFileSystem().copyFromLocalFile(
        new Path(Resources.getFileForResource("data/parquet/wikipedia_index_data1.parquet").toURI()),
        new Path("/parquet/data1/file")
    );
  }

  @Test
  public void testReplaceFromHdfs()
  {
    final String sql = StringUtils.format(
        "REPLACE INTO %s OVERWRITE ALL\n"
        + "SELECT TIME_PARSE(\"timestamp\") AS __time, page, added, delta, deleted, namespace\n"
        + "FROM TABLE(HDFS(paths => ARRAY['/parquet/data1'], format => 'parquet')) EXTEND (\n"
        + "  \"timestamp\" VARCHAR, page VARCHAR, added BIGINT, delta BIGINT, deleted BIGINT, namespace VARCHAR\n"
        + ")\n"
        + "PARTITIONED BY DAY",
        dataSource
    );
    final SqlTaskStatus taskStatus = msqApis.submitTaskSql(sql);
    cluster.callApi().waitForTaskToSucceed(taskStatus.getTaskId(), overlord.latchableEmitter());
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
    cluster.callApi().verifySqlQuery(
        "SELECT __time, page, added, delta, deleted, namespace FROM %s ORDER BY __time",
        dataSource,
        "2013-08-31T01:02:33.000Z,Gypsy Danger,57,-143,200,article\n"
        + "2013-08-31T03:32:45.000Z,Striker Eureka,459,330,129,wikipedia\n"
        + "2013-08-31T07:11:21.000Z,Cherno Alpha,123,111,12,article"
    );
  }
}
