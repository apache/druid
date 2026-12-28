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

package org.apache.druid.testing.embedded.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.parquet.ParquetExtensionsModule;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.druid.testing.embedded.msq.EmbeddedMSQApis;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Ingestion test for Iceberg tables via a REST catalog.
 * Exercises the classloader-sensitive {@code DynConstructors} path in
 * {@code RestIcebergCatalog.setupCatalog()} (see #18015, #18017).
 */
public class IcebergRestCatalogIngestionTest extends EmbeddedClusterTestBase
{
  private static final String ICEBERG_NAMESPACE = "default";
  private static final String ICEBERG_TABLE_NAME = "test_events";
  private static final String ICEBERG_V2_TABLE_NAME = "test_events_v2_deletes";
  private static final String ICEBERG_MULTI_FILE_TABLE_NAME = "test_events_multi_file";
  private static final Logger log = new Logger(IcebergRestCatalogIngestionTest.class);

  private static final Schema ICEBERG_SCHEMA = new Schema(
      Types.NestedField.required(1, "event_time", Types.StringType.get()),
      Types.NestedField.required(2, "name", Types.StringType.get()),
      Types.NestedField.required(3, "value", Types.LongType.get())
  );

  private final IcebergRestCatalogResource icebergCatalog = new IcebergRestCatalogResource();

  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer()
      .setServerMemory(300_000_000L)
      .addProperty("druid.worker.capacity", "2");
  private final EmbeddedBroker broker = new EmbeddedBroker();

  private EmbeddedMSQApis msqApis;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withEmbeddedDerbyAndZookeeper()
        .useLatchableEmitter()
        .addResource(icebergCatalog)
        .addExtension(ParquetExtensionsModule.class)
        .addServer(overlord)
        .addServer(coordinator)
        .addServer(indexer)
        .addServer(broker)
        .addServer(new EmbeddedHistorical());
  }

  @BeforeAll
  public void setupIcebergTable() throws IOException
  {
    msqApis = new EmbeddedMSQApis(cluster, overlord);

    icebergCatalog.createNamespace(ICEBERG_NAMESPACE);
    final Table table = icebergCatalog.createTable(ICEBERG_NAMESPACE, ICEBERG_TABLE_NAME, ICEBERG_SCHEMA);

    final ImmutableList<ImmutableMap<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("event_time", "2024-01-01T00:00:00.000Z", "name", "alice", "value", 100L),
        ImmutableMap.of("event_time", "2024-01-01T01:00:00.000Z", "name", "bob", "value", 200L),
        ImmutableMap.of("event_time", "2024-01-01T02:00:00.000Z", "name", "charlie", "value", 300L)
    );

    final String filepath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    final OutputFile file = table.io().newOutputFile(filepath);

    final DataWriter<GenericRecord> writer;
    try (DataWriter<GenericRecord> w = Parquet.writeData(file)
                                              .schema(ICEBERG_SCHEMA)
                                              .createWriterFunc(GenericParquetWriter::create)
                                              .overwrite()
                                              .withSpec(table.spec())
                                              .build()) {
      for (final ImmutableMap<String, Object> row : rows) {
        final GenericRecord record = GenericRecord.create(ICEBERG_SCHEMA);
        record.set(0, row.get("event_time"));
        record.set(1, row.get("name"));
        record.set(2, row.get("value"));
        w.write(record);
      }
      writer = w;
    }

    table.newAppend().appendFile(writer.toDataFile()).commit();
  }

  @AfterAll
  public void tearDownIceberg()
  {
    icebergCatalog.dropTable(ICEBERG_NAMESPACE, ICEBERG_TABLE_NAME);
    icebergCatalog.dropTable(ICEBERG_NAMESPACE, ICEBERG_V2_TABLE_NAME);
    icebergCatalog.dropTable(ICEBERG_NAMESPACE, ICEBERG_MULTI_FILE_TABLE_NAME);
    icebergCatalog.dropNamespace(ICEBERG_NAMESPACE);
  }

  @Test
  public void testIngestFromIcebergRestCatalog()
  {
    ingestFromIcebergRestCatalog(dataSource, false);
  }

  @Test
  public void testIngestFromIcebergRestCatalogWithArrowReader()
  {
    ingestFromIcebergRestCatalog(dataSource + "_arrow", true);
  }

  /**
   * With the default of one concurrent subtask, native batch reads the Arrow input in one sequential task, which
   * closes the reader iterator twice.
   */
  @Test
  public void testNativeBatchIngestFromIcebergRestCatalogWithArrowReader()
  {
    final String targetDataSource = dataSource + "_native_arrow";
    runNativeBatchArrowTask(targetDataSource, ICEBERG_TABLE_NAME, "{\"type\": \"index_parallel\"}");
    verifyIngestedRows(targetDataSource);
  }

  /**
   * The Arrow input splits by data file, so native batch reads each of the three files in its own subtask, and each
   * subtask publishes its own segment.
   */
  @Test
  public void testParallelNativeBatchIngestFromIcebergRestCatalogWithArrowReader() throws IOException
  {
    final Table table = icebergCatalog.createTable(ICEBERG_NAMESPACE, ICEBERG_MULTI_FILE_TABLE_NAME, ICEBERG_SCHEMA);
    final DataFile alice = writeDataFile(
        table,
        ImmutableList.of(ImmutableList.of("2024-01-01T00:00:00.000Z", "alice", 100L))
    );
    final DataFile bob = writeDataFile(
        table,
        ImmutableList.of(ImmutableList.of("2024-01-01T01:00:00.000Z", "bob", 200L))
    );
    final DataFile charlie = writeDataFile(
        table,
        ImmutableList.of(ImmutableList.of("2024-01-01T02:00:00.000Z", "charlie", 300L))
    );
    table.newAppend().appendFile(alice).appendFile(bob).appendFile(charlie).commit();

    final String targetDataSource = dataSource + "_parallel_arrow";
    runNativeBatchArrowTask(
        targetDataSource,
        ICEBERG_MULTI_FILE_TABLE_NAME,
        "{\"type\": \"index_parallel\", \"maxNumConcurrentSubTasks\": 2,"
        + " \"splitHintSpec\": {\"type\": \"maxSize\", \"maxNumFiles\": 1}}"
    );
    verifyIngestedRows(targetDataSource);
    cluster.callApi().verifySqlQuery(
        "SELECT COUNT(*) FROM sys.segments WHERE datasource = '%s'",
        targetDataSource,
        "3"
    );
  }

  private void runNativeBatchArrowTask(final String targetDataSource, final String tableName, final String tuningConfig)
  {
    final String taskId = EmbeddedClusterApis.newTaskId(targetDataSource);
    final String taskSpec = StringUtils.format(
        """
            {
              "type": "index_parallel",
              "id": "%s",
              "spec": {
                "dataSchema": {
                  "dataSource": "%s",
                  "timestampSpec": {"column": "event_time", "format": "iso"},
                  "dimensionsSpec": {"dimensions": ["name", {"type": "long", "name": "value"}]},
                  "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
                },
                "ioConfig": {
                  "type": "index_parallel",
                  "inputSource": {
                    "type": "iceberg",
                    "tableName": "%s",
                    "namespace": "%s",
                    "icebergCatalog": {
                      "type": "rest",
                      "catalogUri": "%s",
                      "catalogProperties": {"io-impl": "org.apache.iceberg.hadoop.HadoopFileIO"}
                    },
                    "useArrowReader": true,
                    "arrowBatchSize": 2
                  }
                },
                "tuningConfig": %s
              }
            }
            """,
        taskId,
        targetDataSource,
        tableName,
        ICEBERG_NAMESPACE,
        icebergCatalog.getCatalogUri(),
        tuningConfig
    );

    final Map<String, Object> task = EmbeddedClusterApis.deserializeJsonToMap(taskSpec);
    cluster.callApi().onLeaderOverlord(o -> o.runTask(taskId, task));
    cluster.callApi().waitForTaskToSucceed(taskId, overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(targetDataSource, coordinator, broker);
  }

  /**
   * Ingests an Iceberg format-version-2 table that has position and equality delete files, through MSQ. This goes
   * through the delete-aware native reader: MSQ slices the V2 splits, ships them to the worker, and the worker reads
   * data files and applies the deletes.
   */
  @Test
  public void testIngestFromIcebergRestCatalogWithV2DeleteFiles() throws IOException
  {
    final Table table = icebergCatalog.createTable(
        ICEBERG_NAMESPACE,
        ICEBERG_V2_TABLE_NAME,
        ICEBERG_SCHEMA,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    // Two data files so that MSQ has more than one V2 split to slice.
    final DataFile dataFile1 = writeDataFile(
        table,
        ImmutableList.of(
            ImmutableList.of("2024-01-01T00:00:00.000Z", "alice", 100L),
            ImmutableList.of("2024-01-01T01:00:00.000Z", "bob", 200L),
            ImmutableList.of("2024-01-01T02:00:00.000Z", "charlie", 300L)
        )
    );
    final DataFile dataFile2 = writeDataFile(
        table,
        ImmutableList.of(
            ImmutableList.of("2024-01-01T03:00:00.000Z", "dave", 400L),
            ImmutableList.of("2024-01-01T04:00:00.000Z", "erin", 500L),
            ImmutableList.of("2024-01-01T05:00:00.000Z", "frank", 600L)
        )
    );
    table.newAppend().appendFile(dataFile1).appendFile(dataFile2).commit();

    // Position deletes: bob (position 1 of file 1) and dave (position 0 of file 2).
    final DeleteFile positionDeletes1 = writePositionDeleteFile(table, dataFile1.location(), 1L);
    final DeleteFile positionDeletes2 = writePositionDeleteFile(table, dataFile2.location(), 0L);
    // Equality delete: any row with name = erin.
    final DeleteFile equalityDeletes = writeEqualityDeleteFile(table, "erin");
    table.newRowDelta()
         .addDeletes(positionDeletes1)
         .addDeletes(positionDeletes2)
         .addDeletes(equalityDeletes)
         .commit();

    final String targetDataSource = dataSource + "_v2";
    ingestFromIcebergRestCatalog(targetDataSource, ICEBERG_V2_TABLE_NAME, false);

    cluster.callApi().verifySqlQuery(
        "SELECT __time, \"name\", \"value\" FROM %s ORDER BY __time",
        targetDataSource,
        "2024-01-01T00:00:00.000Z,alice,100\n"
        + "2024-01-01T02:00:00.000Z,charlie,300\n"
        + "2024-01-01T05:00:00.000Z,frank,600"
    );
  }

  private static DataFile writeDataFile(final Table table, final List<List<Object>> rows) throws IOException
  {
    final String filepath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    final OutputFile file = table.io().newOutputFile(filepath);
    final DataWriter<GenericRecord> writer;
    try (DataWriter<GenericRecord> w = Parquet.writeData(file)
                                              .schema(ICEBERG_SCHEMA)
                                              .createWriterFunc(GenericParquetWriter::create)
                                              .overwrite()
                                              .withSpec(table.spec())
                                              .build()) {
      for (final List<Object> row : rows) {
        final GenericRecord record = GenericRecord.create(ICEBERG_SCHEMA);
        record.set(0, row.get(0));
        record.set(1, row.get(1));
        record.set(2, row.get(2));
        w.write(record);
      }
      writer = w;
    }
    return writer.toDataFile();
  }

  private static DeleteFile writePositionDeleteFile(
      final Table table,
      final String dataFilePath,
      final long position
  ) throws IOException
  {
    final String path = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    final PositionDeleteWriter<GenericRecord> writer =
        Parquet.writeDeletes(table.io().newOutputFile(path))
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .buildPositionWriter();
    try {
      final PositionDelete<GenericRecord> positionDelete = PositionDelete.create();
      positionDelete.set(dataFilePath, position);
      writer.write(positionDelete);
    }
    finally {
      writer.close();
    }
    return writer.toDeleteFile();
  }

  private static DeleteFile writeEqualityDeleteFile(final Table table, final String name) throws IOException
  {
    final String path = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    final Schema deleteSchema = ICEBERG_SCHEMA.select("name");
    final EqualityDeleteWriter<GenericRecord> writer =
        Parquet.writeDeletes(table.io().newOutputFile(path))
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .rowSchema(deleteSchema)
               .equalityFieldIds(ICEBERG_SCHEMA.findField("name").fieldId())
               .buildEqualityWriter();
    try {
      final GenericRecord record = GenericRecord.create(deleteSchema);
      record.setField("name", name);
      writer.write(record);
    }
    finally {
      writer.close();
    }
    return writer.toDeleteFile();
  }

  private void ingestFromIcebergRestCatalog(final String targetDataSource, final boolean useArrowReader)
  {
    ingestFromIcebergRestCatalog(targetDataSource, ICEBERG_TABLE_NAME, useArrowReader);
    verifyIngestedRows(targetDataSource);
  }

  private void verifyIngestedRows(final String targetDataSource)
  {
    cluster.callApi().verifySqlQuery(
        "SELECT __time, \"name\", \"value\" FROM %s ORDER BY __time",
        targetDataSource,
        "2024-01-01T00:00:00.000Z,alice,100\n"
        + "2024-01-01T01:00:00.000Z,bob,200\n"
        + "2024-01-01T02:00:00.000Z,charlie,300"
    );
  }

  private void ingestFromIcebergRestCatalog(
      final String targetDataSource,
      final String tableName,
      final boolean useArrowReader
  )
  {
    final long startNanos = System.nanoTime();
    final String catalogUri = icebergCatalog.getCatalogUri();
    final String warehouseSource = useArrowReader ? "" : "\"warehouseSource\":{\"type\":\"local\"}";
    final String arrowReaderOptions = useArrowReader
                                      ? "\"useArrowReader\":true,\"arrowBatchSize\":2"
                                      : "";

    final String sql = StringUtils.format(
        "INSERT INTO %s\n"
        + "SELECT\n"
        + "  TIME_PARSE(\"event_time\") AS __time,\n"
        + "  \"name\",\n"
        + "  \"value\"\n"
        + "FROM TABLE(\n"
        + "  EXTERN(\n"
        + "    '{\"type\":\"iceberg\","
        + "\"tableName\":\"%s\","
        + "\"namespace\":\"%s\","
        + "\"icebergCatalog\":{\"type\":\"rest\",\"catalogUri\":\"%s\","
        + "\"catalogProperties\":{\"io-impl\":\"org.apache.iceberg.hadoop.HadoopFileIO\"}},"
        + "%s%s}',\n"
        + "    '{\"type\":\"parquet\"}',\n"
        + "    '[{\"type\":\"string\",\"name\":\"event_time\"},"
        + "{\"type\":\"string\",\"name\":\"name\"},"
        + "{\"type\":\"long\",\"name\":\"value\"}]'\n"
        + "  )\n"
        + ")\n"
        + "PARTITIONED BY ALL TIME",
        targetDataSource,
        tableName,
        ICEBERG_NAMESPACE,
        catalogUri,
        warehouseSource,
        arrowReaderOptions
    );

    final SqlTaskStatus taskStatus = msqApis.submitTaskSql(sql);
    cluster.callApi().waitForTaskToSucceed(taskStatus.getTaskId(), overlord);
    cluster.callApi().waitForAllSegmentsToBeAvailable(targetDataSource, coordinator, broker);

    log.info(
        "Iceberg REST catalog ingestion timing: useArrowReader[%s], dataSource[%s], elapsedMs[%d]",
        useArrowReader,
        targetDataSource,
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
    );
  }
}
