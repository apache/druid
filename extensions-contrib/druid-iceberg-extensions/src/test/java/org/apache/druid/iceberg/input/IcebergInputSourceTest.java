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

package org.apache.druid.iceberg.input;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.avro.generic.GenericData;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.InputSplit;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.MaxSizeSplitHintSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LocalInputSource;
import org.apache.druid.data.input.impl.LocalInputSourceFactory;
import org.apache.druid.data.input.impl.NestedInputFormat;
import org.apache.druid.data.input.impl.SplittableInputSource;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.iceberg.common.IcebergDruidModule;
import org.apache.druid.iceberg.filter.IcebergEqualsFilter;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class IcebergInputSourceTest
{
  private IcebergCatalog testCatalog;
  private TableIdentifier tableIdentifier;
  private File warehouseDir;

  private Schema tableSchema = new Schema(
      Types.NestedField.required(1, "id", Types.StringType.get()),
      Types.NestedField.required(2, "name", Types.StringType.get())
  );
  private Map<String, Object> tableData = ImmutableMap.of("id", "123988", "name", "Foo");

  private static final String NAMESPACE = "default";
  private static final String TABLENAME = "foosTable";

  @BeforeEach
  public void setup() throws IOException
  {
    warehouseDir = FileUtils.createTempDir();
    testCatalog = new LocalCatalog(warehouseDir.getPath(), new HashMap<>(), true);
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), TABLENAME);

    createAndLoadTable(tableIdentifier);
  }

  @Test
  public void testInputSource() throws IOException
  {
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    List<File> localInputSourceList = splits.map(inputSource::withSplit)
                                            .map(inpSource -> (LocalInputSource) inpSource)
                                            .map(LocalInputSource::getFiles)
                                            .flatMap(List::stream)
                                            .collect(Collectors.toList());

    Assertions.assertEquals(1, inputSource.estimateNumSplits(null, new MaxSizeSplitHintSpec(1L, null)));
    Assertions.assertEquals(1, localInputSourceList.size());
    CloseableIterable<Record> datafileReader = Parquet.read(Files.localInput(localInputSourceList.get(0)))
                                                      .project(tableSchema)
                                                      .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(
                                                          tableSchema,
                                                          fileSchema
                                                      ))
                                                      .build();


    for (Record record : datafileReader) {
      Assertions.assertEquals(tableData.get("id"), record.get(0));
      Assertions.assertEquals(tableData.get("name"), record.get(1));
    }
  }

  @Test
  public void testInputSourceWithEmptySource() throws IOException
  {
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        new IcebergEqualsFilter("id", "0000"),
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    Assertions.assertEquals(0, splits.count());
  }

  @Test
  public void testInputSourceWithFilter() throws IOException
  {
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        new IcebergEqualsFilter("id", "123988"),
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    List<File> localInputSourceList = splits.map(inputSource::withSplit)
                                            .map(inpSource -> (LocalInputSource) inpSource)
                                            .map(LocalInputSource::getFiles)
                                            .flatMap(List::stream)
                                            .collect(Collectors.toList());

    Assertions.assertEquals(1, inputSource.estimateNumSplits(null, new MaxSizeSplitHintSpec(1L, null)));
    Assertions.assertEquals(1, localInputSourceList.size());
    CloseableIterable<Record> datafileReader = Parquet.read(Files.localInput(localInputSourceList.get(0)))
                                                      .project(tableSchema)
                                                      .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(
                                                          tableSchema,
                                                          fileSchema
                                                      ))
                                                      .build();


    for (Record record : datafileReader) {
      Assertions.assertEquals(tableData.get("id"), record.get(0));
      Assertions.assertEquals(tableData.get("name"), record.get(1));
    }
  }

  @Test
  public void testInputSourceReadFromLatestSnapshot() throws IOException
  {
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        DateTimes.nowUtc(),
        null,
        null,
        null
    );
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    Assertions.assertEquals(1, splits.count());
  }

  @Test
  public void testCaseInsensitiveFiltering() throws IOException
  {
    LocalCatalog caseInsensitiveCatalog = new LocalCatalog(warehouseDir.getPath(), new HashMap<>(), false);
    Table icebergTableFromSchema = testCatalog.retrieveCatalog().loadTable(tableIdentifier);

    icebergTableFromSchema.updateSchema().renameColumn("name", "Name").commit();
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        new IcebergEqualsFilter("name", "Foo"),
        caseInsensitiveCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    List<File> localInputSourceList = splits.map(inputSource::withSplit)
                                            .map(inpSource -> (LocalInputSource) inpSource)
                                            .map(LocalInputSource::getFiles)
                                            .flatMap(List::stream)
                                            .collect(Collectors.toList());

    Assertions.assertEquals(1, inputSource.estimateNumSplits(null, new MaxSizeSplitHintSpec(1L, null)));
    Assertions.assertEquals(1, localInputSourceList.size());
  }

  @Test
  public void testResidualFilterModeIgnore() throws IOException
  {
    // Filter on non-partition column with IGNORE mode should succeed
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        new IcebergEqualsFilter("id", "123988"),
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        ResidualFilterMode.IGNORE,
        null,
        null
    );
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    Assertions.assertEquals(1, splits.count());
  }

  @Test
  public void testResidualFilterModeFail() throws IOException
  {
    // Filter on non-partition column with FAIL mode should throw exception
    IcebergInputSource inputSource = new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        new IcebergEqualsFilter("id", "123988"),
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        ResidualFilterMode.FAIL,
        null,
        null
    );
    DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null))
    );
    Assertions.assertTrue(
        exception.getMessage().contains("residual"),
        "Expect residual error to be thrown"
    );
  }

  @Test
  public void testResidualFilterModeFailWithPartitionedTable() throws IOException
  {
    // Cleanup default table first
    tearDown();
    // Create a partitioned table and filter on the partition column
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), "partitionedTable");
    createAndLoadPartitionedTable(tableIdentifier);

    IcebergInputSource inputSource = new IcebergInputSource(
        "partitionedTable",
        NAMESPACE,
        new IcebergEqualsFilter("id", "123988"),
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        ResidualFilterMode.FAIL,
        null,
        null
    );
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    Assertions.assertEquals(1, splits.count());
  }

  @Test
  public void testResidualFilterModeFailWithPartitionedTableNonPartitionColumn() throws IOException
  {
    // Cleanup default table first
    tearDown();
    // Create a partitioned table and filter on a non-partition column
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), "partitionedTable2");
    createAndLoadPartitionedTable(tableIdentifier);

    // Filter on non-partition column with FAIL mode should throw exception
    IcebergInputSource inputSource = new IcebergInputSource(
        "partitionedTable2",
        NAMESPACE,
        new IcebergEqualsFilter("name", "Foo"),
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        ResidualFilterMode.FAIL,
        null,
        null
    );
    DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null))
    );
    Assertions.assertTrue(
        exception.getMessage().contains("residual"),
        "Expect residual error to be thrown"
    );
  }
  /**
   * Creates a V2 format table with 3 records, writes a position-delete file that deletes row at
   * position 1, and verifies that only 2 rows survive.
   */
  @Test
  public void testInputSourceV2WithPositionDeletes() throws IOException
  {
    tearDown();
    String v2TableName = "v2PosDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    // Schema includes a timestamp column for InputRowSchema
    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "123988", "name", "Foo", "__time", 1000L),   // will be deleted
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L)
    );

    // Create V2 table and write data
    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Write a position-delete file: delete the row at position 1 (0-indexed)
    String posDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile = writePositionDeleteFile(table, dataFilePath, 1L, posDeletePath);
    table.newRowDelta().addDeletes(posDeleteFile).commit();

    // Read via IcebergInputSource
    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(2, result.size(), "Position delete should remove exactly one row");
    List<String> ids = result.stream()
                             .map(r -> r.getDimension("id").get(0))
                             .collect(Collectors.toList());
    Assertions.assertTrue(ids.contains("1"), "Row 'Alice' should survive");
    Assertions.assertFalse(ids.contains("123988"), "Row 'Foo' (id=123988) should be deleted");
    Assertions.assertTrue(ids.contains("3"), "Row 'Charlie' should survive");
  }

  /**
   * Creates a V2 format table, writes an equality-delete file that deletes any row where
   * {@code id = "123988"}, and verifies the row is absent from the reader output.
   */
  @Test
  public void testInputSourceV2WithEqualityDeletes() throws IOException
  {
    tearDown();
    String v2TableName = "v2EqDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "123988", "name", "Foo", "__time", 1000L),  // will be deleted
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L)
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Equality-delete schema: just the "id" field (field ID 1)
    Schema eqDeleteSchema = v2Schema.select(ImmutableList.of("id"));
    String eqDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile eqDeleteFile = writeEqualityDeleteFile(
        table,
        eqDeleteSchema,
        ImmutableList.of(1), // field ID for "id"
        ImmutableList.of(ImmutableMap.of("id", "123988")),
        eqDeletePath
    );
    table.newRowDelta().addDeletes(eqDeleteFile).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(2, result.size(), "Equality delete should remove exactly one row");
    List<String> ids = result.stream()
                             .map(r -> r.getDimension("id").get(0))
                             .collect(Collectors.toList());
    Assertions.assertFalse(ids.contains("123988"), "Row with id='123988' should be equality-deleted");
    Assertions.assertTrue(ids.contains("1"), "Other rows should survive");
    Assertions.assertTrue(ids.contains("3"), "Other rows should survive");
  }

  /**
   * Files registered into a table via migrate/snapshot/add_files have no Parquet field IDs; Iceberg resolves their
   * columns through the table's {@code schema.name-mapping.default}. The native reader must honor that mapping,
   * otherwise columns are matched by position (swapped here) and nested fields are dropped.
   */
  @Test
  public void testInputSourceV2WithNameMappingAndEqualityDeletes() throws IOException
  {
    tearDown();
    final String v2TableName = "v2NameMappingTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(
            3,
            "info",
            Types.StructType.of(Types.NestedField.optional(4, "k", Types.StringType.get()))
        ),
        Types.NestedField.optional(5, "__time", Types.LongType.get())
    );

    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );
    // createTable reassigns field IDs (top-level first, then nested), so build the mapping from the table's schema.
    table.updateProperties()
         .set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(MappingUtil.create(table.schema())))
         .commit();

    // Written by a non-Iceberg writer: no field IDs, and "name" comes before "id" (opposite of the table schema).
    final org.apache.avro.Schema infoAvroSchema = org.apache.avro.SchemaBuilder
        .record("info").fields().requiredString("k").endRecord();
    final org.apache.avro.Schema avroSchema = org.apache.avro.SchemaBuilder
        .record("row").fields()
        .requiredString("name")
        .requiredString("id")
        .name("info").type(infoAvroSchema).noDefault()
        .requiredLong("__time")
        .endRecord();

    final String tableLocation = table.location().startsWith("file:")
                                 ? table.location().substring("file:".length())
                                 : table.location();
    final File dataFileOnDisk = new File(tableLocation + "/data/" + UUID.randomUUID() + ".parquet");
    FileUtils.mkdirp(dataFileOnDisk.getParentFile());
    try (ParquetWriter<GenericData.Record> writer =
             AvroParquetWriter.<GenericData.Record>builder(new LocalOutputFile(dataFileOnDisk.toPath()))
                              .withSchema(avroSchema)
                              .build()) {
      for (int i = 1; i <= 3; i++) {
        final GenericData.Record info = new GenericData.Record(infoAvroSchema);
        info.put("k", "k" + i);
        final GenericData.Record row = new GenericData.Record(avroSchema);
        row.put("name", "n" + i);
        row.put("id", String.valueOf(i));
        row.put("info", info);
        row.put("__time", i * 1000L);
        writer.write(row);
      }
    }
    final DataFile dataFile = DataFiles.builder(PartitionSpec.unpartitioned())
                                       .withPath(dataFileOnDisk.getAbsolutePath())
                                       .withFormat(FileFormat.PARQUET)
                                       .withFileSizeInBytes(dataFileOnDisk.length())
                                       .withRecordCount(3)
                                       .build();
    table.newAppend().appendFile(dataFile).commit();

    // Equality delete on id = "2". Delete files are written by Iceberg and carry field IDs.
    final Schema eqDeleteSchema = table.schema().select(ImmutableList.of("id"));
    final DeleteFile eqDeleteFile = writeEqualityDeleteFile(
        table,
        eqDeleteSchema,
        ImmutableList.of(1),
        ImmutableList.of(ImmutableMap.of("id", "2")),
        table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
    );
    table.newRowDelta().addDeletes(eqDeleteFile).commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name", "info"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(2, result.size(), "Equality delete on id=2 should remove exactly one row");
    result.sort(java.util.Comparator.comparing(r -> r.getDimension("id").get(0)));
    Assertions.assertEquals("1", result.get(0).getDimension("id").get(0));
    Assertions.assertEquals("n1", result.get(0).getDimension("name").get(0));
    Assertions.assertEquals(ImmutableMap.of("k", "k1"), result.get(0).getRaw("info"));
    Assertions.assertEquals("3", result.get(1).getDimension("id").get(0));
    Assertions.assertEquals("n3", result.get(1).getDimension("name").get(0));
    Assertions.assertEquals(ImmutableMap.of("k", "k3"), result.get(1).getRaw("info"));
  }

  /**
   * A {@code snapshotTime} read must use the schema of the selected snapshot, not the table's current schema.
   * Here a column is dropped and another added after the snapshot being read.
   */
  @Test
  public void testInputSourceV2SnapshotTimeUsesSnapshotSchema() throws IOException
  {
    tearDown();
    final String v2TableName = "v2SnapshotSchemaTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    final String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    final DataFile dataFile = writeParquetDataFile(
        table,
        v2Schema,
        ImmutableList.of(
            ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
            ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L),
            ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L)
        ),
        dataFilePath
    );
    table.newAppend().appendFile(dataFile).commit();
    table.newRowDelta()
         .addDeletes(
             writePositionDeleteFile(
                 table,
                 dataFilePath,
                 1L,
                 table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();
    final long snapshotTimeMillis = table.currentSnapshot().timestampMillis();

    // Schema change after the snapshot: drop "name", add "extra".
    table.updateSchema().deleteColumn("name").addColumn("extra", Types.StringType.get()).commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        DateTimes.utc(snapshotTimeMillis),
        null,
        null,
        null
    );

    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(2, result.size());
    result.sort(java.util.Comparator.comparing(r -> r.getDimension("id").get(0)));
    Assertions.assertEquals("Alice", result.get(0).getDimension("name").get(0));
    Assertions.assertEquals("Charlie", result.get(1).getDimension("name").get(0));
  }

  /**
   * An equality key on a top-level column whose name contains '.' must match only the intended rows; the name must
   * not be treated as a path into a nested struct.
   */
  @Test
  public void testInputSourceV2EqualityDeleteOnColumnNameWithDot() throws IOException
  {
    tearDown();
    final String v2TableName = "v2DottedColumnTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "a.b", Types.StringType.get()),
        Types.NestedField.required(2, "v", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );
    final DataFile dataFile = writeParquetDataFile(
        table,
        v2Schema,
        ImmutableList.of(
            ImmutableMap.of("a.b", "x1", "v", "v1", "__time", 0L),
            ImmutableMap.of("a.b", "x2", "v", "v2", "__time", 1000L),
            ImmutableMap.of("a.b", "x3", "v", "v3", "__time", 2000L)
        ),
        table.location() + "/data/" + UUID.randomUUID() + ".parquet"
    );
    table.newAppend().appendFile(dataFile).commit();

    final Schema eqDeleteSchema = new Schema(table.schema().findField("a.b"));
    final DeleteFile eqDeleteFile = writeEqualityDeleteFile(
        table,
        eqDeleteSchema,
        ImmutableList.of(1),
        ImmutableList.of(ImmutableMap.of("a.b", "x2")),
        table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
    );
    table.newRowDelta().addDeletes(eqDeleteFile).commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("a.b", "v"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(2, result.size(), "Only the row with a.b=x2 should be deleted");
    result.sort(java.util.Comparator.comparing(r -> r.getDimension("v").get(0)));
    Assertions.assertEquals("x1", result.get(0).getDimension("a.b").get(0));
    Assertions.assertEquals("x3", result.get(1).getDimension("a.b").get(0));
  }

  /**
   * A table with delete files and a non-Parquet data file must be rejected while planning, with an error that names
   * the file and its format.
   */
  @Test
  public void testInputSourceV2RejectsNonParquetFilesWhenDeletesPresent() throws IOException
  {
    tearDown();
    final String v2TableName = "v2NonParquetTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.optional(2, "__time", Types.LongType.get())
    );
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    // Metadata-only registration of an Avro data file; the file is never opened because planning fails first.
    final String avroPath = table.location() + "/data/" + UUID.randomUUID() + ".avro";
    final DataFile avroDataFile = DataFiles.builder(PartitionSpec.unpartitioned())
                                           .withPath(avroPath)
                                           .withFormat(FileFormat.AVRO)
                                           .withFileSizeInBytes(1L)
                                           .withRecordCount(1L)
                                           .build();
    table.newAppend().appendFile(avroDataFile).commit();
    table.newRowDelta()
         .addDeletes(
             writePositionDeleteFile(
                 table,
                 avroPath,
                 0L,
                 table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)
    );
    Assertions.assertTrue(e.getMessage().contains("AVRO"), e.getMessage());
    Assertions.assertTrue(e.getMessage().contains(avroPath), e.getMessage());
  }

  /**
   * V2 format table with NO delete files should fall through to the V1 path-based approach.
   */
  @Test
  public void testInputSourceV2WithNoDeleteFiles() throws IOException
  {
    tearDown();
    String v2TableName = "v2NoDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        tableSchema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    GenericRecord record = GenericRecord.create(tableSchema);
    record.setField("id", "123988");
    record.setField("name", "Foo");
    writeAndCommit(table, tableSchema, ImmutableList.of(record));

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    // No delete files → falls through to V1 path → splits are LocalInputSource backed
    Stream<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null));
    List<InputSource> splitSources = splits.map(inputSource::withSplit).collect(Collectors.toList());

    Assertions.assertEquals(1, splitSources.size());
    // V1 path returns a LocalInputSource (not IcebergFileTaskInputSource)
    Assertions.assertFalse(splitSources.get(0) instanceof IcebergFileTaskInputSource, "V2 table without delete files should use V1 (path-based) path");
  }

  /**
   * Unit-level test for the V2 split encoding/decoding contract.
   */
  @Test
  public void testInputSourceV2SplitEncoding() throws IOException
  {
    tearDown();
    String v2TableName = "v2SplitEncTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "a", "name", "A", "__time", 0L),
        ImmutableMap.of("id", "b", "name", "B", "__time", 1000L)
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Add a position delete file so the V2 path is triggered
    String posDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile = writePositionDeleteFile(table, dataFilePath, 0L, posDeletePath);
    table.newRowDelta().addDeletes(posDeleteFile).commit();

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    // Trigger planning
    List<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null))
                                                       .collect(Collectors.toList());
    Assertions.assertEquals(1, splits.size());

    // Verify the split carries the v2 marker
    List<String> splitParts = splits.get(0).get();
    Assertions.assertEquals("v2", splitParts.get(0), "First element must be v2 marker");
    // parts[5] must be the table schema JSON
    Assertions.assertNotNull(splitParts.get(5), "Split must carry table schema JSON at index 5");
    Assertions.assertTrue(splitParts.get(5).contains("\"type\"") || splitParts.get(5).contains("fields"), "Schema JSON must look like an Iceberg schema object");
    // The POS: entry must appear at index 6 or later
    boolean hasPosEntry = splitParts.stream().anyMatch(p -> p.startsWith("POS:"));
    Assertions.assertTrue(hasPosEntry, "V2 split with position delete must contain a POS: entry");

    // withSplit must return IcebergFileTaskInputSource
    InputSource splitSource = inputSource.withSplit(splits.get(0));
    Assertions.assertTrue(splitSource instanceof IcebergFileTaskInputSource, "withSplit on a v2 split must return IcebergFileTaskInputSource");
    // Split workers only receive the configured InputFormat if the source asks for it.
    Assertions.assertTrue(splitSource.needsFormat(), "V2 split source must request the configured InputFormat");
    // MSQ's external slicer re-splits the result of withSplit and casts it to SplittableInputSource.
    Assertions.assertTrue(splitSource instanceof SplittableInputSource, "V2 split source must be a SplittableInputSource");
    // MSQ feeds the file-task source's split back through the original source, so it must round-trip with deletes.
    @SuppressWarnings("unchecked")
    final List<InputSplit<List<String>>> resplit =
        ((SplittableInputSource<List<String>>) splitSource).createSplits(null, null).collect(Collectors.toList());
    Assertions.assertEquals(1, resplit.size(), "V2 split source must yield exactly one split");
    Assertions.assertEquals(splits.get(0).get(), resplit.get(0).get(), "Re-split must preserve the V2 encoding");
    final InputSource roundTripped = inputSource.withSplit(resplit.get(0));
    Assertions.assertTrue(roundTripped instanceof IcebergFileTaskInputSource);
    Assertions.assertEquals(
        ((IcebergFileTaskInputSource) splitSource).getDeleteFiles().size(),
        ((IcebergFileTaskInputSource) roundTripped).getDeleteFiles().size(),
        "Delete files must survive MSQ re-slicing"
    );

    // A V1 split (no marker) should return a non-IcebergFileTaskInputSource.
    // Not possible to force with the current table, so just verify the encoding roundtrip:
    IcebergFileTaskInputSource decodedSource = (IcebergFileTaskInputSource) splitSource;
    Assertions.assertEquals(dataFilePath, decodedSource.getDataFilePath());
    Assertions.assertEquals("PARQUET", decodedSource.getFileFormat());
    Assertions.assertNotNull(decodedSource.getTableSchemaJson(), "Decoded source must carry table schema JSON");
    Assertions.assertEquals(1, decodedSource.getDeleteFiles().size());
    Assertions.assertTrue(decodedSource.getDeleteFiles().get(0).isPositionDelete());
    Assertions.assertEquals(NAMESPACE, decodedSource.getTableNamespace());
    Assertions.assertEquals(v2TableName, decodedSource.getTableName());
  }

  /**
   * Two sequential position-delete files against the same data file — both must be applied.
   */
  @Test
  public void testInputSourceV2MultiplePositionDeleteFiles() throws IOException
  {
    tearDown();
    String v2TableName = "v2MultiPosDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L),    // deleted by file 1
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L),
        ImmutableMap.of("id", "4", "name", "Dave", "__time", 3000L),   // deleted by file 2
        ImmutableMap.of("id", "5", "name", "Eve", "__time", 4000L)
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // First delete file: remove row at position 1 (Bob)
    String posDeletePath1 = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile1 = writePositionDeleteFile(table, dataFilePath, 1L, posDeletePath1);
    table.newRowDelta().addDeletes(posDeleteFile1).commit();

    // Second delete file: remove row at position 3 (Dave)
    String posDeletePath2 = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile2 = writePositionDeleteFile(table, dataFilePath, 3L, posDeletePath2);
    table.newRowDelta().addDeletes(posDeleteFile2).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(3, result.size(), "Both delete files must be applied; 3 rows should survive");
    List<String> ids = result.stream().map(r -> r.getDimension("id").get(0)).collect(Collectors.toList());
    Assertions.assertTrue(ids.contains("1"));
    Assertions.assertFalse(ids.contains("2"), "Bob (pos 1) should be deleted by first delete file");
    Assertions.assertTrue(ids.contains("3"));
    Assertions.assertFalse(ids.contains("4"), "Dave (pos 3) should be deleted by second delete file");
    Assertions.assertTrue(ids.contains("5"));
  }

  /**
   * All rows in a data file are position-deleted — reader must return zero rows without error.
   */
  @Test
  public void testInputSourceV2AllRowsDeleted() throws IOException
  {
    tearDown();
    String v2TableName = "v2AllDeletedTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L)
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Delete every row
    String posDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile = writePositionDeleteFile(table, dataFilePath, ImmutableList.of(0L, 1L), posDeletePath);
    table.newRowDelta().addDeletes(posDeleteFile).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(0, result.size(), "All rows deleted — reader must return zero rows");
  }

  /**
   * Both a position-delete and an equality-delete apply to the same data file.
   */
  @Test
  public void testInputSourceV2MixedDeleteTypes() throws IOException
  {
    tearDown();
    String v2TableName = "v2MixedDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L),    // removed by position delete
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L) // removed by equality delete
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Position delete: remove Bob (position 1)
    String posDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile = writePositionDeleteFile(table, dataFilePath, 1L, posDeletePath);
    table.newRowDelta().addDeletes(posDeleteFile).commit();

    // Equality delete: remove Charlie (id = "3")
    Schema eqDeleteSchema = v2Schema.select(ImmutableList.of("id"));
    String eqDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile eqDeleteFile = writeEqualityDeleteFile(
        table,
        eqDeleteSchema,
        ImmutableList.of(1),
        ImmutableList.of(ImmutableMap.of("id", "3")),
        eqDeletePath
    );
    table.newRowDelta().addDeletes(eqDeleteFile).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(1, result.size(), "Position and equality delete must both be applied; only Alice survives");
    Assertions.assertEquals("1", result.get(0).getDimension("id").get(0));
  }

  /**
   * Two data files each with their own position-delete file — confirms per-split correctness.
   */
  @Test
  public void testInputSourceV2MultipleDataFilesWithDeletes() throws IOException
  {
    tearDown();
    String v2TableName = "v2MultiDataFileTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    // Data file 1: [Alice, Bob] — delete Alice (pos 0), keep Bob
    List<Map<String, Object>> rows1 = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L)
    );
    String dataFilePath1 = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile1 = writeParquetDataFile(table, v2Schema, rows1, dataFilePath1);

    // Data file 2: [Charlie, Dave] — delete Dave (pos 1), keep Charlie
    List<Map<String, Object>> rows2 = ImmutableList.of(
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L),
        ImmutableMap.of("id", "4", "name", "Dave", "__time", 3000L)
    );
    String dataFilePath2 = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile2 = writeParquetDataFile(table, v2Schema, rows2, dataFilePath2);

    table.newAppend().appendFile(dataFile1).appendFile(dataFile2).commit();

    String posDeletePath1 = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile1 = writePositionDeleteFile(table, dataFilePath1, 0L, posDeletePath1);

    String posDeletePath2 = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile2 = writePositionDeleteFile(table, dataFilePath2, 1L, posDeletePath2);

    table.newRowDelta().addDeletes(posDeleteFile1).addDeletes(posDeleteFile2).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(2, result.size(), "One row deleted per data file; 2 should survive");
    List<String> ids = result.stream().map(r -> r.getDimension("id").get(0)).collect(Collectors.toList());
    Assertions.assertFalse(ids.contains("1"), "Alice (file1, pos 0) should be deleted");
    Assertions.assertTrue(ids.contains("2"), "Bob should survive");
    Assertions.assertTrue(ids.contains("3"), "Charlie should survive");
    Assertions.assertFalse(ids.contains("4"), "Dave (file2, pos 1) should be deleted");
  }

  /**
   * One position-delete file with entries for two data files, as engines often write one per partition. Iceberg
   * attaches it to both file scan tasks, so each split must apply only the entries for its own data file.
   */
  @Test
  public void testInputSourceV2PositionDeleteFileSpanningDataFiles() throws IOException
  {
    tearDown();
    final String v2TableName = "v2SharedPosDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    final List<Map<String, Object>> rows1 = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L)
    );
    final String dataFilePath1 = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    final DataFile dataFile1 = writeParquetDataFile(table, v2Schema, rows1, dataFilePath1);

    final List<Map<String, Object>> rows2 = ImmutableList.of(
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L),
        ImmutableMap.of("id", "4", "name", "Dave", "__time", 3000L)
    );
    final String dataFilePath2 = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    final DataFile dataFile2 = writeParquetDataFile(table, v2Schema, rows2, dataFilePath2);
    table.newAppend().appendFile(dataFile1).appendFile(dataFile2).commit();

    // Bob is position 1 of file 1 and Charlie is position 0 of file 2.
    final DeleteFile sharedPosDeletes = writePositionDeleteFile(
        table,
        ImmutableMap.of(dataFilePath1, 1L, dataFilePath2, 0L),
        table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
    );
    table.newRowDelta().addDeletes(sharedPosDeletes).commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    final List<InputSplit<List<String>>> splits = inputSource.createSplits(null, null).collect(Collectors.toList());
    Assertions.assertEquals(2, splits.size());

    final List<String> ids = new ArrayList<>();
    for (final InputSplit<List<String>> split : splits) {
      final IcebergFileTaskInputSource splitSource = (IcebergFileTaskInputSource) inputSource.withSplit(split);
      Assertions.assertEquals(1, splitSource.getDeleteFiles().size(), "Shared delete file must reach both splits");
      ids.addAll(readIds(splitSource, inputRowSchema));
    }
    Assertions.assertEquals(ImmutableList.of("1", "4"), ids.stream().sorted().collect(Collectors.toList()));
  }

  /**
   * Per the Iceberg spec, a null in an equality delete column matches rows where that column is null.
   */
  @Test
  public void testInputSourceV2EqualityDeleteWithNullKey() throws IOException
  {
    tearDown();
    final String v2TableName = "v2NullEqDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.optional(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    final Map<String, Object> rowWithNullName = new HashMap<>();
    rowWithNullName.put("id", "2");
    rowWithNullName.put("name", null);
    rowWithNullName.put("__time", 1000L);
    final List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        rowWithNullName,
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L)
    );
    final String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    table.newAppend().appendFile(writeParquetDataFile(table, v2Schema, rows, dataFilePath)).commit();

    final Map<String, Object> nullNameKey = new HashMap<>();
    nullNameKey.put("name", null);
    final DeleteFile eqDeleteFile = writeEqualityDeleteFile(
        table,
        v2Schema.select("name"),
        ImmutableList.of(2),
        ImmutableList.of(nullNameKey),
        table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
    );
    table.newRowDelta().addDeletes(eqDeleteFile).commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    Assertions.assertEquals(ImmutableList.of("1", "3"), readIds(inputSource, inputRowSchema));
  }

  /**
   * Per the Iceberg spec, an equality delete stored with a partitioned spec applies only to data files in its own
   * partition. Both partitions hold id 1, but only the row in the delete's partition must be removed.
   */
  @Test
  public void testInputSourceV2EqualityDeleteScopedToPartition() throws IOException
  {
    tearDown();
    final String v2TableName = "v2PartitionEqDeleteTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );
    final PartitionSpec spec = PartitionSpec.builderFor(v2Schema).identity("name").build();
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        spec,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    final Map<String, Object> aliceRow = ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L);
    final Map<String, Object> bobRow = ImmutableMap.of("id", "1", "name", "Bob", "__time", 1000L);
    final DataFile aliceFile = writeParquetDataFile(
        table,
        v2Schema,
        ImmutableList.of(aliceRow),
        table.location() + "/data/name=Alice/" + UUID.randomUUID() + ".parquet",
        spec,
        partitionKey(spec, v2Schema, aliceRow)
    );
    final DataFile bobFile = writeParquetDataFile(
        table,
        v2Schema,
        ImmutableList.of(bobRow),
        table.location() + "/data/name=Bob/" + UUID.randomUUID() + ".parquet",
        spec,
        partitionKey(spec, v2Schema, bobRow)
    );
    table.newAppend().appendFile(aliceFile).appendFile(bobFile).commit();

    final DeleteFile aliceDeletes = writeEqualityDeleteFile(
        table,
        v2Schema.select("id"),
        ImmutableList.of(1),
        ImmutableList.of(ImmutableMap.of("id", "1")),
        table.location() + "/delete-files/name=Alice/" + UUID.randomUUID() + ".parquet",
        spec,
        partitionKey(spec, v2Schema, aliceRow)
    );
    table.newRowDelta().addDeletes(aliceDeletes).commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );
    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }
    Assertions.assertEquals(1, result.size(), "Only the row in the delete's partition must be removed");
    Assertions.assertEquals("Bob", result.get(0).getDimension("name").get(0));
  }

  /**
   * MSQ and parallel tasks send the V2 split source to workers as JSON. After a round trip it must still carry both
   * delete files and read the same rows.
   */
  @Test
  public void testInputSourceV2SplitSourceJsonRoundTrip() throws IOException
  {
    tearDown();
    final String v2TableName = "v2SplitJsonTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );
    final Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    final List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L),
        ImmutableMap.of("id", "2", "name", "Bob", "__time", 1000L),
        ImmutableMap.of("id", "3", "name", "Charlie", "__time", 2000L)
    );
    final String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    table.newAppend().appendFile(writeParquetDataFile(table, v2Schema, rows, dataFilePath)).commit();

    final DeleteFile posDeleteFile = writePositionDeleteFile(
        table,
        dataFilePath,
        0L,
        table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
    );
    final DeleteFile eqDeleteFile = writeEqualityDeleteFile(
        table,
        v2Schema.select("name"),
        ImmutableList.of(2),
        ImmutableList.of(ImmutableMap.of("name", "Charlie")),
        table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
    );
    table.newRowDelta().addDeletes(posDeleteFile).addDeletes(eqDeleteFile).commit();

    final IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );
    final List<InputSplit<List<String>>> splits = inputSource.createSplits(null, null).collect(Collectors.toList());
    Assertions.assertEquals(1, splits.size());

    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new IcebergDruidModule().getJacksonModules());
    final InputSource roundTripped = mapper.readValue(
        mapper.writeValueAsString(inputSource.withSplit(splits.get(0))),
        InputSource.class
    );

    Assertions.assertInstanceOf(IcebergFileTaskInputSource.class, roundTripped);
    Assertions.assertEquals(2, ((IcebergFileTaskInputSource) roundTripped).getDeleteFiles().size());

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );
    Assertions.assertEquals(ImmutableList.of("2"), readIds(roundTripped, inputRowSchema));
  }

  /**
   * On the V2 (delete-aware) path, a configured {@code flattenSpec} with fields can't be applied
   * by the native reader, so ingestion must fail fast rather than silently ignore it.
   */
  @Test
  public void testInputSourceV2RejectsFlattenSpecWithFields() throws IOException
  {
    tearDown();
    String v2TableName = "v2FlattenRejectTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "name", "Alice", "__time", 0L)
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Any delete file, even one that deletes nothing, is enough to route through the V2 path.
    String posDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile = writePositionDeleteFile(table, dataFilePath, 99L, posDeletePath);
    table.newRowDelta().addDeletes(posDeleteFile).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "name"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    JSONPathSpec flattenSpec = new JSONPathSpec(
        true,
        ImmutableList.of(JSONPathFieldSpec.createRootField("name"))
    );
    FakeNestedInputFormat inputFormat = new FakeNestedInputFormat(flattenSpec, false);

    DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> inputSource.reader(inputRowSchema, inputFormat, FileUtils.createTempDir())
    );
    Assertions.assertTrue(
        exception.getMessage().contains("flattenSpec"),
        "Expect flattenSpec error to be thrown"
    );
  }

  /**
   * On the V2 (delete-aware) path, {@code binaryAsString} is cheap to replicate directly and
   * must be honored so binary columns match what the V1 (input-format-based) path would produce.
   */
  @Test
  public void testInputSourceV2HonorsBinaryAsString() throws IOException
  {
    tearDown();
    String v2TableName = "v2BinaryAsStringTable";
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), v2TableName);

    Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.optional(2, "payload", Types.BinaryType.get()),
        Types.NestedField.optional(3, "__time", Types.LongType.get())
    );

    byte[] payloadBytes = "hello".getBytes(StandardCharsets.UTF_8);
    List<Map<String, Object>> rows = ImmutableList.of(
        ImmutableMap.of("id", "1", "payload", ByteBuffer.wrap(payloadBytes), "__time", 0L)
    );

    Table table = testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        v2Schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );

    String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    DataFile dataFile = writeParquetDataFile(table, v2Schema, rows, dataFilePath);
    table.newAppend().appendFile(dataFile).commit();

    // Any delete file, even one that deletes nothing, is enough to route through the V2 path.
    String posDeletePath = table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet";
    DeleteFile posDeleteFile = writePositionDeleteFile(table, dataFilePath, 99L, posDeletePath);
    table.newRowDelta().addDeletes(posDeleteFile).commit();

    InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("id", "payload"))),
        ColumnsFilter.all()
    );

    IcebergInputSource inputSource = new IcebergInputSource(
        v2TableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );

    FakeNestedInputFormat inputFormat = new FakeNestedInputFormat(null, true);

    List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it =
             inputSource.reader(inputRowSchema, inputFormat, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }

    Assertions.assertEquals(1, result.size());
    Object payloadValue = ((MapBasedInputRow) result.get(0)).getEvent().get("payload");
    Assertions.assertEquals("hello", payloadValue, "binaryAsString=true should decode binary column as UTF-8 string");
  }

  /**
   * When the spec names its columns, the V2 reader reads only those. It still reads the equality-delete key, which
   * the spec doesn't use, so that deleted rows are dropped.
   */
  @Test
  public void testInputSourceV2ProjectionReadsOnlyRequiredColumns() throws IOException
  {
    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "price", Types.DoubleType.get()),
        Types.NestedField.optional(4, "extra", Types.StringType.get()),
        Types.NestedField.optional(5, "__time", Types.LongType.get())
    );
    final Table table = createV2Table("v2ProjectionTable", v2Schema);
    table.newAppend()
         .appendFile(
             writeParquetDataFile(
                 table,
                 v2Schema,
                 ImmutableList.of(
                     ImmutableMap.of("id", "1", "name", "Alice", "price", 1.5, "extra", "x", "__time", 0L),
                     ImmutableMap.of("id", "2", "name", "Bob", "price", 2.5, "extra", "y", "__time", 1000L),
                     ImmutableMap.of("id", "3", "name", "Carol", "price", 3.5, "extra", "z", "__time", 2000L)
                 ),
                 table.location() + "/data/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();
    commitEqualityDelete(table, "id", "2");

    // What InputRowSchemas builds for dimensions [name] and a metric on price.
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("name"))),
        ColumnsFilter.inclusionBased(ImmutableSet.of("__time", "name", "price"))
    );

    final List<InputRow> result = readTable("v2ProjectionTable", inputRowSchema);
    Assertions.assertEquals(2, result.size(), "The equality delete on id=2 must still apply");
    result.sort(Comparator.comparing(r -> r.getDimension("name").get(0)));
    Assertions.assertEquals(
        ImmutableMap.of("name", "Alice", "price", 1.5, "__time", 0L),
        ((MapBasedInputRow) result.get(0)).getEvent()
    );
    Assertions.assertEquals(
        ImmutableMap.of("name", "Carol", "price", 3.5, "__time", 2000L),
        ((MapBasedInputRow) result.get(1)).getEvent()
    );
  }

  /**
   * A nested equality-delete key must be read even when the spec doesn't use its parent struct.
   */
  @Test
  public void testInputSourceV2ProjectionKeepsNestedEqualityDeleteKey() throws IOException
  {
    final Table table = createV2Table(
        "v2ProjectionNestedKeyTable",
        new Schema(
            Types.NestedField.required(1, "name", Types.StringType.get()),
            Types.NestedField.optional(
                2,
                "info",
                Types.StructType.of(
                    Types.NestedField.optional(3, "city", Types.StringType.get()),
                    Types.NestedField.optional(4, "zip", Types.StringType.get())
                )
            ),
            Types.NestedField.optional(5, "__time", Types.LongType.get())
        )
    );
    // createTable reassigns field IDs, so use the table's schema.
    final Schema schema = table.schema();
    final Types.StructType infoType = schema.findField("info").type().asStructType();
    final String[] cities = {"Paris", "Rome", "Oslo"};
    final List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < cities.length; i++) {
      final GenericRecord info = GenericRecord.create(infoType);
      info.setField("city", cities[i]);
      info.setField("zip", "z" + i);
      rows.add(ImmutableMap.of("name", "n" + i, "info", info, "__time", i * 1000L));
    }
    table.newAppend()
         .appendFile(writeParquetDataFile(table, schema, rows, table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
         .commit();

    final Schema deleteSchema = schema.select(ImmutableList.of("info.city"));
    final GenericRecord deletedInfo = GenericRecord.create(deleteSchema.findField("info").type().asStructType());
    deletedInfo.setField("city", "Rome");
    table.newRowDelta()
         .addDeletes(
             writeEqualityDeleteFile(
                 table,
                 deleteSchema,
                 ImmutableList.of(schema.findField("info.city").fieldId()),
                 ImmutableList.of(ImmutableMap.of("info", deletedInfo)),
                 table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("name"))),
        ColumnsFilter.inclusionBased(ImmutableSet.of("__time", "name"))
    );

    final List<InputRow> result = readTable("v2ProjectionNestedKeyTable", inputRowSchema);
    Assertions.assertEquals(2, result.size(), "The equality delete on info.city=Rome must still apply");
    result.sort(Comparator.comparing(r -> r.getDimension("name").get(0)));
    Assertions.assertEquals(ImmutableMap.of("name", "n0", "__time", 0L), ((MapBasedInputRow) result.get(0)).getEvent());
    Assertions.assertEquals(ImmutableMap.of("name", "n2", "__time", 2000L), ((MapBasedInputRow) result.get(1)).getEvent());
    // Struct columns are hidden from the event's key set, so check the lookup too.
    Assertions.assertNull(result.get(0).getRaw("info"), "info is only read for the delete key");
  }

  /**
   * Projection doesn't change the number of rows read, so position deletes still hit the right rows.
   */
  @Test
  public void testInputSourceV2ProjectionWithPositionAndEqualityDeletes() throws IOException
  {
    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "extra", Types.StringType.get()),
        Types.NestedField.optional(4, "__time", Types.LongType.get())
    );
    final Table table = createV2Table("v2ProjectionMixedDeletesTable", v2Schema);
    final String dataFilePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    final List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      rows.add(ImmutableMap.of("id", String.valueOf(i), "name", "n" + i, "extra", "e" + i, "__time", i * 1000L));
    }
    table.newAppend().appendFile(writeParquetDataFile(table, v2Schema, rows, dataFilePath)).commit();
    table.newRowDelta()
         .addDeletes(
             writePositionDeleteFile(
                 table,
                 dataFilePath,
                 0L,
                 table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();
    commitEqualityDelete(table, "id", "2");

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("name"))),
        ColumnsFilter.inclusionBased(ImmutableSet.of("__time", "name"))
    );

    final List<String> names = readTable("v2ProjectionMixedDeletesTable", inputRowSchema)
        .stream()
        .map(r -> r.getDimension("name").get(0))
        .sorted()
        .collect(Collectors.toList());
    Assertions.assertEquals(ImmutableList.of("n1", "n3"), names);
  }

  /**
   * Files without Parquet field IDs are resolved through the table's name mapping. Projection must keep that working,
   * including for an equality-delete key that the spec doesn't use.
   */
  @Test
  public void testInputSourceV2ProjectionWithNameMapping() throws IOException
  {
    final Table table = createV2Table(
        "v2ProjectionNameMappingTable",
        new Schema(
            Types.NestedField.required(1, "id", Types.StringType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()),
            Types.NestedField.optional(4, "__time", Types.LongType.get())
        )
    );
    table.updateProperties()
         .set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(MappingUtil.create(table.schema())))
         .commit();

    // Written by a non-Iceberg writer: no field IDs, and the columns are in a different order than the table schema.
    final org.apache.avro.Schema avroSchema = org.apache.avro.SchemaBuilder
        .record("row").fields()
        .requiredString("extra")
        .requiredString("name")
        .requiredString("id")
        .requiredLong("__time")
        .endRecord();
    final String tableLocation = table.location().startsWith("file:")
                                 ? table.location().substring("file:".length())
                                 : table.location();
    final File dataFileOnDisk = new File(tableLocation + "/data/" + UUID.randomUUID() + ".parquet");
    FileUtils.mkdirp(dataFileOnDisk.getParentFile());
    try (ParquetWriter<GenericData.Record> writer =
             AvroParquetWriter.<GenericData.Record>builder(new LocalOutputFile(dataFileOnDisk.toPath()))
                              .withSchema(avroSchema)
                              .build()) {
      for (int i = 1; i <= 3; i++) {
        final GenericData.Record row = new GenericData.Record(avroSchema);
        row.put("extra", "e" + i);
        row.put("name", "n" + i);
        row.put("id", String.valueOf(i));
        row.put("__time", i * 1000L);
        writer.write(row);
      }
    }
    table.newAppend()
         .appendFile(
             DataFiles.builder(PartitionSpec.unpartitioned())
                      .withPath(dataFileOnDisk.getAbsolutePath())
                      .withFormat(FileFormat.PARQUET)
                      .withFileSizeInBytes(dataFileOnDisk.length())
                      .withRecordCount(3)
                      .build()
         )
         .commit();
    commitEqualityDelete(table, "id", "2");

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("name"))),
        ColumnsFilter.inclusionBased(ImmutableSet.of("__time", "name"))
    );

    final List<InputRow> result = readTable("v2ProjectionNameMappingTable", inputRowSchema);
    Assertions.assertEquals(2, result.size(), "The equality delete on id=2 must still apply");
    result.sort(Comparator.comparing(r -> r.getDimension("name").get(0)));
    Assertions.assertEquals(ImmutableMap.of("name", "n1", "__time", 1000L), ((MapBasedInputRow) result.get(0)).getEvent());
    Assertions.assertEquals(ImmutableMap.of("name", "n3", "__time", 3000L), ((MapBasedInputRow) result.get(1)).getEvent());
  }

  /**
   * Parallel subtasks read each V2 file through {@link IcebergFileTaskInputSource}, so projection must apply there too.
   */
  @Test
  public void testInputSourceV2ProjectionOnSplitReader() throws IOException
  {
    final Schema v2Schema = new Schema(
        Types.NestedField.required(1, "id", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "extra", Types.StringType.get()),
        Types.NestedField.optional(4, "__time", Types.LongType.get())
    );
    final Table table = createV2Table("v2ProjectionSplitTable", v2Schema);
    table.newAppend()
         .appendFile(
             writeParquetDataFile(
                 table,
                 v2Schema,
                 ImmutableList.of(
                     ImmutableMap.of("id", "1", "name", "Alice", "extra", "x", "__time", 0L),
                     ImmutableMap.of("id", "2", "name", "Bob", "extra", "y", "__time", 1000L)
                 ),
                 table.location() + "/data/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();
    commitEqualityDelete(table, "id", "2");

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("__time", "millis", null),
        new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("name"))),
        ColumnsFilter.inclusionBased(ImmutableSet.of("__time", "name"))
    );
    final IcebergInputSource inputSource = newInputSource("v2ProjectionSplitTable");
    final List<InputSplit<List<String>>> splits = inputSource.createSplits(null, new MaxSizeSplitHintSpec(null, null))
                                                             .collect(Collectors.toList());
    Assertions.assertEquals(1, splits.size());

    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.withSplit(splits.get(0))
                                                     .reader(inputRowSchema, null, FileUtils.createTempDir())
                                                     .read(null)) {
      it.forEachRemaining(result::add);
    }
    Assertions.assertEquals(1, result.size(), "The equality delete on id=2 must still apply");
    Assertions.assertEquals(ImmutableMap.of("name", "Alice", "__time", 0L), ((MapBasedInputRow) result.get(0)).getEvent());
  }

  /**
   * Minimal {@link NestedInputFormat} test double that also exposes a Parquet-style
   * {@code getBinaryAsString()} accessor, mirroring {@code ParquetInputFormat}'s shape without
   * depending on the parquet-extensions module.
   */
  private static class FakeNestedInputFormat extends NestedInputFormat
  {
    private final boolean binaryAsString;

    FakeNestedInputFormat(JSONPathSpec flattenSpec, boolean binaryAsString)
    {
      super(flattenSpec);
      this.binaryAsString = binaryAsString;
    }

    public boolean getBinaryAsString()
    {
      return binaryAsString;
    }

    @Override
    public boolean isSplittable()
    {
      return false;
    }

    @Override
    public InputEntityReader createReader(
        InputRowSchema inputRowSchema,
        InputEntity source,
        File temporaryDirectory
    )
    {
      throw new UnsupportedOperationException("not used in tests");
    }
  }

  @AfterEach
  public void tearDown()
  {
    dropTableFromCatalog(tableIdentifier);
  }

  // =====================================================================================
  // Helper methods
  // =====================================================================================

  private void createAndLoadTable(TableIdentifier tableIdentifier) throws IOException
  {
    //Setup iceberg table and schema
    Table icebergTableFromSchema = testCatalog.retrieveCatalog().createTable(tableIdentifier, tableSchema);
    //Generate an iceberg record and write it to a file
    GenericRecord record = GenericRecord.create(tableSchema);
    ImmutableList.Builder<GenericRecord> builder = ImmutableList.builder();

    builder.add(record.copy(tableData));
    String filepath = icebergTableFromSchema.location() + "/" + UUID.randomUUID();
    OutputFile file = icebergTableFromSchema.io().newOutputFile(filepath);
    DataWriter<GenericRecord> dataWriter =
        Parquet.writeData(file)
               .schema(tableSchema)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .build();

    try {
      for (GenericRecord genRecord : builder.build()) {
        dataWriter.write(genRecord);
      }
    }
    finally {
      dataWriter.close();
    }
    DataFile dataFile = dataWriter.toDataFile();

    //Add the data file to the iceberg table
    icebergTableFromSchema.newAppend().appendFile(dataFile).commit();

  }

  private void createAndLoadPartitionedTable(TableIdentifier tableIdentifier) throws IOException
  {
    // Create a partitioned table with 'id' as the partition column
    PartitionSpec partitionSpec = PartitionSpec.builderFor(tableSchema)
                                               .identity("id")
                                               .build();
    Table icebergTable = testCatalog.retrieveCatalog().createTable(tableIdentifier, tableSchema, partitionSpec);

    // Generate an iceberg record and write it to a file
    GenericRecord record = GenericRecord.create(tableSchema);
    ImmutableList.Builder<GenericRecord> builder = ImmutableList.builder();

    builder.add(record.copy(tableData));
    String filepath = icebergTable.location() + "/data/id=123988/" + UUID.randomUUID() + ".parquet";
    OutputFile file = icebergTable.io().newOutputFile(filepath);

    // Create a partition key for the partition spec
    PartitionKey partitionKey = new PartitionKey(partitionSpec, tableSchema);
    partitionKey.partition(record.copy(tableData));

    DataWriter<GenericRecord> dataWriter =
        Parquet.writeData(file)
               .schema(tableSchema)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(partitionSpec)
               .withPartition(partitionKey)
               .build();

    try {
      for (GenericRecord genRecord : builder.build()) {
        dataWriter.write(genRecord);
      }
    }
    finally {
      dataWriter.close();
    }
    DataFile dataFile = dataWriter.toDataFile();

    // Add the data file to the iceberg table
    icebergTable.newAppend().appendFile(dataFile).commit();
  }

  /**
   * Writes a Parquet data file with the given rows and returns the resulting {@link DataFile}.
   */
  private DataFile writeParquetDataFile(
      Table table,
      Schema schema,
      List<Map<String, Object>> rows,
      String filePath
  ) throws IOException
  {
    return writeParquetDataFile(table, schema, rows, filePath, PartitionSpec.unpartitioned(), null);
  }

  private DataFile writeParquetDataFile(
      Table table,
      Schema schema,
      List<Map<String, Object>> rows,
      String filePath,
      PartitionSpec spec,
      @Nullable StructLike partition
  ) throws IOException
  {
    OutputFile outputFile = table.io().newOutputFile(filePath);
    DataWriter<GenericRecord> dataWriter =
        Parquet.writeData(outputFile)
               .schema(schema)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(spec)
               .withPartition(partition)
               .build();
    try {
      for (Map<String, Object> row : rows) {
        GenericRecord record = GenericRecord.create(schema);
        for (Types.NestedField field : schema.columns()) {
          record.setField(field.name(), row.get(field.name()));
        }
        dataWriter.write(record);
      }
    }
    finally {
      dataWriter.close();
    }
    return dataWriter.toDataFile();
  }

  /**
   * Writes a Parquet position-delete file that marks {@code position} in {@code dataFilePath} as
   * deleted.  Returns the resulting {@link DeleteFile} metadata object.
   */
  private DeleteFile writePositionDeleteFile(
      Table table,
      String dataFilePath,
      long position,
      String deleteFilePath
  ) throws IOException
  {
    return writePositionDeleteFile(table, dataFilePath, ImmutableList.of(position), deleteFilePath);
  }

  private DeleteFile writePositionDeleteFile(
      Table table,
      String dataFilePath,
      List<Long> positions,
      String deleteFilePath
  ) throws IOException
  {
    OutputFile outputFile = table.io().newOutputFile(deleteFilePath);
    PositionDeleteWriter<GenericRecord> writer =
        Parquet.writeDeletes(outputFile)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .buildPositionWriter();
    try {
      PositionDelete<GenericRecord> posDelete = PositionDelete.create();
      for (long pos : positions) {
        posDelete.set(dataFilePath, pos);
        writer.write(posDelete);
      }
    }
    finally {
      writer.close();
    }
    return writer.toDeleteFile();
  }

  /**
   * Writes one Parquet position-delete file with entries for several data files, sorted by path as the spec requires.
   */
  private DeleteFile writePositionDeleteFile(
      Table table,
      Map<String, Long> positionByDataFilePath,
      String deleteFilePath
  ) throws IOException
  {
    OutputFile outputFile = table.io().newOutputFile(deleteFilePath);
    PositionDeleteWriter<GenericRecord> writer =
        Parquet.writeDeletes(outputFile)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .buildPositionWriter();
    try {
      PositionDelete<GenericRecord> posDelete = PositionDelete.create();
      for (Map.Entry<String, Long> entry : new TreeMap<>(positionByDataFilePath).entrySet()) {
        posDelete.set(entry.getKey(), entry.getValue());
        writer.write(posDelete);
      }
    }
    finally {
      writer.close();
    }
    return writer.toDeleteFile();
  }

  /**
   * Writes a Parquet equality-delete file with the given equality field IDs and delete rows.
   * Returns the resulting {@link DeleteFile} metadata object.
   */
  private DeleteFile writeEqualityDeleteFile(
      Table table,
      Schema eqDeleteSchema,
      List<Integer> equalityFieldIds,
      List<Map<String, Object>> deleteRows,
      String deleteFilePath
  ) throws IOException
  {
    return writeEqualityDeleteFile(
        table,
        eqDeleteSchema,
        equalityFieldIds,
        deleteRows,
        deleteFilePath,
        PartitionSpec.unpartitioned(),
        null
    );
  }

  private DeleteFile writeEqualityDeleteFile(
      Table table,
      Schema eqDeleteSchema,
      List<Integer> equalityFieldIds,
      List<Map<String, Object>> deleteRows,
      String deleteFilePath,
      PartitionSpec spec,
      @Nullable StructLike partition
  ) throws IOException
  {
    OutputFile outputFile = table.io().newOutputFile(deleteFilePath);
    int[] fieldIdArray = equalityFieldIds.stream().mapToInt(Integer::intValue).toArray();
    EqualityDeleteWriter<GenericRecord> writer =
        Parquet.writeDeletes(outputFile)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(spec)
               .withPartition(partition)
               .rowSchema(eqDeleteSchema)
               .equalityFieldIds(fieldIdArray)
               .buildEqualityWriter();
    try {
      for (Map<String, Object> deleteRow : deleteRows) {
        GenericRecord record = GenericRecord.create(eqDeleteSchema);
        for (Types.NestedField field : eqDeleteSchema.columns()) {
          record.setField(field.name(), deleteRow.get(field.name()));
        }
        writer.write(record);
      }
    }
    finally {
      writer.close();
    }
    return writer.toDeleteFile();
  }

  /**
   * Writes the given records to a new Parquet file, appends the file to {@code table}, and
   * returns the resulting {@link DataFile}.
   */
  private DataFile writeAndCommit(Table table, Schema schema, List<GenericRecord> records)
      throws IOException
  {
    String filePath = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
    OutputFile outputFile = table.io().newOutputFile(filePath);
    DataWriter<GenericRecord> dataWriter =
        Parquet.writeData(outputFile)
               .schema(schema)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .build();
    try {
      for (GenericRecord record : records) {
        dataWriter.write(record);
      }
    }
    finally {
      dataWriter.close();
    }
    DataFile dataFile = dataWriter.toDataFile();
    table.newAppend().appendFile(dataFile).commit();
    return dataFile;
  }

  private static PartitionKey partitionKey(PartitionSpec spec, Schema schema, Map<String, Object> row)
  {
    final GenericRecord record = GenericRecord.create(schema);
    row.forEach(record::setField);
    final PartitionKey key = new PartitionKey(spec, schema);
    key.partition(record);
    return key;
  }

  private static List<String> readIds(InputSource inputSource, InputRowSchema inputRowSchema) throws IOException
  {
    final List<String> ids = new ArrayList<>();
    try (CloseableIterator<InputRow> it = inputSource.reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(row -> ids.add(row.getDimension("id").get(0)));
    }
    return ids.stream().sorted().collect(Collectors.toList());
  }

  private void dropTableFromCatalog(TableIdentifier tableIdentifier)
  {
    testCatalog.retrieveCatalog().dropTable(tableIdentifier);
  }

  /**
   * Replaces the default test table with a new, empty format-version 2 table.
   */
  private Table createV2Table(String tableName, Schema schema)
  {
    tearDown();
    tableIdentifier = TableIdentifier.of(Namespace.of(NAMESPACE), tableName);
    return testCatalog.retrieveCatalog().createTable(
        tableIdentifier,
        schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2")
    );
  }

  private IcebergInputSource newInputSource(String tableName)
  {
    return new IcebergInputSource(
        tableName,
        NAMESPACE,
        null,
        testCatalog,
        new LocalInputSourceFactory(),
        null,
        null,
        null,
        null
    );
  }

  private List<InputRow> readTable(String tableName, InputRowSchema inputRowSchema) throws IOException
  {
    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it =
             newInputSource(tableName).reader(inputRowSchema, null, FileUtils.createTempDir()).read(null)) {
      it.forEachRemaining(result::add);
    }
    return result;
  }

  /**
   * Commits an equality delete that removes the rows whose top-level {@code column} equals {@code value}.
   */
  private void commitEqualityDelete(Table table, String column, Object value) throws IOException
  {
    table.newRowDelta()
         .addDeletes(
             writeEqualityDeleteFile(
                 table,
                 table.schema().select(ImmutableList.of(column)),
                 ImmutableList.of(table.schema().findField(column).fieldId()),
                 ImmutableList.of(ImmutableMap.of(column, value)),
                 table.location() + "/delete-files/" + UUID.randomUUID() + ".parquet"
             )
         )
         .commit();
  }

}
