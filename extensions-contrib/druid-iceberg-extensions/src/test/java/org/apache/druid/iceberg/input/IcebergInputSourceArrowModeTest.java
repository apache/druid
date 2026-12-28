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
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.InputSourceReader;
import org.apache.druid.data.input.InputSplit;
import org.apache.druid.data.input.MaxSizeSplitHintSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LocalInputSourceFactory;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.iceberg.filter.IcebergEqualsFilter;
import org.apache.druid.iceberg.filter.IcebergFilter;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.joda.time.DateTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Covers {@link IcebergInputSource} with {@code useArrowReader} enabled, where the Arrow delegate plans the table scan
 * once and splits its file scan tasks, instead of going through a warehouse input source.
 */
public class IcebergInputSourceArrowModeTest
{
  private IcebergCatalog testCatalog;
  private TableIdentifier tableIdentifier;
  private File warehouseDir;

  private final Schema tableSchema = new Schema(
      Types.NestedField.required(1, "id", Types.StringType.get()),
      Types.NestedField.required(2, "name", Types.StringType.get())
  );
  private final Map<String, Object> tableData = ImmutableMap.of("id", "123988", "name", "Foo");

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

  @AfterEach
  public void tearDown()
  {
    dropTableFromCatalog(tableIdentifier);
  }

  @Test
  public void testReadWithNullInputStatsDoesNotNpe() throws IOException
  {
    final IcebergInputSource src = arrowSource(null, null, null);
    final InputRowSchema schemaWithMissingTs = new InputRowSchema(
        new TimestampSpec(null, null, DateTimes.utc(0L)),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );
    final InputSourceReader reader = src.reader(schemaWithMissingTs, null, FileUtils.createTempDir());
    try (CloseableIterator<InputRow> it = reader.read()) {
      while (it.hasNext()) {
        Assertions.assertNotNull(it.next());
      }
    }
  }

  @Test
  public void testReadersOfOneSourceReadTheSameSnapshot() throws IOException
  {
    final IcebergInputSource src = arrowSource(null, null, null);
    Assertions.assertEquals(1, readAll(src).size());

    appendRow(testCatalog.retrieveTable(NAMESPACE, TABLENAME), PartitionSpec.unpartitioned(), tableData);

    Assertions.assertEquals(1, readAll(src).size());
    Assertions.assertEquals(2, readAll(arrowSource(null, null, null)).size());
  }

  @Test
  public void testIsSplittable()
  {
    final IcebergInputSource src = arrowSource(null, null, null);
    Assertions.assertTrue(src.isSplittable());
    Assertions.assertFalse(src.needsFormat());
  }

  @Test
  public void testSplitsReadEveryRowOnce() throws IOException
  {
    appendNamedRow("Bar");
    appendNamedRow("Baz");
    final IcebergInputSource src = arrowSource(null, null, null);
    final MaxSizeSplitHintSpec oneFilePerSplit = new MaxSizeSplitHintSpec(null, 1);

    final List<InputSplit<List<String>>> splits = src.createSplits(null, oneFilePerSplit).collect(Collectors.toList());
    Assertions.assertEquals(3, splits.size());
    Assertions.assertEquals(3, src.estimateNumSplits(null, oneFilePerSplit));

    final List<String> names = new ArrayList<>();
    for (final InputSplit<List<String>> split : splits) {
      final InputSource splitSource = src.withSplit(split);
      Assertions.assertInstanceOf(IcebergArrowSplitInputSource.class, splitSource);
      names.addAll(names(readAll(splitSource)));
    }
    Collections.sort(names);
    Assertions.assertEquals(ImmutableList.of("Bar", "Baz", "Foo"), names);
  }

  @Test
  public void testSmallFilesShareASplitByDefault() throws IOException
  {
    appendNamedRow("Bar");
    appendNamedRow("Baz");
    final IcebergInputSource src = arrowSource(null, null, null);
    Assertions.assertEquals(1, src.createSplits(null, null).count());
    Assertions.assertEquals(1, src.estimateNumSplits(null, null));
  }

  @Test
  public void testOpenFileCostSpreadsSmallFilesOverSplits() throws IOException
  {
    appendNamedRow("Bar");
    appendNamedRow("Baz");
    testCatalog.retrieveTable(NAMESPACE, TABLENAME)
               .updateProperties()
               .set(TableProperties.SPLIT_OPEN_FILE_COST, String.valueOf(1L << 30))
               .commit();
    final IcebergInputSource src = arrowSource(null, null, null);
    Assertions.assertEquals(3, src.createSplits(null, null).count());
    Assertions.assertEquals(3, src.estimateNumSplits(null, null));
  }

  @Test
  public void testSplitsKeepTheirSnapshotAndSchema() throws IOException
  {
    final IcebergInputSource src = arrowSource(null, null, null);
    final List<InputSplit<List<String>>> splits = src.createSplits(null, null).collect(Collectors.toList());

    final Table table = testCatalog.retrieveTable(NAMESPACE, TABLENAME);
    table.updateSchema().addColumn("extra", Types.StringType.get()).commit();
    appendNamedRow("Bar");

    final List<InputRow> rows = new ArrayList<>();
    for (final InputSplit<List<String>> split : splits) {
      rows.addAll(readAll(src.withSplit(split)));
    }
    Assertions.assertEquals(ImmutableList.of("Foo"), names(rows));
    Assertions.assertNotNull(testCatalog.retrieveTable(NAMESPACE, TABLENAME).schema().findField("extra"));
    Assertions.assertFalse(rows.get(0).getDimensions().contains("extra"));
  }

  @Test
  public void testCreateSplitsReusesThePlan() throws IOException
  {
    final IcebergInputSource src = arrowSource(null, null, null);
    final List<List<String>> first = src.createSplits(null, null).map(InputSplit::get).collect(Collectors.toList());
    appendNamedRow("Bar");
    final List<List<String>> second = src.createSplits(null, null).map(InputSplit::get).collect(Collectors.toList());
    Assertions.assertEquals(first, second);
  }

  @Test
  public void testEmptyTableHasNoSplits() throws IOException
  {
    dropTableFromCatalog(tableIdentifier);
    testCatalog.retrieveCatalog().createTable(tableIdentifier, tableSchema, PartitionSpec.unpartitioned());
    final IcebergInputSource src = arrowSource(null, null, null);
    Assertions.assertEquals(0, src.createSplits(null, null).count());
    Assertions.assertEquals(0, src.estimateNumSplits(null, null));
  }

  @Test
  public void testResidualFilterModeFail()
  {
    final IcebergInputSource src = arrowSource(
        new IcebergEqualsFilter("id", "123988"),
        null,
        ResidualFilterMode.FAIL
    );
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("timestamp", "millis", null),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );
    final DruidException ex = Assertions.assertThrows(
        DruidException.class,
        () -> {
          final InputSourceReader reader = src.reader(inputRowSchema, null, FileUtils.createTempDir());
          reader.read().close();
        }
    );
    Assertions.assertTrue(
        ex.getMessage().contains("residual"),
        "Expected residual error: " + ex.getMessage()
    );
  }

  @Test
  public void testResidualFilterModeFailUsesSnapshotTime() throws Exception
  {
    final String filterId = (String) tableData.get("id");
    dropTableFromCatalog(tableIdentifier);
    final PartitionSpec partitionSpec = PartitionSpec.builderFor(tableSchema)
                                                     .identity("id")
                                                     .build();
    final Table table = testCatalog.retrieveCatalog().createTable(tableIdentifier, tableSchema, partitionSpec);
    appendRow(table, partitionSpec, tableData);

    final long afterPartitionedSnapshot = System.currentTimeMillis();
    Thread.sleep(10);

    table.updateSpec().removeField("id").commit();
    appendRow(table, table.spec(), ImmutableMap.of("id", filterId, "name", "Bar"));

    final IcebergInputSource src = arrowSource(
        new IcebergEqualsFilter("id", filterId),
        DateTimes.utc(afterPartitionedSnapshot),
        ResidualFilterMode.FAIL
    );
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec(null, null, DateTimes.utc(0L)),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );

    final InputSourceReader reader = src.reader(inputRowSchema, null, FileUtils.createTempDir());
    reader.read().close();
  }

  @Test
  public void testArrowReaderRejectsSnapshotWithDeleteFiles() throws IOException
  {
    final Table table = testCatalog.retrieveTable(NAMESPACE, TABLENAME);
    final String deletePath = warehouseDir.getAbsolutePath() + "/" + UUID.randomUUID() + ".parquet";
    final String dataPath;
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      dataPath = tasks.iterator().next().file().location();
    }
    final org.apache.iceberg.DeleteFile deleteFile = FileMetadata.deleteFileBuilder(table.spec())
                                                                  .ofPositionDeletes()
                                                                  .withPath(deletePath)
                                                                  .withFormat(FileFormat.PARQUET)
                                                                  .withRecordCount(1)
                                                                  .withFileSizeInBytes(1)
                                                                  .withReferencedDataFile(dataPath)
                                                                  .build();
    final org.apache.iceberg.DeleteFile equalityDeleteFile = FileMetadata.deleteFileBuilder(table.spec())
                                                                         .ofEqualityDeletes(2)
                                                                         .withPath(
                                                                             warehouseDir.getAbsolutePath()
                                                                             + "/"
                                                                             + UUID.randomUUID()
                                                                             + ".parquet"
                                                                         )
                                                                         .withFormat(FileFormat.PARQUET)
                                                                         .withRecordCount(1)
                                                                         .withFileSizeInBytes(1)
                                                                         .build();
    table.newRowDelta().addDeletes(deleteFile).addDeletes(equalityDeleteFile).commit();

    final IcebergInputSource src = arrowSource(null, null, null);
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec(null, null, DateTimes.utc(0L)),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );

    final DruidException ex = Assertions.assertThrows(
        DruidException.class,
        () -> src.reader(inputRowSchema, null, FileUtils.createTempDir()).read()
    );
    Assertions.assertTrue(ex.getMessage().contains("does not support Iceberg snapshots with delete files"));

    final DruidException splitEx = Assertions.assertThrows(
        DruidException.class,
        () -> arrowSource(null, null, null).createSplits(null, null)
    );
    Assertions.assertTrue(splitEx.getMessage().contains("does not support Iceberg snapshots with delete files"));
  }

  @Test
  public void testArrowReaderIgnoreResidualsReturnsResidualRows() throws IOException
  {
    dropTableFromCatalog(tableIdentifier);
    final PartitionSpec partitionSpec = PartitionSpec.builderFor(tableSchema).identity("id").build();
    final Table table = testCatalog.retrieveCatalog().createTable(tableIdentifier, tableSchema, partitionSpec);
    appendRows(
        table,
        partitionSpec,
        ImmutableMap.of("id", "123988", "name", "Foo"),
        ImmutableMap.of("id", "123988", "name", "Bar")
    );

    final IcebergInputSource src = arrowSource(
        new IcebergEqualsFilter("name", "Foo"),
        null,
        ResidualFilterMode.IGNORE
    );
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec(null, null, DateTimes.utc(0L)),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );

    final InputSourceReader reader = src.reader(inputRowSchema, null, FileUtils.createTempDir());
    final List<InputRow> rows = new ArrayList<>();
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      while (iterator.hasNext()) {
        rows.add(iterator.next());
      }
    }
    Assertions.assertEquals(2, rows.size());
    Assertions.assertEquals("Foo", rows.get(0).getDimension("name").get(0));
    Assertions.assertEquals("Bar", rows.get(1).getDimension("name").get(0));
  }

  @Test
  public void testWarehouseSourceNotRequiredInArrowMode()
  {
    Assertions.assertTrue(arrowSource(null, null, null).isUseArrowReader());
  }

  @Test
  public void testWarehouseSourceRequiredWhenArrowDisabled()
  {
    Assertions.assertThrows(
        NullPointerException.class,
        () -> new IcebergInputSource(
            TABLENAME,
            NAMESPACE,
            null,
            testCatalog,
            null,
            null,
            null,
            false,
            null
        )
    );
  }

  @Test
  public void testArrowPropertiesSurviveSerde() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerSubtypes(
        new NamedType(LocalCatalog.class, LocalCatalog.TYPE_KEY),
        new NamedType(IcebergInputSource.class, IcebergInputSource.TYPE_KEY)
    );
    final IcebergInputSource src = arrowSource(null, null, null);
    final IcebergInputSource roundTripped = (IcebergInputSource) mapper.readValue(
        mapper.writeValueAsBytes(src),
        InputSource.class
    );
    Assertions.assertTrue(roundTripped.isUseArrowReader());
    Assertions.assertEquals(512, roundTripped.getArrowBatchSize());
    Assertions.assertFalse(roundTripped.needsFormat());
    Assertions.assertTrue(roundTripped.isSplittable());
  }

  @Test
  public void testDefaultsToStandardModeWhenArrowUnset()
  {
    final IcebergInputSource src = new IcebergInputSource(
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
    Assertions.assertFalse(src.isUseArrowReader());
    Assertions.assertTrue(src.needsFormat());
    Assertions.assertTrue(src.isSplittable());
  }

  private IcebergInputSource arrowSource(
      final IcebergFilter icebergFilter,
      final DateTime snapshotTime,
      final ResidualFilterMode residualFilterMode
  )
  {
    return new IcebergInputSource(
        TABLENAME,
        NAMESPACE,
        icebergFilter,
        testCatalog,
        null,
        snapshotTime,
        residualFilterMode,
        true,
        512
    );
  }

  private static List<InputRow> readAll(final InputSource src) throws IOException
  {
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec(null, null, DateTimes.utc(0L)),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );
    final List<InputRow> rows = new ArrayList<>();
    try (CloseableIterator<InputRow> it = src.reader(inputRowSchema, null, FileUtils.createTempDir()).read()) {
      it.forEachRemaining(rows::add);
    }
    return rows;
  }

  private void appendNamedRow(final String name) throws IOException
  {
    appendRow(
        testCatalog.retrieveTable(NAMESPACE, TABLENAME),
        PartitionSpec.unpartitioned(),
        ImmutableMap.of("id", "1", "name", name)
    );
  }

  private static List<String> names(final List<InputRow> rows)
  {
    return rows.stream().map(row -> row.getDimension("name").get(0)).collect(Collectors.toList());
  }

  private void createAndLoadTable(TableIdentifier id) throws IOException
  {
    final Table table = testCatalog.retrieveCatalog().createTable(id, tableSchema, PartitionSpec.unpartitioned());
    appendRow(table, PartitionSpec.unpartitioned(), tableData);
  }

  private void appendRow(Table table, PartitionSpec partitionSpec, Map<String, Object> rowData) throws IOException
  {
    appendRows(table, partitionSpec, rowData);
  }

  private void appendRows(
      final Table table,
      final PartitionSpec partitionSpec,
      final Map<String, Object>... rows
  ) throws IOException
  {
    final String fname = UUID.randomUUID() + ".parquet";
    final File dataFile = new File(warehouseDir.getAbsolutePath() + "/" + fname);
    Assertions.assertTrue(dataFile.createNewFile());
    final OutputFile out = Files.localOutput(dataFile);
    final DataWriter<Record> writer;
    if (partitionSpec.isUnpartitioned()) {
      writer = Parquet.writeData(out)
                      .schema(tableSchema)
                      .createWriterFunc(GenericParquetWriter::create)
                      .overwrite()
                      .withSpec(partitionSpec)
                      .build();
    } else {
      final PartitionKey partitionKey = new PartitionKey(partitionSpec, tableSchema);
      final GenericRecord partitionRow = GenericRecord.create(tableSchema);
      partitionRow.setField("id", rows[0].get("id"));
      partitionRow.setField("name", rows[0].get("name"));
      partitionKey.partition(partitionRow);
      writer = Parquet.writeData(out)
                      .schema(tableSchema)
                      .createWriterFunc(GenericParquetWriter::create)
                      .overwrite()
                      .withSpec(partitionSpec)
                      .withPartition(partitionKey)
                      .build();
    }
    try {
      for (Map<String, Object> rowData : rows) {
        final GenericRecord row = GenericRecord.create(tableSchema);
        row.setField("id", rowData.get("id"));
        row.setField("name", rowData.get("name"));
        writer.write(row);
      }
    }
    finally {
      writer.close();
    }
    final DataFile df = writer.toDataFile();
    table.newAppend().appendFile(df).commit();
  }

  private void dropTableFromCatalog(TableIdentifier id)
  {
    testCatalog.retrieveCatalog().dropTable(id);
  }
}
