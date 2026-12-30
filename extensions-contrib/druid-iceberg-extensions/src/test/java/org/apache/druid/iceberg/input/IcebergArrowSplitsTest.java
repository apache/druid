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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.FilePerSplitHintSpec;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.InputSplit;
import org.apache.druid.data.input.MaxSizeSplitHintSpec;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.SplittableInputSource;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.iceberg.common.IcebergDruidModule;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ScanTaskParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

public class IcebergArrowSplitsTest
{
  private static final String NAMESPACE = "default";
  private static final String TABLE = "splitTable";

  private static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "ts", Types.LongType.get()),
      Types.NestedField.required(2, "name", Types.StringType.get())
  );

  private static final InputRowSchema INPUT_SCHEMA = new InputRowSchema(
      new TimestampSpec("ts", "millis", null),
      DimensionsSpec.builder().build(),
      ColumnsFilter.all()
  );

  @TempDir
  File warehouseDir;

  private IcebergCatalog catalog;
  private TableIdentifier tableId;

  @BeforeEach
  public void setup()
  {
    catalog = new LocalCatalog(warehouseDir.getPath(), new HashMap<>(), true);
    tableId = TableIdentifier.of(Namespace.of(NAMESPACE), TABLE);
  }

  @Test
  public void testTaskJsonLeavesOutSchemaAndSpecAndDecodesToTheSameTask() throws IOException
  {
    final PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("name").build();
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA, spec);
    writeRows(table, ImmutableMap.of(), "alice", 0, 3);
    final FileScanTask task = planTasks(table).get(0);

    final String json = IcebergArrowSplits.toJson(task);
    final JsonNode node = new DefaultObjectMapper().readTree(json);
    Assertions.assertFalse(node.has("schema"));
    Assertions.assertFalse(node.has("spec"));
    Assertions.assertTrue(node.has("data-file"));
    Assertions.assertEquals(task.length(), IcebergArrowSplits.length(json));

    final FileScanTask decoded = IcebergArrowSplits.fromJson(table, ImmutableList.of(json), true).get(0);
    Assertions.assertEquals(ScanTaskParser.toJson(task), ScanTaskParser.toJson(decoded));
  }

  @Test
  public void testLargeFileIsSplitAtRowGroupsAndEachRowIsReadOnce() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(
        tableId,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.SPLIT_SIZE, "1")
    );
    final DataFile dataFile = writeRows(
        table,
        ImmutableMap.of(
            TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "1",
            TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1",
            TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "1"
        ),
        "alice",
        0,
        100
    );
    Assertions.assertTrue(dataFile.splitOffsets().size() > 1, "expected a file with many row groups");

    final IcebergInputSource source = arrowSource();
    final List<InputSplit<List<String>>> splits =
        source.createSplits(null, new MaxSizeSplitHintSpec(null, 1)).collect(Collectors.toList());
    Assertions.assertEquals(dataFile.splitOffsets().size(), splits.size());
    Assertions.assertEquals(splits.size(), source.estimateNumSplits(null, new MaxSizeSplitHintSpec(null, 1)));

    final List<Long> timestamps = new ArrayList<>();
    for (final InputSplit<List<String>> split : splits) {
      for (final InputRow row : readAll(source.withSplit(split))) {
        timestamps.add(row.getTimestampFromEpoch());
      }
    }
    Collections.sort(timestamps);
    Assertions.assertEquals(LongStream.range(0, 100).boxed().collect(Collectors.toList()), timestamps);
  }

  @Test
  public void testMsqResplitGivesOneSourcePerTask() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, ImmutableMap.of(), "alice", 0, 1);
    writeRows(table, ImmutableMap.of(), "bob", 1, 1);
    writeRows(table, ImmutableMap.of(), "carol", 2, 1);

    final IcebergInputSource source = arrowSource();
    final List<InputSplit<List<String>>> splits =
        source.createSplits(null, new MaxSizeSplitHintSpec(null, 2)).collect(Collectors.toList());
    Assertions.assertEquals(2, splits.size());

    // Same steps as ExternalInputSpecSlicer#splitsToSlice.
    final List<InputSource> subSources = new ArrayList<>();
    for (final InputSplit<List<String>> split : splits) {
      final SplittableInputSource<List<String>> splitSource =
          (SplittableInputSource<List<String>>) source.withSplit(split);
      splitSource.createSplits(null, FilePerSplitHintSpec.INSTANCE).map(source::withSplit).forEach(subSources::add);
    }

    Assertions.assertEquals(3, subSources.size());
    final List<String> names = new ArrayList<>();
    for (final InputSource subSource : subSources) {
      Assertions.assertEquals(1, ((IcebergArrowSplitInputSource) subSource).getFileScanTasks().size());
      for (final InputRow row : readAll(subSource)) {
        names.add(row.getDimension("name").get(0));
      }
    }
    Collections.sort(names);
    Assertions.assertEquals(ImmutableList.of("alice", "bob", "carol"), names);
  }

  @Test
  public void testSplitSourceSurvivesSerdeAndKeepsTasksOutOfToString() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, ImmutableMap.of(), "alice", 0, 2);

    final IcebergInputSource source = arrowSource();
    final IcebergArrowSplitInputSource splitSource = (IcebergArrowSplitInputSource) source.withSplit(
        source.createSplits(null, null).findFirst().orElseThrow(() -> new IllegalStateException("expected a split"))
    );

    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new IcebergDruidModule().getJacksonModules());
    final IcebergArrowSplitInputSource roundTripped = (IcebergArrowSplitInputSource) mapper.readValue(
        mapper.writeValueAsString(splitSource),
        InputSource.class
    );

    Assertions.assertEquals(splitSource.getNamespace(), roundTripped.getNamespace());
    Assertions.assertEquals(splitSource.getTableName(), roundTripped.getTableName());
    Assertions.assertEquals(table.currentSnapshot().snapshotId(), roundTripped.getSnapshotId());
    Assertions.assertEquals(table.schema().schemaId(), roundTripped.getReadSchemaId());
    Assertions.assertEquals(splitSource.getFileScanTasks(), roundTripped.getFileScanTasks());
    Assertions.assertEquals(512, roundTripped.getArrowBatchSize());
    Assertions.assertEquals(2, readAll(roundTripped).size());

    Assertions.assertFalse(roundTripped.toString().contains("data-file"), roundTripped.toString());
    Assertions.assertTrue(roundTripped.toString().contains("fileScanTasks=1"), roundTripped.toString());
  }

  private IcebergInputSource arrowSource()
  {
    return new IcebergInputSource(TABLE, NAMESPACE, null, catalog, null, null, null, true, 512);
  }

  private static List<InputRow> readAll(final InputSource source) throws IOException
  {
    final List<InputRow> rows = new ArrayList<>();
    try (CloseableIterator<InputRow> it = source.reader(INPUT_SCHEMA, null, null).read()) {
      it.forEachRemaining(rows::add);
    }
    return rows;
  }

  private static List<FileScanTask> planTasks(final Table table) throws IOException
  {
    final List<FileScanTask> tasks = new ArrayList<>();
    try (CloseableIterable<FileScanTask> planned = table.newScan().planFiles()) {
      planned.forEach(tasks::add);
    }
    return tasks;
  }

  private static DataFile writeRows(
      final Table table,
      final ImmutableMap<String, String> writeProperties,
      final String name,
      final long firstTimestamp,
      final int numRows
  ) throws IOException
  {
    final GenericRecord template = GenericRecord.create(SCHEMA);
    template.setField("name", name);
    final PartitionKey partitionKey = new PartitionKey(table.spec(), SCHEMA);
    partitionKey.partition(template);

    final DataWriter<GenericRecord> writer =
        Parquet.writeData(table.io().newOutputFile(table.location() + "/" + UUID.randomUUID() + ".parquet"))
               .schema(SCHEMA)
               .setAll(writeProperties)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(table.spec())
               .withPartition(partitionKey)
               .build();
    try {
      for (int i = 0; i < numRows; i++) {
        final GenericRecord row = GenericRecord.create(SCHEMA);
        row.setField("ts", firstTimestamp + i);
        row.setField("name", name);
        writer.write(row);
      }
    }
    finally {
      writer.close();
    }
    final DataFile dataFile = writer.toDataFile();
    table.newAppend().appendFile(dataFile).commit();
    return dataFile;
  }
}
