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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.data.input.BatchToInputRowIterator;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.MapInputRowParser;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.iceberg.filter.IcebergEqualsFilter;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.Column;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.arrow.vectorized.ArrowReader;
import org.apache.iceberg.arrow.vectorized.ColumnarBatch;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

public class IcebergArrowInputSourceReaderTest
{
  private static final String NAMESPACE = "default";
  private static final String TABLE = "arrowTestTable";

  private static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "ts", Types.LongType.get()),
      Types.NestedField.required(2, "name", Types.StringType.get()),
      Types.NestedField.required(3, "value", Types.DoubleType.get())
  );

  private static final InputRowSchema INPUT_SCHEMA = new InputRowSchema(
      new TimestampSpec("ts", "millis", null),
      DimensionsSpec.builder()
                    .setDimensions(ImmutableList.of(
                        new StringDimensionSchema("name")
                    ))
                    .build(),
      ColumnsFilter.all()
  );

  private File warehouseDir;
  private IcebergCatalog catalog;
  private TableIdentifier tableId;

  @BeforeEach
  public void setup() throws IOException
  {
    warehouseDir = FileUtils.createTempDir();
    catalog = new LocalCatalog(warehouseDir.getPath(), new HashMap<>(), true);
    tableId = TableIdentifier.of(Namespace.of(NAMESPACE), TABLE);
  }

  @AfterEach
  public void tearDown()
  {
    if (catalog.retrieveCatalog().tableExists(tableId)) {
      catalog.retrieveCatalog().dropTable(tableId);
    }
  }

  @Test
  public void testBasicRead() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.1), row(2_000L, "bob", 2.2), row(3_000L, "carol", 3.3));

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(3, rows.size());
    Assertions.assertEquals(1_000L, rows.get(0).getTimestampFromEpoch());
    Assertions.assertEquals("alice", rows.get(0).getDimension("name").get(0));
    Assertions.assertEquals(2_000L, rows.get(1).getTimestampFromEpoch());
    Assertions.assertEquals("bob", rows.get(1).getDimension("name").get(0));
    Assertions.assertEquals(3_000L, rows.get(2).getTimestampFromEpoch());
    Assertions.assertEquals("carol", rows.get(2).getDimension("name").get(0));
  }

  @Test
  public void testBatchReadUsesArrowBackedRowsAcrossBatches() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.1), row(2_000L, "bob", 2.2), row(3_000L, "alice", 3.3));

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        2
    );

    try (BatchToInputRowIterator rows = new BatchToInputRowIterator(
        reader.readBatches(new NoopInputStats()),
        INPUT_SCHEMA
    )) {
      InputRow row = rows.next();
      Assertions.assertEquals(1_000L, row.getTimestampFromEpoch());
      Assertions.assertEquals("alice", row.getRaw("name"));
      Assertions.assertEquals(1.1, row.getMetric("value").doubleValue());

      row = rows.next();
      Assertions.assertEquals(2_000L, row.getTimestampFromEpoch());
      Assertions.assertEquals("bob", row.getRaw("name"));
      Assertions.assertEquals(2.2, row.getMetric("value").doubleValue());

      row = rows.next();
      Assertions.assertEquals(3_000L, row.getTimestampFromEpoch());
      Assertions.assertEquals("alice", row.getRaw("name"));
      Assertions.assertEquals(3.3, row.getMetric("value").doubleValue());
      Assertions.assertFalse(rows.hasNext());
    }
  }

  @Test
  public void testHighPrecisionDecimalIsRejected() throws IOException
  {
    final Schema decimalSchema = new Schema(
        Types.NestedField.required(1, "ts", Types.LongType.get()),
        Types.NestedField.required(2, "amount", Types.DecimalType.of(20, 2))
    );
    final Table table = catalog.retrieveCatalog().createTable(tableId, decimalSchema);
    final BigDecimal value = new BigDecimal("123456789012345678.90");
    final GenericRecord record = GenericRecord.create(decimalSchema);
    record.setField("ts", 1_000L);
    record.setField("amount", value);
    writeRows(table, decimalSchema, record);

    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );
    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        inputRowSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final DruidException exception = Assertions.assertThrows(DruidException.class, reader::read);
    Assertions.assertTrue(exception.getMessage().contains("precision greater than 18"));
  }

  @Test
  public void testIteratorsCanBeClosedTwice() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.1), row(2_000L, "bob", 2.2));
    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    // Native batch closes the reader iterator twice: once through its wrapper, once directly.
    final CloseableIterator<InputRow> rows = reader.read(new NoopInputStats());
    while (rows.hasNext()) {
      rows.next();
    }
    rows.close();
    Assertions.assertDoesNotThrow(rows::close);

    final CloseableIterator<RowsAndColumns> batches = reader.readBatches(new NoopInputStats());
    while (batches.hasNext()) {
      batches.next();
    }
    batches.close();
    Assertions.assertDoesNotThrow(batches::close);
  }

  @Test
  public void testFindColumnReturnsNullForColumnsNotInBatch() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.1));
    final TableScan scan = table.newScan().select("ts", "name");

    try (
        ArrowReader arrowReader = new ArrowReader(scan, IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE, false);
        CloseableIterable<CombinedScanTask> tasks = scan.planTasks();
        org.apache.iceberg.io.CloseableIterator<ColumnarBatch> batches = arrowReader.open(tasks)
    ) {
      // The layout lists "value", but the batch only has vectors for the projected "ts" and "name".
      final IcebergArrowRowsAndColumns rowsAndColumns = new IcebergArrowRowsAndColumns(
          batches.next(),
          new IcebergArrowRowsAndColumns.Layout(SCHEMA)
      );
      final Column nameColumn = rowsAndColumns.findColumn("name");
      Assertions.assertNotNull(nameColumn);
      Assertions.assertNull(rowsAndColumns.findColumn("value"));
      Assertions.assertNull(rowsAndColumns.findColumn("missing"));
      Assertions.assertThrows(UnsupportedOperationException.class, () -> nameColumn.toAccessor().getType());
      Assertions.assertThrows(UnsupportedOperationException.class, () -> nameColumn.toAccessor().compareRows(0, 0));
    }
  }

  @Test
  public void testEmptyTable() throws IOException
  {
    catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    final Table table = catalog.retrieveTable(NAMESPACE, TABLE);

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(0, rows.size());
  }

  @Test
  public void testWithEqualsFilter() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(
        table,
        row(1_000L, "alice", 1.0),
        row(2_000L, "bob", 2.0),
        row(3_000L, "alice", 3.0)
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        new IcebergEqualsFilter("name", "alice"),
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(3, rows.size());
    Assertions.assertEquals("alice", rows.get(0).getDimension("name").get(0));
    Assertions.assertEquals("bob", rows.get(1).getDimension("name").get(0));
    Assertions.assertEquals("alice", rows.get(2).getDimension("name").get(0));
  }

  @Test
  public void testColumnPruning() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 9.9));

    final InputRowSchema pruned = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(new StringDimensionSchema("name")))
                      .build(),
        ColumnsFilter.all()
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        pruned,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals(1_000L, rows.get(0).getTimestampFromEpoch());
    Assertions.assertEquals("alice", rows.get(0).getDimension("name").get(0));
  }

  @Test
  public void testDynamicDimensionsWithExplicitDimensions() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.0));
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(new StringDimensionSchema("name")))
                      .setIncludeAllDimensions(true)
                      .build(),
        ColumnsFilter.all()
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        inputRowSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals(
        MapInputRowParser.findDimensions(
            inputRowSchema.getTimestampSpec(),
            inputRowSchema.getDimensionsSpec(),
            ImmutableSet.of("ts", "name", "value")
        ),
        rows.get(0).getDimensions()
    );
  }

  @Test
  public void testDynamicDimensionsHonorExclusions() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.0));
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder()
                      .setDimensionExclusions(ImmutableList.of("value"))
                      .build(),
        ColumnsFilter.all()
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        inputRowSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals(
        MapInputRowParser.findDimensions(
            inputRowSchema.getTimestampSpec(),
            inputRowSchema.getDimensionsSpec(),
            ImmutableSet.of("ts", "name", "value")
        ),
        rows.get(0).getDimensions()
    );
  }

  @Test
  public void testRowsFromOneScanShareDimensions() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.0), row(2_000L, "bob", 2.0));
    // Schemaless, so dimensions are derived from the scan columns instead of taken from the spec.
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.EMPTY,
        ColumnsFilter.all()
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        inputRowSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(2, rows.size());
    Assertions.assertSame(rows.get(0).getDimensions(), rows.get(1).getDimensions());
  }

  @Test
  public void testLargeBatch() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    final int count = 5_000;
    final GenericRecord[] data = new GenericRecord[count];
    long expectedChecksum = 1;
    for (int i = 0; i < count; i++) {
      final long timestamp = (long) (i + 1) * 1000;
      final String name = "user" + i;
      final double value = i * 0.1;
      data[i] = row(timestamp, name, value);
      expectedChecksum = 31 * expectedChecksum + timestamp;
      expectedChecksum = 31 * expectedChecksum + name.hashCode();
      expectedChecksum = 31 * expectedChecksum + Double.hashCode(value);
    }
    writeRows(table, data);

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    Assertions.assertEquals(expectedChecksum, readChecksum(reader.read(new NoopInputStats()), count));
    Assertions.assertEquals(
        expectedChecksum,
        readChecksum(new BatchToInputRowIterator(reader.readBatches(new NoopInputStats()), INPUT_SCHEMA), count)
    );
  }

  @Test
  public void testBadTimestampsAreParseErrorsOnBothPaths() throws IOException
  {
    final Schema schema = new Schema(
        Types.NestedField.optional(1, "ts", Types.StringType.get()),
        Types.NestedField.required(2, "name", Types.StringType.get())
    );
    final Table table = catalog.retrieveCatalog().createTable(tableId, schema);
    writeRows(
        table,
        schema,
        record(schema, "ts", "2024-01-01T00:00:00Z", "name", "first"),
        record(schema, "ts", null, "name", "nullTimestamp"),
        record(schema, "ts", "not-a-time", "name", "badTimestamp"),
        record(schema, "ts", "2024-01-01T01:00:00Z", "name", "last")
    );
    final InputRowSchema inputRowSchema = new InputRowSchema(
        new TimestampSpec("ts", "iso", null),
        DimensionsSpec.builder().setDimensions(ImmutableList.of(new StringDimensionSchema("name"))).build(),
        ColumnsFilter.all()
    );
    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        inputRowSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<String> expected = ImmutableList.of("first", "ParseException", "ParseException", "last");
    Assertions.assertEquals(expected, namesOrParseErrors(reader.read(new NoopInputStats())));
    Assertions.assertEquals(
        expected,
        namesOrParseErrors(new BatchToInputRowIterator(reader.readBatches(new NoopInputStats()), inputRowSchema))
    );
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("parityDimensionsSpecs")
  public void testRowAndBatchPathsReturnSameRows(final String mode, final DimensionsSpec dimensionsSpec)
      throws IOException
  {
    final Schema schema = new Schema(
        Types.NestedField.required(1, "ts", Types.LongType.get()),
        Types.NestedField.optional(2, "name", Types.StringType.get()),
        Types.NestedField.optional(3, "value", Types.DoubleType.get()),
        Types.NestedField.optional(4, "count", Types.LongType.get())
    );
    final Table table = catalog.retrieveCatalog().createTable(tableId, schema);
    writeRows(
        table,
        schema,
        record(schema, "ts", 1_000L, "name", "alice", "value", 1.5, "count", 10L),
        record(schema, "ts", 2_000L, "name", null, "value", 2.5, "count", null),
        record(schema, "ts", 3_000L, "name", "carol", "value", null, "count", 30L)
    );
    final InputRowSchema inputRowSchema =
        new InputRowSchema(new TimestampSpec("ts", "millis", null), dimensionsSpec, ColumnsFilter.all());
    // Batch size 2 so the three rows span two batches.
    final IcebergArrowInputSourceReader reader =
        new IcebergArrowInputSourceReader(table, null, null, true, inputRowSchema, 2);

    Assertions.assertEquals(
        describeRows(reader.read(new NoopInputStats())),
        describeRows(new BatchToInputRowIterator(reader.readBatches(new NoopInputStats()), inputRowSchema)),
        mode
    );
  }

  private static Stream<Arguments> parityDimensionsSpecs()
  {
    final DimensionsSpec explicit = DimensionsSpec.builder()
                                                  .setDimensions(ImmutableList.of(
                                                      new StringDimensionSchema("name"),
                                                      new LongDimensionSchema("count")
                                                  ))
                                                  .build();
    final DimensionsSpec includeAll = DimensionsSpec.builder()
                                                    .setDimensions(ImmutableList.of(new StringDimensionSchema("name")))
                                                    .setIncludeAllDimensions(true)
                                                    .build();
    return Stream.of(
        Arguments.of("explicit", explicit),
        Arguments.of("includeAllDimensions", includeAll),
        Arguments.of("schemaless", DimensionsSpec.EMPTY)
    );
  }

  @Test
  public void testSnapshotTime() throws IOException, InterruptedException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "snap1", 1.0));
    final long afterFirstSnapshot = System.currentTimeMillis();

    Thread.sleep(10);
    writeRows(table, row(2_000L, "snap2", 2.0));

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        DateTimes.utc(afterFirstSnapshot),
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals("snap1", rows.get(0).getDimension("name").get(0));
  }

  @Test
  public void testSnapshotTimeUsesHistoricalSchema() throws IOException, InterruptedException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "beforeRename", 1.0));
    final long afterFirstSnapshot = System.currentTimeMillis();

    Thread.sleep(10);
    table.updateSchema().renameColumn("name", "display_name").commit();

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        DateTimes.utc(afterFirstSnapshot),
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals("beforeRename", rows.get(0).getDimension("name").get(0));
  }

  @Test
  public void testArrowReaderWorksWhenContextClassLoaderCannotLoadArrowFormatModels() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 1.0));

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final ClassLoader originalClassLoader = Thread.currentThread().getContextClassLoader();
    final ClassLoader blockingClassLoader = new ClassLoader(originalClassLoader)
    {
      @Override
      protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException
      {
        if ("org.apache.iceberg.arrow.vectorized.ArrowFormatModels".equals(name)) {
          throw new ClassNotFoundException(name);
        }
        return super.loadClass(name, resolve);
      }
    };

    try {
      Thread.currentThread().setContextClassLoader(blockingClassLoader);
      final List<InputRow> rows = readAll(reader);
      Assertions.assertEquals(1, rows.size());
      Assertions.assertEquals("alice", rows.get(0).getDimension("name").get(0));
    }
    finally {
      Thread.currentThread().setContextClassLoader(originalClassLoader);
    }
  }

  @Test
  public void testArrowReaderClosesTasksWhenSetupFails() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    final DataFile unsupportedFile = DataFiles.builder(table.spec())
                                               .withPath(table.location() + "/unsupported.orc")
                                               .withFormat(FileFormat.ORC)
                                               .withRecordCount(1)
                                               .withFileSizeInBytes(1)
                                               .build();
    table.newAppend().appendFile(unsupportedFile).commit();

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        INPUT_SCHEMA,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    Assertions.assertThrows(UnsupportedOperationException.class, () -> readAll(reader));
  }

  @Test
  public void testSchemaEvolutionRejectsFieldsMissingFromOlderFiles() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "old", 1.0));

    table.updateSchema().addColumn("category", Types.StringType.get()).commit();
    final Schema evolvedSchema = table.schema();
    final GenericRecord evolvedRow = GenericRecord.create(evolvedSchema);
    evolvedRow.setField("ts", 2_000L);
    evolvedRow.setField("name", "new");
    evolvedRow.setField("value", 2.0);
    evolvedRow.setField("category", "updated");
    writeRows(table, evolvedSchema, evolvedRow);

    final InputRowSchema inferredDimensionsSchema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder().build(),
        ColumnsFilter.all()
    );
    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        inferredDimensionsSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final DruidException exception = Assertions.assertThrows(DruidException.class, () -> readAll(reader));
    Assertions.assertTrue(exception.getMessage().contains("different schemas"));
  }

  @Test
  public void testAggregatorSourceColumnSurvivesProjection() throws IOException
  {
    // Regression: dimensions=[name] plus ColumnsFilter inclusion of `value` (aggregator source).
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 9.0), row(2_000L, "bob", 4.5));

    final InputRowSchema schemaWithAggSource = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(new StringDimensionSchema("name")))
                      .build(),
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "name", "value"))
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        schemaWithAggSource,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(2, rows.size());
    final Map<String, Object> event0 = ((MapBasedInputRow) rows.get(0)).getEvent();
    Assertions.assertEquals("alice", event0.get("name"));
    Assertions.assertNotNull(event0.get("value"), "aggregator source column 'value' must survive projection");
    Assertions.assertEquals(9.0, ((Number) event0.get("value")).doubleValue(), 0.0001);
    final Map<String, Object> event1 = ((MapBasedInputRow) rows.get(1)).getEvent();
    Assertions.assertEquals("bob", event1.get("name"));
    Assertions.assertNotNull(event1.get("value"), "aggregator source column 'value' must survive projection");
    Assertions.assertEquals(4.5, ((Number) event1.get("value")).doubleValue(), 0.0001);
  }

  @Test
  public void testProjectionPrunesUnusedColumns() throws IOException
  {
    final Table table = catalog.retrieveCatalog().createTable(tableId, SCHEMA);
    writeRows(table, row(1_000L, "alice", 7.0), row(2_000L, "bob", 8.0));

    // Exclusion-based filter must push projection so excluded columns are never read.
    final InputRowSchema prunedSchema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(new StringDimensionSchema("name")))
                      .build(),
        ColumnsFilter.exclusionBased(ImmutableSet.of("value"))
    );

    final IcebergArrowInputSourceReader reader = new IcebergArrowInputSourceReader(
        table,
        null,
        null,
        true,
        prunedSchema,
        IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE
    );

    final List<InputRow> rows = readAll(reader);
    Assertions.assertEquals(2, rows.size());
    for (final InputRow r : rows) {
      final Map<String, Object> event = ((MapBasedInputRow) r).getEvent();
      Assertions.assertNull(
          event.get("value"),
          "excluded column 'value' must be pruned at scan and absent from event"
      );
      Assertions.assertNotNull(event.get("name"), "included column 'name' must be present");
    }
  }

  // --- helpers ---

  private static GenericRecord row(final long ts, final String name, final double value)
  {
    final GenericRecord r = GenericRecord.create(SCHEMA);
    r.setField("ts", ts);
    r.setField("name", name);
    r.setField("value", value);
    return r;
  }

  private static void writeRows(final Table table, final GenericRecord... records) throws IOException
  {
    writeRows(table, SCHEMA, records);
  }

  private static void writeRows(
      final Table table,
      final Schema dataSchema,
      final GenericRecord... records
  ) throws IOException
  {
    final String filepath = table.location() + "/" + UUID.randomUUID() + ".parquet";
    final OutputFile file = table.io().newOutputFile(filepath);
    final DataWriter<GenericRecord> writer =
        Parquet.writeData(file)
               .schema(dataSchema)
               .createWriterFunc(GenericParquetWriter::create)
               .overwrite()
               .withSpec(PartitionSpec.unpartitioned())
               .build();
    try {
      for (final GenericRecord r : records) {
        writer.write(r);
      }
    }
    finally {
      writer.close();
    }
    final DataFile dataFile = writer.toDataFile();
    table.newAppend().appendFile(dataFile).commit();
  }

  private static List<InputRow> readAll(final IcebergArrowInputSourceReader reader) throws IOException
  {
    final List<InputRow> result = new ArrayList<>();
    try (CloseableIterator<InputRow> it = reader.read(new NoopInputStats())) {
      while (it.hasNext()) {
        result.add(it.next());
      }
    }
    return result;
  }

  private static long readChecksum(final CloseableIterator<InputRow> rows, final int expectedRowCount)
      throws IOException
  {
    long checksum = 1;
    int rowCount = 0;
    try (rows) {
      while (rows.hasNext()) {
        final InputRow row = rows.next();
        checksum = 31 * checksum + row.getTimestampFromEpoch();
        checksum = 31 * checksum + Objects.hashCode(row.getRaw("name"));
        checksum = 31 * checksum + Objects.hashCode(row.getRaw("value"));
        rowCount++;
      }
    }
    Assertions.assertEquals(expectedRowCount, rowCount);
    return checksum;
  }

  private static GenericRecord record(final Schema schema, final Object... fieldsAndValues)
  {
    final GenericRecord record = GenericRecord.create(schema);
    for (int i = 0; i < fieldsAndValues.length; i += 2) {
      record.setField((String) fieldsAndValues[i], fieldsAndValues[i + 1]);
    }
    return record;
  }

  private static List<String> namesOrParseErrors(final CloseableIterator<InputRow> rows) throws IOException
  {
    final List<String> result = new ArrayList<>();
    try (rows) {
      while (rows.hasNext()) {
        try {
          result.add((String) rows.next().getRaw("name"));
        }
        catch (ParseException e) {
          result.add("ParseException");
        }
      }
    }
    return result;
  }

  private static List<String> describeRows(final CloseableIterator<InputRow> rows) throws IOException
  {
    final List<String> result = new ArrayList<>();
    try (rows) {
      while (rows.hasNext()) {
        final InputRow row = rows.next();
        result.add(
            row.getTimestampFromEpoch()
            + " dims=" + row.getDimensions()
            + " name=" + row.getDimension("name") + "/" + row.getRaw("name")
            + " value=" + row.getRaw("value") + "/" + row.getMetric("value")
            + " count=" + row.getRaw("count") + "/" + row.getMetric("count")
        );
      }
    }
    return result;
  }

  private static final class NoopInputStats implements org.apache.druid.data.input.InputStats
  {
    @Override
    public void incrementProcessedBytes(final long v)
    {
    }

    @Override
    public long getProcessedBytes()
    {
      return 0;
    }
  }
}
