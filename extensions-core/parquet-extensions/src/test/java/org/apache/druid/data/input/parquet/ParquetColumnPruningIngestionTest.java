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

package org.apache.druid.data.input.parquet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.MapBasedRow;
import org.apache.druid.data.input.Row;
import org.apache.druid.data.input.impl.FileEntity;
import org.apache.druid.data.input.impl.LocalInputSource;
import org.apache.druid.indexer.partitions.DimensionRangePartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.common.task.AbstractBatchIndexTask;
import org.apache.druid.indexing.input.InputRowSchemas;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.segment.StringDimensionIndexer;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.incremental.IncrementalIndexRow;
import org.apache.druid.segment.incremental.IncrementalIndexRowSelector;
import org.apache.druid.segment.incremental.IncrementalIndexSchema;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.incremental.ParseExceptionHandler;
import org.apache.druid.segment.incremental.RowIngestionMeters;
import org.apache.druid.segment.incremental.SimpleRowIngestionMeters;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.transform.BaseTransformer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Ingests a Parquet file into an incremental index with and without column pruning,
 * for specs whose column needs go beyond plain dimensions, and checks the indexes are identical.
 * The columns filter is built by {@link InputRowSchemas#fromDataSchema}, exactly as ingestion tasks build it.
 */
public class ParquetColumnPruningIngestionTest
{
  /**
   * The columns of the Parquet file that every test reads. {@link #setUp} writes its 60 rows.
   * No spec in this class names the column "unused", so it is read only when pruning is off or skipped.
   */
  private static final MessageType FILE_SCHEMA = MessageTypeParser.parseMessageType(
      """
      message test {
        required int64 ts;
        optional binary a (UTF8);
        optional binary b (UTF8);
        optional binary c (UTF8);
        optional double lat;
        optional double lon;
        optional double m1;
        optional double m2;
        optional binary unused (UTF8);
      }
      """
  );
  private static final Set<String> FILE_FIELDS =
      FILE_SCHEMA.getFields().stream().map(Type::getName).collect(Collectors.toCollection(LinkedHashSet::new));
  private static final JSONPathSpec FLATTEN_SPEC = JSONPathSpec.DEFAULT;

  @TempDir
  File temporaryFolder;

  private File file;

  @BeforeAll
  public static void setUpClass()
  {
    ExpressionProcessing.initializeForTests();
  }

  @BeforeEach
  public void setUp() throws Exception
  {
    file = new File(temporaryFolder, "test.parquet");
    final SimpleGroupFactory groups = new SimpleGroupFactory(FILE_SCHEMA);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(file.toURI()))
                                                           .withType(FILE_SCHEMA)
                                                           .build()) {
      for (int i = 0; i < 60; i++) {
        final Group group = groups.newGroup().append("ts", 1_700_000_000_000L + i * 60_000L);
        group.append("a", "a" + (i % 4));
        if (i % 5 != 0) {
          group.append("b", "b" + (i % 3));
        }

        group.append("c", i % 7 == 0 ? "drop" : "keep" + (i % 2));
        group.append("lat", 1.5 + i).append("lon", -2.25 - i);
        group.append("m1", i * 0.5);
        if (i % 6 != 0) {
          group.append("m2", i * 2.0);
        }

        group.append("unused", "u" + i);
        writer.write(group);
      }
    }
  }

  @Test
  public void testExpressionMetricTransformAndFilterInputsAreRead() throws Exception
  {
    // Only "a" is a dimension read directly from the file. The other columns are inputs of something else in the spec:
    // "b" of the transform that computes the dimension "x", "c" of the transformSpec's filter,
    // "m1" of both doubleSum metrics, and "m2" of the metric "exprSum".
    // All of them must be read when pruning is on.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a", "x"]},
          "metricsSpec": [
            {"type": "count", "name": "count"},
            {"type": "doubleSum", "name": "m1Sum", "fieldName": "m1"},
            {"type": "doubleSum", "name": "exprSum", "expression": "nvl(m1, 0) + nvl(m2, 0)"}
          ],
          "transformSpec": {
            "filter": {"type": "expression", "expression": "c != 'drop'"},
            "transforms": [{"type": "expression", "name": "x", "expression": "concat(b, '-z')"}]
          },
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
        }
        """
    );

    assertPruned(dataSchema, "ts", "a", "b", "c", "m1", "m2");
    final List<String> rows = assertSameIndex(dataSchema);
    // The filter removes the 9 of 60 rows where "c" is 'drop'. Row 0 is one of them, so the first ingested row is row 1.
    Assertions.assertEquals(60 - 9, rows.size());
    Assertions.assertEquals("1700000060000 {a=a1, count=1, exprSum=2.5, m1Sum=0.5, x=b1-z}", rows.get(0));
  }

  @Test
  public void testIncludeAllDimensionsReadsEveryColumn() throws Exception
  {
    // The spec lists only the dimension "a",
    // but its "includeAllDimensions" property makes every other column of the Parquet file a dimension too.
    // So no column can be skipped, even when pruning is on.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a"], "includeAllDimensions": true},
          "metricsSpec": [{"type": "count", "name": "count"}],
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
        }
        """
    );

    Assertions.assertNotNull(projection(dataSchema).fullReadReason());
    final List<String> rows = assertSameIndex(dataSchema);
    // The column "unused" of the Parquet file is not named in the spec.
    // It is discovered as a dimension because of "includeAllDimensions", so it must be ingested.
    Assertions.assertTrue(rows.get(0).contains("unused=u0"), rows.get(0));
  }

  @Test
  public void testSpatialDimensionInputsAreRead() throws Exception
  {
    // The file has no column "coord": the spatial dimension is built from the columns "lat" and "lon",
    // so those two must be read when pruning is on.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a", {"type": "spatial", "name": "coord", "dims": ["lat", "lon"]}]},
          "metricsSpec": [{"type": "count", "name": "count"}],
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
        }
        """
    );

    assertPruned(dataSchema, "ts", "a", "lat", "lon");
    final List<String> rows = assertSameIndex(dataSchema);
    Assertions.assertTrue(rows.get(0).contains("coord=1.5,-2.25"), rows.get(0));
  }

  @Test
  public void testProjectionFilterInputIsRead() throws Exception
  {
    // Column "c" is used only by the projection's filter: it is not a dimension, and no metric or transform reads it.
    // The filter is evaluated on the input row, so "c" must still be read from the file when pruning is on.
    // Otherwise it is null in every row, and the projection is empty.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a"]},
          "metricsSpec": [{"type": "count", "name": "count"}],
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false},
          "projections": [
            {
              "type": "aggregate",
              "name": "keep1_by_a",
              "filter": {"type": "equals", "column": "c", "matchValueType": "STRING", "matchValue": "keep1"},
              "groupingColumns": [{"type": "string", "name": "a"}],
              "aggregators": [{"type": "count", "name": "rows"}]
            }
          ]
        }
        """
    );

    // "c" is 'keep1' in the odd rows that aren't multiples of 7.
    // Odd rows have "a1" or "a3" in column "a", and 13 rows of each match the filter.
    final List<String> expected = ImmutableList.of("a1=13", "a3=13");
    Assertions.assertEquals(expected, projectionRows(dataSchema, false), "without pruning");
    Assertions.assertEquals(expected, projectionRows(dataSchema, true), "with pruning");
  }

  @ParameterizedTest
  @MethodSource("partitionsSpecs")
  public void testPartitionColumnThatIsNotADimensionIsRead(PartitionsSpec partitionsSpec) throws Exception
  {
    // Column "c" is used only by the partitionsSpec, which is not part of the DataSchema: the spec doesn't name it.
    // Batch tasks assign rows to partitions by its value, so it must still be read when pruning is on.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a"]},
          "metricsSpec": [{"type": "count", "name": "count"}],
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
        }
        """
    );

    final RowIngestionMeters meters = new SimpleRowIngestionMeters();
    try (CloseableIterator<InputRow> rows = AbstractBatchIndexTask.inputSourceReader(
        temporaryFolder,
        dataSchema,
        new LocalInputSource(null, null, ImmutableList.of(file), null),
        new ParquetInputFormat(null, null, true, new Configuration()),
        partitionsSpec,
        row -> true,
        meters,
        new ParseExceptionHandler(meters, false, 0, 0)
    )) {
      // Row 0 has 'drop' in column "c". It would be null if the column was not read.
      Assertions.assertEquals(ImmutableList.of("drop"), rows.next().getDimension("c"));
    }
  }

  private static List<PartitionsSpec> partitionsSpecs()
  {
    return ImmutableList.of(
        new DimensionRangePartitionsSpec(100, null, ImmutableList.of("c"), false),
        new HashedPartitionsSpec(null, 2, ImmutableList.of("c"))
    );
  }

  @ParameterizedTest
  @CsvSource({", false", "true, false", "false, true"})
  public void testPruneColumnsProperty(Boolean pruneColumns, boolean expectUnusedColumn) throws Exception
  {
    // The spec doesn't name the column "unused", so it is read only when pruning is off.
    // The empty first value in @CsvSource is null: "pruneColumns" is not set, which leaves pruning on.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a"]},
          "metricsSpec": [{"type": "count", "name": "count"}],
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
        }
        """
    );

    try (CloseableIterator<InputRow> rows = reader(dataSchema, pruneColumns).read()) {
      Assertions.assertEquals(expectUnusedColumn ? "u0" : null, rows.next().getRaw("unused"));
    }
  }

  @Test
  public void testSamplerReadsEveryColumn() throws Exception
  {
    // The spec doesn't name the column "unused", and pruning is on.
    // The sampler must return it anyway, because it shows users the raw rows of the file.
    final DataSchema dataSchema = parseDataSchema(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a"]},
          "metricsSpec": [{"type": "count", "name": "count"}],
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false}
        }
        """
    );

    try (CloseableIterator<InputRowListPlusRawValues> iterator = reader(dataSchema, true).sample()) {
      final InputRowListPlusRawValues first = iterator.next();
      Assertions.assertEquals("u0", first.getRawValues().get("unused"));
    }
  }

  private static DataSchema parseDataSchema(String json) throws Exception
  {
    return TestHelper.makeJsonMapper().readValue(json, DataSchema.class);
  }

  private static ProjectingGroupReadSupport.Projection projection(DataSchema dataSchema)
  {
    return ProjectingGroupReadSupport.computeProjection(
        FILE_FIELDS,
        InputRowSchemas.fromDataSchema(dataSchema),
        FLATTEN_SPEC
    );
  }

  private static void assertPruned(DataSchema dataSchema, String... expected)
  {
    final ProjectingGroupReadSupport.Projection projection = projection(dataSchema);
    Assertions.assertNull(projection.fullReadReason());
    Assertions.assertEquals(ImmutableSet.copyOf(expected), projection.requiredFields());
  }

  private ParquetReader reader(DataSchema dataSchema, @Nullable Boolean prune)
  {
    return (ParquetReader) new ParquetInputFormat(FLATTEN_SPEC, false, prune, new Configuration()).createReader(
        InputRowSchemas.fromDataSchema(dataSchema),
        new FileEntity(file),
        temporaryFolder
    );
  }

  /**
   * Ingests the file with and without pruning, asserts both indexes hold the same rows, and returns them.
   */
  private List<String> assertSameIndex(DataSchema dataSchema) throws Exception
  {
    final List<String> full = ingest(dataSchema, false);
    final List<String> pruned = ingest(dataSchema, true);
    Assertions.assertFalse(full.isEmpty());
    Assertions.assertEquals(full, pruned);
    return pruned;
  }

  private List<String> ingest(DataSchema dataSchema, boolean prune) throws Exception
  {
    final List<String> rows = new ArrayList<>();
    try (IncrementalIndex index = buildIndex(dataSchema, prune)) {
      for (Row row : index) {
        rows.add(row.getTimestampFromEpoch() + " " + new TreeMap<>(((MapBasedRow) row).getEvent()));
      }
    }

    return rows;
  }

  /**
   * Ingests the file and returns the rows of the only projection, as "grouping value=first metric".
   */
  private List<String> projectionRows(DataSchema dataSchema, boolean prune) throws Exception
  {
    final List<String> rows = new ArrayList<>();
    try (IncrementalIndex index = buildIndex(dataSchema, prune)) {
      final IncrementalIndexRowSelector projection =
          index.getProjection(Iterables.getOnlyElement(dataSchema.getProjectionNames()));
      final StringDimensionIndexer indexer = (StringDimensionIndexer) projection.getDimensions().get(0).getIndexer();
      for (IncrementalIndexRow row : projection.getFacts().keySet()) {
        final Object value = indexer.convertUnsortedEncodedKeyComponentToActualList((int[]) row.getDims()[0]);
        rows.add(value + "=" + projection.getMetricLongValue(row.getRowIndex(), 0));
      }
    }

    Collections.sort(rows);
    return rows;
  }

  private IncrementalIndex buildIndex(DataSchema dataSchema, boolean prune) throws Exception
  {
    final BaseTransformer transformer = dataSchema.getTransformSpec().toTransformer();
    final IncrementalIndex index = new OnheapIncrementalIndex.Builder()
        .setIndexSchema(
            new IncrementalIndexSchema.Builder()
                .withTimestampSpec(dataSchema.getTimestampSpec())
                .withDimensionsSpec(dataSchema.getDimensionsSpec())
                .withMetrics(dataSchema.getAggregators())
                .withQueryGranularity(Granularities.NONE)
                .withRollup(false)
                .withProjections(dataSchema.getProjections())
                .build()
        )
        .setMaxRowCount(1000)
        .build();
    try (CloseableIterator<InputRow> iterator = reader(dataSchema, prune).read()) {
      while (iterator.hasNext()) {
        final InputRow row = transformer.transform(iterator.next());
        if (row != null) {
          index.add(row);
        }
      }
    }

    return index;
  }
}
