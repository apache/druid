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
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.FileEntity;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Reads Parquet files with nested and legacy layouts with half of its top-level fields as dimensions,
 * with and without column pruning, and checks the rows are identical.
 */
public class ParquetColumnPruningEquivalenceTest
{
  private static final List<String> FIXTURES = ImmutableList.of(
      "example/compat/nested-array-struct.parquet",
      "example/compat/proto-struct-with-array.parquet",
      "example/compat/parquet-thrift-compat.snappy.parquet",
      "example/timestamps/int96_timestamp.parquet",
      "example/flattening/nullable_list.snappy.parquet",
      "example/flattening/test_nested_1.parquet"
  );

  @TempDir
  File temporaryFolder;

  @Test
  public void testPrunedRowsMatchFullRows() throws Exception
  {
    for (String fixture : FIXTURES) {
      final File file = new File(fixture);
      final List<Type> fields;
      try (ParquetFileReader fileReader = ParquetFileReader.open(
          HadoopInputFile.fromPath(new Path(file.toURI()), new Configuration())
      )) {
        fields = fileReader.getFileMetaData().getSchema().getFields();
      }

      // Every other top-level field becomes a dimension, so roughly half of the columns get pruned.
      final List<DimensionSchema> dimensions = new ArrayList<>();
      final Set<String> inclusions = new HashSet<>();
      for (int i = 0; i < fields.size(); i += 2) {
        dimensions.add(new StringDimensionSchema(fields.get(i).getName()));
        inclusions.add(fields.get(i).getName());
      }

      final InputRowSchema schema = new InputRowSchema(
          new TimestampSpec("__no_such_column", "auto", DateTimes.of("2000-01-01")),
          DimensionsSpec.builder().setDimensions(dimensions).build(),
          ColumnsFilter.inclusionBased(inclusions)
      );

      if (fields.size() > 1) {
        // Guards against every fixture silently falling back to a full read.
        final ProjectingGroupReadSupport.Projection projection = ProjectingGroupReadSupport.computeProjection(
            fields.stream().map(Type::getName).collect(Collectors.toCollection(LinkedHashSet::new)),
            schema,
            new JSONPathSpec(true, null)
        );
        Assertions.assertNull(projection.fullReadReason(), fixture);
        Assertions.assertTrue(projection.requiredFields().size() < fields.size(), fixture);
      }

      final List<String> full = readRows(file, schema, false);
      final List<String> pruned = readRows(file, schema, true);
      Assertions.assertFalse(full.isEmpty(), "no rows read from " + fixture);
      Assertions.assertEquals(full, pruned, "rows differ for " + fixture);
    }
  }

  private List<String> readRows(File file, InputRowSchema schema, boolean pruneColumns) throws Exception
  {
    final ParquetReader reader = new ParquetReader(
        new Configuration(),
        schema,
        new FileEntity(file),
        temporaryFolder,
        new JSONPathSpec(true, null),
        false,
        pruneColumns,
        false
    );
    final List<String> rows = new ArrayList<>();
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      while (iterator.hasNext()) {
        // Exceptions propagate: an error in both modes must fail the test, not count as equal output.
        final InputRow inputRow = iterator.next();
        final StringBuilder builder = new StringBuilder().append(inputRow.getTimestampFromEpoch());
        builder.append('|').append(inputRow.getDimensions());
        for (String dimension : inputRow.getDimensions()) {
          builder.append('|').append(dimension).append('=').append(inputRow.getDimension(dimension));
        }

        rows.add(builder.toString());
      }
    }

    return rows;
  }
}
