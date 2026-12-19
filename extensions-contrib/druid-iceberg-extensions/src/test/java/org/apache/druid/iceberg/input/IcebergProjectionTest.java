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
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

public class IcebergProjectionTest
{
  private static final Schema TABLE = new Schema(
      Types.NestedField.optional(1, "ts", Types.LongType.get()),
      Types.NestedField.optional(2, "id", Types.StringType.get()),
      Types.NestedField.optional(3, "name", Types.StringType.get()),
      Types.NestedField.optional(4, "price", Types.DoubleType.get()),
      Types.NestedField.optional(
          5,
          "info",
          Types.StructType.of(
              Types.NestedField.optional(6, "city", Types.StringType.get()),
              Types.NestedField.optional(7, "zip", Types.StringType.get())
          )
      ),
      Types.NestedField.optional(8, "a.b", Types.StringType.get()),
      Types.NestedField.optional(9, "lat", Types.DoubleType.get()),
      Types.NestedField.optional(10, "lon", Types.DoubleType.get())
  );

  @Test
  public void testRequiredColumnsIsNullWhenFilterKeepsEveryColumn()
  {
    Assertions.assertNull(IcebergProjection.requiredColumns(TABLE, rowSchema("ts", ColumnsFilter.all())));
  }

  @Test
  public void testRequiredColumnsKeepsAcceptedColumnsAndTimestamp()
  {
    final List<Types.NestedField> required = IcebergProjection.requiredColumns(
        TABLE,
        rowSchema("ts", ColumnsFilter.inclusionBased(ImmutableSet.of("price", "name")))
    );
    Assertions.assertEquals(ImmutableList.of("ts", "name", "price"), names(required));
  }

  @Test
  public void testRequiredColumnsWithExclusionFilter()
  {
    final List<Types.NestedField> required = IcebergProjection.requiredColumns(
        TABLE,
        rowSchema("ts", ColumnsFilter.exclusionBased(ImmutableSet.of("price", "info")))
    );
    Assertions.assertEquals(ImmutableList.of("ts", "id", "name", "a.b", "lat", "lon"), names(required));
  }

  @Test
  public void testRequiredColumnsKeepsSpatialDimensionInputs()
  {
    final InputRowSchema schema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        new DimensionsSpec(
            ImmutableList.of(
                new StringDimensionSchema("name"),
                new NewSpatialDimensionSchema("coordinates", ImmutableList.of("lat", "lon"))
            )
        ),
        // What InputRowSchemas.createColumnsFilter builds: the spatial dimension's name, not its inputs.
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "name", "coordinates"))
    );
    Assertions.assertEquals(
        ImmutableList.of("ts", "name", "lat", "lon"),
        names(IcebergProjection.requiredColumns(TABLE, schema))
    );
  }

  @Test
  public void testRequiredColumnsWithSpatialDimensionWithoutInputs()
  {
    final InputRowSchema schema = new InputRowSchema(
        new TimestampSpec("ts", "millis", null),
        new DimensionsSpec(ImmutableList.of(new NewSpatialDimensionSchema("coordinates", null))),
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "coordinates"))
    );
    Assertions.assertEquals(ImmutableList.of("ts"), names(IcebergProjection.requiredColumns(TABLE, schema)));
  }

  @Test
  public void testRequiredColumnsMatchesTopLevelNameWithDot()
  {
    final List<Types.NestedField> required = IcebergProjection.requiredColumns(
        TABLE,
        rowSchema("ts", ColumnsFilter.inclusionBased(ImmutableSet.of("a.b")))
    );
    Assertions.assertEquals(ImmutableList.of("ts", "a.b"), names(required));
  }

  @Test
  public void testOutputSchemaKeepsWholeNestedColumn()
  {
    final Schema output = IcebergProjection.outputSchema(
        TABLE,
        rowSchema("ts", ColumnsFilter.inclusionBased(ImmutableSet.of("info")))
    );
    Assertions.assertEquals(ImmutableList.of("ts", "info"), names(output.columns()));
    Assertions.assertEquals(TABLE.findField(5), output.findField(5));
  }

  @Test
  public void testOutputSchemaIsTableSchemaWhenFilterKeepsEveryColumn()
  {
    Assertions.assertSame(TABLE, IcebergProjection.outputSchema(TABLE, rowSchema("ts", ColumnsFilter.all())));
  }

  @Test
  public void testOutputSchemaIsTableSchemaWhenNoColumnMatches()
  {
    final Schema output = IcebergProjection.outputSchema(
        TABLE,
        rowSchema("missing_ts", ColumnsFilter.inclusionBased(ImmutableSet.of("missing_dim")))
    );
    Assertions.assertSame(TABLE, output);
  }

  @Test
  public void testWithEqualityKeysAddsMissingTopLevelKey()
  {
    final Schema output = IcebergProjection.outputSchema(
        TABLE,
        rowSchema("ts", ColumnsFilter.inclusionBased(ImmutableSet.of("name")))
    );
    final Schema read = IcebergProjection.withEqualityKeys(TABLE, output, ImmutableSet.of(2));
    Assertions.assertEquals(ImmutableList.of("ts", "id", "name"), names(read.columns()));
  }

  @Test
  public void testWithEqualityKeysAddsOnlyParentStructOfNestedKey()
  {
    final Schema output = IcebergProjection.outputSchema(
        TABLE,
        rowSchema("ts", ColumnsFilter.inclusionBased(ImmutableSet.of("name")))
    );
    final Schema read = IcebergProjection.withEqualityKeys(TABLE, output, ImmutableSet.of(6));
    Assertions.assertEquals(ImmutableList.of("ts", "name", "info"), names(read.columns()));
    Assertions.assertNotNull(read.findField(6), "the nested key info.city must be read");
    Assertions.assertNull(read.findField(7), "info.zip is not needed");
  }

  @Test
  public void testWithEqualityKeysReturnsOutputSchemaWhenKeysAreAlreadyRead()
  {
    final Schema output = IcebergProjection.outputSchema(
        TABLE,
        rowSchema("ts", ColumnsFilter.inclusionBased(ImmutableSet.of("id", "info")))
    );
    Assertions.assertSame(output, IcebergProjection.withEqualityKeys(TABLE, output, ImmutableSet.of(2, 6)));
  }

  private static InputRowSchema rowSchema(final String timestampColumn, final ColumnsFilter filter)
  {
    final List<DimensionSchema> dimensions = ImmutableList.of(new StringDimensionSchema("name"));
    return new InputRowSchema(
        new TimestampSpec(timestampColumn, "millis", null),
        new DimensionsSpec(dimensions),
        filter
    );
  }

  private static List<String> names(final List<Types.NestedField> fields)
  {
    return fields.stream().map(Types.NestedField::name).collect(Collectors.toList());
  }
}
