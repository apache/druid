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
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathFieldType;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.api.InitContext;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Collections;
import java.util.Set;

public class ProjectingGroupReadSupportTest
{
  private static final Set<String> FILE_FIELDS =
      ImmutableSet.of("ts", "dim1", "dim2", "metric_in", "transform_in", "nested", "unused1", "unused2");
  private static final TimestampSpec TIMESTAMP_SPEC = new TimestampSpec("ts", "auto", null);

  /**
   * The schema MSQ reads external data with (ExternalInputSliceReader#inputRowSchema):
   * a "__time" timestamp the file does not have, the declared columns as dimensions,
   * and the declared columns plus "__time" as the filter.
   */
  @Test
  public void testMsqExternSchemaReadsOnlyDeclaredColumns()
  {
    final InputRowSchema schema = new InputRowSchema(
        new TimestampSpec("__time", "auto", DateTimes.utc(0)),
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(
                          new LongDimensionSchema("ts"),
                          new StringDimensionSchema("dim1"),
                          new StringDimensionSchema("metric_in")
                      ))
                      .build(),
        ColumnsFilter.inclusionBased(ImmutableSet.of("__time", "ts", "dim1", "metric_in"))
    );
    final ProjectingGroupReadSupport.Projection projection =
        ProjectingGroupReadSupport.computeProjection(FILE_FIELDS, schema, new JSONPathSpec(true, null));
    Assertions.assertNull(projection.fullReadReason());
    Assertions.assertEquals(ImmutableSet.of("ts", "dim1", "metric_in"), projection.requiredFields());
  }

  @Test
  public void testFlattenPathKeepsRootField()
  {
    final InputRowSchema schema = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(new StringDimensionSchema("dim1"), new StringDimensionSchema("x")))
                      .build(),
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "dim1", "x"))
    );
    final JSONPathSpec flattenSpec = new JSONPathSpec(
        true,
        ImmutableList.of(new JSONPathFieldSpec(JSONPathFieldType.PATH, "x", "$.nested.x"))
    );
    Assertions.assertEquals(
        ImmutableSet.of("ts", "dim1", "nested"),
        ProjectingGroupReadSupport.computeProjection(FILE_FIELDS, schema, flattenSpec).requiredFields()
    );

    // The filter refers to another column through the root, so it is not known which columns are needed.
    final JSONPathSpec rootReference = new JSONPathSpec(
        true,
        ImmutableList.of(new JSONPathFieldSpec(JSONPathFieldType.PATH, "x", "$.nested[?(@.x > $.unused1)].x"))
    );
    Assertions.assertNotNull(
        ProjectingGroupReadSupport.computeProjection(FILE_FIELDS, schema, rootReference).fullReadReason()
    );
  }

  @Test
  public void testSchemalessIngestionDisablesPruning()
  {
    final InputRowSchema schema = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.EMPTY,
        ColumnsFilter.exclusionBased(Collections.emptySet())
    );
    Assertions.assertNotNull(
        ProjectingGroupReadSupport.computeProjection(FILE_FIELDS, schema, new JSONPathSpec(true, null)).fullReadReason()
    );
  }

  @Test
  public void testReadSchemaInConfigurationDisablesPruning()
  {
    final MessageType fileSchema = MessageTypeParser.parseMessageType(
        "message m { required int64 ts; optional binary dim1 (UTF8); optional binary dim2 (UTF8); }"
    );
    final InputRowSchema schema = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.builder().setDimensions(ImmutableList.of(new StringDimensionSchema("dim1"))).build(),
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "dim1"))
    );
    final ProjectingGroupReadSupport readSupport = new ProjectingGroupReadSupport(schema, null, "test");

    Assertions.assertEquals(
        MessageTypeParser.parseMessageType("message m { required int64 ts; optional binary dim1 (UTF8); }"),
        readSupport.init(new InitContext(new Configuration(), Collections.emptyMap(), fileSchema))
                   .getRequestedSchema()
    );

    // A read schema set by the user wins over pruning.
    final Configuration conf = new Configuration();
    conf.set(ReadSupport.PARQUET_READ_SCHEMA, "message m { optional binary dim2 (UTF8); }");
    Assertions.assertEquals(
        MessageTypeParser.parseMessageType("message m { optional binary dim2 (UTF8); }"),
        readSupport.init(new InitContext(conf, Collections.emptyMap(), fileSchema)).getRequestedSchema()
    );
  }

  @Test
  public void testSpatialDimensionWithoutDimsDoesNotFail()
  {
    // "dims" may be omitted when the file holds the joined coordinate; it is read by the dimension's own name.
    final InputRowSchema schema = new InputRowSchema(
        TIMESTAMP_SPEC,
        DimensionsSpec.builder()
                      .setDimensions(ImmutableList.of(
                          new StringDimensionSchema("dim1"),
                          new NewSpatialDimensionSchema("dim2", null)
                      ))
                      .build(),
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "dim1", "dim2"))
    );
    Assertions.assertEquals(
        ImmutableSet.of("ts", "dim1", "dim2"),
        ProjectingGroupReadSupport.computeProjection(FILE_FIELDS, schema, new JSONPathSpec(true, null)).requiredFields()
    );
  }

  @Test
  public void testDescribeForLogDropsCredentials()
  {
    Assertions.assertEquals(
        "https://example.com:8443/data/part-0.parquet",
        ProjectingGroupReadSupport.describeForLog(
            URI.create("https://user:secret@example.com:8443/data/part-0.parquet?X-Amz-Signature=abc&token=xyz#frag")
        )
    );
    Assertions.assertEquals("unknown file", ProjectingGroupReadSupport.describeForLog(null));
  }
}
