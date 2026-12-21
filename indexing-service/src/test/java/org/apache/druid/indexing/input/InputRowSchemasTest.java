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

package org.apache.druid.indexing.input;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.DoubleDimensionSchema;
import org.apache.druid.data.input.impl.FloatDimensionSchema;
import org.apache.druid.data.input.impl.LongDimensionSchema;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.data.input.impl.SpatialDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.transform.ExpressionTransform;
import org.apache.druid.segment.transform.TransformSpec;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

public class InputRowSchemasTest extends InitializedNullHandlingTest
{
  @Test
  public void test_createColumnsFilter_normal()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        new DimensionsSpec(
            ImmutableList.of(StringDimensionSchema.create("foo"))
        ),
        new TransformSpec(
            new SelectorDimFilter("bar", "x", null),
            ImmutableList.of(
                new ExpressionTransform("baz", "qux + 3", ExprMacroTable.nil())
            )
        ),
        new AggregatorFactory[]{
            new LongSumAggregatorFactory("billy", "bob")
        }
    );

    Assertions.assertEquals(
        ColumnsFilter.inclusionBased(
            ImmutableSet.of(
                "ts",
                "foo",
                "bar",
                "qux",
                "bob"
            )
        ),
        columnsFilter
    );
  }

  @Test
  public void test_createColumnsFilter_schemaless()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        DimensionsSpec.builder()
                      .setDimensionExclusions(ImmutableList.of("ts", "foo", "bar", "qux", "bob"))
                      .build(),
        new TransformSpec(
            new SelectorDimFilter("bar", "x", null),
            ImmutableList.of(
                new ExpressionTransform("baz", "qux + 3", ExprMacroTable.nil())
            )
        ),
        new AggregatorFactory[]{
            new LongSumAggregatorFactory("billy", "bob")
        }
    );

    Assertions.assertEquals(
        ColumnsFilter.exclusionBased(
            ImmutableSet.of(
                "foo"
            )
        ),
        columnsFilter
    );
  }

  @Test
  public void testFromDataSchemaIncludesProjectionFilterColumns() throws Exception
  {
    // Column "c" is used only by the projection's filter.
    // "v" is the projection's own virtual column, so it must not be read from the input.
    final DataSchema dataSchema = TestHelper.makeJsonMapper().readValue(
        """
        {
          "dataSource": "test",
          "timestampSpec": {"column": "ts", "format": "millis"},
          "dimensionsSpec": {"dimensions": ["a"]},
          "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false},
          "projections": [
            {
              "type": "aggregate",
              "name": "filtered",
              "virtualColumns": [
                {"type": "expression", "name": "v", "expression": "upper(a)", "outputType": "STRING"}
              ],
              "filter": {
                "type": "and",
                "fields": [
                  {"type": "equals", "column": "c", "matchValueType": "STRING", "matchValue": "x"},
                  {"type": "equals", "column": "v", "matchValueType": "STRING", "matchValue": "Y"}
                ]
              },
              "groupingColumns": [{"type": "string", "name": "a"}]
            },
            {
              "type": "aggregate",
              "name": "unfiltered",
              "groupingColumns": [{"type": "string", "name": "a"}]
            }
          ]
        }
        """,
        DataSchema.class
    );

    Assertions.assertEquals(
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "a", "c")),
        InputRowSchemas.fromDataSchema(dataSchema).getColumnsFilter()
    );
  }

  @Test
  public void test_createColumnsFilter_spatialInputs()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        new DimensionsSpec(
            ImmutableList.of(new NewSpatialDimensionSchema("coordinates", ImmutableList.of("lat", "lon")))
        ),
        TransformSpec.NONE,
        new AggregatorFactory[0]
    );

    Assertions.assertEquals(
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "coordinates", "lat", "lon")),
        columnsFilter
    );
  }

  @Test
  public void test_createColumnsFilter_deprecatedSpatialDimensions()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        DimensionsSpec.builder()
                      .setSpatialDimensions(
                          ImmutableList.of(new SpatialDimensionSchema("coordinates", ImmutableList.of("lat", "lon")))
                      )
                      .build(),
        TransformSpec.NONE,
        new AggregatorFactory[0]
    );

    Assertions.assertEquals(
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "coordinates", "lat", "lon")),
        columnsFilter
    );
  }

  @Test
  public void test_createColumnsFilter_spatialInputFromTransform()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        new DimensionsSpec(
            ImmutableList.of(new NewSpatialDimensionSchema("coordinates", ImmutableList.of("lat", "lon")))
        ),
        new TransformSpec(
            null,
            ImmutableList.of(new ExpressionTransform("lat", "raw_lat / 1000000", ExprMacroTable.nil()))
        ),
        new AggregatorFactory[0]
    );

    Assertions.assertEquals(
        ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "coordinates", "raw_lat", "lon")),
        columnsFilter
    );
  }

  @Test
  public void test_createColumnsFilter_spatialWithoutDims()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        new DimensionsSpec(ImmutableList.of(new NewSpatialDimensionSchema("coordinates", null))),
        TransformSpec.NONE,
        new AggregatorFactory[0]
    );

    Assertions.assertEquals(ColumnsFilter.inclusionBased(ImmutableSet.of("ts", "coordinates")), columnsFilter);
  }

  @Test
  public void test_createColumnsFilter_schemaDiscoverySpatialInputs()
  {
    final ColumnsFilter columnsFilter = InputRowSchemas.createColumnsFilter(
        new TimestampSpec("ts", "auto", null),
        DimensionsSpec.builder()
                      .setDimensions(
                          ImmutableList.of(new NewSpatialDimensionSchema("coordinates", ImmutableList.of("lat", "lon")))
                      )
                      .setDimensionExclusions(ImmutableList.of("lat", "lon", "other"))
                      .useSchemaDiscovery(true)
                      .build(),
        TransformSpec.NONE,
        new AggregatorFactory[0]
    );

    Assertions.assertEquals(ColumnsFilter.exclusionBased(ImmutableSet.of("other")), columnsFilter);
  }

  @Test
  public void testFromDataSchema()
  {
    TimestampSpec timestampSpec = TimestampSpec.DEFAULT;
    DimensionsSpec dimensionsSpec = new DimensionsSpec(
        Arrays.asList(
            new StringDimensionSchema("d1"),
            new StringDimensionSchema("d2"),
            new LongDimensionSchema("d3"),
            new FloatDimensionSchema("d4"),
            new DoubleDimensionSchema("d5")
        )
    );
    DataSchema schema =
        DataSchema.builder()
                  .withDataSource("dataSourceName")
                  .withTimestamp(TimestampSpec.DEFAULT)
                  .withDimensions(dimensionsSpec)
                  .withAggregators(
                      new CountAggregatorFactory("count"),
                      new LongSumAggregatorFactory("met", "met")
                  )
                  .withGranularity(
                      new UniformGranularitySpec(Granularities.MINUTE, Granularities.NONE, null)
                  )
                  .build();

    InputRowSchema inputRowSchema = InputRowSchemas.fromDataSchema(schema);
    Assertions.assertEquals(timestampSpec, inputRowSchema.getTimestampSpec());
    Assertions.assertEquals(dimensionsSpec.getDimensions(), inputRowSchema.getDimensionsSpec().getDimensions());
    Assertions.assertEquals(dimensionsSpec.getDimensionNames(), inputRowSchema.getDimensionsSpec().getDimensionNames());
    Assertions.assertEquals(ImmutableSet.of("count", "met"), inputRowSchema.getMetricNames());
  }

  @Test
  public void testFromDataSchemaWithNoAggregator()
  {
    TimestampSpec timestampSpec = TimestampSpec.DEFAULT;
    DimensionsSpec dimensionsSpec = new DimensionsSpec(
        Arrays.asList(
            new StringDimensionSchema("d1"),
            new StringDimensionSchema("d2"),
            new LongDimensionSchema("d3"),
            new FloatDimensionSchema("d4"),
            new DoubleDimensionSchema("d5")
        )
    );
    DataSchema schema = DataSchema.builder()
                                  .withDataSource("dataSourceName")
                                  .withTimestamp(TimestampSpec.DEFAULT)
                                  .withDimensions(dimensionsSpec)
                                  .withGranularity(new UniformGranularitySpec(Granularities.MINUTE, Granularities.NONE, null))
                                  .build();

    InputRowSchema inputRowSchema = InputRowSchemas.fromDataSchema(schema);
    Assertions.assertEquals(timestampSpec, inputRowSchema.getTimestampSpec());
    Assertions.assertEquals(dimensionsSpec.getDimensions(), inputRowSchema.getDimensionsSpec().getDimensions());
    Assertions.assertEquals(dimensionsSpec.getDimensionNames(), inputRowSchema.getDimensionsSpec().getDimensionNames());
    Assertions.assertEquals(ImmutableSet.of(), inputRowSchema.getMetricNames());
  }
}
