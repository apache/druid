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

package org.apache.druid.segment.incremental;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.collections.spatial.search.RectangularBound;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.SpatialDimFilter;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.IndexBuilder;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class SpatialDimensionRowTransformerTest extends InitializedNullHandlingTest
{
  private static final DateTime START = DateTimes.of("2024-01-01");
  private static final String POINT = "37.779,-122.417";

  @ParameterizedTest
  @NullAndEmptySource
  public void testNoDimsUsesExistingValue(final List<String> dims)
  {
    final InputRow row = transform(dims, ImmutableMap.of("name", "sf", "coordinates", POINT));

    Assertions.assertEquals(ImmutableList.of("name", "coordinates"), row.getDimensions());
    Assertions.assertEquals(ImmutableList.of(POINT), row.getDimension("coordinates"));
  }

  @ParameterizedTest
  @NullAndEmptySource
  public void testNoDimsWithoutPointAddsNothing(final List<String> dims)
  {
    final InputRow row = transform(dims, ImmutableMap.of("name", "nowhere"));

    Assertions.assertEquals(ImmutableList.of("name"), row.getDimensions());
    Assertions.assertEquals(ImmutableList.of(), row.getDimension("coordinates"));
  }

  @Test
  public void testBuildsValueFromInputs()
  {
    final InputRow row = transform(
        ImmutableList.of("lat", "lon"),
        ImmutableMap.of("name", "sf", "lat", "37.779", "lon", "-122.417")
    );

    Assertions.assertEquals(ImmutableList.of("name", "coordinates"), row.getDimensions());
    Assertions.assertEquals(ImmutableList.of(POINT), row.getDimension("coordinates"));
  }

  @Test
  public void testMissingInputAddsNothing()
  {
    final InputRow row = transform(ImmutableList.of("lat", "lon"), ImmutableMap.of("name", "sf", "lat", "37.779"));

    Assertions.assertEquals(ImmutableList.of("name"), row.getDimensions());
    Assertions.assertEquals(ImmutableList.of(), row.getDimension("coordinates"));
  }

  @ParameterizedTest
  @NullAndEmptySource
  public void testPersistAndFilterWithoutDims(final List<String> dims, @TempDir final File tempDir)
  {
    final DimensionsSpec dimensionsSpec = dimensionsSpec(dims);
    final List<InputRow> rows = ImmutableList.of(
        row(dimensionsSpec, 0, ImmutableMap.of("name", "sf_city_hall", "coordinates", POINT)),
        row(dimensionsSpec, 1, ImmutableMap.of("name", "sf_mission", "coordinates", "37.768,-122.43")),
        row(dimensionsSpec, 2, ImmutableMap.of("name", "oakland", "coordinates", "37.8044,-122.2712")),
        row(dimensionsSpec, 3, ImmutableMap.of("name", "nowhere"))
    );

    try (final QueryableIndex index =
             IndexBuilder.create()
                         .tmpDir(tempDir)
                         .schema(
                             new IncrementalIndexSchema.Builder()
                                 .withMinTimestamp(START.getMillis())
                                 .withDimensionsSpec(dimensionsSpec)
                                 .withRollup(false)
                                 .build()
                         )
                         .rows(rows)
                         .buildMMappedIndex()) {
      Assertions.assertEquals(4, index.getNumRows());

      final RectangularBound sanFrancisco = new RectangularBound(
          new float[]{37.7f, -122.5f},
          new float[]{37.8f, -122.4f}
      );
      final CursorBuildSpec buildSpec =
          CursorBuildSpec.builder()
                         .setFilter(new SpatialDimFilter("coordinates", sanFrancisco).toFilter())
                         .build();
      final List<String> names = new ArrayList<>();
      try (final CursorHolder cursorHolder = new QueryableIndexCursorFactory(index).makeCursorHolder(buildSpec)) {
        final Cursor cursor = cursorHolder.asCursor();
        final DimensionSelector selector =
            cursor.getColumnSelectorFactory().makeDimensionSelector(DefaultDimensionSpec.of("name"));
        while (!cursor.isDone()) {
          names.add((String) selector.getObject());
          cursor.advance();
        }
      }
      Assertions.assertEquals(ImmutableList.of("sf_city_hall", "sf_mission"), names);
    }
  }

  private static InputRow transform(final List<String> dims, final Map<String, Object> event)
  {
    final DimensionsSpec dimensionsSpec = dimensionsSpec(dims);
    return new SpatialDimensionRowTransformer(dimensionsSpec.getSpatialDimensions())
        .apply(row(dimensionsSpec, 0, event));
  }

  private static DimensionsSpec dimensionsSpec(final List<String> dims)
  {
    return DimensionsSpec.builder()
                         .setDimensions(
                             ImmutableList.of(
                                 new StringDimensionSchema("name"),
                                 new NewSpatialDimensionSchema("coordinates", dims)
                             )
                         )
                         .build();
  }

  private static InputRow row(final DimensionsSpec dimensionsSpec, final int minute, final Map<String, Object> event)
  {
    return new MapBasedInputRow(START.plusMinutes(minute), dimensionsSpec.getDimensionNames(), event);
  }
}
