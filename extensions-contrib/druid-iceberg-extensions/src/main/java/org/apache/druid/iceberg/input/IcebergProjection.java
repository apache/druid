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

import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Chooses the Iceberg columns that ingestion needs, so that readers can skip the rest.
 *
 * <p>A top-level column is needed when the {@link ColumnsFilter} accepts it, when it is the timestamp column, or when
 * it is an input of a spatial dimension. Spatial inputs are added here because the filter only names the spatial
 * dimension itself, not the columns it is built from.
 */
final class IcebergProjection
{
  private IcebergProjection()
  {
  }

  /**
   * Returns the top-level columns of {@code schema} that ingestion needs, in schema order, or null when it needs all
   * of them.
   */
  @Nullable
  static List<Types.NestedField> requiredColumns(final Schema schema, final InputRowSchema inputRowSchema)
  {
    final ColumnsFilter filter = inputRowSchema.getColumnsFilter();
    final Set<String> alwaysRequired = new HashSet<>();
    alwaysRequired.add(inputRowSchema.getTimestampSpec().getTimestampColumn());
    for (final DimensionSchema dimension : inputRowSchema.getDimensionsSpec().getDimensions()) {
      if (dimension instanceof NewSpatialDimensionSchema spatial && spatial.getDims() != null) {
        alwaysRequired.addAll(spatial.getDims());
      }
    }

    final List<Types.NestedField> columns = schema.columns();
    final List<Types.NestedField> required = new ArrayList<>();
    for (final Types.NestedField column : columns) {
      if (filter.apply(column.name()) || alwaysRequired.contains(column.name())) {
        required.add(column);
      }
    }
    return required.size() == columns.size() ? null : required;
  }

  /**
   * Returns the schema of the columns that ingestion needs. Returns {@code tableSchema} when ingestion needs every
   * column, or when no column matches, so that such reads behave as they did before projection.
   */
  static Schema outputSchema(final Schema tableSchema, final InputRowSchema inputRowSchema)
  {
    final List<Types.NestedField> required = requiredColumns(tableSchema, inputRowSchema);
    if (required == null || required.isEmpty()) {
      return tableSchema;
    }
    return TypeUtil.select(tableSchema, fieldIds(required));
  }

  /**
   * Returns {@code outputSchema} plus any of the given equality-delete key fields that it lacks. A nested key brings
   * only its parent structs, not their other fields.
   */
  static Schema withEqualityKeys(final Schema tableSchema, final Schema outputSchema, final Set<Integer> keyFieldIds)
  {
    if (TypeUtil.getProjectedIds(outputSchema).containsAll(keyFieldIds)) {
      return outputSchema;
    }
    final Set<Integer> ids = fieldIds(outputSchema.columns());
    ids.addAll(keyFieldIds);
    return TypeUtil.select(tableSchema, ids);
  }

  private static Set<Integer> fieldIds(final List<Types.NestedField> columns)
  {
    final Set<Integer> ids = new HashSet<>();
    for (final Types.NestedField column : columns) {
      ids.add(column.fieldId());
    }
    return ids;
  }
}
