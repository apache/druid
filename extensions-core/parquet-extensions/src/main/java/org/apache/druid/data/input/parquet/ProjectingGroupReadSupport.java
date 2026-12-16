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

import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.segment.indexing.ReaderUtils;
import org.apache.druid.segment.transform.TransformSpec;
import org.apache.parquet.hadoop.api.InitContext;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;

import javax.annotation.Nullable;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A {@link GroupReadSupport} that asks Parquet to materialize only the top-level columns an ingestion actually uses,
 * so that unused column chunks are neither decompressed nor assembled into {@link org.apache.parquet.example.data.Group}s.
 *
 * Pruning is skipped (the full file schema is read) whenever the required set cannot be determined safely:
 * schemaless / schema-discovery ingestion (exclusion-based {@link ColumnsFilter}), or a flattenSpec whose
 * expressions cannot be mapped to root fields (see {@link ReaderUtils#getColumnsRequiredForIngestion}).
 */
class ProjectingGroupReadSupport extends GroupReadSupport
{
  private static final Logger LOG = new Logger(ProjectingGroupReadSupport.class);

  private final InputRowSchema inputRowSchema;
  @Nullable
  private final JSONPathSpec flattenSpec;
  private final String fileDescription;

  ProjectingGroupReadSupport(
      InputRowSchema inputRowSchema,
      @Nullable JSONPathSpec flattenSpec,
      String fileDescription
  )
  {
    this.inputRowSchema = inputRowSchema;
    this.flattenSpec = flattenSpec;
    this.fileDescription = fileDescription;
  }

  @Override
  public ReadContext init(InitContext context)
  {
    if (context.getParquetConfiguration().get(ReadSupport.PARQUET_READ_SCHEMA) != null) {
      // A read schema set in the Parquet configuration is the user's own projection; GroupReadSupport applies it.
      LOG.info(
          "Parquet column pruning [off] for [%s]: [%s] is set in the Parquet configuration.",
          fileDescription,
          ReadSupport.PARQUET_READ_SCHEMA
      );
      return super.init(context);
    }

    final MessageType fileSchema = context.getFileSchema();
    final Set<String> fileFields = fileSchema.getFields()
                                             .stream()
                                             .map(Type::getName)
                                             .collect(Collectors.toCollection(LinkedHashSet::new));
    final Projection projection = computeProjection(fileFields, inputRowSchema, flattenSpec);

    if (projection.fullReadReason != null) {
      LOG.info(
          "Parquet column pruning [off] for [%s]: %s. Reading all [%d] columns.",
          fileDescription,
          projection.fullReadReason,
          fileFields.size()
      );
      return new ReadContext(fileSchema);
    }

    final List<Type> projected = fileSchema.getFields()
                                           .stream()
                                           .filter(field -> projection.requiredFields.contains(field.getName()))
                                           .collect(Collectors.toList());
    LOG.info(
        "Parquet column pruning [on] for [%s]: reading [%d] of [%d] columns: %s",
        fileDescription,
        projected.size(),
        fileFields.size(),
        projected.stream().map(Type::getName).collect(Collectors.toList())
    );
    return new ReadContext(new MessageType(fileSchema.getName(), projected));
  }

  /**
   * Describes an input file for the log without user info, query or fragment, which can carry credentials (for
   * example basic-auth user info or a signed query string in an http input source URI).
   */
  static String describeForLog(@Nullable URI uri)
  {
    if (uri == null) {
      return "unknown file";
    }

    if (uri.isOpaque() || uri.getScheme() == null) {
      return uri.getScheme() == null ? "unknown file" : uri.getScheme() + ":<opaque>";
    }

    try {
      return new URI(uri.getScheme(), null, uri.getHost(), uri.getPort(), uri.getPath(), null, null).toString();
    }
    catch (URISyntaxException e) {
      return uri.getScheme() + ":<unparseable>";
    }
  }

  /**
   * Determines the top-level fields of the file that ingestion needs, or why every field has to be read.
   */
  static Projection computeProjection(
      Set<String> fileFields,
      InputRowSchema inputRowSchema,
      @Nullable JSONPathSpec flattenSpec
  )
  {
    final ColumnsFilter columnsFilter = inputRowSchema.getColumnsFilter();
    final DimensionsSpec dimensionsSpec = inputRowSchema.getDimensionsSpec();
    if (dimensionsSpec.useSchemaDiscovery()) {
      return Projection.fullRead("dimensions are discovered from the data (useSchemaDiscovery)");
    }

    if (dimensionsSpec.isIncludeAllDimensions()) {
      // MapInputRowParser.findDimensions makes every field a dimension, but the columns filter lists only the
      // explicit dimensions.
      return Projection.fullRead("includeAllDimensions makes every column a dimension");
    }

    if (!(columnsFilter instanceof ColumnsFilter.InclusionBased)) {
      return Projection.fullRead("no explicit dimension list, so every column may become a dimension");
    }

    // Root fields referenced by the timestamp, the dimensions and the flattenSpec. Returns fileFields when a
    // flattenSpec expression cannot be mapped to root fields.
    final Set<String> fromSpec = ReaderUtils.getColumnsRequiredForIngestion(
        fileFields,
        inputRowSchema.getTimestampSpec(),
        inputRowSchema.getDimensionsSpec(),
        TransformSpec.NONE,
        new AggregatorFactory[0],
        flattenSpec
    );
    if (fromSpec.size() == fileFields.size()) {
      return Projection.fullRead("the flattenSpec needs every column, or the spec uses every column");
    }

    // Transform and aggregator inputs are not visible here directly, but they are part of the columns filter.
    final Set<String> required = new LinkedHashSet<>(fromSpec);
    // A spatial dimension is named after its output, but SpatialDimensionRowTransformer reads its "dims" inputs,
    // which the columns filter does not list.
    for (DimensionSchema dimension : dimensionsSpec.getDimensions()) {
      if (dimension instanceof NewSpatialDimensionSchema) {
        // "dims" is omitted when the file already holds the joined coordinate, which is read by the dimension's name.
        final List<String> spatialInputs = ((NewSpatialDimensionSchema) dimension).getDims();
        if (spatialInputs != null) {
          required.addAll(spatialInputs);
        }
      }
    }

    for (String field : fileFields) {
      if (columnsFilter.apply(field)) {
        required.add(field);
      }
    }

    required.retainAll(fileFields);
    if (required.isEmpty()) {
      return Projection.fullRead("none of the columns the spec uses exist in this file");
    }

    if (required.size() == fileFields.size()) {
      return Projection.fullRead("the spec uses every column");
    }

    return new Projection(required, null);
  }

  static class Projection
  {
    final Set<String> requiredFields;
    // Null when pruning applies; otherwise why every column is read.
    @Nullable
    final String fullReadReason;

    Projection(Set<String> requiredFields, @Nullable String fullReadReason)
    {
      this.requiredFields = requiredFields;
      this.fullReadReason = fullReadReason;
    }

    static Projection fullRead(String reason)
    {
      return new Projection(Collections.emptySet(), reason);
    }
  }
}
