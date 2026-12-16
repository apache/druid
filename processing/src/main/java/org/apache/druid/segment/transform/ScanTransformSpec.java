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

package org.apache.druid.segment.transform;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.column.ColumnHolder;
import org.joda.time.Interval;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A {@link BaseTransformSpec} that processes input rows through an embedded {@link ScanQuery}.
 * The scan query can include unnest data sources, virtual columns, and filters.
 *
 * <p>Example JSON:
 * <pre>{@code
 * "transformSpec": {
 *   "type": "scan",
 *   "query": {
 *     "queryType": "scan",
 *     "dataSource": {
 *       "type": "unnest",
 *       "base": { "type": "table", "name": "__input__" },
 *       "virtualColumn": { "type": "expression", "name": "tag", "expression": "\"tags\"", "outputType": "STRING" }
 *     },
 *     "intervals": { "type": "intervals", "intervals": ["-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"] },
 *     "resultFormat": "list"
 *   }
 * }
 * }</pre>
 */
@JsonDeserialize(using = JsonDeserializer.None.class)
@JsonIgnoreProperties("type")
public class ScanTransformSpec implements BaseTransformSpec
{
  static final String INPUT_TABLE = "__input__";

  private final ScanQuery query;

  @JsonCreator
  public ScanTransformSpec(@JsonProperty("query") final ScanQuery query)
  {
    validateInputDataSource(query.getDataSource());
    final List<Interval> intervals = query.getIntervals();
    if (intervals.size() != 1 || !Intervals.isEternity(intervals.get(0))) {
      // The cursor does not filter rows by the scan interval, so a bounded interval would be ignored.
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "ScanTransformSpec only supports an eternity interval on the embedded query, got[%s].",
                              intervals
                          );
    }
    if (query.getColumns() != null && !query.getColumns().isEmpty()) {
      // A non-empty "columns" is a hard result projection in native scan queries (ScanQueryEngine
      // emits exactly those columns, nothing else). Honoring that here would mean dropping any raw
      // field the ingestion's dimensionsSpec/metricsSpec still needs (e.g. metric inputs), which is
      // exactly the class of bug fixed for dimension exclusions elsewhere in ScanTransformer. Reject
      // it for now rather than silently diverging from scan-query semantics or guessing which fields
      // to keep regardless of the projection.
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "ScanTransformSpec does not support a non-empty 'columns' projection[%s] on "
                              + "the embedded query; omit 'columns' (or leave it empty) so every required "
                              + "field is retained for ingestion.",
                              query.getColumns()
                          );
    }
    if (query.getResultFormat() != ScanQuery.ResultFormat.RESULT_FORMAT_LIST) {
      // The transformer writes input rows, not scan result frames, so compactedList and valueVector would be ignored.
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "ScanTransformSpec only supports resultFormat[%s], got[%s].",
                              ScanQuery.ResultFormat.RESULT_FORMAT_LIST,
                              query.getResultFormat()
                          );
    }
    if (query.getBatchSize() != ScanQuery.DEFAULT_BATCH_SIZE) {
      // batchSize bounds scan-engine frames. This path emits one input row at a time.
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "ScanTransformSpec does not support batchSize[%s]; omit it.",
                              query.getBatchSize()
                          );
    }
    rejectTimeColumnNames(query);
    this.query = query;
  }

  @JsonProperty
  public String getType()
  {
    return BaseTransformSpecDeserializer.SCAN_TYPE;
  }

  @JsonProperty
  public ScanQuery getQuery()
  {
    return query;
  }

  @Override
  public BaseTransformer toTransformer()
  {
    return toTransformer(Set.of());
  }

  @Override
  public BaseTransformer toTransformer(Set<String> dimensionExclusions)
  {
    return new ScanTransformer(query, dimensionExclusions, null);
  }

  @Override
  public BaseTransformer toTransformer(DimensionsSpec dimensionsSpec)
  {
    return new ScanTransformer(query, dimensionsSpec.getDimensionExclusions(), dimensionsSpec);
  }

  /**
   * Output rows are stamped with the input timestamp. A generated {@code __time} would disagree with that
   * and be stored under the original time.
   */
  private static void rejectTimeColumnNames(final ScanQuery query)
  {
    for (final VirtualColumn virtualColumn : query.getVirtualColumns().getVirtualColumns()) {
      rejectTimeColumnName(virtualColumn.getOutputName());
    }
    rejectTimeColumnNames(query.getDataSource());
  }

  private static void rejectTimeColumnNames(final DataSource dataSource)
  {
    if (dataSource instanceof UnnestDataSource) {
      rejectTimeColumnName(((UnnestDataSource) dataSource).getVirtualColumn().getOutputName());
    }
    for (final DataSource child : dataSource.getChildren()) {
      rejectTimeColumnNames(child);
    }
  }

  private static void rejectTimeColumnName(final String name)
  {
    if (ColumnHolder.TIME_COLUMN_NAME.equals(name)) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.INVALID_INPUT)
                          .build(
                              "ScanTransformSpec does not support a virtual column or unnest output named[%s]. "
                              + "Output rows keep the input timestamp.",
                              name
                          );
    }
  }

  /**
   * The embedded query reads the current input row. Only unnest and filtered datasources over
   * {@code __input__} are accepted; anything else fails at spec construction rather than per row.
   */
  private static void validateInputDataSource(final DataSource dataSource)
  {
    if (dataSource instanceof TableDataSource) {
      final String name = ((TableDataSource) dataSource).getName();
      if (!INPUT_TABLE.equals(name)) {
        throw invalidDataSource(dataSource);
      }
      return;
    }
    if (dataSource instanceof UnnestDataSource || dataSource instanceof FilteredDataSource) {
      for (final DataSource child : dataSource.getChildren()) {
        validateInputDataSource(child);
      }
      return;
    }
    throw invalidDataSource(dataSource);
  }

  private static DruidException invalidDataSource(final DataSource dataSource)
  {
    return DruidException.forPersona(DruidException.Persona.USER)
                         .ofCategory(DruidException.Category.INVALID_INPUT)
                         .build(
                             "ScanTransformSpec only supports unnest or filtered over table[%s], got[%s].",
                             INPUT_TABLE,
                             dataSource
                         );
  }

  @Override
  public Set<String> getRequiredColumns()
  {
    final Set<String> columns = new HashSet<>();
    collectRequiredColumns(query.getDataSource(), columns);
    for (final VirtualColumn vc : query.getVirtualColumns().getVirtualColumns()) {
      columns.addAll(vc.requiredColumns());
    }
    if (query.getFilter() != null) {
      columns.addAll(query.getFilter().getRequiredColumns());
    }
    return columns;
  }

  private static void collectRequiredColumns(final DataSource dataSource, final Set<String> columns)
  {
    if (dataSource instanceof UnnestDataSource) {
      final UnnestDataSource unnest = (UnnestDataSource) dataSource;
      columns.addAll(unnest.getVirtualColumn().requiredColumns());
      if (unnest.getUnnestFilter() != null) {
        columns.addAll(unnest.getUnnestFilter().getRequiredColumns());
      }
      collectRequiredColumns(unnest.getBase(), columns);
    } else if (dataSource instanceof FilteredDataSource) {
      final FilteredDataSource filtered = (FilteredDataSource) dataSource;
      if (filtered.getFilter() != null) {
        columns.addAll(filtered.getFilter().getRequiredColumns());
      }
      collectRequiredColumns(filtered.getBase(), columns);
    }
  }

  @Override
  public boolean equals(final Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final ScanTransformSpec that = (ScanTransformSpec) o;
    return Objects.equals(query, that.query);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(query);
  }

  @Override
  public String toString()
  {
    return "ScanTransformSpec{query=" + query + '}';
  }
}
