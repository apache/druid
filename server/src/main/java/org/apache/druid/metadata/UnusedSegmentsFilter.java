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

package org.apache.druid.metadata;

import javax.annotation.Nullable;
import java.util.Map;
import java.util.Set;

/**
 * Conditions of a {@link SqlUnusedSegmentsReader} query, on top of {@code used = false}.
 * Each condition may select more rows than the filter it was derived from, never fewer, unless {@link #limit()} is set:
 * a limit is set only when every condition selects exactly the rows its filter matches.
 *
 * @param equalities values that a column must equal one of, keyed by column.
 *                   A missing column isn't constrained.
 * @param ranges     ranges that a column must fall in, keyed by column.
 *                   A missing column isn't constrained.
 * @param limit      the most rows to read, or null to read them all
 */
public record UnusedSegmentsFilter(
    Map<Column, Set<String>> equalities,
    Map<Column, Range> ranges,
    @Nullable Integer limit
)
{
  public static final UnusedSegmentsFilter ALL = new UnusedSegmentsFilter(Map.of(), Map.of(), null);

  /**
   * Whether no row can match, because some column must equal one of no values.
   */
  public boolean matchesNothing()
  {
    return equalities.values().stream().anyMatch(Set::isEmpty);
  }

  /**
   * Columns of the segments table that a read can select.
   * Filters constrain all of them but {@link #UPGRADED_FROM_SEGMENT_ID} and {@link #PAYLOAD}.
   */
  public enum Column
  {
    ID("id", false),
    DATASOURCE("dataSource", false),
    VERSION("version", false),
    START("start", false),
    END("end", true),
    CREATED_DATE("created_date", false),
    USED_STATUS_LAST_UPDATED("used_status_last_updated", false),
    UPGRADED_FROM_SEGMENT_ID("upgraded_from_segment_id", false),
    PAYLOAD("payload", false);

    private final String columnName;
    private final boolean quoted;

    Column(final String columnName, final boolean quoted)
    {
      this.columnName = columnName;
      this.quoted = quoted;
    }

    /**
     * Returns the column's name in the segments table.
     */
    public String getColumnName()
    {
      return columnName;
    }

    /**
     * Returns the column's name as SQL, quoted if it is a reserved word.
     */
    String toSql(final String quoteString)
    {
      return quoted ? quoteString + columnName + quoteString : columnName;
    }
  }

  /**
   * A range of string values, compared by the metadata store.
   *
   * @param lower              lower bound, or null for none
   * @param lowerStrict        whether the lower bound itself is excluded
   * @param upper              upper bound, or null for none
   * @param upperStrict        whether the upper bound itself is excluded
   * @param selectNonCanonical whether values that aren't 24 characters long, and so aren't canonical UTC timestamps,
   *                           are selected whatever the bounds.
   *                           The metadata store may order such values differently from Druid,
   *                           so a column that can hold them must select them and leave them to Druid's filter.
   */
  public record Range(
      @Nullable String lower,
      boolean lowerStrict,
      @Nullable String upper,
      boolean upperStrict,
      boolean selectNonCanonical
  )
  {
  }
}
