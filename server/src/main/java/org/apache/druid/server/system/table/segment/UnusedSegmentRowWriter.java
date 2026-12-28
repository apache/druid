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

package org.apache.druid.server.system.table.segment;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Splitter;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.metadata.UnusedSegmentRecord;
import org.apache.druid.server.system.table.JsonString;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Writes records of unused segments into a row group of {@link UnusedSegmentsTableDescriptor#ROW_SIGNATURE}.
 *
 * <p>Deserializing a whole payload into a {@link org.apache.druid.timeline.DataSegment} is costly,
 * so this reads the payload as a stream, and only up to the last property that the query needs.
 * {@code shard_spec} and {@code last_compaction_state} are the text of the payload,
 * without the defaults that Druid adds when it serializes the objects again.</p>
 */
class UnusedSegmentRowWriter
{
  private static final String PAYLOAD_PROPERTY_SHARD_SPEC = "shardSpec";
  private static final String PAYLOAD_PROPERTY_DIMENSIONS = "dimensions";
  private static final String PAYLOAD_PROPERTY_METRICS = "metrics";
  private static final String PAYLOAD_PROPERTY_PROJECTIONS = "projections";
  private static final String PAYLOAD_PROPERTY_LAST_COMPACTION_STATE = "lastCompactionState";
  private static final String PAYLOAD_PROPERTY_BINARY_VERSION = "binaryVersion";
  private static final String PAYLOAD_PROPERTY_SIZE = "size";
  private static final String PAYLOAD_PROPERTY_TOTAL_ROWS = "totalRows";

  /**
   * Columns read from the segment's payload rather than from columns of the segments table,
   * with the property of the payload that holds each.
   */
  private static final Map<String, String> PAYLOAD_PROPERTIES = Map.of(
      UnusedSegmentsTableDescriptor.COL_PARTITION_NUM.name, PAYLOAD_PROPERTY_SHARD_SPEC,
      UnusedSegmentsTableDescriptor.COL_SIZE.name, PAYLOAD_PROPERTY_SIZE,
      UnusedSegmentsTableDescriptor.COL_NUM_ROWS.name, PAYLOAD_PROPERTY_TOTAL_ROWS,
      UnusedSegmentsTableDescriptor.COL_SHARD_SPEC.name, PAYLOAD_PROPERTY_SHARD_SPEC,
      UnusedSegmentsTableDescriptor.COL_DIMENSIONS.name, PAYLOAD_PROPERTY_DIMENSIONS,
      UnusedSegmentsTableDescriptor.COL_METRICS.name, PAYLOAD_PROPERTY_METRICS,
      UnusedSegmentsTableDescriptor.COL_PROJECTIONS.name, PAYLOAD_PROPERTY_PROJECTIONS,
      UnusedSegmentsTableDescriptor.COL_LAST_COMPACTION_STATE.name, PAYLOAD_PROPERTY_LAST_COMPACTION_STATE,
      UnusedSegmentsTableDescriptor.COL_BINARY_VERSION.name, PAYLOAD_PROPERTY_BINARY_VERSION
  );

  /**
   * Shard spec of a segment whose payload has none, as in {@link org.apache.druid.timeline.DataSegment}.
   */
  private static final ShardSpec DEFAULT_SHARD_SPEC = new NumberedShardSpec(0, 1);

  private static final Splitter COMMA_SPLITTER = Splitter.on(',').omitEmptyStrings();

  private final SystemTableColumnSelection columns;
  private final ObjectMapper jsonMapper;
  private final SystemTableRowGroup rowGroup;
  private final Set<String> payloadProperties = new HashSet<>();
  private int row;

  /**
   * @param rowGroup row group to write to, which can be filled again and again
   * @param columns  columns to write; the others stay null
   */
  UnusedSegmentRowWriter(
      final SystemTableRowGroup rowGroup,
      final SystemTableColumnSelection columns,
      final ObjectMapper jsonMapper
  )
  {
    this.rowGroup = rowGroup;
    this.columns = columns;
    this.jsonMapper = jsonMapper;
    PAYLOAD_PROPERTIES.forEach((column, property) -> {
      if (columns.isRead(column)) {
        payloadProperties.add(property);
      }
    });
  }

  /**
   * Whether a column is read from the segment's payload.
   */
  static boolean isPayloadColumn(final String column)
  {
    return PAYLOAD_PROPERTIES.containsKey(column);
  }

  /**
   * Writes a record to the given row of the row group.
   */
  void write(final int row, final UnusedSegmentRecord record)
  {
    this.row = row;
    setString(UnusedSegmentsTableDescriptor.COL_SEGMENT_ID, record.id());
    setString(UnusedSegmentsTableDescriptor.COL_DATASOURCE, record.dataSource());
    setString(UnusedSegmentsTableDescriptor.COL_START, record.start());
    setString(UnusedSegmentsTableDescriptor.COL_END, record.end());
    setString(UnusedSegmentsTableDescriptor.COL_VERSION, record.version());
    setTime(UnusedSegmentsTableDescriptor.COL_CREATED_DATE, record.createdDate());
    setTime(UnusedSegmentsTableDescriptor.COL_USED_STATUS_LAST_UPDATED, record.usedStatusLastUpdated());
    setString(UnusedSegmentsTableDescriptor.COL_UPGRADED_FROM_SEGMENT_ID, record.upgradedFromSegmentId());
    if (payloadProperties.isEmpty()) {
      return;
    }
    // Values of properties that the payload leaves out, which also replace those of the row group's previous rows.
    setLong(UnusedSegmentsTableDescriptor.COL_PARTITION_NUM, DEFAULT_SHARD_SPEC.getPartitionNum());
    setLong(UnusedSegmentsTableDescriptor.COL_SIZE, 0);
    setNull(UnusedSegmentsTableDescriptor.COL_NUM_ROWS);
    setString(UnusedSegmentsTableDescriptor.COL_SHARD_SPEC, JsonString.of(DEFAULT_SHARD_SPEC, jsonMapper));
    setString(UnusedSegmentsTableDescriptor.COL_DIMENSIONS, JsonString.of(List.of(), jsonMapper));
    setString(UnusedSegmentsTableDescriptor.COL_METRICS, JsonString.of(List.of(), jsonMapper));
    setNull(UnusedSegmentsTableDescriptor.COL_PROJECTIONS);
    setNull(UnusedSegmentsTableDescriptor.COL_LAST_COMPACTION_STATE);
    setNull(UnusedSegmentsTableDescriptor.COL_BINARY_VERSION);
    try {
      setPropertiesFromPayload(record.payload());
    }
    catch (IOException e) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(e, "Could not read the payload of unused segment[%s]", record.id());
    }
  }

  private void setPropertiesFromPayload(final byte[] payload) throws IOException
  {
    try (JsonParser parser = jsonMapper.getFactory().createParser(payload)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        throw new IOException("The payload is not a JSON object");
      }
      int remaining = payloadProperties.size();
      while (remaining > 0 && parser.nextToken() == JsonToken.FIELD_NAME) {
        final String property = parser.currentName();
        final JsonToken value = parser.nextToken();
        if (!payloadProperties.contains(property)) {
          parser.skipChildren();
          continue;
        }
        remaining--;
        if (value != JsonToken.VALUE_NULL) {
          readProperty(property, parser, payload);
        }
      }
    }
  }

  private void readProperty(final String property, final JsonParser parser, final byte[] payload) throws IOException
  {
    switch (property) {
      case PAYLOAD_PROPERTY_SHARD_SPEC:
        final String shardSpec = readObjectText(parser, payload);
        setString(UnusedSegmentsTableDescriptor.COL_SHARD_SPEC, shardSpec);
        // The name of the property that holds the partition number depends on the type of the shard spec.
        if (columns.isRead(UnusedSegmentsTableDescriptor.COL_PARTITION_NUM.index)) {
          setLong(
              UnusedSegmentsTableDescriptor.COL_PARTITION_NUM,
              jsonMapper.readValue(shardSpec, ShardSpec.class).getPartitionNum()
          );
        }
        break;
      case PAYLOAD_PROPERTY_LAST_COMPACTION_STATE:
        setString(UnusedSegmentsTableDescriptor.COL_LAST_COMPACTION_STATE, readObjectText(parser, payload));
        break;
      case PAYLOAD_PROPERTY_DIMENSIONS:
        setString(UnusedSegmentsTableDescriptor.COL_DIMENSIONS, readCommaList(parser));
        break;
      case PAYLOAD_PROPERTY_METRICS:
        setString(UnusedSegmentsTableDescriptor.COL_METRICS, readCommaList(parser));
        break;
      case PAYLOAD_PROPERTY_PROJECTIONS:
        setString(UnusedSegmentsTableDescriptor.COL_PROJECTIONS, readCommaList(parser));
        break;
      case PAYLOAD_PROPERTY_SIZE:
        setLong(UnusedSegmentsTableDescriptor.COL_SIZE, parser.getLongValue());
        break;
      case PAYLOAD_PROPERTY_TOTAL_ROWS:
        setLong(UnusedSegmentsTableDescriptor.COL_NUM_ROWS, parser.getLongValue());
        break;
      case PAYLOAD_PROPERTY_BINARY_VERSION:
        // As in sys.segments, 0 is the placeholder version of segments that haven't been handed off.
        final long binaryVersion = parser.getLongValue();
        if (binaryVersion != 0) {
          setLong(UnusedSegmentsTableDescriptor.COL_BINARY_VERSION, binaryVersion);
        }
        break;
      default:
        throw DruidException.defensive("Unexpected payload property[%s]", property);
    }
  }

  /**
   * Returns the text of the JSON object that starts at the parser's current token, and moves the parser to its end.
   */
  private static String readObjectText(final JsonParser parser, final byte[] payload) throws IOException
  {
    if (parser.currentToken() != JsonToken.START_OBJECT) {
      throw new IOException(StringUtils.format("Property[%s] is not a JSON object", parser.currentName()));
    }
    final int start = (int) parser.currentTokenLocation().getByteOffset();
    parser.skipChildren();
    final int end = (int) parser.currentLocation().getByteOffset();
    return StringUtils.fromUtf8(payload, start, end - start);
  }

  /**
   * Returns the JSON array of a list that the payload holds as a comma-separated string.
   * It's serialized only if the query reads it.
   */
  private JsonString readCommaList(final JsonParser parser) throws IOException
  {
    return JsonString.of(COMMA_SPLITTER.splitToList(parser.getText()), jsonMapper);
  }

  private void setLong(final SystemTableColumn column, final long value)
  {
    if (columns.isRead(column.index)) {
      rowGroup.setLong(column.index, row, value);
    }
  }

  private void setString(final SystemTableColumn column, @Nullable final Object value)
  {
    if (columns.isRead(column.index)) {
      rowGroup.setString(column.index, row, value);
    }
  }

  private void setNull(final SystemTableColumn column)
  {
    if (columns.isRead(column.index)) {
      rowGroup.setNull(column.index, row);
    }
  }

  /**
   * Sets a column to the time of a timestamp in milliseconds, or to null if there is none or it can't be parsed.
   */
  private void setTime(final SystemTableColumn column, @Nullable final String timestamp)
  {
    if (!columns.isRead(column.index)) {
      return;
    }
    rowGroup.setNull(column.index, row);
    if (timestamp != null) {
      try {
        rowGroup.setLong(column.index, row, DateTimes.of(timestamp).getMillis());
      }
      catch (IllegalArgumentException e) {
        // Leave the column null rather than fail the query.
      }
    }
  }
}
