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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.metadata.UnusedSegmentRecord;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class UnusedSegmentRowWriterTest
{
  private static final ObjectMapper JSON_MAPPER = TestHelper.makeJsonMapper();
  private static final RowSignature SIGNATURE = UnusedSegmentsTableDescriptor.ROW_SIGNATURE;
  private static final SystemTableColumnSelection ALL_COLUMNS = SystemTableColumnSelection.all(SIGNATURE);

  /**
   * The JSON columns hold the text of the payload, whatever the shard spec's type would write today.
   * The multi-byte characters before them check that the text is cut out by byte rather than by character.
   */
  @Test
  public void testPayloadColumns()
  {
    final Map<String, Object> row = toRow(
        """
        {
          "dataSource": "wiki",
          "loadSpec": {"type": "local", "path": "/é/漢字/😀", "size": 7},
          "dimensions": "página,,user",
          "metrics": "count",
          "projections": "daily",
          "shardSpec": {"type":"hashed", "partitionNum":3,"partitions":4},
          "lastCompactionState": {"indexSpec":{"bitmap":{"type":"é"}}},
          "binaryVersion": 9,
          "size": 5000000000,
          "totalRows": 10
        }
        """,
        ALL_COLUMNS
    );
    Assertions.assertEquals(3L, row.get("partition_num"));
    Assertions.assertEquals("{\"type\":\"hashed\", \"partitionNum\":3,\"partitions\":4}", row.get("shard_spec"));
    Assertions.assertEquals("{\"indexSpec\":{\"bitmap\":{\"type\":\"é\"}}}", row.get("last_compaction_state"));
    Assertions.assertEquals("[\"página\",\"user\"]", row.get("dimensions").toString());
    Assertions.assertEquals("[\"count\"]", row.get("metrics").toString());
    Assertions.assertEquals("[\"daily\"]", row.get("projections").toString());
    Assertions.assertEquals(9L, row.get("binary_version"));
    Assertions.assertEquals(5_000_000_000L, row.get("size"));
    Assertions.assertEquals(10L, row.get("num_rows"));
  }

  /**
   * The partition number comes from the shard spec even where its type names the property differently.
   */
  @Test
  public void testPartitionNumOfOverwriteShardSpec()
  {
    final Map<String, Object> row = toRow(
        """
        {"shardSpec": {"type": "numbered_overwrite", "partitionId": 32770, "startRootPartitionId": 0,
        "endRootPartitionId": 1, "minorVersion": 1, "atomicUpdateGroupSize": 1}}
        """,
        select("partition_num")
    );
    Assertions.assertEquals(32770L, row.get("partition_num"));
    Assertions.assertNull(row.get("shard_spec"));
  }

  /**
   * Properties that the payload leaves out or holds as null have the values that DataSegment gives them.
   */
  @Test
  public void testMissingAndNullProperties()
  {
    for (final String payload : new String[]{
        "{}",
        """
        {"shardSpec": null, "dimensions": null, "metrics": null, "projections": null, "lastCompactionState": null,
        "binaryVersion": null, "size": null, "totalRows": null}
        """
    }) {
      final Map<String, Object> row = toRow(payload, ALL_COLUMNS);
      Assertions.assertEquals(0L, row.get("partition_num"));
      Assertions.assertEquals(
          "{\"type\":\"numbered\",\"partitionNum\":0,\"partitions\":1}",
          row.get("shard_spec").toString()
      );
      Assertions.assertEquals("[]", row.get("dimensions").toString());
      Assertions.assertEquals("[]", row.get("metrics").toString());
      Assertions.assertNull(row.get("projections"));
      Assertions.assertNull(row.get("last_compaction_state"));
      Assertions.assertNull(row.get("binary_version"));
      Assertions.assertEquals(0L, row.get("size"));
      Assertions.assertNull(row.get("num_rows"));
    }
  }

  /**
   * A row group is filled again and again, so a row must keep no value of the record it held before.
   */
  @Test
  public void testReplacesEveryValueOfThePreviousRecord()
  {
    final UnusedSegmentRecord full = new UnusedSegmentRecord(
        "id",
        "wiki",
        "2026-01-01T00:00:00.000Z",
        "2026-01-02T00:00:00.000Z",
        "v1",
        "2026-01-10T00:00:00.000Z",
        "2026-02-01T00:00:00.000Z",
        "parent",
        StringUtils.toUtf8(
            """
            {"dimensions": "page", "metrics": "count", "projections": "daily", "lastCompactionState": {},
            "shardSpec": {"type": "numbered", "partitionNum": 3, "partitions": 4},
            "binaryVersion": 9, "size": 100, "totalRows": 10}
            """
        )
    );
    final UnusedSegmentRecord empty =
        new UnusedSegmentRecord(null, null, null, null, null, null, null, null, StringUtils.toUtf8("{}"));

    Assertions.assertFalse(write(ALL_COLUMNS, full).containsValue(null));
    Assertions.assertEquals(
        toStrings(write(ALL_COLUMNS, empty)),
        toStrings(write(ALL_COLUMNS, full, empty))
    );
  }

  private static Map<String, String> toStrings(final Map<String, Object> row)
  {
    final Map<String, String> strings = new HashMap<>();
    row.forEach((column, value) -> strings.put(column, value == null ? null : value.toString()));
    return strings;
  }

  @Test
  public void testPlaceholderBinaryVersionIsNull()
  {
    Assertions.assertNull(toRow("{\"binaryVersion\": 0}", ALL_COLUMNS).get("binary_version"));
  }

  /**
   * Reading stops at the last property the query needs, so a payload that is cut off after it can still be read.
   * A payload that is cut off before it fails the query with the ID of the segment.
   */
  @Test
  public void testReadsPayloadOnlyUpToNeededProperties()
  {
    final String payload = "{\"shardSpec\": {\"type\": \"unknown\"}, \"size\": 100, \"totalRows\"";
    final Map<String, Object> row = toRow(payload, select("size"));
    Assertions.assertEquals(100L, row.get("size"));
    Assertions.assertNull(row.get("shard_spec"));

    for (final String column : new String[]{"num_rows", "partition_num"}) {
      final DruidException e =
          Assertions.assertThrows(DruidException.class, () -> toRow(payload, select(column)));
      Assertions.assertEquals("Could not read the payload of unused segment[id]", e.getMessage());
    }
  }

  @Test
  public void testMalformedPayloads()
  {
    for (final String payload : new String[]{"", "[]", "{\"shardSpec\": \"none\"}", "{\"size\": \"x\"}"}) {
      Assertions.assertThrows(DruidException.class, () -> toRow(payload, ALL_COLUMNS), payload);
    }
  }

  /**
   * Building a row serializes nothing, since serializing is costly:
   * a list is serialized only when its value is read.
   */
  @Test
  public void testSerializesListsOnlyWhenRead() throws Exception
  {
    final ObjectMapper jsonMapper = Mockito.spy(JSON_MAPPER);
    final SystemTableRowGroup rowGroup = new SystemTableRowGroup(SIGNATURE, 1);
    new UnusedSegmentRowWriter(rowGroup, select("dimensions"), jsonMapper)
        .write(0, makeRecord("{\"dimensions\": \"page\"}", null));
    Mockito.verify(jsonMapper, Mockito.never()).writeValueAsString(Mockito.any());
    Assertions.assertEquals("[\"page\"]", rowGroup.get(SIGNATURE.indexOf("dimensions"), 0).toString());
  }

  /**
   * Times are read whatever their offset, and a time that can't be parsed is null rather than failing the query.
   */
  @Test
  public void testTimestampForms()
  {
    Assertions.assertEquals(
        DateTimes.of("2010-01-01T08:00:00").getMillis(),
        readCreatedDate("2010-01-01T00:00:00.000-08:00")
    );
    Assertions.assertEquals(DateTimes.of("2010-01-01").getMillis(), readCreatedDate("2010-01-01T00:00:00.000Z"));
    Assertions.assertNull(readCreatedDate("not a time"));
    Assertions.assertNull(readCreatedDate(null));
  }

  @Nullable
  private static Object readCreatedDate(@Nullable final String createdDate)
  {
    return write(select("created_date"), makeRecord(null, createdDate)).get("created_date");
  }

  private static Map<String, Object> toRow(final String payload, final SystemTableColumnSelection columns)
  {
    return write(columns, makeRecord(payload, null));
  }

  private static UnusedSegmentRecord makeRecord(@Nullable final String payload, @Nullable final String createdDate)
  {
    return new UnusedSegmentRecord(
        "id",
        "wiki",
        null,
        null,
        null,
        createdDate,
        null,
        null,
        payload == null ? null : StringUtils.toUtf8(payload)
    );
  }

  private static SystemTableColumnSelection select(final String column)
  {
    return SystemTableColumnSelection.of(SIGNATURE, Set.of(column), Set.of());
  }

  /**
   * Writes the records to the same row one after another, and returns the values that the row holds in the end.
   */
  private static Map<String, Object> write(
      final SystemTableColumnSelection columns,
      final UnusedSegmentRecord... records
  )
  {
    final SystemTableRowGroup rowGroup = new SystemTableRowGroup(SIGNATURE, 1);
    final UnusedSegmentRowWriter writer = new UnusedSegmentRowWriter(rowGroup, columns, JSON_MAPPER);
    for (final UnusedSegmentRecord record : records) {
      writer.write(0, record);
    }
    final Map<String, Object> map = new HashMap<>();
    for (int i = 0; i < SIGNATURE.size(); i++) {
      map.put(SIGNATURE.getColumnName(i), rowGroup.get(i, 0));
    }
    return map;
  }
}
