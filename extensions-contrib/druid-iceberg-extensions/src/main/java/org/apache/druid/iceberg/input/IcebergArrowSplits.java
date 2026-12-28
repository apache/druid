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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.druid.data.input.InputFileAttribute;
import org.apache.druid.data.input.SplitHintSpec;
import org.apache.druid.error.DruidException;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.ScanTaskParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.JsonUtil;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.ToLongFunction;

/**
 * Encodes the splits of an Arrow read as {@code ["arrow", snapshotId, readSchemaId, task, ...]}. Each task is a
 * {@link FileScanTask} in Iceberg's JSON form, without the schema and partition spec that Iceberg repeats in every
 * task. The reader of a split takes those from the table instead, by the partition spec id of the task's data file.
 */
final class IcebergArrowSplits
{
  static final String MARKER = "arrow";

  private static final int FIRST_TASK = 3;
  private static final String SCHEMA = "schema";
  private static final String SPEC = "spec";
  private static final String DATA_FILE = "data-file";
  private static final String SPEC_ID = "spec-id";
  private static final String LENGTH = "length";

  private IcebergArrowSplits()
  {
  }

  static boolean isArrowSplit(final List<String> split)
  {
    return split.size() > FIRST_TASK && MARKER.equals(split.get(0));
  }

  static List<String> encode(final long snapshotId, final int readSchemaId, final List<String> tasks)
  {
    final List<String> split = new ArrayList<>(FIRST_TASK + tasks.size());
    split.add(MARKER);
    split.add(Long.toString(snapshotId));
    split.add(Integer.toString(readSchemaId));
    split.addAll(tasks);
    return split;
  }

  static long snapshotId(final List<String> split)
  {
    return Long.parseLong(split.get(1));
  }

  static int readSchemaId(final List<String> split)
  {
    return Integer.parseInt(split.get(2));
  }

  static List<String> tasks(final List<String> split)
  {
    return split.subList(FIRST_TASK, split.size());
  }

  /**
   * Groups the items, in their given order, into splits with the hint.
   */
  static <T> Iterator<List<T>> group(final List<T> items, final ToLongFunction<T> weight, final SplitHintSpec hint)
  {
    return hint.split(items.iterator(), item -> new InputFileAttribute(weight.applyAsLong(item)));
  }

  static String toJson(final FileScanTask task)
  {
    final ObjectNode node = (ObjectNode) parse(ScanTaskParser.toJson(task));
    node.remove(SCHEMA);
    node.remove(SPEC);
    return write(node);
  }

  static List<FileScanTask> fromJson(final Table table, final List<String> tasks, final boolean caseSensitive)
  {
    final Map<Integer, JsonNode> schemas = new HashMap<>();
    final Map<Integer, JsonNode> specs = new HashMap<>();
    final List<FileScanTask> result = new ArrayList<>(tasks.size());
    for (final String task : tasks) {
      final ObjectNode node = (ObjectNode) parse(task);
      final int specId = JsonUtil.getInt(SPEC_ID, JsonUtil.get(DATA_FILE, node));
      final PartitionSpec spec = table.specs().get(specId);
      if (spec == null) {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                            .build(
                                "Partition spec[%d] of table[%s] no longer exists. Run the ingestion again.",
                                specId,
                                table.name()
                            );
      }
      node.set(SCHEMA, schemas.computeIfAbsent(specId, id -> parse(SchemaParser.toJson(spec.schema()))));
      node.set(SPEC, specs.computeIfAbsent(specId, id -> parse(PartitionSpecParser.toJson(spec))));
      result.add(ScanTaskParser.fromJson(write(node), caseSensitive));
    }
    return result;
  }

  static long length(final String task)
  {
    return JsonUtil.getLong(LENGTH, parse(task));
  }

  private static JsonNode parse(final String json)
  {
    try {
      return JsonUtil.mapper().readTree(json);
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String write(final JsonNode node)
  {
    try {
      return JsonUtil.mapper().writeValueAsString(node);
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
