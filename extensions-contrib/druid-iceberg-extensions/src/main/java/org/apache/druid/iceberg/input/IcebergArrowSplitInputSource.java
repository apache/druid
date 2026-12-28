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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.InputSourceReader;
import org.apache.druid.data.input.InputSplit;
import org.apache.druid.data.input.SplitHintSpec;
import org.apache.druid.data.input.impl.SplittableInputSource;
import org.apache.druid.error.DruidException;
import org.apache.druid.utils.Streams;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;

import javax.annotation.Nullable;
import java.io.File;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;

/**
 * One split of an {@link IcebergInputSource} Arrow read: some of the file scan tasks planned for one snapshot. The
 * reader loads the table on its first read and reads only these tasks, with the schema of the planned snapshot.
 */
@JsonTypeName(IcebergArrowSplitInputSource.TYPE_KEY)
public class IcebergArrowSplitInputSource implements SplittableInputSource<List<String>>
{
  public static final String TYPE_KEY = "icebergArrowSplit";

  private final IcebergCatalog icebergCatalog;
  private final String namespace;
  private final String tableName;
  private final long snapshotId;
  private final int readSchemaId;
  private final List<String> fileScanTasks;
  private final int arrowBatchSize;

  @JsonCreator
  public IcebergArrowSplitInputSource(
      @JsonProperty("icebergCatalog") IcebergCatalog icebergCatalog,
      @JsonProperty("namespace") String namespace,
      @JsonProperty("tableName") String tableName,
      @JsonProperty("snapshotId") long snapshotId,
      @JsonProperty("readSchemaId") int readSchemaId,
      @JsonProperty("fileScanTasks") List<String> fileScanTasks,
      @JsonProperty("arrowBatchSize") int arrowBatchSize
  )
  {
    this.icebergCatalog = Preconditions.checkNotNull(icebergCatalog, "icebergCatalog cannot be null");
    this.namespace = Preconditions.checkNotNull(namespace, "namespace cannot be null");
    this.tableName = Preconditions.checkNotNull(tableName, "tableName cannot be null");
    this.snapshotId = snapshotId;
    this.readSchemaId = readSchemaId;
    this.fileScanTasks = ImmutableList.copyOf(
        Preconditions.checkNotNull(fileScanTasks, "fileScanTasks cannot be null")
    );
    this.arrowBatchSize = arrowBatchSize;
  }

  /**
   * Builds the source for a split made by {@link IcebergArrowSplits#encode}.
   */
  static IcebergArrowSplitInputSource fromSplit(
      final IcebergCatalog icebergCatalog,
      final String namespace,
      final String tableName,
      final List<String> split,
      final int arrowBatchSize
  )
  {
    if (!IcebergArrowSplits.isArrowSplit(split)) {
      throw DruidException.defensive("Expected an Arrow split of table[%s.%s]", namespace, tableName);
    }
    return new IcebergArrowSplitInputSource(
        icebergCatalog,
        namespace,
        tableName,
        IcebergArrowSplits.snapshotId(split),
        IcebergArrowSplits.readSchemaId(split),
        IcebergArrowSplits.tasks(split),
        arrowBatchSize
    );
  }

  @JsonProperty
  public IcebergCatalog getIcebergCatalog()
  {
    return icebergCatalog;
  }

  @JsonProperty
  public String getNamespace()
  {
    return namespace;
  }

  @JsonProperty
  public String getTableName()
  {
    return tableName;
  }

  @JsonProperty
  public long getSnapshotId()
  {
    return snapshotId;
  }

  @JsonProperty
  public int getReadSchemaId()
  {
    return readSchemaId;
  }

  @JsonProperty
  public List<String> getFileScanTasks()
  {
    return fileScanTasks;
  }

  @JsonProperty
  public int getArrowBatchSize()
  {
    return arrowBatchSize;
  }

  @Override
  public boolean needsFormat()
  {
    return false;
  }

  @Override
  public boolean isSplittable()
  {
    return true;
  }

  @Override
  public Stream<InputSplit<List<String>>> createSplits(
      InputFormat inputFormat,
      @Nullable SplitHintSpec splitHintSpec
  )
  {
    return Streams.sequentialStreamFrom(groupTasks(splitHintSpec))
                  .map(tasks -> new InputSplit<>(IcebergArrowSplits.encode(snapshotId, readSchemaId, tasks)));
  }

  @Override
  public int estimateNumSplits(InputFormat inputFormat, @Nullable SplitHintSpec splitHintSpec)
  {
    return Iterators.size(groupTasks(splitHintSpec));
  }

  @Override
  public InputSource withSplit(InputSplit<List<String>> split)
  {
    return fromSplit(icebergCatalog, namespace, tableName, split.get(), arrowBatchSize);
  }

  @Override
  public InputSourceReader reader(
      InputRowSchema inputRowSchema,
      @Nullable InputFormat inputFormat,
      File temporaryDirectory
  )
  {
    return new IcebergArrowInputSourceReader(
        this::plan,
        icebergCatalog.isCaseSensitive(),
        inputRowSchema,
        arrowBatchSize
    );
  }

  private IcebergArrowScanPlan plan()
  {
    final Table table = icebergCatalog.loadTable(namespace, tableName);
    final Schema readSchema = table.schemas().get(readSchemaId);
    if (readSchema == null) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                          .build(
                              "Schema[%d] of table[%s] no longer exists. Run the ingestion again.",
                              readSchemaId,
                              table.name()
                          );
    }
    return new IcebergArrowScanPlan(
        table,
        snapshotId,
        readSchema,
        IcebergArrowSplits.fromJson(table, fileScanTasks, icebergCatalog.isCaseSensitive())
    );
  }

  /**
   * Tasks are kept in the order they were planned in, biggest first.
   */
  private Iterator<List<String>> groupTasks(@Nullable SplitHintSpec splitHintSpec)
  {
    return IcebergArrowSplits.group(
        fileScanTasks,
        IcebergArrowSplits::length,
        getSplitHintSpecOrDefault(splitHintSpec)
    );
  }

  @Override
  public String toString()
  {
    return "IcebergArrowSplitInputSource{" +
           "namespace='" + namespace + '\'' +
           ", tableName='" + tableName + '\'' +
           ", snapshotId=" + snapshotId +
           ", readSchemaId=" + readSchemaId +
           ", fileScanTasks=" + fileScanTasks.size() +
           '}';
  }
}
