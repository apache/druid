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

import org.apache.druid.error.DruidException;
import org.apache.druid.iceberg.filter.IcebergFilter;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.TableScanUtil;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The file scan tasks of an Arrow read, planned once so that every reader of the plan reads the same snapshot with
 * the same schema. Files larger than the table's target split size are split at row group boundaries, so that a
 * table with a few large files can still be read by many tasks.
 */
final class IcebergArrowScanPlan
{
  private final Table table;
  @Nullable
  private final Long snapshotId;
  private final Schema readSchema;
  private final List<FileScanTask> tasks;

  IcebergArrowScanPlan(
      final Table table,
      @Nullable final Long snapshotId,
      final Schema readSchema,
      final List<FileScanTask> tasks
  )
  {
    this.table = table;
    this.snapshotId = snapshotId;
    this.readSchema = readSchema;
    this.tasks = Collections.unmodifiableList(tasks);
  }

  static IcebergArrowScanPlan plan(
      final Table table,
      @Nullable final IcebergFilter icebergFilter,
      @Nullable final DateTime snapshotTime,
      final boolean caseSensitive,
      final ResidualFilterMode residualFilterMode
  )
  {
    TableScan scan = table.newScan().caseSensitive(caseSensitive);
    if (snapshotTime != null) {
      scan = scan.asOfTime(snapshotTime.getMillis());
    }
    if (icebergFilter != null) {
      scan = icebergFilter.filter(scan);
      IcebergCatalog.enforceResidualMode(scan, residualFilterMode);
      if (residualFilterMode == ResidualFilterMode.IGNORE) {
        scan = scan.ignoreResiduals();
      }
    }

    final List<FileScanTask> tasks = new ArrayList<>();
    try (CloseableIterable<FileScanTask> pieces = TableScanUtil.splitFiles(scan.planFiles(), scan.targetSplitSize())) {
      for (final FileScanTask task : pieces) {
        validate(table, task);
        tasks.add(task);
      }
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    final Snapshot snapshot = scan.snapshot();
    return new IcebergArrowScanPlan(table, snapshot == null ? null : snapshot.snapshotId(), scan.schema(), tasks);
  }

  Table getTable()
  {
    return table;
  }

  /**
   * Snapshot the plan reads, or null if the table has no snapshot yet.
   */
  @Nullable
  Long getSnapshotId()
  {
    return snapshotId;
  }

  /**
   * Schema of the snapshot being read, before projection.
   */
  Schema getReadSchema()
  {
    return readSchema;
  }

  List<FileScanTask> getTasks()
  {
    return tasks;
  }

  private static void validate(final Table table, final FileScanTask task)
  {
    final FileFormat format = task.file().format();
    if (format != FileFormat.PARQUET) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "Arrow reader supports only Parquet data files, but table[%s] has a data file in"
                              + " format[%s]. Set useArrowReader to false for this table.",
                              table.name(),
                              format
                          );
    }
    if (!task.deletes().isEmpty()) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build(
                              "Arrow reader does not support Iceberg snapshots with delete files. "
                              + "Use a delete-aware input path."
                          );
    }
  }
}
