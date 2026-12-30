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
import com.google.common.base.Preconditions;
import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import org.apache.druid.common.config.Configs;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.InputSourceFactory;
import org.apache.druid.data.input.InputSourceReader;
import org.apache.druid.data.input.InputSplit;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.data.input.SplitHintSpec;
import org.apache.druid.data.input.impl.SplittableInputSource;
import org.apache.druid.error.DruidException;
import org.apache.druid.iceberg.filter.IcebergFilter;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.utils.Streams;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;
import org.joda.time.DateTime;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Reads an Iceberg table. Two reader modes sit behind this single type:
 * the default resolves the snapshot to data file paths and hands them to {@code warehouseSource},
 * while {@code useArrowReader} scans the table directly through Iceberg's vectorized Arrow reader.
 *
 * <p>In the default mode, when the table contains Iceberg V2 delete files (position deletes or
 * equality deletes), this source switches to a native reader path via {@link IcebergFileTaskInputSource}
 * and {@link IcebergNativeRecordReader} that applies the deletes before producing rows. The Arrow
 * reader mode does not support delete files.
 */
public class IcebergInputSource implements SplittableInputSource<List<String>>
{
  public static final String TYPE_KEY = "iceberg";

  /** Marker placed at index 0 of a V2-encoded split list. */
  private static final String V2_MARKER = IcebergFileTaskInputSource.V2_MARKER;

  private final String tableName;
  private final String namespace;
  private final IcebergCatalog icebergCatalog;
  private final IcebergFilter icebergFilter;
  private final DateTime snapshotTime;
  private final ResidualFilterMode residualFilterMode;
  private final boolean useArrowReader;
  private final int arrowBatchSize;

  @Nullable
  private final InputSourceFactory warehouseSource;

  private final InputSourceDelegate delegate;

  @JsonCreator
  public IcebergInputSource(
      @JsonProperty("tableName") String tableName,
      @JsonProperty("namespace") String namespace,
      @JsonProperty("icebergFilter") @Nullable IcebergFilter icebergFilter,
      @JsonProperty("icebergCatalog") IcebergCatalog icebergCatalog,
      @JsonProperty("warehouseSource") @Nullable InputSourceFactory warehouseSource,
      @JsonProperty("snapshotTime") @Nullable DateTime snapshotTime,
      @JsonProperty("residualFilterMode") @Nullable ResidualFilterMode residualFilterMode,
      @JsonProperty("useArrowReader") @Nullable Boolean useArrowReader,
      @JsonProperty("arrowBatchSize") @Nullable Integer arrowBatchSize
  )
  {
    this.tableName = Preconditions.checkNotNull(tableName, "tableName cannot be null");
    this.namespace = Preconditions.checkNotNull(namespace, "namespace cannot be null");
    this.icebergCatalog = Preconditions.checkNotNull(icebergCatalog, "icebergCatalog cannot be null");
    this.icebergFilter = icebergFilter;
    this.snapshotTime = snapshotTime;
    this.residualFilterMode = Configs.valueOrDefault(residualFilterMode, ResidualFilterMode.IGNORE);
    this.useArrowReader = Boolean.TRUE.equals(useArrowReader);
    this.arrowBatchSize = arrowBatchSize != null && arrowBatchSize > 0
                          ? arrowBatchSize
                          : IcebergArrowInputSourceReader.DEFAULT_BATCH_SIZE;
    this.warehouseSource = warehouseSource;

    this.delegate = this.useArrowReader
                    ? new ArrowDelegate()
                    : new StandardDelegate(
                        Preconditions.checkNotNull(
                            warehouseSource,
                            "warehouseSource cannot be null unless useArrowReader is true"
                        )
                    );
  }

  @JsonProperty
  public String getTableName()
  {
    return tableName;
  }

  @JsonProperty
  public String getNamespace()
  {
    return namespace;
  }

  @JsonProperty
  public IcebergCatalog getIcebergCatalog()
  {
    return icebergCatalog;
  }

  @JsonProperty
  public IcebergFilter getIcebergFilter()
  {
    return icebergFilter;
  }

  @Nullable
  @JsonProperty
  public DateTime getSnapshotTime()
  {
    return snapshotTime;
  }

  @JsonProperty
  public ResidualFilterMode getResidualFilterMode()
  {
    return residualFilterMode;
  }

  @Nullable
  @JsonProperty("warehouseSource")
  public InputSourceFactory getWarehouseSource()
  {
    return warehouseSource;
  }

  @JsonProperty
  public boolean isUseArrowReader()
  {
    return useArrowReader;
  }

  @JsonProperty
  public int getArrowBatchSize()
  {
    return arrowBatchSize;
  }

  @Override
  public boolean needsFormat()
  {
    return delegate.needsFormat();
  }

  @Override
  public boolean isSplittable()
  {
    return delegate.isSplittable();
  }

  @Override
  public InputSourceReader reader(
      InputRowSchema inputRowSchema,
      @Nullable InputFormat inputFormat,
      File temporaryDirectory
  )
  {
    return delegate.reader(inputRowSchema, inputFormat, temporaryDirectory);
  }

  @Override
  public Stream<InputSplit<List<String>>> createSplits(
      InputFormat inputFormat,
      @Nullable SplitHintSpec splitHintSpec
  ) throws IOException
  {
    return delegate.createSplits(inputFormat, splitHintSpec);
  }

  @Override
  public int estimateNumSplits(InputFormat inputFormat, @Nullable SplitHintSpec splitHintSpec) throws IOException
  {
    return delegate.estimateNumSplits(inputFormat, splitHintSpec);
  }

  @Override
  public InputSource withSplit(InputSplit<List<String>> inputSplit)
  {
    return delegate.withSplit(inputSplit);
  }

  @Override
  public SplitHintSpec getSplitHintSpecOrDefault(@Nullable SplitHintSpec splitHintSpec)
  {
    return delegate.getSplitHintSpecOrDefault(splitHintSpec);
  }

  private Table retrieveTable()
  {
    return icebergCatalog.retrieveTable(namespace, tableName);
  }

  /**
   * Mode-specific behavior. The two modes differ on more than how rows are read: they disagree on whether
   * an {@link InputFormat} is needed and whether the source can be split across tasks.
   */
  private interface InputSourceDelegate
  {
    boolean needsFormat();

    boolean isSplittable();

    InputSourceReader reader(
        InputRowSchema inputRowSchema,
        @Nullable InputFormat inputFormat,
        File temporaryDirectory
    );

    Stream<InputSplit<List<String>>> createSplits(
        InputFormat inputFormat,
        @Nullable SplitHintSpec splitHintSpec
    ) throws IOException;

    int estimateNumSplits(InputFormat inputFormat, @Nullable SplitHintSpec splitHintSpec) throws IOException;

    InputSource withSplit(InputSplit<List<String>> inputSplit);

    SplitHintSpec getSplitHintSpecOrDefault(@Nullable SplitHintSpec splitHintSpec);
  }

  /**
   * Resolves the snapshot to iceberg {@link FileScanTask}s. When none of the tasks carry delete files,
   * the resulting data file paths are handed off to the warehouse input source (V1). When the snapshot
   * contains Iceberg V2 delete files (position deletes or equality deletes), reading is instead done
   * directly through a native Iceberg reader path that applies the deletes.
   */
  private class StandardDelegate implements InputSourceDelegate
  {
    private final InputSourceFactory warehouseSource;

    private boolean isLoaded = false;
    private SplittableInputSource delegateInputSource;

    /** True when the planned tasks contain at least one delete file (Iceberg V2). */
    private boolean hasDeleteFiles = false;

    /** FileScanTask list cached during planning when delete files are present. */
    private List<FileScanTask> v2Tasks;

    /** JSON-serialized Iceberg Schema, captured at planning time, embedded in V2 splits. */
    private String tableSchemaJson;

    /** The table's default name mapping JSON (nullable), embedded in V2 splits. */
    @Nullable
    private String nameMappingJson;

    StandardDelegate(final InputSourceFactory warehouseSource)
    {
      this.warehouseSource = warehouseSource;
    }

    @Override
    public boolean needsFormat()
    {
      return true;
    }

    @Override
    public boolean isSplittable()
    {
      return true;
    }

    @Override
    public InputSourceReader reader(
        InputRowSchema inputRowSchema,
        @Nullable InputFormat inputFormat,
        File temporaryDirectory
    )
    {
      if (!isLoaded) {
        retrieveIcebergDatafiles();
      }
      if (hasDeleteFiles) {
        // V2 path: create a combined reader across all file-scan tasks. Task readers are opened lazily, one at a
        // time, so that a table with many data files does not hold a file handle per data file.
        final List<IcebergNativeRecordReader> taskReaders = v2Tasks.stream()
                                                                   .map(task -> taskToNativeReader(task, inputRowSchema, inputFormat))
                                                                   .collect(Collectors.toList());
        return new InputSourceReader()
        {
          @Override
          public CloseableIterator<InputRow> read(InputStats inputStats)
          {
            return new LazyConcatIterator<>(taskReaders, r -> r.read(inputStats));
          }

          @Override
          public CloseableIterator<InputRowListPlusRawValues> sample()
          {
            return new LazyConcatIterator<>(taskReaders, IcebergNativeRecordReader::sample);
          }
        };
      }
      return warehouseInputSource().reader(inputRowSchema, inputFormat, temporaryDirectory);
    }

    @Override
    public Stream<InputSplit<List<String>>> createSplits(
        InputFormat inputFormat,
        @Nullable SplitHintSpec splitHintSpec
    ) throws IOException
    {
      if (!isLoaded) {
        retrieveIcebergDatafiles();
      }
      if (hasDeleteFiles) {
        return v2Tasks.stream().map(this::taskToV2Split);
      }
      return warehouseInputSource().createSplits(inputFormat, splitHintSpec);
    }

    @Override
    public int estimateNumSplits(InputFormat inputFormat, @Nullable SplitHintSpec splitHintSpec)
        throws IOException
    {
      if (!isLoaded) {
        retrieveIcebergDatafiles();
      }
      if (hasDeleteFiles) {
        return v2Tasks.size();
      }
      return warehouseInputSource().estimateNumSplits(inputFormat, splitHintSpec);
    }

    /**
     * Returns an {@link InputSource} for exactly the data described by {@code inputSplit}.
     *
     * <ul>
     *   <li>V2 split (first element is {@value #V2_MARKER}): decoded into an
     *       {@link IcebergFileTaskInputSource} that uses the native Iceberg reader.</li>
     *   <li>V1 split (no marker): delegated to the warehouse {@link SplittableInputSource} as
     *       before—fully backward-compatible.</li>
     * </ul>
     */
    @Override
    public InputSource withSplit(InputSplit<List<String>> inputSplit)
    {
      List<String> parts = inputSplit.get();
      if (!parts.isEmpty() && V2_MARKER.equals(parts.get(0))) {
        return decodeV2Split(parts);
      }
      return warehouseInputSource().withSplit(inputSplit);
    }

    @Override
    public SplitHintSpec getSplitHintSpecOrDefault(@Nullable SplitHintSpec splitHintSpec)
    {
      if (delegateInputSource != null) {
        return warehouseInputSource().getSplitHintSpecOrDefault(splitHintSpec);
      }
      // V2 path or not yet loaded — use interface default
      return splitHintSpec == null ? SplittableInputSource.DEFAULT_SPLIT_HINT_SPEC : splitHintSpec;
    }

    private SplittableInputSource warehouseInputSource()
    {
      return delegateInputSource;
    }

    private void retrieveIcebergDatafiles()
    {
      IcebergCatalog.FileScanResult result = icebergCatalog.extractFileScanTasksWithSchema(
          getNamespace(),
          getTableName(),
          getIcebergFilter(),
          getSnapshotTime(),
          getResidualFilterMode()
      );

      List<FileScanTask> tasks = result.getTasks();
      boolean anyDeletes = tasks.stream().anyMatch(t -> !t.deletes().isEmpty());

      if (anyDeletes) {
        validateNativeReaderFormats(tasks);
        hasDeleteFiles = true;
        v2Tasks = tasks;
        tableSchemaJson = result.getTableSchemaJson();
        nameMappingJson = result.getNameMappingJson();
        // delegateInputSource remains null; the V2 path handles reading directly.
      } else {
        // V1 path: extract file paths and delegate to the warehouse input source.
        List<String> paths = tasks.stream()
                                  .map(t -> t.file().location())
                                  .collect(Collectors.toList());
        delegateInputSource = paths.isEmpty() ? new EmptyInputSource() : warehouseSource.create(paths);
      }
      isLoaded = true;
    }

    /**
     * The native reader only reads Parquet. Fail at planning time, naming the offending file, rather than on a worker
     * after the other delete files have been loaded. This also rejects v3 deletion vectors, which are Puffin files.
     */
    private void validateNativeReaderFormats(List<FileScanTask> tasks)
    {
      for (final FileScanTask task : tasks) {
        if (task.file().format() != FileFormat.PARQUET) {
          throw unsupportedFormat("data", task.file().location(), task.file().format());
        }
        for (final DeleteFile deleteFile : task.deletes()) {
          if (deleteFile.format() != FileFormat.PARQUET) {
            throw unsupportedFormat("delete", deleteFile.location(), deleteFile.format());
          }
        }
      }
    }

    private DruidException unsupportedFormat(String kind, String location, FileFormat format)
    {
      return DruidException.forPersona(DruidException.Persona.USER)
                           .ofCategory(DruidException.Category.UNSUPPORTED)
                           .build(
                               "Table [%s.%s] has delete files, which are only supported when all data and delete files "
                               + "are Parquet, but %s file [%s] has format [%s]",
                               namespace,
                               tableName,
                               kind,
                               location,
                               format
                           );
    }

    // ---- V2 split encoding / decoding ----

    /**
     * Encodes a {@link FileScanTask} as a V2 split.
     *
     * <pre>
     * parts[0] = "v2"
     * parts[1] = data file path
     * parts[2] = file format name ("PARQUET" | "ORC")
     * parts[3] = data file size in bytes
     * parts[4] = data file record count
     * parts[5] = table schema as JSON (from SchemaParser.toJson)
     * parts[6] = table default name mapping as JSON, or "" if the table has none
     * parts[7+] = delete file entries:
     *   position delete  → "POS:<size>:<count>:<path>"
     *   equality delete  → "EQ:<fieldIds>:<size>:<count>:<path>"
     * </pre>
     *
     * The path is always the last component so that paths containing colons (e.g. {@code s3://…})
     * are captured correctly by {@code split(":", N)} with a limit.
     */
    private InputSplit<List<String>> taskToV2Split(FileScanTask task)
    {
      return IcebergFileTaskInputSource.encodeV2Split(
          task.file().location(),
          task.file().format().name(),
          task.file().fileSizeInBytes(),
          task.file().recordCount(),
          tableSchemaJson,
          nameMappingJson,
          task.deletes()
              .stream()
              .map(IcebergFileTaskInputSource.DeleteFileInfo::fromDeleteFile)
              .collect(Collectors.toList())
      );
    }

    /**
     * Parses a V2-encoded split back into an {@link IcebergFileTaskInputSource}.
     */
    private IcebergFileTaskInputSource decodeV2Split(List<String> parts)
    {
      // parts[0] = "v2", parts[1] = dataFilePath, parts[2] = format,
      // parts[3] = dataFileSize, parts[4] = dataFileRecordCount,
      // parts[5] = tableSchemaJson, parts[6] = nameMappingJson ("" if none), parts[7+] = delete file tokens
      String dataFilePath = parts.get(1);
      String fileFormat = parts.get(2);
      long dataFileSize;
      long dataFileCount;
      String schemaJson = parts.get(5);
      String nameMapping = parts.get(6).isEmpty() ? null : parts.get(6);

      List<IcebergFileTaskInputSource.DeleteFileInfo> deleteFiles = new ArrayList<>();
      try {
        dataFileSize = Long.parseLong(parts.get(3));
        dataFileCount = Long.parseLong(parts.get(4));

        for (int i = 7; i < parts.size(); i++) {
          String token = parts.get(i);
          if (token.startsWith("POS:")) {
            // "POS:<size>:<count>:<path>"  — split on at most 4 colons (path is last)
            String[] toks = token.split(":", 4);
            long size = Long.parseLong(toks[1]);
            long count = Long.parseLong(toks[2]);
            String path = toks[3];
            deleteFiles.add(
                new IcebergFileTaskInputSource.DeleteFileInfo(
                    path,
                    "POSITION_DELETES",
                    null,
                    size,
                    count));
          } else if (token.startsWith("EQ:")) {
            // "EQ:<fieldIds>:<size>:<count>:<path>"
            String[] toks = token.split(":", 5);
            String fieldIdsStr = toks[1];
            long size = Long.parseLong(toks[2]);
            long count = Long.parseLong(toks[3]);
            String path = toks[4];
            List<Integer> fieldIds = fieldIdsStr.isEmpty()
                                     ? Collections.emptyList()
                                     : Arrays.stream(fieldIdsStr.split(","))
                                             .map(Integer::parseInt)
                                             .collect(Collectors.toList());
            deleteFiles.add(
                new IcebergFileTaskInputSource.DeleteFileInfo(
                path,
                "EQUALITY_DELETES",
                fieldIds,
                size,
                count));
          }
        }
      }
      catch (NumberFormatException e) {
        throw new RE(e, "Failed to decode V2 split with parts [%s]", parts);
      }

      return new IcebergFileTaskInputSource(
          dataFilePath,
          fileFormat,
          dataFileSize,
          dataFileCount,
          deleteFiles,
          schemaJson,
          nameMapping,
          namespace,
          tableName,
          icebergCatalog,
          warehouseSource
      );
    }

    /** Build an {@link IcebergNativeRecordReader} from a live {@link FileScanTask}. */
    private IcebergNativeRecordReader taskToNativeReader(
        FileScanTask task,
        InputRowSchema inputRowSchema,
        @Nullable InputFormat inputFormat
    )
    {
      List<IcebergFileTaskInputSource.DeleteFileInfo> deleteInfos = task.deletes().stream()
                                                                        .map(IcebergFileTaskInputSource.DeleteFileInfo::fromDeleteFile)
                                                                        .collect(Collectors.toList());
      return new IcebergNativeRecordReader(
          task.file().location(),
          task.file().format().name(),
          task.file().fileSizeInBytes(),
          task.file().recordCount(),
          deleteInfos,
          tableSchemaJson,
          nameMappingJson,
          namespace,
          tableName,
          icebergCatalog,
          warehouseSource,
          inputRowSchema,
          inputFormat
      );
    }
  }

  /**
   * Scans the table through Iceberg's vectorized Arrow reader. Parquet only. The scan is planned once, and its file
   * scan tasks are grouped into splits that {@link IcebergArrowSplitInputSource} reads, so that the table can be read
   * by many tasks. Delete files are not supported by this mode; see {@link IcebergArrowInputSourceReader}.
   */
  private class ArrowDelegate implements InputSourceDelegate
  {
    /** Planned once and reused, so that every reader and every split of this source reads the same snapshot. */
    @Nullable
    private IcebergArrowScanPlan plan;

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
    public InputSourceReader reader(
        InputRowSchema inputRowSchema,
        @Nullable InputFormat inputFormat,
        File temporaryDirectory
    )
    {
      final IcebergArrowScanPlan scanPlan = plan();
      return new IcebergArrowInputSourceReader(
          () -> scanPlan,
          icebergCatalog.isCaseSensitive(),
          inputRowSchema,
          arrowBatchSize
      );
    }

    @Override
    public Stream<InputSplit<List<String>>> createSplits(
        InputFormat inputFormat,
        @Nullable SplitHintSpec splitHintSpec
    )
    {
      final IcebergArrowScanPlan scanPlan = plan();
      if (scanPlan.getTasks().isEmpty()) {
        return Stream.empty();
      }
      final long snapshotId = scanPlan.getSnapshotId();
      final int readSchemaId = scanPlan.getReadSchema().schemaId();
      return Streams.sequentialStreamFrom(groupTasks(scanPlan, splitHintSpec))
                    .map(tasks -> Lists.transform(tasks, IcebergArrowSplits::toJson))
                    .map(tasks -> new InputSplit<>(IcebergArrowSplits.encode(snapshotId, readSchemaId, tasks)));
    }

    @Override
    public int estimateNumSplits(InputFormat inputFormat, @Nullable SplitHintSpec splitHintSpec)
    {
      return Iterators.size(groupTasks(plan(), splitHintSpec));
    }

    @Override
    public InputSource withSplit(InputSplit<List<String>> inputSplit)
    {
      return IcebergArrowSplitInputSource.fromSplit(
          icebergCatalog,
          namespace,
          tableName,
          inputSplit.get(),
          arrowBatchSize
      );
    }

    @Override
    public SplitHintSpec getSplitHintSpecOrDefault(@Nullable SplitHintSpec splitHintSpec)
    {
      return splitHintSpec == null ? SplittableInputSource.DEFAULT_SPLIT_HINT_SPEC : splitHintSpec;
    }

    private IcebergArrowScanPlan plan()
    {
      if (plan == null) {
        plan = IcebergArrowScanPlan.plan(
            retrieveTable(),
            icebergFilter,
            snapshotTime,
            icebergCatalog.isCaseSensitive(),
            residualFilterMode
        );
      }
      return plan;
    }

    /**
     * Groups the tasks biggest first, so that the groups come out even. As in Iceberg's own split planning, each task
     * weighs at least the table's open file cost, so that many small files spread over many splits.
     */
    private Iterator<List<FileScanTask>> groupTasks(
        final IcebergArrowScanPlan scanPlan,
        @Nullable final SplitHintSpec splitHintSpec
    )
    {
      final long openFileCost = PropertyUtil.propertyAsLong(
          scanPlan.getTable().properties(),
          TableProperties.SPLIT_OPEN_FILE_COST,
          TableProperties.SPLIT_OPEN_FILE_COST_DEFAULT
      );
      final ToLongFunction<FileScanTask> weight = task -> Math.max(task.length(), openFileCost);
      final List<FileScanTask> tasks = new ArrayList<>(scanPlan.getTasks());
      tasks.sort(Comparator.comparingLong(weight).reversed());
      return IcebergArrowSplits.group(tasks, weight, getSplitHintSpecOrDefault(splitHintSpec));
    }
  }

  // ---- inner empty source ----

  @FunctionalInterface
  private interface IteratorOpener<T, R>
  {
    CloseableIterator<R> open(T source) throws IOException;
  }

  /**
   * Concatenates iterators, opening each source only when the previous iterator is exhausted and closing it before
   * moving on.
   */
  private static class LazyConcatIterator<T, R> implements CloseableIterator<R>
  {
    private final Iterator<T> sources;
    private final IteratorOpener<T, R> opener;
    @Nullable
    private CloseableIterator<R> current;

    LazyConcatIterator(final List<T> sources, final IteratorOpener<T, R> opener)
    {
      this.sources = sources.iterator();
      this.opener = opener;
    }

    @Override
    public boolean hasNext()
    {
      try {
        while (current == null || !current.hasNext()) {
          if (current != null) {
            current.close();
            current = null;
          }
          if (!sources.hasNext()) {
            return false;
          }
          current = opener.open(sources.next());
        }
        return true;
      }
      catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public R next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      return current.next();
    }

    @Override
    public void close() throws IOException
    {
      if (current != null) {
        final CloseableIterator<R> toClose = current;
        current = null;
        toClose.close();
      }
    }
  }

  /**
   * This input source is used in place of a delegate input source if there are no input file paths.
   * Certain input sources cannot be instantiated with an empty input file list and so composing input sources such as IcebergInputSource
   * may use this input source as delegate in such cases.
   */
  private static class EmptyInputSource implements SplittableInputSource
  {
    @Override
    public boolean needsFormat()
    {
      return false;
    }

    @Override
    public boolean isSplittable()
    {
      return false;
    }

    @Override
    public InputSourceReader reader(
        InputRowSchema inputRowSchema,
        @Nullable InputFormat inputFormat,
        File temporaryDirectory
    )
    {
      return new InputSourceReader()
      {
        @Override
        public CloseableIterator<InputRow> read(InputStats inputStats)
        {
          return CloseableIterators.wrap(Collections.emptyIterator(), () -> {
          });
        }

        @Override
        public CloseableIterator<InputRowListPlusRawValues> sample()
        {
          return CloseableIterators.wrap(Collections.emptyIterator(), () -> {
          });
        }
      };
    }

    @Override
    public Stream<InputSplit> createSplits(
        InputFormat inputFormat,
        @Nullable SplitHintSpec splitHintSpec
    )
    {
      return Stream.empty();
    }

    @Override
    public int estimateNumSplits(InputFormat inputFormat, @Nullable SplitHintSpec splitHintSpec)
    {
      return 0;
    }

    @Override
    public InputSource withSplit(InputSplit split)
    {
      return this;
    }
  }
}
