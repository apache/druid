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

import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputSourceFactory;
import org.apache.druid.data.input.InputSourceReader;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.NestedInputFormat;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.TypeUtil;

import javax.annotation.Nullable;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * An {@link InputSourceReader} that reads one Iceberg data file and applies any associated
 * position-delete and equality-delete files before converting records to Druid {@link InputRow}s.
 *
 * <p>The table schema is deserialized from a JSON string (captured on the coordinator at
 * planning time) — no catalog interaction is needed for schema resolution on the worker.
 *
 * <p>File I/O is handled by {@link WarehouseFileIO} for local filesystem paths.  For non-local
 * paths (S3, HDFS) a fallback is made to the catalog's own {@link FileIO} (Phase 1 limitation;
 * see {@code WarehouseFileIO} Javadoc for details).
 *
 * <p>This reader is constructed by {@link IcebergFileTaskInputSource#reader} and handles the
 * Iceberg V2 delete semantics in a straightforward way:
 * <ol>
 *   <li>Deserialize the table schema from the embedded JSON string.</li>
 *   <li>Resolve the {@link FileIO} to use for this data file's path.</li>
 *   <li>Load position delete files and build a set of row positions to skip.</li>
 *   <li>Load equality delete files and build sets of field-value maps to skip.</li>
 *   <li>Stream through the data file, reading only the columns chosen by {@link IcebergProjection} plus the
 *       equality-delete key columns, and filter out any deleted rows.</li>
 *   <li>Convert surviving {@link Record}s to {@link MapBasedInputRow} via
 *       {@link IcebergRecordConverter}.</li>
 * </ol>
 *
 * <p>Only Parquet format is supported for the initial implementation.
 */
public class IcebergNativeRecordReader implements InputSourceReader
{
  private static final Logger log = new Logger(IcebergNativeRecordReader.class);

  private static final WarehouseFileIO WAREHOUSE_FILE_IO = new WarehouseFileIO();

  private final String dataFilePath;
  private final String fileFormat;
  private final long dataFileSizeInBytes;
  private final long dataFileRecordCount;
  private final List<IcebergFileTaskInputSource.DeleteFileInfo> deleteFiles;
  private final String tableSchemaJson;
  @Nullable
  private final String nameMappingJson;
  private final String tableNamespace;
  private final String tableName;
  @Nullable
  private final IcebergCatalog icebergCatalog;
  @Nullable
  private final InputSourceFactory warehouseSource;
  private final InputRowSchema inputRowSchema;
  private final boolean binaryAsString;

  /** Catalog FileIO, loaded at most once per reader and shared by the data file and its delete files. */
  @Nullable
  private FileIO catalogFileIO;

  public IcebergNativeRecordReader(
      String dataFilePath,
      String fileFormat,
      long dataFileSizeInBytes,
      long dataFileRecordCount,
      List<IcebergFileTaskInputSource.DeleteFileInfo> deleteFiles,
      String tableSchemaJson,
      @Nullable String nameMappingJson,
      String tableNamespace,
      String tableName,
      @Nullable IcebergCatalog icebergCatalog,
      @Nullable InputSourceFactory warehouseSource,
      InputRowSchema inputRowSchema,
      @Nullable InputFormat inputFormat
  )
  {
    this.dataFilePath = dataFilePath;
    this.fileFormat = fileFormat;
    this.dataFileSizeInBytes = dataFileSizeInBytes;
    this.dataFileRecordCount = dataFileRecordCount;
    this.deleteFiles = deleteFiles;
    this.tableSchemaJson = tableSchemaJson;
    this.nameMappingJson = nameMappingJson;
    this.tableNamespace = tableNamespace;
    this.tableName = tableName;
    this.icebergCatalog = icebergCatalog;
    this.warehouseSource = warehouseSource;
    this.inputRowSchema = inputRowSchema;
    this.binaryAsString = resolveBinaryAsStringAndValidate(inputFormat);
  }

  /**
   * Reads Iceberg delete/data files directly through Iceberg's own Parquet reader rather than
   * the configured {@code inputFormat}, since delete application needs raw Iceberg-typed values
   * and per-row positions that a {@code warehouseSource}-based read wouldn't expose. That means
   * {@code inputFormat} options are only partially honored here:
   *
   * <ul>
   *   <li>A configured non-default {@code flattenSpec} (with fields, or with field discovery disabled)
   *       cannot be applied, since this reader has no generic flattening layer over Iceberg
   *       {@link Record}s — fail fast instead of silently producing different dimensions than the
   *       V1 (no-delete-files) path would.</li>
   *   <li>{@code binaryAsString} (Parquet-specific) is cheap to replicate directly in
   *       {@link IcebergRecordConverter}, so it is detected here and honored.</li>
   * </ul>
   */
  private static boolean resolveBinaryAsStringAndValidate(@Nullable InputFormat inputFormat)
  {
    if (inputFormat == null) {
      return false;
    }
    if (inputFormat instanceof NestedInputFormat) {
      JSONPathSpec flattenSpec = ((NestedInputFormat) inputFormat).getFlattenSpec();
      // Anything other than the default (field discovery on, no explicit fields) changes the flattened row shape.
      if (flattenSpec != null && (!flattenSpec.getFields().isEmpty() || !flattenSpec.isUseFieldDiscovery())) {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.UNSUPPORTED)
                            .build(
                                "Iceberg table has V2 delete files, and reading it requires the native "
                                + "delete-applying reader, which does not support a configured "
                                + "non-default 'flattenSpec' (explicit fields or useFieldDiscovery=false) on "
                                + "the inputFormat. Remove the flattenSpec customization from the inputFormat "
                                + "to ingest this table."
                            );
      }
    }
    try {
      final Method getter = inputFormat.getClass().getMethod("getBinaryAsString");
      // The declaring class may not be public (e.g. a nested class), which would fail the access check on invoke.
      getter.setAccessible(true);
      return Boolean.TRUE.equals(getter.invoke(inputFormat));
    }
    catch (NoSuchMethodException e) {
      return false;
    }
    catch (ReflectiveOperationException e) {
      throw new RE(e, "Failed to resolve binaryAsString from configured inputFormat [%s]", inputFormat);
    }
  }

  @Override
  public CloseableIterator<InputRow> read(InputStats inputStats) throws IOException
  {
    return streamRows(inputStats);
  }

  @Override
  public CloseableIterator<InputRowListPlusRawValues> sample() throws IOException
  {
    CloseableIterator<InputRow> delegate = streamRows(null);
    return new CloseableIterator<InputRowListPlusRawValues>()
    {
      @Override
      public boolean hasNext()
      {
        return delegate.hasNext();
      }

      @Override
      public InputRowListPlusRawValues next()
      {
        InputRow row = delegate.next();
        return InputRowListPlusRawValues.of(row, ((MapBasedInputRow) row).getEvent());
      }

      @Override
      public void close() throws IOException
      {
        delegate.close();
      }
    };
  }

  /**
   * Loads delete metadata upfront (delete files are small), then opens the data file and returns
   * a lazy {@link CloseableIterator} that skips deleted rows and converts surviving records
   * one at a time — no full materialization into a list.
   */
  private CloseableIterator<InputRow> streamRows(InputStats inputStats) throws IOException
  {
    Schema tableSchema = SchemaParser.fromJson(tableSchemaJson);
    FileIO io = resolveFileIO(dataFilePath);

    Set<Long> deletedPositions = new HashSet<>();
    List<EqualityDeleteSet> equalityDeleteSets = new ArrayList<>();
    final Set<Integer> equalityFieldIds = new HashSet<>();
    for (IcebergFileTaskInputSource.DeleteFileInfo deleteFile : deleteFiles) {
      FileIO deleteIO = resolveFileIO(deleteFile.getPath());
      if (deleteFile.isPositionDelete()) {
        collectPositionDeletes(deleteIO, deleteFile.getPath(), deletedPositions);
      } else if (deleteFile.isEqualityDelete()) {
        collectEqualityDeletes(deleteIO, tableSchema, deleteFile, equalityDeleteSets);
        equalityFieldIds.addAll(deleteFile.getEqualityFieldIds());
      }
    }

    if (!"PARQUET".equalsIgnoreCase(fileFormat)) {
      throw new UnsupportedOperationException(
          "IcebergNativeRecordReader currently supports PARQUET format only, got: " + fileFormat
      );
    }

    if (inputStats != null) {
      inputStats.incrementProcessedBytes(dataFileSizeInBytes);
    }

    final Schema outputSchema = IcebergProjection.outputSchema(tableSchema, inputRowSchema);
    // Equality-delete keys must be read even when ingestion doesn't use them, or deleted rows would not match.
    final Schema readSchema = IcebergProjection.withEqualityKeys(tableSchema, outputSchema, equalityFieldIds);
    final Parquet.ReadBuilder dataReadBuilder = Parquet.read(io.newInputFile(dataFilePath))
                                                       .project(readSchema)
                                                       .createReaderFunc(
                                                           fileSchema -> GenericParquetReaders.buildReader(
                                                               readSchema,
                                                               fileSchema
                                                           ));
    if (nameMappingJson != null) {
      // Data files added via migrate/snapshot/add_files have no Parquet field IDs; resolve columns by name instead of
      // by position. Delete files are always written by Iceberg with field IDs, so they don't need this.
      dataReadBuilder.withNameMapping(NameMappingParser.fromJson(nameMappingJson));
    }
    final CloseableIterable<Record> dataRecords = dataReadBuilder.build();
    final Iterator<Record> rawIter = dataRecords.iterator();

    return new CloseableIterator<InputRow>()
    {
      private long position = 0;
      private InputRow pending = null;
      private boolean exhausted = false;

      @Override
      public boolean hasNext()
      {
        if (pending != null) {
          return true;
        }
        if (exhausted) {
          return false;
        }
        advance();
        return pending != null;
      }

      @Override
      public InputRow next()
      {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        InputRow row = pending;
        pending = null;
        return row;
      }

      private void advance()
      {
        while (rawIter.hasNext()) {
          Record record = rawIter.next();
          long pos = position++;
          if (deletedPositions.contains(pos)) {
            continue;
          }
          boolean eqDeleted = false;
          for (EqualityDeleteSet eqSet : equalityDeleteSets) {
            if (eqSet.matches(record)) {
              eqDeleted = true;
              break;
            }
          }
          if (eqDeleted) {
            continue;
          }
          Map<String, Object> rowMap = IcebergRecordConverter.convertToMap(
              record,
              outputSchema,
              binaryAsString,
              inputRowSchema.getDimensionsSpec().useSchemaDiscovery()
          );
          pending = IcebergRecordConverter.toInputRow(rowMap, inputRowSchema);
          return;
        }
        exhausted = true;
      }

      @Override
      public void close() throws IOException
      {
        dataRecords.close();
      }
    };
  }

  /**
   * Returns a {@link FileIO} appropriate for the given path.
   *
   * <ul>
   *   <li>Local filesystem paths: {@link WarehouseFileIO} (Iceberg built-in local file access,
   *       no catalog interaction).</li>
   *   <li>Non-local paths (S3, HDFS): falls back to the catalog's {@link FileIO}. Requires
   *       {@code icebergCatalog} to be non-null. This is the Phase 1 fallback; full
   *       {@code WarehouseFileIO} support for non-local storage is deferred to Phase 2.</li>
   * </ul>
   */
  private FileIO resolveFileIO(String path)
  {
    try {
      // WarehouseFileIO handles local paths; throws UnsupportedOperationException for others.
      WAREHOUSE_FILE_IO.newInputFile(path);
      return WAREHOUSE_FILE_IO;
    }
    catch (UnsupportedOperationException e) {
      // Non-local path — fall back to catalog FileIO.
      if (icebergCatalog == null) {
        throw new IAE(
            "Cannot open non-local path [%s]: icebergCatalog is required as a FileIO fallback "
            + "for S3/HDFS paths in Phase 1, but no catalog was provided.",
            path
        );
      }
      log.debug(
          "Path [%s] is non-local; falling back to catalog FileIO (Phase 1 limitation).", path
      );
      return getCatalogFileIO();
    }
  }

  /**
   * Loads the table from the catalog to obtain its {@link FileIO}.
   * Called only for non-local paths as a Phase 1 fallback.
   */
  private FileIO getCatalogFileIO()
  {
    if (catalogFileIO != null) {
      return catalogFileIO;
    }
    Catalog catalog = icebergCatalog.retrieveCatalog();
    try {
      TableIdentifier id = TableIdentifier.of(Namespace.of(tableNamespace), tableName);
      catalogFileIO = catalog.loadTable(id).io();
      return catalogFileIO;
    }
    catch (Exception e) {
      throw new RE(e, "Failed to obtain catalog FileIO for path [%s]", dataFilePath);
    }
  }

  // ---- position deletes ----

  private void collectPositionDeletes(FileIO io, String deleteFilePath, Set<Long> deletedPositions)
      throws IOException
  {
    Schema posDelSchema = DeleteSchemaUtil.pathPosSchema();

    try (CloseableIterable<Record> records = Parquet.read(io.newInputFile(deleteFilePath))
                                                    .project(posDelSchema)
                                                    .createReaderFunc(
                                                        fileSchema -> GenericParquetReaders.buildReader(
                                                            posDelSchema,
                                                            fileSchema
                                                        ))
                                                    .build()) {
      for (Record posDelRecord : records) {
        String filePath = (String) posDelRecord.getField("file_path");
        if (dataFilePath.equals(filePath)) {
          deletedPositions.add((Long) posDelRecord.getField("pos"));
        }
      }
    }
    log.debug("Collected [%d] position deletes for file [%s]", deletedPositions.size(), dataFilePath);
  }

  // ---- equality deletes ----

  private void collectEqualityDeletes(
      FileIO io,
      Schema tableSchema,
      IcebergFileTaskInputSource.DeleteFileInfo deleteFile,
      List<EqualityDeleteSet> equalityDeleteSets
  ) throws IOException
  {
    final List<Integer> fieldIds = deleteFile.getEqualityFieldIds();
    if (fieldIds.isEmpty()) {
      throw DruidException.forPersona(DruidException.Persona.USER)
                          .ofCategory(DruidException.Category.UNSUPPORTED)
                          .build("Equality delete file [%s] does not declare any equality field IDs", deleteFile.getPath());
    }

    // Build each key column's path from field IDs rather than from dotted names, so that a top-level column whose name
    // contains '.' is not mistaken for a nested field.
    final Map<Integer, Integer> parents = TypeUtil.indexParents(tableSchema.asStruct());
    final List<List<String>> fieldPaths = new ArrayList<>();
    for (final Integer fieldId : fieldIds) {
      if (tableSchema.findField(fieldId) == null) {
        throw DruidException.forPersona(DruidException.Persona.USER)
                            .ofCategory(DruidException.Category.UNSUPPORTED)
                            .build(
                                "Equality delete file [%s] references field ID [%s] that is not in the table schema",
                                deleteFile.getPath(),
                                fieldId
                            );
      }
      final List<String> path = new ArrayList<>();
      Integer currentId = fieldId;
      while (currentId != null) {
        path.add(tableSchema.findField(currentId).name());
        currentId = parents.get(currentId);
      }
      // Collected leaf-to-root; reverse to root-to-leaf.
      Collections.reverse(path);
      fieldPaths.add(path);
    }

    final Schema eqSchema = TypeUtil.project(tableSchema, new HashSet<>(fieldIds));
    final Set<List<Object>> keys = new HashSet<>();

    try (CloseableIterable<Record> records = Parquet.read(io.newInputFile(deleteFile.getPath()))
                                                    .project(eqSchema)
                                                    .createReaderFunc(
                                                        fileSchema -> GenericParquetReaders.buildReader(
                                                            eqSchema,
                                                            fileSchema
                                                        ))
                                                    .build()) {
      for (Record eqRecord : records) {
        keys.add(buildKey(eqRecord, fieldPaths));
      }
    }

    equalityDeleteSets.add(new EqualityDeleteSet(fieldPaths, keys));
    log.debug(
        "Collected [%d] equality delete keys from file [%s]",
        keys.size(), deleteFile.getPath()
    );
  }

  // ---- helper ----

  private static List<Object> buildKey(Record record, List<List<String>> fieldPaths)
  {
    final List<Object> key = new ArrayList<>(fieldPaths.size());
    for (final List<String> path : fieldPaths) {
      key.add(getNestedFieldValue(record, path));
    }
    return key;
  }

  /**
   * Resolves the value at {@code path} (one field name per struct level) against a {@link Record}.
   * {@link Record#getField} only resolves names in its own immediate schema, so nested fields are walked one level
   * at a time.
   *
   * <p>Fixed-width binary values are normalized to {@link ByteBuffer} so that equality-delete
   * keys compare by content rather than array identity.
   */
  private static Object getNestedFieldValue(Record baseRecord, List<String> path)
  {
    Object current = baseRecord;
    for (int i = 0; i < path.size() - 1; i++) {
      if (current == null) {
        return null;
      }
      current = ((Record) current).getField(path.get(i));
    }
    if (current == null) {
      return null;
    }
    final Object value = ((Record) current).getField(path.get(path.size() - 1));
    return value instanceof byte[] ? ByteBuffer.wrap((byte[]) value) : value;
  }

  /**
   * Holds the equality key column paths and the set of key tuples read from one equality-delete file.
   */
  private static class EqualityDeleteSet
  {
    private final List<List<String>> fieldPaths;
    private final Set<List<Object>> keys;

    EqualityDeleteSet(List<List<String>> fieldPaths, Set<List<Object>> keys)
    {
      this.fieldPaths = fieldPaths;
      this.keys = keys;
    }

    boolean matches(Record dataRecord)
    {
      return keys.contains(buildKey(dataRecord, fieldPaths));
    }
  }
}
