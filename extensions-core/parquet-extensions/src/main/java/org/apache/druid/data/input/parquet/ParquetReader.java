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

import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputEntity.CleanableFile;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.IntermediateRowParsingReader;
import org.apache.druid.data.input.SeekableInput;
import org.apache.druid.data.input.impl.MapInputRowParser;
import org.apache.druid.data.input.parquet.simple.ParquetGroupFlattenerMaker;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ObjectFlattener;
import org.apache.druid.java.util.common.parsers.ObjectFlatteners;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.example.GroupReadSupport;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

public class ParquetReader extends IntermediateRowParsingReader<Group>
{
  private static final Logger LOG = new Logger(ParquetReader.class);

  private final Configuration conf;
  private final InputRowSchema inputRowSchema;
  private final InputEntity source;
  private final File temporaryDirectory;
  private final ObjectFlattener<Group> flattener;
  @Nullable
  private final JSONPathSpec flattenSpec;
  private final boolean pruneColumns;
  private final boolean directRead;
  // The sampler shows raw rows to users, so it keeps every column.
  private boolean sampling = false;

  ParquetReader(
      Configuration conf,
      InputRowSchema inputRowSchema,
      InputEntity source,
      File temporaryDirectory,
      @Nullable JSONPathSpec flattenSpec,
      boolean binaryAsString,
      boolean pruneColumns,
      boolean directRead
  )
  {
    this.conf = conf;
    this.inputRowSchema = inputRowSchema;
    this.source = source;
    this.temporaryDirectory = temporaryDirectory;
    this.flattenSpec = flattenSpec;
    this.pruneColumns = pruneColumns;
    this.directRead = directRead;
    this.flattener = ObjectFlatteners.create(
        flattenSpec,
        new ParquetGroupFlattenerMaker(
            binaryAsString,
            inputRowSchema.getDimensionsSpec().useSchemaDiscovery()
        )
    );
  }

  @Override
  public CloseableIterator<InputRowListPlusRawValues> sample() throws IOException
  {
    sampling = true;
    return super.sample();
  }

  @Override
  protected CloseableIterator<Group> intermediateRowIterator() throws IOException
  {
    final Closer closer = Closer.create();
    byte[] buffer = new byte[InputEntity.DEFAULT_FETCH_BUFFER_SIZE];
    final ClassLoader currentClassLoader = Thread.currentThread().getContextClassLoader();
    final org.apache.parquet.hadoop.ParquetReader<Group> reader;
    try {
      // Null if the input source doesn't support reading this entity in place.
      final SeekableInput seekableInput = directRead ? source.openSeekable() : null;
      final CleanableFile localFile;
      if (seekableInput == null) {
        if (directRead) {
          LOG.info(
              "Copying [%s] to local disk, although [directRead] is on: "
              + "its input source can't read it in place, or its name has a compression extension.",
              ProjectingGroupReadSupport.describeForLog(source.getUri())
          );
        }

        localFile = closer.register(source.fetch(temporaryDirectory, buffer));
      } else {
        localFile = null;
        closer.register(seekableInput);
      }

      Thread.currentThread().setContextClassLoader(getClass().getClassLoader());
      final GroupReadSupport readSupport;
      if (pruneColumns && !sampling) {
        // Logs the outcome itself once the file schema is known.
        readSupport = new ProjectingGroupReadSupport(
            inputRowSchema,
            flattenSpec,
            ProjectingGroupReadSupport.describeForLog(source.getUri())
        );
      } else {
        readSupport = new GroupReadSupport();
      }

      if (seekableInput != null) {
        final SeekableInputFile file = new SeekableInputFile(seekableInput, source.getUri());
        reader = closer.register(file.openReader(readSupport, conf));
        LOG.info(
            "Reading [%s] of [%,d] bytes in place, without a local copy.",
            ProjectingGroupReadSupport.describeForLog(source.getUri()),
            seekableInput.length()
        );
      } else {
        final Path path = new Path(localFile.file().toURI());
        reader = closer.register(org.apache.parquet.hadoop.ParquetReader.builder(readSupport, path)
                                                                        .withConf(conf)
                                                                        .build());
      }
    }
    catch (Exception e) {
      // We don't expect to see any exceptions thrown in the above try clause,
      // but we catch it just in case to avoid any potential resource leak.
      closer.close();
      throw new RuntimeException(e);
    }
    finally {
      Thread.currentThread().setContextClassLoader(currentClassLoader);
    }

    return new CloseableIterator<>()
    {
      Group value = null;

      @Override
      public boolean hasNext()
      {
        if (value == null) {
          try {
            value = reader.read();
          }
          catch (IOException e) {
            throw new RuntimeException(e);
          }
        }
        return value != null;
      }

      @Override
      public Group next()
      {
        if (value == null) {
          throw new NoSuchElementException();
        }
        Group currentValue = value;
        value = null;
        return currentValue;
      }

      @Override
      public void close() throws IOException
      {
        closer.close();
      }
    };
  }

  @Override
  protected InputEntity source()
  {
    return source;
  }

  @Override
  protected List<InputRow> parseInputRows(Group intermediateRow) throws ParseException
  {
    return Collections.singletonList(
        MapInputRowParser.parse(
            inputRowSchema,
            flattener.flatten(intermediateRow)
        )
    );
  }

  @Override
  protected List<Map<String, Object>> toMap(Group intermediateRow)
  {
    return Collections.singletonList(flattener.toMap(intermediateRow));
  }
}
