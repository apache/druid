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

import org.apache.druid.java.util.common.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;

import java.io.Closeable;
import java.io.IOException;
import java.net.URI;

/**
 * A Parquet file that is read through its Hadoop {@link FileSystem}, without a local copy.
 *
 * Given only a path, Parquet opens a {@link FileSystem} itself and never closes it.
 * That is fine for the instances that Hadoop caches and shares,
 * but leaks one per file when {@code fs.<scheme>.impl.disable.cache} is set.
 * This class opens the {@link FileSystem} instead, and closes it if it isn't shared.
 */
class InPlaceInputFile implements InputFile, Closeable
{
  private final Configuration conf;
  private final Path path;
  private final FileSystem fs;
  private final boolean ownsFileSystem;
  private final long length;

  InPlaceInputFile(URI uri, Configuration conf) throws IOException
  {
    this.conf = conf;
    this.path = new Path(uri);
    this.ownsFileSystem = conf.getBoolean(
        StringUtils.format("fs.%s.impl.disable.cache", uri.getScheme()),
        false
    );
    this.fs = FileSystem.get(uri, conf);
    try {
      this.length = fs.getFileStatus(path).getLen();
    }
    catch (Throwable t) {
      try {
        close();
      }
      catch (Throwable t2) {
        t.addSuppressed(t2);
      }

      throw t;
    }
  }

  /**
   * Opens a reader. Close it before closing this file.
   */
  ParquetReader<Group> openReader(ReadSupport<Group> readSupport) throws IOException
  {
    return new ParquetReader.Builder<Group>()
    {
      @Override
      protected ReadSupport<Group> getReadSupport()
      {
        return readSupport;
      }
    }.withFile(this)
     .withConf(conf)
     // For encrypted files.
     // A decryption factory set in the configuration can depend on the path, which the builder doesn't know here.
     .withDecryption(HadoopReadOptions.builder(conf, path).build().getDecryptionProperties())
     .build();
  }

  @Override
  public long getLength()
  {
    return length;
  }

  @Override
  public SeekableInputStream newStream() throws IOException
  {
    return HadoopStreams.wrap(fs.open(path));
  }

  @Override
  public void close() throws IOException
  {
    if (ownsFileSystem) {
      fs.close();
    }
  }

  @Override
  public String toString()
  {
    return path.toString();
  }
}
