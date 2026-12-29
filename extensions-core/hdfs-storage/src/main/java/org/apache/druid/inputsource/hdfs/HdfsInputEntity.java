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

package org.apache.druid.inputsource.hdfs;

import com.google.common.base.Predicate;
import com.google.common.base.Suppliers;
import org.apache.druid.data.input.RetryingInputEntity;
import org.apache.druid.data.input.SeekableInput;
import org.apache.druid.storage.hdfs.HdfsDataSegmentPuller;
import org.apache.druid.storage.hdfs.HdfsFileSystemHandle;
import org.apache.druid.utils.CompressionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.function.Supplier;

public class HdfsInputEntity extends RetryingInputEntity
{
  private final Configuration conf;
  private final Path path;
  private final Supplier<URI> uri;

  HdfsInputEntity(Configuration conf, Path path)
  {
    this.conf = conf;
    this.path = path;
    this.uri = Suppliers.memoize(() -> {
      final URI uri0 = path.toUri();
      if (uri0.getScheme() == null || uri0.getAuthority() == null) {
        try (final HdfsFileSystemHandle handle = HdfsFileSystemHandle.open(path, conf)) {
          return handle.get().makeQualified(path).toUri();
        }
        catch (IOException e) {
          throw new RuntimeException(e);
        }
      } else {
        return uri0;
      }
    });
  }

  @Override
  public URI getUri()
  {
    return uri.get();
  }

  @Override
  protected InputStream readFrom(long offset) throws IOException
  {
    final HdfsFileSystemHandle handle = HdfsFileSystemHandle.open(path, conf);
    try {
      final FSDataInputStream inputStream = handle.get().open(path);
      inputStream.seek(offset);
      // Bind the stream to the handle, so that an owned (uncached) FileSystem is closed when the
      // stream is closed, since the stream outlives this method.
      return handle.bind(inputStream);
    }
    catch (IOException e) {
      handle.close();
      throw e;
    }
  }

  @Nullable
  @Override
  public SeekableInput openSeekable() throws IOException
  {
    if (CompressionUtils.Format.fromFileName(path.getName()) != null) {
      // open() decompresses these, which random access can't.
      return null;
    }

    return new HdfsSeekableInput(path, conf, getMaxRetries());
  }

  @Override
  protected String getPath()
  {
    return getUri().getPath();
  }

  @Override
  public Predicate<Throwable> getRetryCondition()
  {
    return HdfsDataSegmentPuller.RETRY_PREDICATE;
  }
}
