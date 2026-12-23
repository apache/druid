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

import com.google.common.base.Throwables;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.SeekableInput;
import org.apache.druid.java.util.common.RetryUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.storage.hdfs.HdfsDataSegmentPuller;
import org.apache.druid.storage.hdfs.HdfsFileSystemHandle;
import org.apache.druid.utils.CloseableUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;

import javax.annotation.Nullable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;

/**
 * Reads parts of a file through its Hadoop file system.
 *
 * A failed read is retried on a new stream, on the same condition as {@link HdfsInputEntity#open()}.
 * That is in addition to what the HDFS client does itself, such as trying the other replicas.
 */
class HdfsSeekableInput implements SeekableInput
{
  private final Path path;
  private final Configuration conf;
  private final int maxTries;
  private final long length;

  /**
   * Null after a failed read, until the next one opens the file again.
   */
  @Nullable
  private HdfsFileSystemHandle handle;
  @Nullable
  private FSDataInputStream stream;

  HdfsSeekableInput(Path path, Configuration conf, int maxTries) throws IOException
  {
    this.path = path;
    this.conf = conf;
    this.maxTries = maxTries;
    this.length = retry(
        () -> {
          openStream();
          return handle.get().getFileStatus(path).getLen();
        },
        // As few as InputEntity#fetch, to not wait long for a file that doesn't exist.
        InputEntity.DEFAULT_MAX_NUM_FETCH_TRIES,
        StringUtils.format("Failed to open [%s]", path)
    );
  }

  @Override
  public long length()
  {
    return length;
  }

  @Override
  public void readFully(long position, byte[] buf, int off, int len) throws IOException
  {
    if (position + len > length) {
      throw new EOFException(
          StringUtils.format("Cannot read [%,d] bytes at [%,d] of [%s], which has [%,d]", len, position, path, length)
      );
    }

    retry(
        () -> {
          openStream();
          stream.readFully(position, buf, off, len);
          return null;
        },
        maxTries,
        StringUtils.format("Failed to read [%,d] bytes at [%,d] of [%s]", len, position, path)
    );
  }

  @Override
  public void close() throws IOException
  {
    final FSDataInputStream streamToClose = stream;
    final HdfsFileSystemHandle handleToClose = handle;
    stream = null;
    handle = null;
    CloseableUtils.closeAll(streamToClose, handleToClose);
  }

  private void openStream() throws IOException
  {
    if (stream == null) {
      handle = HdfsFileSystemHandle.open(path, conf);
      stream = handle.get().open(path);
    }
  }

  /**
   * Runs the task, closing the stream after each failure so that the next try opens a new one.
   */
  private <T> T retry(RetryUtils.Task<T> task, int maxTries, String message) throws IOException
  {
    try {
      return RetryUtils.retry(
          () -> {
            try {
              return task.perform();
            }
            catch (Exception e) {
              throw CloseableUtils.closeInCatch(e, this);
            }
          },
          HdfsDataSegmentPuller.RETRY_PREDICATE,
          0,
          maxTries,
          null,
          message
      );
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      final InterruptedIOException interrupted = new InterruptedIOException(message);
      interrupted.initCause(e);
      throw interrupted;
    }
    catch (Exception e) {
      Throwables.throwIfInstanceOf(e, IOException.class);
      Throwables.throwIfUnchecked(e);
      throw new IOException(e);
    }
  }
}
