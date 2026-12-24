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

import org.apache.druid.data.input.SeekableInput;
import org.apache.druid.java.util.common.IAE;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;

/**
 * A Parquet file that is read through a {@link SeekableInput}, without a local copy.
 * The caller closes the {@link SeekableInput}, after the readers of this file.
 */
class SeekableInputFile implements InputFile
{
  private final SeekableInput input;
  @Nullable
  private final URI uri;

  SeekableInputFile(SeekableInput input, @Nullable URI uri)
  {
    this.input = input;
    this.uri = uri;
  }

  ParquetReader<Group> openReader(ReadSupport<Group> readSupport, Configuration conf) throws IOException
  {
    final ParquetReader.Builder<Group> builder = new ParquetReader.Builder<>()
    {
      @Override
      protected ReadSupport<Group> getReadSupport()
      {
        return readSupport;
      }
    };
    builder.withFile(this).withConf(conf);

    if (uri != null) {
      // For encrypted files.
      // A decryption factory set in the configuration can depend on the path, which the builder doesn't know here.
      builder.withDecryption(HadoopReadOptions.builder(conf, new Path(uri)).build().getDecryptionProperties());
    }

    return builder.build();
  }

  @Override
  public long getLength() throws IOException
  {
    return input.length();
  }

  @Override
  public SeekableInputStream newStream() throws IOException
  {
    final PositionedStream stream = new PositionedStream(input);
    return new DelegatingSeekableInputStream(stream)
    {
      @Override
      public long getPos()
      {
        return stream.position;
      }

      @Override
      public void seek(long newPosition)
      {
        if (newPosition < 0) {
          throw new IAE("Cannot seek to [%d]", newPosition);
        }

        stream.position = newPosition;
      }
    };
  }

  @Override
  public String toString()
  {
    return String.valueOf(uri);
  }

  /**
   * Reads forward from a position that can be changed.
   * Small reads go through a buffer, since each read of the {@link SeekableInput} may be a remote request
   * and Parquet reads the length of the footer byte by byte.
   */
  private static class PositionedStream extends InputStream
  {
    private static final int BUFFER_SIZE = 8 * 1024;

    private final SeekableInput input;
    private final long length;
    private final byte[] buffer = new byte[BUFFER_SIZE];
    private long bufferStart = 0;
    private int bufferLength = 0;
    private long position = 0;

    PositionedStream(SeekableInput input) throws IOException
    {
      this.input = input;
      this.length = input.length();
    }

    @Override
    public int read() throws IOException
    {
      if (position >= length) {
        return -1;
      }

      fillBuffer();
      final int value = buffer[(int) (position - bufferStart)] & 0xFF;
      position++;
      return value;
    }

    @Override
    public int read(byte[] target, int off, int len) throws IOException
    {
      if (len == 0) {
        return 0;
      }

      if (position >= length) {
        return -1;
      }

      final int toRead;
      if (len >= BUFFER_SIZE) {
        toRead = (int) Math.min(len, length - position);
        input.readFully(position, target, off, toRead);
      } else {
        fillBuffer();
        final int bufferOffset = (int) (position - bufferStart);
        toRead = Math.min(len, bufferLength - bufferOffset);
        System.arraycopy(buffer, bufferOffset, target, off, toRead);
      }

      position += toRead;
      return toRead;
    }

    /**
     * Makes the buffer hold at least the byte at the current position, which must be before the end of the input.
     */
    private void fillBuffer() throws IOException
    {
      if (position >= bufferStart && position < bufferStart + bufferLength) {
        return;
      }

      final int toRead = (int) Math.min(BUFFER_SIZE, length - position);
      // Leaves the buffer empty if the read fails.
      bufferLength = 0;
      input.readFully(position, buffer, 0, toRead);
      bufferStart = position;
      bufferLength = toRead;
    }
  }
}
