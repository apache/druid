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

import com.google.common.collect.ImmutableList;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.SeekableInput;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.FileEntity;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads files in place through any {@link SeekableInput}, not only from HDFS.
 */
public class ParquetDirectReadTest
{
  private static final File FILE = new File("example/wiki/wiki.parquet");
  private static final InputRowSchema SCHEMA = new InputRowSchema(
      new TimestampSpec("timestamp", "iso", null),
      new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("page", "language", "user", "unpatrolled"))),
      ColumnsFilter.all()
  );

  @TempDir
  File tempDir;

  @Test
  public void testReadsThroughSeekableInput() throws IOException
  {
    final TestEntity copied = new TestEntity(true);
    final TestEntity direct = new TestEntity(true);
    final List<String> expected = read(copied, false);

    Assertions.assertFalse(expected.isEmpty());
    Assertions.assertEquals(expected, read(direct, true));

    Assertions.assertNull(copied.seekableInput);
    Assertions.assertEquals(1, copied.fetches);
    Assertions.assertEquals(0, direct.fetches);
    Assertions.assertTrue(direct.seekableInput.closed);
    // Parquet reads the length of the footer byte by byte. Each of those must not be a request.
    Assertions.assertTrue(
        direct.seekableInput.reads.stream().filter(length -> length < 4).findAny().isEmpty(),
        () -> "Read lengths " + direct.seekableInput.reads
    );
  }

  @Test
  public void testCopiesIfInputSourceDoesNotSupportSeekableInput() throws IOException
  {
    final TestEntity entity = new TestEntity(false);
    Assertions.assertEquals(read(new TestEntity(true), false), read(entity, true));
    Assertions.assertEquals(1, entity.fetches);
  }

  private List<String> read(TestEntity entity, boolean directRead) throws IOException
  {
    final List<String> rows = new ArrayList<>();
    try (CloseableIterator<InputRow> iterator =
             new ParquetInputFormat(JSONPathSpec.DEFAULT, false, false, directRead, new Configuration())
                 .createReader(SCHEMA, entity, tempDir)
                 .read()) {
      while (iterator.hasNext()) {
        rows.add(iterator.next().toString());
      }
    }

    return rows;
  }

  private static class TestEntity extends FileEntity
  {
    private final boolean seekable;
    private int fetches = 0;
    @Nullable
    private FileSeekableInput seekableInput;

    TestEntity(boolean seekable)
    {
      super(FILE);
      this.seekable = seekable;
    }

    @Nullable
    @Override
    public SeekableInput openSeekable() throws IOException
    {
      if (seekable) {
        seekableInput = new FileSeekableInput();
      }

      return seekableInput;
    }

    @Override
    public CleanableFile fetch(File temporaryDirectory, byte[] fetchBuffer) throws IOException
    {
      fetches++;
      return super.fetch(temporaryDirectory, fetchBuffer);
    }
  }

  private static class FileSeekableInput implements SeekableInput
  {
    private final RandomAccessFile file = new RandomAccessFile(FILE, "r");
    private final List<Integer> reads = new ArrayList<>();
    private boolean closed = false;

    FileSeekableInput() throws IOException
    {
    }

    @Override
    public long length() throws IOException
    {
      return file.length();
    }

    @Override
    public void readFully(long position, byte[] buf, int off, int len) throws IOException
    {
      reads.add(len);
      file.seek(position);
      file.readFully(buf, off, len);
    }

    @Override
    public void close() throws IOException
    {
      closed = true;
      file.close();
    }
  }
}
