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

package org.apache.druid.data.input;

import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.FileEntity;
import org.apache.druid.data.input.impl.InputStatsImpl;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class BytesCountingInputEntityTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  private InputStats inputStats;

  @BeforeEach
  public void setup()
  {
    inputStats = new InputStatsImpl();
  }

  @Test
  public void testFetch() throws IOException
  {
    final int fileSize = 200;
    final File sourceFile = temporaryFolder.newFile("testWithFileEntity");
    writeBytesToFile(sourceFile, fileSize);

    final BytesCountingInputEntity inputEntity = new BytesCountingInputEntity(new FileEntity(sourceFile), inputStats);
    inputEntity.fetch(temporaryFolder.newFolder(), new byte[50]);
    Assertions.assertEquals(fileSize, inputStats.getProcessedBytes());
  }

  @Test
  public void testFetchFromPartiallyReadFile() throws IOException
  {
    final int fileSize = 200;
    final File sourceFile = temporaryFolder.newFile("testWithFileEntity2");
    writeBytesToFile(sourceFile, fileSize);

    final int bufferSize = 50;
    final byte[] intermediateBuffer = new byte[bufferSize];

    // Read the file partially
    final BytesCountingInputEntity inputEntity = new BytesCountingInputEntity(new FileEntity(sourceFile), inputStats);
    inputEntity.open().read(intermediateBuffer);
    Assertions.assertEquals(bufferSize, inputStats.getProcessedBytes());

    // Read the whole file again
    inputEntity.fetch(temporaryFolder.newFolder(), intermediateBuffer);
    Assertions.assertEquals(fileSize + bufferSize, inputStats.getProcessedBytes());
  }

  @Test
  public void testFetchFromDirectory() throws IOException
  {
    final File sourceDir = temporaryFolder.newFolder("testWithDirectory");

    final int fileSize1 = 100;
    final File sourceFile1 = new File(sourceDir, "file1");
    writeBytesToFile(sourceFile1, fileSize1);

    final int fileSize2 = 200;
    final File sourceFile2 = new File(sourceDir, "file2");
    writeBytesToFile(sourceFile2, fileSize2);

    final BytesCountingInputEntity inputEntity = new BytesCountingInputEntity(new FileEntity(sourceDir), inputStats);
    inputEntity.fetch(temporaryFolder.newFolder(), new byte[1000]);
    Assertions.assertEquals(fileSize1 + fileSize2, inputStats.getProcessedBytes());
  }

  @Test
  public void testOpen() throws IOException
  {
    final int entitySize = 100;

    final BytesCountingInputEntity inputEntity = new BytesCountingInputEntity(
        new ByteEntity(new byte[entitySize]),
        inputStats
    );
    inputEntity.open().read(new byte[200]);
    Assertions.assertEquals(entitySize, inputStats.getProcessedBytes());
  }

  @Test
  public void testOpenWithSmallBuffer() throws IOException
  {
    final int entitySize = 100;
    final int bufferSize = 50;

    final BytesCountingInputEntity inputEntity = new BytesCountingInputEntity(
        new ByteEntity(new byte[entitySize]),
        inputStats
    );
    inputEntity.open().read(new byte[bufferSize]);
    Assertions.assertEquals(bufferSize, inputStats.getProcessedBytes());
  }

  @Test
  public void testOpenSeekableCountsLengthOfEntity() throws IOException
  {
    final byte[] bytes = new byte[100];
    final SeekableInput seekableInput = new SeekableInput()
    {
      @Override
      public long length()
      {
        return bytes.length;
      }

      @Override
      public void readFully(long position, byte[] buf, int off, int len)
      {
        System.arraycopy(bytes, (int) position, buf, off, len);
      }

      @Override
      public void close()
      {
      }
    };
    final BytesCountingInputEntity inputEntity = new BytesCountingInputEntity(
        new ByteEntity(bytes)
        {
          @Override
          public SeekableInput openSeekable()
          {
            return seekableInput;
          }
        },
        inputStats
    );

    inputEntity.openSeekable().readFully(10, new byte[5], 0, 5);
    Assertions.assertEquals(bytes.length, inputStats.getProcessedBytes());
  }

  @Test
  public void testOpenSeekableUnsupported() throws IOException
  {
    final BytesCountingInputEntity inputEntity =
        new BytesCountingInputEntity(new ByteEntity(new byte[100]), inputStats);
    Assertions.assertNull(inputEntity.openSeekable());
    Assertions.assertEquals(0, inputStats.getProcessedBytes());
  }

  private void writeBytesToFile(File sourceFile, int numBytes) throws IOException
  {
    if (!sourceFile.exists()) {
      sourceFile.createNewFile();
    }

    final OutputStreamWriter outputStreamWriter = new OutputStreamWriter(
        new FileOutputStream(sourceFile),
        StandardCharsets.UTF_8
    );
    char[] chars = new char[numBytes];
    Arrays.fill(chars, ' ');
    outputStreamWriter.write(chars);
    outputStreamWriter.flush();
    outputStreamWriter.close();
  }

}
