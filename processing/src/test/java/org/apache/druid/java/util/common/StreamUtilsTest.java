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

package org.apache.druid.java.util.common;

import com.google.common.io.ByteSink;
import com.google.common.io.ByteSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

public class StreamUtilsTest
{
  @Test
  public void testCopyToFileInCurrentDirectory() throws IOException
  {
    final File target = File.createTempFile("stream-utils", ".tmp", new File("."));
    try {
      final byte[] bytes = {1, 2, 3};
      final File relative = new File(target.getName());
      Assertions.assertEquals(bytes.length, StreamUtils.copyToFileAndClose(new ByteArrayInputStream(bytes), relative));
      Assertions.assertArrayEquals(bytes, Files.readAllBytes(target.toPath()));
    }
    finally {
      Files.deleteIfExists(target.toPath());
    }
  }

  @Test
  public void testInputClosedWhenParentCreationFails(@TempDir Path directory) throws IOException
  {
    final Path file = Files.createFile(directory.resolve("file"));
    try (InputStream input = Files.newInputStream(file)) {
      final File target = file.resolve("child").toFile();
      Assertions.assertThrows(IOException.class, () -> StreamUtils.copyToFileAndClose(input, target));
      Assertions.assertThrows(IOException.class, input::read);
    }
  }

  @Test
  public void testRetryExceptionOnFlush()
  {
    final byte[] bytes = new byte[1 << 10];
    Random random = new Random(47831947819L);
    random.nextBytes(bytes);
    final ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    final AtomicLong outputFlushes = new AtomicLong(0);
    Assertions.assertEquals(
        bytes.length,
        StreamUtils.retryCopy(
            new ByteSource()
            {
              @Override
              public InputStream openStream()
              {
                return new ByteArrayInputStream(bytes);
              }
            },
            new ByteSink()
            {
              @Override
              public OutputStream openStream()
              {
                byteArrayOutputStream.reset();
                return new FilterOutputStream(byteArrayOutputStream)
                {
                  @Override
                  public void flush() throws IOException
                  {
                    if (outputFlushes.getAndIncrement() > 0) {
                      out.flush();
                    } else {
                      throw new IOException("Test exception");
                    }
                  }
                };
              }
            },
            FileUtils.IS_EXCEPTION,
            10
        )
    );
    Assertions.assertEquals(4, outputFlushes.get()); // 2 closes and 2 manual flushes
    Assertions.assertArrayEquals(bytes, byteArrayOutputStream.toByteArray());
  }
}
