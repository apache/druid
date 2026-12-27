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

package org.apache.druid.data.input.impl;

import org.apache.commons.io.IOUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;

public class SchemaRegistryWireFormatInputEntityTest
{
  private static final String JSON = "{\"foo\":\"bar\"}";

  @Test
  public void testStripsHeader() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(withHeader(12345, JSON)));
    Assertions.assertEquals(JSON, read(entity.open()));
  }

  @Test
  public void testStripsHeaderOnEveryOpen() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(withHeader(1, JSON)));
    Assertions.assertEquals(JSON, read(entity.open()));
    Assertions.assertEquals(JSON, read(entity.open()));
  }

  @Test
  public void testSchemaIdContainingZeroBytes() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(withHeader(0, JSON)));
    Assertions.assertEquals(JSON, read(entity.open()));
  }

  @Test
  public void testPassesThroughDataWithoutHeader() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(StringUtils.toUtf8(JSON)));
    Assertions.assertEquals(JSON, read(entity.open()));
  }

  @Test
  public void testEmptyData() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(new byte[0]));
    Assertions.assertEquals("", read(entity.open()));
  }

  @Test
  public void testTruncatedHeader() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(new byte[]{0x00, 0x00, 0x01}));
    Assertions.assertEquals("", read(entity.open()));
  }

  @Test
  public void testHeaderOnly() throws IOException
  {
    final SchemaRegistryWireFormatInputEntity entity =
        new SchemaRegistryWireFormatInputEntity(new ByteEntity(withHeader(7, "")));
    Assertions.assertEquals("", read(entity.open()));
  }

  @Test
  public void testOpenRawIsUnchanged() throws IOException
  {
    final byte[] bytes = withHeader(7, JSON);
    final SchemaRegistryWireFormatInputEntity entity = new SchemaRegistryWireFormatInputEntity(new ByteEntity(bytes));
    Assertions.assertArrayEquals(bytes, IOUtils.toByteArray(entity.openRaw()));
  }

  @Test
  public void testDelegatesUri()
  {
    final URI uri = URI.create("file:///tmp/foo.json");
    final SchemaRegistryWireFormatInputEntity entity = new SchemaRegistryWireFormatInputEntity(
        new ByteEntity(new byte[0])
        {
          @Override
          public URI getUri()
          {
            return uri;
          }
        }
    );
    Assertions.assertEquals(uri, entity.getUri());
  }

  @Test
  public void testStripHeaderOnStream() throws IOException
  {
    final InputStream stream = SchemaRegistryWireFormatInputEntity.stripHeader(
        new ByteArrayInputStream(withHeader(Integer.MAX_VALUE, JSON))
    );
    Assertions.assertEquals(JSON, read(stream));
  }

  static byte[] withHeader(final int schemaId, final String payload)
  {
    final byte[] payloadBytes = StringUtils.toUtf8(payload);
    return ByteBuffer.allocate(1 + SchemaRegistryWireFormatInputEntity.SCHEMA_ID_LENGTH + payloadBytes.length)
                     .put((byte) SchemaRegistryWireFormatInputEntity.MAGIC_BYTE)
                     .putInt(schemaId)
                     .put(payloadBytes)
                     .array();
  }

  private static String read(final InputStream stream) throws IOException
  {
    try (InputStream in = stream) {
      return StringUtils.fromUtf8(IOUtils.toByteArray(in));
    }
  }
}
