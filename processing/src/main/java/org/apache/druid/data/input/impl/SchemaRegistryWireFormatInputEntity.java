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

import com.google.common.base.Predicate;
import org.apache.druid.data.input.InputEntity;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.net.URI;

/**
 * An {@link InputEntity} that strips the Confluent Schema Registry wire format header from the data of a delegate
 * entity, if present.
 *
 * The <a href="https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format">
 * wire format</a> prepends a magic byte ({@code 0x00}) and a 4-byte big-endian schema ID to the serialized payload.
 * For self-describing payloads such as JSON, the payload can be parsed directly once the header is removed.
 *
 * Data that does not begin with the magic byte is passed through unchanged. This is unambiguous for UTF-8 text, such
 * as JSON exchanged between systems (RFC 8259), since UTF-8 text never begins with a {@code 0x00} byte. It is not
 * suitable for big-endian UTF-16 or UTF-32 text without a byte order mark, which does begin with {@code 0x00}.
 */
public class SchemaRegistryWireFormatInputEntity implements InputEntity
{
  public static final int MAGIC_BYTE = 0x00;
  public static final int SCHEMA_ID_LENGTH = 4;

  private final InputEntity delegate;

  public SchemaRegistryWireFormatInputEntity(final InputEntity delegate)
  {
    this.delegate = delegate;
  }

  @Nullable
  @Override
  public URI getUri()
  {
    return delegate.getUri();
  }

  @Override
  public InputStream open() throws IOException
  {
    return stripHeader(delegate.open());
  }

  /**
   * Returns the raw bytes of the delegate unchanged. The header is part of the decompressed payload, so it is only
   * stripped by {@link #open()}.
   */
  @Override
  public InputStream openRaw() throws IOException
  {
    return delegate.openRaw();
  }

  @Override
  public Predicate<Throwable> getRetryCondition()
  {
    return delegate.getRetryCondition();
  }

  /**
   * Returns a stream positioned after the wire format header if the given stream begins with the magic byte,
   * or a stream with the same content as the given stream otherwise. If the stream ends before the full schema ID
   * has been read, the returned stream is empty.
   */
  static InputStream stripHeader(final InputStream in) throws IOException
  {
    final PushbackInputStream stream = new PushbackInputStream(in, 1);
    final int first = stream.read();
    if (first == -1) {
      return stream;
    }

    if (first != MAGIC_BYTE) {
      stream.unread(first);
      return stream;
    }

    for (int i = 0; i < SCHEMA_ID_LENGTH; i++) {
      if (stream.read() == -1) {
        break;
      }
    }
    return stream;
  }
}
