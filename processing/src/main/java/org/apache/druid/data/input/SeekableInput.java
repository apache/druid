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

import java.io.Closeable;
import java.io.IOException;

/**
 * Random access to the bytes of an {@link InputEntity}, without a local copy of it.
 * For formats that need only parts of a file, such as Parquet.
 *
 * Implementations are not necessarily thread-safe.
 *
 * @see InputEntity#openSeekable()
 */
public interface SeekableInput extends Closeable
{
  /**
   * Number of bytes in the entity.
   */
  long length() throws IOException;

  /**
   * Reads {@code len} bytes starting at {@code position} into {@code buf}, or throws
   * {@link java.io.EOFException} if the entity ends first.
   *
   * Each call may be a request to remote storage, so callers should not use it for many tiny reads.
   * Implementations should retry transient failures, as callers don't.
   */
  void readFully(long position, byte[] buf, int off, int len) throws IOException;
}
