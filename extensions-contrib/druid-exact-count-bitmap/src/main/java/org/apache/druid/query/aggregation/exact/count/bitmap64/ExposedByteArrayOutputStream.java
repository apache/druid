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

package org.apache.druid.query.aggregation.exact.count.bitmap64;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;

/**
 * This class is used to prevent extra copying of the underlying byte array.
 */
public class ExposedByteArrayOutputStream extends ByteArrayOutputStream
{
  ExposedByteArrayOutputStream(final int size)
  {
    super(size);
  }

  ByteBuffer getBuffer()
  {
    return ByteBuffer.wrap(this.buf, 0, this.count);
  }
}
