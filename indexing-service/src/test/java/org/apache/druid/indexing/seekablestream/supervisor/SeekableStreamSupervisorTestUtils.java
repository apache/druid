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

package org.apache.druid.indexing.seekablestream.supervisor;

import org.apache.druid.segment.indexing.DataSchema;
import org.easymock.EasyMock;

import javax.annotation.Nullable;

/** Shared fixtures for seekable stream supervisor and sampler tests. */
public final class SeekableStreamSupervisorTestUtils
{
  private SeekableStreamSupervisorTestUtils()
  {
  }

  /** Creates an ingestion spec, allowing null IO and tuning configurations for schema-only fixtures. */
  public static SeekableStreamSupervisorIngestionSpec createIngestionSpec(
      final DataSchema dataSchema,
      @Nullable final SeekableStreamSupervisorIOConfig ioConfig,
      @Nullable final SeekableStreamSupervisorTuningConfig tuningConfig
  )
  {
    return new SeekableStreamSupervisorIngestionSpec(dataSchema, ioConfig, tuningConfig)
    {
    };
  }

  /** Records consistent ingestion configuration getters; callers manage replay and reset. */
  static void expectSupervisorConfig(
      final SeekableStreamSupervisorSpec spec,
      final DataSchema dataSchema,
      @Nullable final SeekableStreamSupervisorIOConfig ioConfig,
      @Nullable final SeekableStreamSupervisorTuningConfig tuningConfig
  )
  {
    final SeekableStreamSupervisorIngestionSpec ingestionSpec =
        createIngestionSpec(dataSchema, ioConfig, tuningConfig);
    EasyMock.expect(spec.getSpec()).andReturn(ingestionSpec).anyTimes();
    EasyMock.expect(spec.getIoConfig()).andReturn(ioConfig).anyTimes();
    EasyMock.expect(spec.getTuningConfig()).andReturn(tuningConfig).anyTimes();
  }
}
