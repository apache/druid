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

package org.apache.druid.indexing.common.task;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.indexer.partitions.DynamicPartitionsSpec;
import org.apache.druid.indexer.partitions.HashedPartitionsSpec;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexTuningConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.indexing.TuningConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.stream.Stream;

public class CompactionTuningConfigTest
{
  private final ObjectMapper mapper = new DefaultObjectMapper();

  @BeforeEach
  public void setup()
  {
    mapper.registerSubtypes(new NamedType(CompactionTask.CompactionTuningConfig.class, "compcation"));
    mapper.registerSubtypes(
        new NamedType(IndexTask.IndexTuningConfig.class, "index"),
        new NamedType(ParallelIndexTuningConfig.class, "index_parallel")
    );
  }

  @Test
  public void testSerdeDefault() throws IOException
  {
    final CompactionTask.CompactionTuningConfig tuningConfig =
        CompactionTask.CompactionTuningConfig.defaultConfig();
    final byte[] json = mapper.writeValueAsBytes(tuningConfig);
    final ParallelIndexTuningConfig fromJson =
        (CompactionTask.CompactionTuningConfig) mapper.readValue(json, TuningConfig.class);
    Assertions.assertEquals(fromJson, tuningConfig);
  }

  @ParameterizedTest
  @MethodSource("rowLimitConfigurations")
  public void testBatchTuningConversionPreservesPartitionsSpec(
      final String partitionSettings,
      @Nullable final PartitionsSpec expectedPartitionsSpec
  ) throws IOException
  {
    for (final String type : List.of("index", "index_parallel")) {
      final TuningConfig input = mapper.readValue(
          "{\"type\":\"" + type + "\",\"maxRowsInMemory\":12345" + partitionSettings + "}",
          TuningConfig.class
      );
      final CompactionTask.CompactionTuningConfig converted = CompactionTask.getTuningConfig(input);
      Assertions.assertEquals(expectedPartitionsSpec, converted.getPartitionsSpec(), type);
      Assertions.assertEquals(12345, converted.getMaxRowsInMemory());
      Assertions.assertEquals(input.getPartitionsSpec(), converted.getPartitionsSpec(), type);
    }
  }

  private static Stream<Arguments> rowLimitConfigurations()
  {
    return Stream.of(
        Arguments.of("", null),
        Arguments.of(
            ",\"maxRowsPerSegment\":100,\"maxTotalRows\":1000",
            new DynamicPartitionsSpec(100, 1000L)
        ),
        Arguments.of(
            ",\"maxRowsPerSegment\":100",
            new DynamicPartitionsSpec(100, null)
        ),
        Arguments.of(
            ",\"maxTotalRows\":1000",
            new DynamicPartitionsSpec(null, 1000L)
        ),
        Arguments.of(
            ",\"maxRowsPerSegment\":100,\"maxTotalRows\":1000,"
            + "\"partitionsSpec\":{\"type\":\"dynamic\",\"maxRowsPerSegment\":200,\"maxTotalRows\":2000}",
            new DynamicPartitionsSpec(200, 2000L)
        ),
        Arguments.of(
            ",\"forceGuaranteedRollup\":true,\"maxRowsPerSegment\":100,\"maxTotalRows\":1000,"
            + "\"partitionsSpec\":{\"type\":\"hashed\",\"numShards\":2}",
            new HashedPartitionsSpec(null, 2, null)
        )
    );
  }

  @Test
  public void testConfigWithNonZeroAwaitSegmentAvailabilityTimeoutThrowsException()
  {
    final Exception e = Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> TuningConfigBuilder.forCompactionTask()
                                 .withAwaitSegmentAvailabilityTimeoutMillis(5L)
                                 .build()
    );
    Assertions.assertEquals("awaitSegmentAvailabilityTimeoutMillis is not supported for Compcation Task", e.getMessage());
  }

  @Test
  public void testConfigWithZeroAwaitSegmentAvailabilityTimeoutMillis()
  {
    final CompactionTask.CompactionTuningConfig tuningConfig = TuningConfigBuilder
        .forCompactionTask()
        .withAwaitSegmentAvailabilityTimeoutMillis(0L)
        .build();
    Assertions.assertEquals(0L, tuningConfig.getAwaitSegmentAvailabilityTimeoutMillis());
  }

  @Test
  public void testDefaultAwaitSegmentAvailabilityTimeoutMillis()
  {
    final CompactionTask.CompactionTuningConfig tuningConfig =
        TuningConfigBuilder.forCompactionTask().build();
    Assertions.assertEquals(0L, tuningConfig.getAwaitSegmentAvailabilityTimeoutMillis());
  }

  @Test
  public void testEqualsAndHashCode()
  {
    EqualsVerifier.forClass(CompactionTask.CompactionTuningConfig.class)
                  .withPrefabValues(
                      IndexSpec.class,
                      IndexSpec.getDefault(),
                      IndexSpec.builder().withDimensionCompression(CompressionStrategy.ZSTD).build()
                  )
                  .usingGetClass()
                  .verify();
  }
}
