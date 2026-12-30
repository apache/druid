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

package org.apache.druid.indexing.seekablestream;

import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.indexer.partitions.PartitionsSpec;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.query.DruidProcessingBufferConfig;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.DruidProcessingConfigTest;
import org.apache.druid.segment.IndexSpec;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.incremental.AppendableIndexBuilder;
import org.apache.druid.segment.incremental.AppendableIndexSpec;
import org.apache.druid.segment.incremental.OnheapIncrementalIndex;
import org.apache.druid.segment.indexing.TuningConfig;
import org.apache.druid.segment.realtime.appenderator.AppenderatorConfig;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.io.File;

public class SeekableStreamAppenderatorConfigTest
{
  @Test
  public void test_fromTuningConfig()
  {
    final SeekableStreamIndexTaskTuningConfig tuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.isReportParseExceptions()).thenReturn(true);
    Mockito.when(tuningConfig.getMaxPendingPersists()).thenReturn(2);
    Mockito.when(tuningConfig.isSkipBytesInMemoryOverheadCheck()).thenReturn(true);
    Mockito.when(tuningConfig.getIntermediatePersistPeriod()).thenReturn(Period.days(3));
    Mockito.when(tuningConfig.getBasePersistDirectory()).thenReturn(new File("/nonexistent/tmp"));
    Mockito.when(tuningConfig.getMaxRowsInMemory()).thenReturn(11);
    Mockito.when(tuningConfig.getMaxBytesInMemory()).thenReturn(12L);
    Mockito.when(tuningConfig.getIndexSpec())
           .thenReturn(IndexSpec.builder().withMetricCompression(CompressionStrategy.NONE).build());
    Mockito.when(tuningConfig.getIndexSpecForIntermediatePersists())
           .thenReturn(IndexSpec.builder().withMetricCompression(CompressionStrategy.NONE).build());
    Mockito.when(tuningConfig.getNumPersistThreads()).thenReturn(13);
    Mockito.when(tuningConfig.getMaxRowsPerSegment()).thenReturn(14);
    Mockito.when(tuningConfig.getMaxTotalRows()).thenReturn(15L);
    Mockito.when(tuningConfig.getMaxColumnsToMerge()).thenReturn(16);
    Mockito.when(tuningConfig.isSkipBytesInMemoryOverheadCheck()).thenReturn(true);
    Mockito.when(tuningConfig.getMaxColumnsToMerge()).thenReturn(123);

    final SeekableStreamAppenderatorConfig appenderatorConfig =
        SeekableStreamAppenderatorConfig.fromTuningConfig(tuningConfig, null, new RuntimeInfo());

    Assertions.assertEquals(tuningConfig.isReportParseExceptions(), appenderatorConfig.isReportParseExceptions());
    Assertions.assertEquals(tuningConfig.getMaxPendingPersists(), appenderatorConfig.getMaxPendingPersists());
    Assertions.assertEquals(
        tuningConfig.isSkipBytesInMemoryOverheadCheck(),
        appenderatorConfig.isSkipBytesInMemoryOverheadCheck()
    );
    Assertions.assertEquals(tuningConfig.getIntermediatePersistPeriod(), appenderatorConfig.getIntermediatePersistPeriod());
    Assertions.assertEquals(tuningConfig.getBasePersistDirectory(), appenderatorConfig.getBasePersistDirectory());
    Assertions.assertEquals(tuningConfig.getMaxRowsInMemory(), appenderatorConfig.getMaxRowsInMemory());
    Assertions.assertEquals(tuningConfig.getMaxBytesInMemory(), appenderatorConfig.getMaxBytesInMemory());
    Assertions.assertEquals(tuningConfig.getIndexSpec(), appenderatorConfig.getIndexSpec());
    Assertions.assertEquals(
        tuningConfig.getIndexSpecForIntermediatePersists(),
        appenderatorConfig.getIndexSpecForIntermediatePersists()
    );
    Assertions.assertEquals(tuningConfig.getNumPersistThreads(), appenderatorConfig.getNumPersistThreads());
    Assertions.assertEquals(tuningConfig.getMaxRowsPerSegment(), appenderatorConfig.getMaxRowsPerSegment());
    Assertions.assertEquals(tuningConfig.getMaxTotalRows(), appenderatorConfig.getMaxTotalRows());
    Assertions.assertEquals(tuningConfig.getMaxColumnsToMerge(), appenderatorConfig.getMaxColumnsToMerge());
    Assertions.assertEquals(
        tuningConfig.isSkipBytesInMemoryOverheadCheck(),
        appenderatorConfig.isSkipBytesInMemoryOverheadCheck()
    );
    Assertions.assertEquals(tuningConfig.getMaxColumnsToMerge(), appenderatorConfig.getMaxColumnsToMerge());
  }

  @ParameterizedTest
  @CsvSource({
      "0, 180000000, 30000000",
      "0, 360000000, 60000000",
      "6000000, 180000000, 6000000",
      "6000000, 360000000, 6000000",
      "-1, 180000000, 9223372036854775807"
  })
  public void testIngestionByteLimit(
      final long configuredBytes,
      final long suppliedHeap,
      final long expectedBytes
  )
  {
    final SeekableStreamIndexTaskTuningConfig tuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.getMaxBytesInMemory()).thenReturn(configuredBytes);
    Mockito.when(tuningConfig.getMaxBytesInMemoryOrDefault(Mockito.any(RuntimeInfo.class))).thenCallRealMethod();
    Mockito.when(tuningConfig.getAppendableIndexSpec()).thenReturn(new OnheapIncrementalIndex.Spec());
    final SeekableStreamAppenderatorConfig config = SeekableStreamAppenderatorConfig.fromTuningConfig(
        tuningConfig,
        null,
        new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, suppliedHeap)
    );

    Assertions.assertEquals(expectedBytes, config.getMaxBytesInMemoryOrDefault());
    Assertions.assertEquals(configuredBytes, tuningConfig.getMaxBytesInMemory());
    Assertions.assertEquals(configuredBytes, config.getMaxBytesInMemory());
  }

  @Test
  public void testDirectoryCopyKeepsRuntimeInfo()
  {
    final File directory = new File("other-persist-directory");
    final SeekableStreamIndexTaskTuningConfig tuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.getMaxBytesInMemory()).thenReturn(0L);
    Mockito.when(tuningConfig.getAppendableIndexSpec()).thenReturn(new OnheapIncrementalIndex.Spec());
    final SeekableStreamIndexTaskTuningConfig copiedTuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.withBasePersistDirectory(directory)).thenReturn(copiedTuningConfig);
    Mockito.when(copiedTuningConfig.getMaxBytesInMemory()).thenReturn(0L);
    Mockito.when(copiedTuningConfig.getMaxBytesInMemoryOrDefault(Mockito.any(RuntimeInfo.class))).thenCallRealMethod();
    Mockito.when(copiedTuningConfig.getAppendableIndexSpec()).thenReturn(new OnheapIncrementalIndex.Spec());
    Mockito.when(copiedTuningConfig.getBasePersistDirectory()).thenReturn(directory);
    final AppenderatorConfig config = SeekableStreamAppenderatorConfig.fromTuningConfig(
        tuningConfig,
        null,
        new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, 180_000_000L)
    ).withBasePersistDirectory(directory);

    Assertions.assertEquals(directory, config.getBasePersistDirectory());
    Assertions.assertEquals(30_000_000L, config.getMaxBytesInMemoryOrDefault());
    Assertions.assertEquals(0, config.getMaxBytesInMemory());
  }

  @ParameterizedTest
  @CsvSource({"2000000000, 17293", "1800000000, 15258"})
  public void testFromTuningConfigUsesSuppliedRuntimeInfo(
      final long directMemorySizeBytes,
      final int expectedMaxColumnsToMerge
  )
  {
    final SeekableStreamIndexTaskTuningConfig tuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.getMaxColumnsToMerge())
           .thenReturn(SeekableStreamIndexTaskTuningConfig.DEFAULT_MAX_COLUMNS_TO_MERGE);
    Mockito.when(tuningConfig.getMaxBytesInMemory()).thenReturn(0L);
    Mockito.when(tuningConfig.getAppendableIndexSpec()).thenReturn(new OnheapIncrementalIndex.Spec());

    final SeekableStreamAppenderatorConfig appenderatorConfig = SeekableStreamAppenderatorConfig.fromTuningConfig(
        tuningConfig,
        new MockProcessingConfig(2, 1, 100_000_000),
        new DruidProcessingConfigTest.MockRuntimeInfo(2, directMemorySizeBytes, 1_000_000_000L)
    );

    Assertions.assertEquals(expectedMaxColumnsToMerge, appenderatorConfig.getMaxColumnsToMerge());
  }

  @Test
  public void testFromTuningConfigWithoutRuntimeInfoUsesJvmDefaults()
  {
    final SeekableStreamIndexTaskTuningConfig tuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.getMaxColumnsToMerge())
           .thenReturn(SeekableStreamIndexTaskTuningConfig.DEFAULT_MAX_COLUMNS_TO_MERGE);
    Mockito.when(tuningConfig.getMaxBytesInMemory()).thenReturn(0L);
    Mockito.when(tuningConfig.getMaxBytesInMemoryOrDefault(Mockito.any(RuntimeInfo.class))).thenCallRealMethod();
    Mockito.when(tuningConfig.getAppendableIndexSpec()).thenReturn(new OnheapIncrementalIndex.Spec());
    final DruidProcessingConfig processingConfig = new MockProcessingConfig(2, 1, 100_000_000);

    final SeekableStreamAppenderatorConfig appenderatorConfig = SeekableStreamAppenderatorConfig.fromTuningConfig(
        tuningConfig,
        processingConfig,
        null
    );

    Assertions.assertEquals(
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new RuntimeInfo(),
            processingConfig,
            tuningConfig
        ),
        appenderatorConfig.getMaxColumnsToMerge()
    );
    Assertions.assertEquals(
        Runtime.getRuntime().maxMemory() / 6,
        appenderatorConfig.getMaxBytesInMemoryOrDefault()
    );
  }

  @ParameterizedTest
  @CsvSource({
      "0, 180000000, 10000",
      "-1, 180000000, 10000",
      "0, 360000000, 17293",
      "-1, 360000000, 17293",
      "6000000, 180000000, 2000",
      "6000000, 360000000, 2000"
  })
  public void testFromTuningConfigUsesSuppliedHeapForAutomaticMergeSizing(
      final long maxBytesInMemory,
      final long maxHeapSizeBytes,
      final int expectedMaxColumnsToMerge
  )
  {
    final SeekableStreamIndexTaskTuningConfig tuningConfig = Mockito.mock(SeekableStreamIndexTaskTuningConfig.class);
    Mockito.when(tuningConfig.getMaxColumnsToMerge())
           .thenReturn(SeekableStreamIndexTaskTuningConfig.DEFAULT_MAX_COLUMNS_TO_MERGE);
    Mockito.when(tuningConfig.getMaxBytesInMemory()).thenReturn(maxBytesInMemory);
    Mockito.when(tuningConfig.getMaxBytesInMemoryOrDefault()).thenCallRealMethod();
    Mockito.when(tuningConfig.getMaxBytesInMemoryOrDefault(Mockito.any(RuntimeInfo.class))).thenCallRealMethod();
    Mockito.when(tuningConfig.getAppendableIndexSpec()).thenReturn(new OnheapIncrementalIndex.Spec());

    final SeekableStreamAppenderatorConfig appenderatorConfig = SeekableStreamAppenderatorConfig.fromTuningConfig(
        tuningConfig,
        new MockProcessingConfig(2, 1, 100_000_000),
        new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, maxHeapSizeBytes)
    );

    Assertions.assertEquals(expectedMaxColumnsToMerge, appenderatorConfig.getMaxColumnsToMerge());
  }

  @ParameterizedTest
  @CsvSource({"0", "-1"})
  public void testCustomIndexMemoryDefaultIsPreserved(final long maxBytesInMemory)
  {
    Assertions.assertEquals(
        2000,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, 180_000_000L),
            new MockProcessingConfig(2, 1, 100_000_000),
            new MockTuningConfig(maxBytesInMemory, 6_000_000L)
        )
    );
  }

  @Test
  public void test_calculateDefaultMaxColumnsToMerge_direct2g_xmx1g_maxBytesAuto_2proc_1merge()
  {
    Assertions.assertEquals(
        17293,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, 1_000_000_000L),
            new MockProcessingConfig(2, 1, 100_000_000),
            new MockTuningConfig(0, 500_000_000L)
        )
    );
  }

  @Test
  public void test_calculateDefaultMaxColumnsToMerge_direct2g_xmx1g_maxBytesUnlimited_2proc_1merge()
  {
    Assertions.assertEquals(
        17293,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, 1_000_000_000L),
            new MockProcessingConfig(2, 1, 100_000_000),
            new MockTuningConfig(-1, 500_000_000L)
        )
    );
  }

  @Test
  public void test_calculateDefaultMaxColumnsToMerge_direct1800m_xmx1g_maxBytesUnlimited_2proc_1merge()
  {
    Assertions.assertEquals(
        15258,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new DruidProcessingConfigTest.MockRuntimeInfo(2, 1_800_000_000L, 1_000_000_000L),
            new MockProcessingConfig(2, 1, 100_000_000),
            new MockTuningConfig(-1, 500_000_000L)
        )
    );
  }

  @Test
  public void test_calculateDefaultMaxColumnsToMerge_direct1800m_xmx1g_maxBytesUnlimited_3proc_2merge()
  {
    Assertions.assertEquals(
        13224,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new DruidProcessingConfigTest.MockRuntimeInfo(3, 1_800_000_000L, 1_000_000_000L),
            new MockProcessingConfig(3, 2, 100_000_000),
            new MockTuningConfig(-1, 500_000_000L)
        )
    );
  }

  @Test
  public void test_calculateDefaultMaxColumnsToMerge_direct2g_xmx1g_maxBytes20m_2proc_1merge()
  {
    Assertions.assertEquals(
        6666,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new DruidProcessingConfigTest.MockRuntimeInfo(2, 2_000_000_000L, 1_000_000_000L),
            new MockProcessingConfig(2, 1, 100_000_000),
            new MockTuningConfig(20_000_000L, 500_000_000L)
        )
    );
  }

  @Test
  public void test_calculateDefaultMaxColumnsToMerge_directUnsupported_xmx1g_maxBytes20m_2proc_1merge()
  {
    Assertions.assertEquals(
        1017,
        SeekableStreamAppenderatorConfig.calculateDefaultMaxColumnsToMerge(
            new RuntimeInfo()
            {
              @Override
              public long getDirectMemorySizeBytes()
              {
                throw new UnsupportedOperationException();
              }
            },
            new MockProcessingConfig(2, 1, 100_000_000),
            new MockTuningConfig(20_000_000L, 500_000_000L)
        )
    );
  }

  @Test
  public void test_equals()
  {
    EqualsVerifier.forClass(SeekableStreamAppenderatorConfig.class)
                  .usingGetClass()
                  .withIgnoredFields("runtimeInfo")
                  .verify();
  }

  private static class MockProcessingConfig extends DruidProcessingConfig
  {
    public MockProcessingConfig(final int numThreads, final int numMergeBuffers, final int bufferSize)
    {
      super(
          null,
          numThreads,
          null,
          numMergeBuffers,
          null,
          null,
          new DruidProcessingBufferConfig(HumanReadableBytes.valueOf(bufferSize), null, null, null),
          null,
          null,
          new RuntimeInfo()
      );
    }
  }

  private static class MockTuningConfig implements TuningConfig
  {
    private final long configuredMaxBytesInMemory;
    private final long defaultMaxBytesInMemory;

    public MockTuningConfig(long configuredMaxBytesInMemory, long defaultMaxBytesInMemory)
    {
      this.configuredMaxBytesInMemory = configuredMaxBytesInMemory;
      this.defaultMaxBytesInMemory = defaultMaxBytesInMemory;
    }

    @Override
    public AppendableIndexSpec getAppendableIndexSpec()
    {
      return new AppendableIndexSpec()
      {
        @Override
        public AppendableIndexBuilder builder()
        {
          throw new UnsupportedOperationException();
        }

        @Override
        public long getDefaultMaxBytesInMemory(final RuntimeInfo runtimeInfo)
        {
          return defaultMaxBytesInMemory;
        }
      };
    }

    @Override
    public int getMaxRowsInMemory()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getMaxBytesInMemory()
    {
      return configuredMaxBytesInMemory;
    }

    @Override
    public PartitionsSpec getPartitionsSpec()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public IndexSpec getIndexSpec()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public IndexSpec getIndexSpecForIntermediatePersists()
    {
      throw new UnsupportedOperationException();
    }
  }
}
