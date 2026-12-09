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

package org.apache.druid.query.groupby.epinephelinae;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.druid.collections.ReferenceCountingResourceHolder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.groupby.GroupByStatsProvider;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.LongKey;
import org.apache.druid.query.groupby.epinephelinae.ConcurrentGrouperTest.TestKeySerdeFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.utils.CloseableUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.Closeable;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

public class ConcurrentGrouperSpillReaderFailureTest extends InitializedNullHandlingTest
{
  private enum FailurePoint
  {
    SECOND_DATA_READ,
    DICTIONARY_READ
  }

  @Test
  public void testSecondSpillReadFailureClosesFirstReader(@TempDir Path tempDir) throws IOException
  {
    assertReadersClosedAfterFailure(tempDir, FailurePoint.SECOND_DATA_READ);
  }

  @Test
  public void testDictionaryReadFailureClosesSortedReaders(@TempDir Path tempDir) throws IOException
  {
    assertReadersClosedAfterFailure(tempDir, FailurePoint.DICTIONARY_READ);
  }

  private static void assertReadersClosedAfterFailure(Path tempDir, FailurePoint failurePoint) throws IOException
  {
    final IOException injected = new IOException("Injected failure at " + failurePoint);
    final AtomicInteger openedDataReaders = new AtomicInteger();
    final ListeningExecutorService executor = MoreExecutors.newDirectExecutorService();

    try (TrackingJsonFactory inputs = new TrackingJsonFactory()) {
      final ObjectMapper spillMapper = new DefaultObjectMapper(inputs, null)
      {
        @Override
        public <T> MappingIterator<T> readValues(JsonParser parser, JavaType type) throws IOException
        {
          final boolean dataRead = type.hasRawClass(ReusableEntry.class);
          if ((failurePoint == FailurePoint.SECOND_DATA_READ && dataRead && openedDataReaders.get() == 1)
              || (failurePoint == FailurePoint.DICTIONARY_READ && type.hasRawClass(String.class))) {
            // Isolate the already-open readers by closing the input on which the fault is injected.
            parser.close();
            throw injected;
          }
          final MappingIterator<T> result = super.readValues(parser, type);
          if (dataRead) {
            openedDataReaders.incrementAndGet();
          }
          return result;
        }
      };
      final GroupByStatsProvider.PerQueryStats stats = new GroupByStatsProvider.PerQueryStats();
      final TestKeySerdeFactory serde = new TestKeySerdeFactory();
      try (
          LimitedTemporaryStorage storage = new LimitedTemporaryStorage(
              tempDir.resolve("spill").toFile(),
              1024 * 1024,
              100,
              stats
          );
          ReferenceCountingResourceHolder<ByteBuffer> combineBuffer =
              new ReferenceCountingResourceHolder<>(ByteBuffer.allocate(4096), () -> {});
          ConcurrentGrouper<LongKey> grouper = new ConcurrentGrouper<>(
              () -> ByteBuffer.allocate(4096),
              combineBuffer,
              serde,
              serde,
              GrouperTestUtil.newColumnSelectorFactory(),
              new AggregatorFactory[]{new CountAggregatorFactory("cnt")},
              4, // small enough to force multiple spills
              0.7f,
              1,
              storage,
              spillMapper,
              2,
              null,
              false,
              executor,
              0,
              false,
              0,
              4,
              2, // parallel combine reads the spilled dictionaries after sorting
              true,
              0L,
              stats
          )
      ) {
        grouper.init();
        for (int key = 0; key < 10; key++) {
          Assertions.assertTrue(grouper.aggregate(new LongKey(key)).isOk());
        }
        final RuntimeException failure = Assertions.assertThrows(
            RuntimeException.class,
            () -> grouper.iterator(true).close()
        );
        Assertions.assertSame(injected, Throwables.getRootCause(failure));
      }

      if (failurePoint == FailurePoint.SECOND_DATA_READ) {
        Assertions.assertEquals(1, openedDataReaders.get(), "The first spill reader must have opened");
      } else {
        Assertions.assertTrue(openedDataReaders.get() >= 2, "Sorting must have opened multiple spill readers");
      }
      Assertions.assertEquals(0, inputs.openStreams.size(), "Spill readers left open after " + failurePoint);
    }
    finally {
      executor.shutdownNow();
    }
  }

  private static class TrackingJsonFactory extends JsonFactory implements Closeable
  {
    private final Set<InputStream> openStreams = new HashSet<>();

    @Override
    public JsonParser createParser(InputStream input) throws IOException
    {
      final InputStream tracked = new FilterInputStream(input)
      {
        @Override
        public void close() throws IOException
        {
          super.close();
          openStreams.remove(this);
        }
      };
      openStreams.add(tracked);
      return super.createParser(tracked);
    }

    @Override
    public void close() throws IOException
    {
      // Clean up any leaked readers after the assertion, including when a regression makes it fail.
      CloseableUtils.closeAll(new ArrayList<>(openStreams));
    }
  }
}
