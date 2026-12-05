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

package org.apache.druid.segment;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.IncrementalIndexTest;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Set;

class SegmentBloomFilterIndexTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testV9PersistsAndLoadsBloomSummaries(boolean autoTyped) throws Exception
  {
    final IndexIO indexIO = TestHelper.getTestIndexIO();
    final IndexMerger merger = TestHelper.getTestIndexMergerV9(OffHeapMemorySegmentWriteOutMediumFactory.instance());
    assertBloomSummaryRoundTrip(indexIO, merger, 9, autoTyped);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testV10PersistsAndLoadsBloomSummaries(boolean autoTyped) throws Exception
  {
    final IndexIO indexIO = TestHelper.getTestIndexIO();
    final IndexMerger merger = new IndexMergerV10(
        TestHelper.JSON_MAPPER,
        indexIO,
        OffHeapMemorySegmentWriteOutMediumFactory.instance()
    );
    assertBloomSummaryRoundTrip(indexIO, merger, 10, autoTyped);
  }

  private void assertBloomSummaryRoundTrip(IndexIO indexIO, IndexMerger merger, int binaryVersion, boolean autoTyped)
      throws Exception
  {
    try (IncrementalIndex incrementalIndex = autoTyped
                                             ? IncrementalIndexTest.createIndex(
                                                 null,
                                                 new DimensionsSpec(List.of(AutoTypeColumnSchema.of("dim1")))
                                             )
                                             : IncrementalIndexTest.createIndex(null)) {
      IncrementalIndexTest.populateIndex(0, incrementalIndex);
      incrementalIndex.add(new MapBasedInputRow(0, List.of("source/dim1"), Map.of("source/dim1", "unconfigured")));
      final IndexSpec indexSpec = IndexSpec.builder()
                                           .withMetadataCompression(CompressionStrategy.NONE)
                                           .withSegmentBloomFilterColumns(List.of("dim1"))
                                           .withSegmentBloomFilterBytesPerColumn(2048)
                                           .build();
      final File segmentDirectory = temporaryFolder.newFolder("bloom-v" + binaryVersion);
      final File indexDirectory = merger.persist(
          incrementalIndex,
          segmentDirectory,
          indexSpec,
          OffHeapMemorySegmentWriteOutMediumFactory.instance()
      );

      final int numRows;
      try (QueryableIndex queryableIndex = indexIO.loadIndex(indexDirectory)) {
        final Map<String, SegmentBloomFilter> bloomFilters = queryableIndex.getSegmentBloomFilters();
        Assertions.assertNotNull(bloomFilters);
        Assertions.assertEquals(Set.of("dim1"), bloomFilters.keySet());
        Assertions.assertTrue(bloomFilters.get("dim1").mightContain("1"));
        Assertions.assertTrue(bloomFilters.get("dim1").mightContain("3"));
        numRows = queryableIndex.getNumRows();
      }

      if (binaryVersion == IndexIO.V10_VERSION) {
        corruptV10BloomMap(indexDirectory);
        try (QueryableIndex queryableIndex = indexIO.loadIndex(indexDirectory)) {
          Assertions.assertNull(queryableIndex.getSegmentBloomFilters());
          Assertions.assertEquals(numRows, queryableIndex.getNumRows());
        }
      }
    }
  }

  private static void corruptV10BloomMap(File directory) throws Exception
  {
    final var path = new File(directory, IndexIO.V10_FILE_NAME).toPath();
    final ByteBuffer segment = ByteBuffer.wrap(Files.readAllBytes(path)).order(ByteOrder.LITTLE_ENDIAN);
    segment.get();
    Assertions.assertEquals(CompressionStrategy.NONE.getId(), segment.get());
    final byte[] metadata = new byte[segment.getInt()];
    segment.get(metadata);
    final JsonNode header = TestHelper.JSON_MAPPER.readTree(metadata);
    final JsonNode file = header.path("files").path(IndexIO.SEGMENT_BLOOM_FILTER_FILE);
    final JsonNode container = header.path("containers").get(file.path("container").intValue());
    final long offset = segment.position() + container.path("startOffset").longValue()
                        + file.path("startOffset").longValue();
    segment.put(Math.toIntExact(offset), (byte) '!');
    Files.write(path, segment.array());
  }
}
