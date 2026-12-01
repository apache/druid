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

package org.apache.druid.timeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

class SegmentBloomFilterTest
{
  private final ObjectMapper mapper = new DefaultObjectMapper();

  @Test
  void testAllInsertedValuesAreReportedPresent()
  {
    final List<String> values = Arrays.asList(null, "", "plain", "snowman-☃");
    for (int bytes : List.of(1000, 1024)) {
      final SegmentBloomFilter filter = SegmentBloomFilter.fromValues("dim1", values, bytes);
      for (String value : values) {
        Assertions.assertTrue(filter.mightContain(value), "inserted value must never be reported absent: " + value);
      }
    }
  }

  @Test
  void testUnknownOrMalformedSummariesFailOpen()
  {
    final SegmentBloomFilter valid = SegmentBloomFilter.fromValues("dim1", List.of("present"), 128);
    final byte[] bits = valid.getBitSet();
    final long checksum = valid.getChecksum();
    final int numBits = valid.getNumBits();
    final int numHashes = valid.getNumHashFunctions();
    final int version = valid.getFormatVersion();
    Assertions.assertTrue(new SegmentBloomFilter("dim1", 1, numBits, numHashes, bits, null).mightContain("absent"));
    Assertions.assertTrue(new SegmentBloomFilter("dim1", version, numBits, numHashes, bits, null).mightContain("absent"));
    Assertions.assertTrue(
        new SegmentBloomFilter("dim1", version, numBits * 2, numHashes, bits, checksum).mightContain("absent")
    );
    Assertions.assertTrue(new SegmentBloomFilter("dim1", version, numBits, 0, bits, checksum).mightContain("absent"));
    Assertions.assertTrue(new SegmentBloomFilter("dim1", version, numBits, numHashes, null, checksum).mightContain("absent"));
  }

  @Test
  void testCorruptChecksumAfterSerializationKeepsSegment() throws Exception
  {
    final SegmentBloomFilter valid = SegmentBloomFilter.fromValues("dim1", List.of("present"), 128);
    final byte[] bits = valid.getBitSet();
    for (int i = 0; i < bits.length; i++) {
      if (bits[i] != 0) {
        // Remove exactly one set bit while preserving the summary's size and shape.
        bits[i] = (byte) (bits[i] & (bits[i] - 1));
        break;
      }
    }
    final ObjectNode json = mapper.valueToTree(valid);
    json.put("bitSet", bits);
    final SegmentBloomFilter corrupted = mapper.treeToValue(json, SegmentBloomFilter.class);
    Assertions.assertFalse(valid.mightContain("absent"));
    Assertions.assertTrue(corrupted.mightContain("absent"));
    Assertions.assertTrue(corrupted.mightContain("present"));

    final ObjectNode renamedColumn = mapper.valueToTree(valid);
    renamedColumn.put("column", "dim2");
    final SegmentBloomFilter relabeled = mapper.treeToValue(renamedColumn, SegmentBloomFilter.class);
    Assertions.assertFalse(relabeled.isUsableForColumn("dim2"));

    // A damaged base64 field must also keep the containing segment available.
    json.put("bitSet", "a!b=");
    final SegmentBloomFilter malformed = mapper.treeToValue(json, SegmentBloomFilter.class);
    Assertions.assertTrue(malformed.mightContain("present"));
    Assertions.assertTrue(malformed.mightContain("absent"));
  }

  @Test
  void testSerializationAndDefensiveCopies() throws Exception
  {
    final SegmentBloomFilter.Builder builder = new SegmentBloomFilter.Builder("dim1", 128);
    builder.add("value");
    final SegmentBloomFilter filter = builder.build();
    final SegmentBloomFilter roundTrip = mapper.readValue(mapper.writeValueAsBytes(filter), SegmentBloomFilter.class);

    Assertions.assertEquals(filter, roundTrip);
    Assertions.assertEquals(filter.hashCode(), roundTrip.hashCode());
    final byte[] exposedBits = roundTrip.getBitSet();
    Arrays.fill(exposedBits, (byte) 0);
    Assertions.assertTrue(roundTrip.mightContain("value"));
  }

  @Test
  void testSaturatedSummaryIsOmitted()
  {
    final SegmentBloomFilter.Builder builder = new SegmentBloomFilter.Builder("dim1", 1);
    builder.add("value");
    Assertions.assertNotNull(builder.buildIfUseful());
    for (int i = 0; i < 32; i++) {
      builder.add("value" + i);
    }
    Assertions.assertNull(builder.buildIfUseful());
  }

  @Test
  void testOversizedSummaryMapIsIgnored() throws Exception
  {
    final Map<String, SegmentBloomFilter> filters = Map.of(
        "dim1", SegmentBloomFilter.fromValues("dim1", List.of("present"), SegmentBloomFilter.MAX_BIT_SET_BYTES),
        "dim2", SegmentBloomFilter.fromValues("dim2", List.of("present"), 1)
    );
    final SegmentBloomFilter.Summaries summaries = mapper.readValue(
        mapper.writeValueAsBytes(Map.of("filters", filters)),
        SegmentBloomFilter.Summaries.class
    );
    Assertions.assertNull(summaries.filters());
  }

  @Test
  void testInvalidBuilderSizes()
  {
    Assertions.assertThrows(IllegalArgumentException.class, () -> new SegmentBloomFilter.Builder("dim1", 0));
    Assertions.assertThrows(IllegalArgumentException.class, () -> SegmentBloomFilter.fromValues("dim1", List.of(), 128));
  }
}
