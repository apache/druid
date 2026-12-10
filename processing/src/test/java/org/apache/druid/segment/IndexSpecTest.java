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

import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.column.StringBitmapIndexType;
import org.apache.druid.segment.data.CompressionFactory;
import org.apache.druid.segment.data.CompressionFactory.LongEncodingStrategy;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class IndexSpecTest
{
  @Test
  public void testSerde() throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final String json =
        "{ \"bitmap\" : { \"type\" : \"roaring\" }, \"dimensionCompression\" : \"lz4\", \"metricCompression\" : \"lzf\""
        + ", \"longEncoding\" : \"auto\", \"stringDictionaryEncoding\":{\"type\":\"frontCoded\", \"bucketSize\":16}}";

    final IndexSpec spec = objectMapper.readValue(json, IndexSpec.class);
    Assertions.assertEquals(RoaringBitmapSerdeFactory.getInstance(), spec.getBitmapSerdeFactory());
    Assertions.assertEquals(CompressionStrategy.LZ4, spec.getDimensionCompression());
    Assertions.assertEquals(CompressionStrategy.LZF, spec.getMetricCompression());
    Assertions.assertEquals(CompressionFactory.LongEncodingStrategy.AUTO, spec.getLongEncoding());

    Assertions.assertEquals(spec, objectMapper.readValue(objectMapper.writeValueAsBytes(spec), IndexSpec.class));
  }

  @Test
  public void testSerdeUncompressed() throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final String json = "{ \"dimensionCompression\" : \"uncompressed\" }";

    final IndexSpec spec = objectMapper.readValue(json, IndexSpec.class);

    Assertions.assertEquals(CompressionStrategy.UNCOMPRESSED, spec.getDimensionCompression());
    Assertions.assertEquals(spec, objectMapper.readValue(objectMapper.writeValueAsBytes(spec), IndexSpec.class));
  }

  @Test
  public void testSegmentBloomFilterConfigSerdeAndValidation() throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final String json = "{\"segmentBloomFilterColumns\":[\"deal_id\"],"
                        + "\"segmentBloomFilterBytesPerColumn\":2048}";
    final IndexSpec spec = objectMapper.readValue(json, IndexSpec.class);

    Assertions.assertEquals(java.util.List.of("deal_id"), spec.getSegmentBloomFilterColumns());
    Assertions.assertEquals(2048, spec.getSegmentBloomFilterBytesPerColumn());
    Assertions.assertEquals(spec, objectMapper.readValue(objectMapper.writeValueAsBytes(spec), IndexSpec.class));
    Assertions.assertEquals(spec.getSegmentBloomFilterColumns(), spec.getEffectiveSpec().getSegmentBloomFilterColumns());
    Assertions.assertEquals(
        spec.getSegmentBloomFilterBytesPerColumn(),
        spec.getEffectiveSpec().getSegmentBloomFilterBytesPerColumn()
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> IndexSpec.builder().withSegmentBloomFilterColumns(java.util.List.of("deal_id")).build()
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> IndexSpec.builder()
                       .withSegmentBloomFilterColumns(java.util.List.of("deal_id", "ad_id"))
                       .withSegmentBloomFilterBytesPerColumn(40 * 1024)
                       .build()
    );
  }

  @Test
  public void testDefaults()
  {
    final IndexSpec spec = IndexSpec.getDefault().getEffectiveSpec();
    Assertions.assertEquals(CompressionStrategy.LZ4, spec.getDimensionCompression());
    Assertions.assertEquals(CompressionStrategy.LZ4, spec.getMetricCompression());
    Assertions.assertEquals(LongEncodingStrategy.LONGS, spec.getLongEncoding());
  }

  @Test
  public void testSerdeWithStringColumnFormatSpec() throws Exception
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final String json = "{ \"stringColumnFormatSpec\" : { \"maxStringLength\" : 50 } }";

    final IndexSpec spec = objectMapper.readValue(json, IndexSpec.class);
    Assertions.assertNotNull(spec.getStringColumnFormatSpec());
    Assertions.assertEquals(Integer.valueOf(50), spec.getStringColumnFormatSpec().getMaxStringLength());

    Assertions.assertEquals(spec, objectMapper.readValue(objectMapper.writeValueAsBytes(spec), IndexSpec.class));
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(IndexSpec.class)
                  .usingGetClass()
                  .withPrefabValues(
                      StringBitmapIndexType.class,
                      StringBitmapIndexType.DictionaryEncodedValueIndex.INSTANCE,
                      StringBitmapIndexType.NoIndex.INSTANCE
                  )
                  .verify();
  }
}
