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

package org.apache.druid.query.aggregation.datasketches.kll;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.datasketches.kll.KllFloatsSketch;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.AggregatorFactoryNotMergeableException;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.post.FieldAccessPostAggregator;
import org.apache.druid.query.aggregation.post.FinalizingFieldAccessPostAggregator;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.query.timeseries.TimeseriesQueryQueryToolChest;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

public class KllFloatsSketchAggregatorFactoryTest
{
  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(KllFloatsSketchAggregatorFactory.class)
                  .withNonnullFields("name", "fieldName")
                  .withIgnoredFields("cacheTypeId")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testSerde() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerSubtypes(new NamedType(KllFloatsSketchAggregatorFactory.class, KllSketchModule.FLOATS_SKETCH));
    final KllFloatsSketchAggregatorFactory factory = new KllFloatsSketchAggregatorFactory(
        "myFactory",
        "myField",
        1024,
        1000L
    );
    final byte[] json = mapper.writeValueAsBytes(factory);
    final KllFloatsSketchAggregatorFactory fromJson = (KllFloatsSketchAggregatorFactory) mapper.readValue(
        json,
        AggregatorFactory.class
    );
    Assertions.assertEquals(factory, fromJson);
  }

  @Test
  public void testWithName()
  {
    final AggregatorFactory factory = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 400, 1000L, false);

    Assertions.assertEquals(
        new KllFloatsSketchAggregatorFactory("newName", "myField", 400, 1000L, false),
        factory.withName("newName")
    );
    Assertions.assertEquals(
        new KllFloatsSketchMergeAggregatorFactory("newName", 400, 1000L, false),
        factory.getCombiningFactory().withName("newName")
    );
  }

  @Test
  public void testSerdeShouldFinalize() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new KllSketchModule().getJacksonModules());

    final AggregatorFactory finalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, null, null);
    Assertions.assertFalse(mapper.writeValueAsString(finalizing).contains("shouldFinalize"));
    Assertions.assertEquals(
        finalizing,
        mapper.readValue(mapper.writeValueAsBytes(finalizing), AggregatorFactory.class)
    );

    final AggregatorFactory factory = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, null, false);
    Assertions.assertEquals(factory, mapper.readValue(mapper.writeValueAsBytes(factory), AggregatorFactory.class));
    Assertions.assertEquals(
        factory.getCombiningFactory(),
        mapper.readValue(mapper.writeValueAsBytes(factory.getCombiningFactory()), AggregatorFactory.class)
    );
  }

  @Test
  public void testShouldFinalize() throws AggregatorFactoryNotMergeableException
  {
    final KllFloatsSketch sketch = KllFloatsSketch.newHeapInstance();
    sketch.update(1);

    final AggregatorFactory finalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, null, null);
    final AggregatorFactory notFinalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, null, false);

    for (final AggregatorFactory factory : List.of(
        finalizing,
        finalizing.getCombiningFactory(),
        finalizing.getMergingFactory(finalizing)
    )) {
      Assertions.assertEquals(ColumnType.LONG, factory.getResultType());
      Assertions.assertEquals(1L, factory.finalizeComputation(sketch));
      Assertions.assertNull(factory.finalizeComputation(null));
    }

    for (final AggregatorFactory factory : List.of(
        notFinalizing,
        notFinalizing.getCombiningFactory(),
        notFinalizing.getMergingFactory(notFinalizing)
    )) {
      Assertions.assertEquals(KllSketchModule.FLOATS_TYPE, factory.getResultType());
      Assertions.assertSame(sketch, factory.finalizeComputation(sketch));
      Assertions.assertNull(factory.finalizeComputation(null));
    }

  }

  @Test
  public void testMergeWithDifferentShouldFinalize() throws AggregatorFactoryNotMergeableException
  {
    final AggregatorFactory finalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, 1000L, true);
    final AggregatorFactory notFinalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 400, 2000L, false);

    Assertions.assertEquals(
        new KllFloatsSketchMergeAggregatorFactory("myFactory", 400, 2000L, true),
        finalizing.getMergingFactory(notFinalizing)
    );
    Assertions.assertEquals(
        new KllFloatsSketchMergeAggregatorFactory("myFactory", 400, 2000L, false),
        notFinalizing.getMergingFactory(finalizing)
    );

    // Segments store combining factories. Compaction fails if they cannot be merged.
    Assertions.assertNotNull(
        AggregatorFactory.mergeAggregators(
            List.of(
                new AggregatorFactory[]{finalizing.getCombiningFactory()},
                new AggregatorFactory[]{notFinalizing.getCombiningFactory()}
            )
        )
    );
  }

  @Test
  public void testCacheKey()
  {
    final AggregatorFactory finalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, null, true);
    final AggregatorFactory notFinalizing = new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, null, false);

    Assertions.assertFalse(Arrays.equals(finalizing.getCacheKey(), notFinalizing.getCacheKey()));
    Assertions.assertFalse(
        Arrays.equals(
            finalizing.getCombiningFactory().getCacheKey(),
            notFinalizing.getCombiningFactory().getCacheKey()
        )
    );
    Assertions.assertArrayEquals(
        finalizing.getCacheKey(),
        new KllFloatsSketchAggregatorFactory("myFactory", "myField", 200, 1000L, true).getCacheKey()
    );
  }

  @ParameterizedTest
  @ValueSource(ints = {8, 400})
  public void testBufferAggregatorsUseK(final int k)
  {
    final int size = new KllFloatsSketchAggregatorFactory("myFactory", "myField", k, null).getMaxIntermediateSize();
    final ByteBuffer buffer = ByteBuffer.allocate(size);

    final KllFloatsSketchBuildBufferAggregatorHelper buildHelper =
        new KllFloatsSketchBuildBufferAggregatorHelper(k, size);
    buildHelper.init(buffer, 0);
    Assertions.assertEquals(k, buildHelper.get(buffer, 0).getK());

    final KllFloatsSketchMergeBufferAggregatorHelper mergeHelper =
        new KllFloatsSketchMergeBufferAggregatorHelper(k, size);
    mergeHelper.init(buffer, 0);
    Assertions.assertEquals(k, mergeHelper.get(buffer, 0).getK());
  }

  @Test
  public void testDefaultParams()
  {
    final KllFloatsSketchAggregatorFactory factory = new KllFloatsSketchAggregatorFactory(
        "myFactory",
        "myField",
        null,
        null
    );

    Assertions.assertEquals(KllSketchAggregatorFactory.DEFAULT_K, factory.getK());
    Assertions.assertEquals(KllSketchAggregatorFactory.DEFAULT_MAX_STREAM_LENGTH, factory.getMaxStreamLength());
  }

  @Test
  public void testGuessAggregatorHeapFootprint()
  {
    KllFloatsSketchAggregatorFactory factory = new KllFloatsSketchAggregatorFactory(
        "myFactory",
        "myField",
        200,
        null
    );
    Assertions.assertEquals(836, factory.guessAggregatorHeapFootprint(1));
    Assertions.assertEquals(836, factory.guessAggregatorHeapFootprint(100));
    Assertions.assertEquals(1732, factory.guessAggregatorHeapFootprint(1000));
    Assertions.assertEquals(3272, factory.guessAggregatorHeapFootprint(1_000_000_000_000L));
  }

  @Test
  public void testMaxIntermediateSize()
  {
    KllFloatsSketchAggregatorFactory factory = new KllFloatsSketchAggregatorFactory(
        "myFactory",
        "myField",
        200,
        null
    );
    Assertions.assertEquals(2912, factory.getMaxIntermediateSize());

    factory = new KllFloatsSketchAggregatorFactory(
        "myFactory",
        "myField",
        200,
        1_000_000_000_000L
    );
    Assertions.assertEquals(3272, factory.getMaxIntermediateSize());
  }

  @Test
  public void testResultArraySignature()
  {
    final TimeseriesQuery query =
        Druids.newTimeseriesQueryBuilder()
              .dataSource("dummy")
              .intervals("2000/3000")
              .granularity(Granularities.HOUR)
              .aggregators(
                  new CountAggregatorFactory("count"),
                  new KllFloatsSketchAggregatorFactory("floatsSketch", "col", 8, 1000000000L),
                  new KllFloatsSketchMergeAggregatorFactory("floatsSketchMerge", 8)
              )
              .postAggregators(
                  new FieldAccessPostAggregator("floatsSketch-access", "floatsSketch"),
                  new FinalizingFieldAccessPostAggregator("floatsSketch-finalize", "floatsSketch"),
                  new FieldAccessPostAggregator("floatsSketchMerge-access", "floatsSketchMerge"),
                  new FinalizingFieldAccessPostAggregator("floatsSketchMerge-finalize", "floatsSketchMerge")
              )
              .build();

    Assertions.assertEquals(
        RowSignature.builder()
                    .addTimeColumn()
                    .add("count", ColumnType.LONG)
                    .add("floatsSketch", null)
                    .add("floatsSketchMerge", null)
                    .add("floatsSketch-access", KllSketchModule.FLOATS_TYPE)
                    .add("floatsSketch-finalize", ColumnType.LONG)
                    .add("floatsSketchMerge-access", KllSketchModule.FLOATS_TYPE)
                    .add("floatsSketchMerge-finalize", ColumnType.LONG)
                    .build(),
        new TimeseriesQueryQueryToolChest().resultArraySignature(query)
    );
  }
}
