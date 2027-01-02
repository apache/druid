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
import org.apache.datasketches.kll.KllDoublesSketch;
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

public class KllDoublesSketchAggregatorFactoryTest
{
  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(KllDoublesSketchAggregatorFactory.class)
                  .withNonnullFields("name", "fieldName")
                  .withIgnoredFields("cacheTypeId")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testSerde() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerSubtypes(new NamedType(KllDoublesSketchAggregatorFactory.class, KllSketchModule.DOUBLES_SKETCH));
    final KllDoublesSketchAggregatorFactory factory = new KllDoublesSketchAggregatorFactory(
        "myFactory",
        "myField",
        1024,
        1000L
    );
    final byte[] json = mapper.writeValueAsBytes(factory);
    final KllDoublesSketchAggregatorFactory fromJson = (KllDoublesSketchAggregatorFactory) mapper.readValue(
        json,
        AggregatorFactory.class
    );
    Assertions.assertEquals(factory, fromJson);
  }

  @Test
  public void testWithName()
  {
    final AggregatorFactory factory = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 400, 1000L, false);

    Assertions.assertEquals(
        new KllDoublesSketchAggregatorFactory("newName", "myField", 400, 1000L, false),
        factory.withName("newName")
    );
    Assertions.assertEquals(
        new KllDoublesSketchMergeAggregatorFactory("newName", 400, 1000L, false),
        factory.getCombiningFactory().withName("newName")
    );
  }

  @Test
  public void testSerdeShouldFinalize() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new KllSketchModule().getJacksonModules());

    final AggregatorFactory finalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, null, null);
    Assertions.assertFalse(mapper.writeValueAsString(finalizing).contains("shouldFinalize"));
    Assertions.assertEquals(
        finalizing,
        mapper.readValue(mapper.writeValueAsBytes(finalizing), AggregatorFactory.class)
    );

    final AggregatorFactory factory = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, null, false);
    Assertions.assertEquals(factory, mapper.readValue(mapper.writeValueAsBytes(factory), AggregatorFactory.class));
    Assertions.assertEquals(
        factory.getCombiningFactory(),
        mapper.readValue(mapper.writeValueAsBytes(factory.getCombiningFactory()), AggregatorFactory.class)
    );
  }

  @Test
  public void testShouldFinalize() throws AggregatorFactoryNotMergeableException
  {
    final KllDoublesSketch sketch = KllDoublesSketch.newHeapInstance();
    sketch.update(1);

    final AggregatorFactory finalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, null, null);
    final AggregatorFactory notFinalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, null, false);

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
      Assertions.assertEquals(KllSketchModule.DOUBLES_TYPE, factory.getResultType());
      Assertions.assertSame(sketch, factory.finalizeComputation(sketch));
      Assertions.assertNull(factory.finalizeComputation(null));
    }

  }

  @Test
  public void testMergeWithDifferentShouldFinalize() throws AggregatorFactoryNotMergeableException
  {
    final AggregatorFactory finalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, 1000L, true);
    final AggregatorFactory notFinalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 400, 2000L, false);

    Assertions.assertEquals(
        new KllDoublesSketchMergeAggregatorFactory("myFactory", 400, 2000L, true),
        finalizing.getMergingFactory(notFinalizing)
    );
    Assertions.assertEquals(
        new KllDoublesSketchMergeAggregatorFactory("myFactory", 400, 2000L, false),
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
    final AggregatorFactory finalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, null, true);
    final AggregatorFactory notFinalizing = new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, null, false);

    Assertions.assertFalse(Arrays.equals(finalizing.getCacheKey(), notFinalizing.getCacheKey()));
    Assertions.assertFalse(
        Arrays.equals(
            finalizing.getCombiningFactory().getCacheKey(),
            notFinalizing.getCombiningFactory().getCacheKey()
        )
    );
    Assertions.assertArrayEquals(
        finalizing.getCacheKey(),
        new KllDoublesSketchAggregatorFactory("myFactory", "myField", 200, 1000L, true).getCacheKey()
    );
  }

  @ParameterizedTest
  @ValueSource(ints = {8, 400})
  public void testBufferAggregatorsUseK(final int k)
  {
    final int size = new KllDoublesSketchAggregatorFactory("myFactory", "myField", k, null).getMaxIntermediateSize();
    final ByteBuffer buffer = ByteBuffer.allocate(size);

    final KllDoublesSketchBuildBufferAggregatorHelper buildHelper =
        new KllDoublesSketchBuildBufferAggregatorHelper(k, size);
    buildHelper.init(buffer, 0);
    Assertions.assertEquals(k, buildHelper.get(buffer, 0).getK());

    final KllDoublesSketchMergeBufferAggregatorHelper mergeHelper =
        new KllDoublesSketchMergeBufferAggregatorHelper(k, size);
    mergeHelper.init(buffer, 0);
    Assertions.assertEquals(k, mergeHelper.get(buffer, 0).getK());
  }

  @Test
  public void testDefaultParams()
  {
    final KllDoublesSketchAggregatorFactory factory = new KllDoublesSketchAggregatorFactory(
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
    KllDoublesSketchAggregatorFactory factory = new KllDoublesSketchAggregatorFactory(
        "myFactory",
        "myField",
        200,
        null
    );
    Assertions.assertEquals(1644, factory.guessAggregatorHeapFootprint(1));
    Assertions.assertEquals(1644, factory.guessAggregatorHeapFootprint(100));
    Assertions.assertEquals(3428, factory.guessAggregatorHeapFootprint(1000));
    Assertions.assertEquals(6388, factory.guessAggregatorHeapFootprint(1_000_000_000_000L));
  }

  @Test
  public void testMaxIntermediateSize()
  {
    KllDoublesSketchAggregatorFactory factory = new KllDoublesSketchAggregatorFactory(
        "myFactory",
        "myField",
        200,
        null
    );
    Assertions.assertEquals(5708, factory.getMaxIntermediateSize());

    factory = new KllDoublesSketchAggregatorFactory(
        "myFactory",
        "myField",
        200,
        1_000_000_000_000L
    );
    Assertions.assertEquals(6388, factory.getMaxIntermediateSize());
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
                  new KllDoublesSketchAggregatorFactory("doublesSketch", "col", 8, 1000000000L),
                  new KllDoublesSketchMergeAggregatorFactory("doublesSketchMerge", 8)
              )
              .postAggregators(
                  new FieldAccessPostAggregator("doublesSketch-access", "doublesSketch"),
                  new FinalizingFieldAccessPostAggregator("doublesSketch-finalize", "doublesSketch"),
                  new FieldAccessPostAggregator("doublesSketchMerge-access", "doublesSketchMerge"),
                  new FinalizingFieldAccessPostAggregator("doublesSketchMerge-finalize", "doublesSketchMerge")
              )
              .build();

    Assertions.assertEquals(
        RowSignature.builder()
                    .addTimeColumn()
                    .add("count", ColumnType.LONG)
                    .add("doublesSketch", null)
                    .add("doublesSketchMerge", null)
                    .add("doublesSketch-access", KllSketchModule.DOUBLES_TYPE)
                    .add("doublesSketch-finalize", ColumnType.LONG)
                    .add("doublesSketchMerge-access", KllSketchModule.DOUBLES_TYPE)
                    .add("doublesSketchMerge-finalize", ColumnType.LONG)
                    .build(),
        new TimeseriesQueryQueryToolChest().resultArraySignature(query)
    );
  }

  @Test
  public void testCanSubstitute()
  {
    AggregatorFactory sketch = new KllDoublesSketchAggregatorFactory("sketch", "x", 200, null);
    AggregatorFactory sketch2 = new KllDoublesSketchAggregatorFactory("other", "x", 200, null);
    AggregatorFactory sketch3 = new KllDoublesSketchAggregatorFactory("sketch", "x", 200, 1_000L);
    AggregatorFactory sketch4 = new KllDoublesSketchAggregatorFactory("sketch", "y", 200, null);
    AggregatorFactory sketch5 = new KllDoublesSketchAggregatorFactory("sketch", "x", 300, null);

    Assertions.assertNotNull(sketch.substituteCombiningFactory(sketch2));
    Assertions.assertNotNull(sketch3.substituteCombiningFactory(sketch2));
    Assertions.assertNotNull(sketch3.substituteCombiningFactory(sketch));
    Assertions.assertNotNull(sketch2.substituteCombiningFactory(sketch));
    Assertions.assertNull(sketch.substituteCombiningFactory(sketch3));
    Assertions.assertNull(sketch.substituteCombiningFactory(sketch4));
    Assertions.assertNull(sketch.substituteCombiningFactory(sketch5));
  }
}
