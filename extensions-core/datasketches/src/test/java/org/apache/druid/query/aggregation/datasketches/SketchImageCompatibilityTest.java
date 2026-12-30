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

package org.apache.druid.query.aggregation.datasketches;

import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.quantilescommon.QuantilesDoublesAPI;
import org.apache.datasketches.quantilescommon.QuantilesFloatsAPI;
import org.apache.datasketches.theta.Sketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchHolder;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchMergeComplexMetricSerde;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchComplexMetricSerde;
import org.apache.druid.query.aggregation.datasketches.kll.KllFloatsSketchComplexMetricSerde;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchComplexMetricSerde;
import org.apache.druid.query.aggregation.datasketches.theta.SketchMergeComplexMetricSerde;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchMergeComplexMetricSerde;
import org.apache.druid.segment.data.ObjectStrategy;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvFileSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.function.Function;

/**
 * Reads sketch images written by datasketches-java 4.2.0 through the object strategies that read sketch columns from
 * segments, and checks them against the values 4.2.0 itself read from the same images.
 */
public class SketchImageCompatibilityTest
{
  private static final String DIR = "/sketches-4.2.0/";
  private static final int OFFSET = 8;

  @ParameterizedTest(name = "{0}")
  @CsvFileSource(resources = DIR + "expected.txt", delimiterString = " -> ")
  public void testRead(final String name, final String expected) throws IOException
  {
    final byte[] image;
    try (InputStream in = SketchImageCompatibilityTest.class.getResourceAsStream(DIR + name + ".bin")) {
      image = in.readAllBytes();
    }

    final Reader<?> reader = reader(name);
    // fromByteBuffer reads an empty HLL sketch as null.
    final String expectedFast = name.startsWith("hll_") && expected.endsWith("empty=true") ? "null" : expected;
    for (final ByteBuffer buffer : new ByteBuffer[]{embed(image, false), embed(image, true)}) {
      final String message = buffer.isDirect() ? "direct " : "heap ";
      Assertions.assertEquals(expectedFast, reader.read(buffer.duplicate(), image.length, false), message + "fromByteBuffer");
      Assertions.assertEquals(expected, reader.read(buffer.duplicate(), image.length, true), message + "fromByteBufferSafe");
    }
  }

  /**
   * Places the image inside a larger buffer, as a column does, positioned at the image.
   */
  private static ByteBuffer embed(final byte[] image, final boolean direct)
  {
    final int capacity = OFFSET + image.length + OFFSET;
    final ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(capacity) : ByteBuffer.allocate(capacity);
    buffer.position(OFFSET);
    buffer.put(image);
    buffer.position(OFFSET);
    return buffer;
  }

  @SuppressWarnings("unchecked")
  private static Reader<?> reader(final String name)
  {
    if (name.startsWith("hll_")) {
      return new Reader<>(
          (ObjectStrategy<HllSketchHolder>) new HllSketchMergeComplexMetricSerde().getObjectStrategy(),
          holder -> holder == null ? "null" : summarize(holder.getSketch())
      );
    } else if (name.startsWith("theta_")) {
      return new Reader<>(
          new SketchMergeComplexMetricSerde().getObjectStrategy(),
          holder -> summarize(holder.getSketch())
      );
    } else if (name.startsWith("quantiles_")) {
      return new Reader<>(
          new DoublesSketchComplexMetricSerde().getObjectStrategy(),
          SketchImageCompatibilityTest::summarize
      );
    } else if (name.startsWith("klld_")) {
      return new Reader<>(
          new KllDoublesSketchComplexMetricSerde().getObjectStrategy(),
          SketchImageCompatibilityTest::summarize
      );
    } else if (name.startsWith("kllf_")) {
      return new Reader<>(
          new KllFloatsSketchComplexMetricSerde().getObjectStrategy(),
          SketchImageCompatibilityTest::summarize
      );
    } else if (name.startsWith("aod")) {
      return new Reader<>(
          new ArrayOfDoublesSketchMergeComplexMetricSerde().getObjectStrategy(),
          SketchImageCompatibilityTest::summarize
      );
    }
    throw new IllegalArgumentException(name);
  }

  private static String summarize(final HllSketch sketch)
  {
    return sketch.getTgtHllType() + " est=" + sketch.getEstimate() + " empty=" + sketch.isEmpty();
  }

  private static String summarize(final Sketch sketch)
  {
    return "est=" + sketch.getEstimate()
           + " ret=" + sketch.getRetainedEntries(true)
           + " empty=" + sketch.isEmpty()
           + " ordered=" + sketch.isOrdered();
  }

  private static String summarize(final QuantilesDoublesAPI sketch)
  {
    return "n=" + sketch.getN()
           + (sketch.isEmpty() ? "" : " q50=" + sketch.getQuantile(0.5) + " q99=" + sketch.getQuantile(0.99));
  }

  private static String summarize(final QuantilesFloatsAPI sketch)
  {
    return "n=" + sketch.getN()
           + (sketch.isEmpty() ? "" : " q50=" + sketch.getQuantile(0.5) + " q99=" + sketch.getQuantile(0.99));
  }

  private static String summarize(final ArrayOfDoublesSketch sketch)
  {
    return "est=" + sketch.getEstimate()
           + " ret=" + sketch.getRetainedEntries()
           + " nv=" + sketch.getNumValues()
           + " empty=" + sketch.isEmpty();
  }

  private static class Reader<T>
  {
    private final ObjectStrategy<T> strategy;
    private final Function<T, String> summary;

    Reader(final ObjectStrategy<T> strategy, final Function<T, String> summary)
    {
      this.strategy = strategy;
      this.summary = summary;
    }

    String read(final ByteBuffer buffer, final int size, final boolean safe)
    {
      return summary.apply(safe ? strategy.fromByteBufferSafe(buffer, size) : strategy.fromByteBuffer(buffer, size));
    }
  }
}
