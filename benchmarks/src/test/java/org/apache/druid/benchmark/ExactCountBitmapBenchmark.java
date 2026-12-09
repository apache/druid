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

package org.apache.druid.benchmark;

import org.apache.druid.query.aggregation.BufferAggregator;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountBuildBufferAggregator;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountMergeBufferAggregator;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountObjectStrategy;
import org.apache.druid.query.aggregation.exact.count.bitmap32.RoaringBitmap32Counter;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountBuildBufferAggregator;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountMergeBufferAggregator;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountObjectStrategy;
import org.apache.druid.query.aggregation.exact.count.bitmap64.RoaringBitmap64Counter;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.BaseLongColumnValueSelector;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.ObjectColumnSelector;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Compares the {@code Bitmap32} and the {@code Bitmap64} exact count aggregators on exactly the same values.
 * <p>
 * All values are non-negative and fit in 32 bits, so that both variants can store them.
 * Serialized values of every row are stored in one direct buffer and read through the complex column object strategy,
 * the way values are read from memory mapped segments.
 * Setup prints the total stored size of the rows, as a line that starts with {@code SIZE}.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class ExactCountBitmapBenchmark
{
  private static final int NUM_GROUPS = 500;
  private static final int NUM_ROWS = 20_000;

  @Param({"32", "64"})
  public String variant;

  /**
   * sparse: 3 values spread over the whole 32-bit range for each row.
   * clustered: 200 values in a range of about a million for each row.
   * dense: a run of 4096 consecutive values for each row.
   */
  @Param({"sparse", "clustered", "dense"})
  public String shape;

  @Param({"1000", "10000"})
  public int numBitmaps;

  private Variant impl;
  private int[][] values;
  private ByteBuffer column;
  private int[] offsets;
  private int[] lengths;
  private int[] rowGroup;
  private int[] rowToBitmap;
  private long[] rowValues;

  @Setup(Level.Trial)
  public void setup()
  {
    impl = "32".equals(variant) ? new Variant32() : new Variant64();
    final Random random = new Random(1234);

    values = new int[numBitmaps][];
    for (int i = 0; i < numBitmaps; i++) {
      switch (shape) {
        case "sparse":
          values[i] = new int[3];
          for (int j = 0; j < values[i].length; j++) {
            values[i][j] = 1 + random.nextInt(Integer.MAX_VALUE - 1);
          }
          break;
        case "clustered":
          values[i] = new int[200];
          for (int j = 0; j < values[i].length; j++) {
            values[i][j] = 1 + random.nextInt(1 << 20);
          }
          break;
        default:
          final int start = 1 + random.nextInt(1 << 22);
          values[i] = new int[4096];
          for (int j = 0; j < values[i].length; j++) {
            values[i][j] = start + j;
          }
          break;
      }
    }

    final byte[][] stored = new byte[numBitmaps][];
    offsets = new int[numBitmaps];
    lengths = new int[numBitmaps];
    int total = 0;
    long exactTotal = 0;
    for (int i = 0; i < numBitmaps; i++) {
      final Object counter = impl.build(values[i]);
      stored[i] = impl.toStored(counter);
      exactTotal += impl.exactSize(counter);
      offsets[i] = total;
      lengths[i] = stored[i].length;
      total += lengths[i];
    }
    column = ByteBuffer.allocateDirect(total);
    for (byte[] bytes : stored) {
      column.put(bytes);
    }
    System.out.println("SIZE variant=" + variant + " shape=" + shape + " numBitmaps=" + numBitmaps
                       + " storedBytes=" + total + " serializedBytes=" + exactTotal);

    rowGroup = new int[NUM_ROWS];
    rowToBitmap = new int[NUM_ROWS];
    rowValues = new long[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      rowGroup[i] = random.nextInt(NUM_GROUPS);
      rowToBitmap[i] = random.nextInt(numBitmaps);
      rowValues[i] = values[rowToBitmap[i]][0];
    }
  }

  private Object read(final int i)
  {
    final ByteBuffer view = column.duplicate();
    view.position(offsets[i]);
    return impl.read(view, lengths[i]);
  }

  private Object mergeAll()
  {
    final Object accumulator = impl.newAccumulator();
    for (int i = 0; i < numBitmaps; i++) {
      impl.fold(accumulator, read(i));
    }
    return accumulator;
  }

  /**
   * Reading the stored values only, no merging.
   */
  @Benchmark
  public void readValues(final Blackhole blackhole)
  {
    for (int i = 0; i < numBitmaps; i++) {
      blackhole.consume(read(i));
    }
  }

  /**
   * Read every value and fold it into one accumulator, then read the cardinality: the core of a merge query.
   */
  @Benchmark
  public void readFoldCardinality(final Blackhole blackhole)
  {
    blackhole.consume(impl.cardinality(mergeAll()));
  }

  /**
   * A merged value that is sent on to another node: read, fold, then serialize.
   */
  @Benchmark
  public void readFoldSerialize(final Blackhole blackhole)
  {
    blackhole.consume(impl.toStored(mergeAll()));
  }

  /**
   * GroupBy style merge: rows read from the column hit random groups of a BufferAggregator, then every group is read.
   */
  @Benchmark
  public void mergeBufferAggregator(final Blackhole blackhole)
  {
    final int[] current = new int[1];
    final BufferAggregator aggregator = impl.mergeAggregator(
        new ObjectColumnSelector<Object>()
        {
          @Override
          public Object getObject()
          {
            return read(current[0]);
          }

          @Override
          public Class<Object> classOfObject()
          {
            return Object.class;
          }

          @Override
          public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
          {
          }
        }
    );
    final ByteBuffer buf = ByteBuffer.allocate(8 * NUM_GROUPS);
    for (int g = 0; g < NUM_GROUPS; g++) {
      aggregator.init(buf, g * 8);
    }
    for (int i = 0; i < NUM_ROWS; i++) {
      current[0] = rowToBitmap[i];
      aggregator.aggregate(buf, rowGroup[i] * 8);
    }
    long total = 0;
    for (int g = 0; g < NUM_GROUPS; g++) {
      total += impl.cardinality(aggregator.get(buf, g * 8));
    }
    aggregator.close();
    blackhole.consume(total);
  }

  /**
   * Building bitmaps from raw LONG values with a BufferAggregator, one value per row.
   */
  @Benchmark
  public void buildBufferAggregator(final Blackhole blackhole)
  {
    final long[] current = new long[1];
    final BufferAggregator aggregator = impl.buildAggregator(
        new BaseLongColumnValueSelector()
        {
          @Override
          public long getLong()
          {
            return current[0];
          }

          @Override
          public boolean isNull()
          {
            return false;
          }

          @Override
          public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
          {
          }
        }
    );
    final ByteBuffer buf = ByteBuffer.allocate(8 * NUM_GROUPS);
    for (int g = 0; g < NUM_GROUPS; g++) {
      aggregator.init(buf, g * 8);
    }
    for (int i = 0; i < NUM_ROWS; i++) {
      current[0] = rowValues[i];
      aggregator.aggregate(buf, rowGroup[i] * 8);
    }
    long total = 0;
    for (int g = 0; g < NUM_GROUPS; g++) {
      total += impl.cardinality(aggregator.get(buf, g * 8));
    }
    aggregator.close();
    blackhole.consume(total);
  }

  /**
   * Building the bitmap of every row from its raw values and serializing it, as ingestion does when it persists.
   */
  @Benchmark
  public void buildAndSerializeRows(final Blackhole blackhole)
  {
    for (int i = 0; i < numBitmaps; i++) {
      blackhole.consume(impl.toStored(impl.build(values[i])));
    }
  }

  /**
   * What differs between the two variants.
   */
  private interface Variant
  {
    Object build(int[] values);

    /**
     * The bytes that are stored in a column.
     */
    byte[] toStored(Object counter);

    /**
     * The size of the serialized bitmap itself.
     */
    int exactSize(Object counter);

    Object read(ByteBuffer buffer, int numBytes);

    Object newAccumulator();

    void fold(Object accumulator, Object other);

    long cardinality(Object counter);

    BufferAggregator mergeAggregator(ColumnValueSelector<Object> selector);

    BufferAggregator buildAggregator(BaseLongColumnValueSelector selector);
  }

  private static class Variant32 implements Variant
  {
    private final Bitmap32ExactCountObjectStrategy strategy = new Bitmap32ExactCountObjectStrategy();

    @Override
    public Object build(final int[] values)
    {
      final RoaringBitmap32Counter counter = new RoaringBitmap32Counter();
      for (int value : values) {
        counter.add(value);
      }
      return counter;
    }

    @Override
    public byte[] toStored(final Object counter)
    {
      return strategy.toBytes((Bitmap32) counter);
    }

    @Override
    public int exactSize(final Object counter)
    {
      return ((Bitmap32) counter).toByteBuffer().remaining();
    }

    @Override
    public Object read(final ByteBuffer buffer, final int numBytes)
    {
      return strategy.fromByteBuffer(buffer, numBytes);
    }

    @Override
    public Object newAccumulator()
    {
      return new RoaringBitmap32Counter();
    }

    @Override
    public void fold(final Object accumulator, final Object other)
    {
      ((Bitmap32) accumulator).fold((Bitmap32) other);
    }

    @Override
    public long cardinality(final Object counter)
    {
      return ((Bitmap32) counter).getCardinality();
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public BufferAggregator mergeAggregator(final ColumnValueSelector<Object> selector)
    {
      return new Bitmap32ExactCountMergeBufferAggregator((ColumnValueSelector) selector);
    }

    @Override
    public BufferAggregator buildAggregator(final BaseLongColumnValueSelector selector)
    {
      return new Bitmap32ExactCountBuildBufferAggregator(selector);
    }
  }

  private static class Variant64 implements Variant
  {
    private final Bitmap64ExactCountObjectStrategy strategy = new Bitmap64ExactCountObjectStrategy();

    @Override
    public Object build(final int[] values)
    {
      final RoaringBitmap64Counter counter = new RoaringBitmap64Counter();
      for (int value : values) {
        counter.add(value);
      }
      return counter;
    }

    @Override
    public byte[] toStored(final Object counter)
    {
      return strategy.toBytes((Bitmap64) counter);
    }

    @Override
    public int exactSize(final Object counter)
    {
      return ((Bitmap64) counter).toByteBuffer().remaining();
    }

    @Override
    public Object read(final ByteBuffer buffer, final int numBytes)
    {
      return strategy.fromByteBuffer(buffer, numBytes);
    }

    @Override
    public Object newAccumulator()
    {
      return new RoaringBitmap64Counter();
    }

    @Override
    public void fold(final Object accumulator, final Object other)
    {
      ((Bitmap64) accumulator).fold((Bitmap64) other);
    }

    @Override
    public long cardinality(final Object counter)
    {
      return ((Bitmap64) counter).getCardinality();
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public BufferAggregator mergeAggregator(final ColumnValueSelector<Object> selector)
    {
      return new Bitmap64ExactCountMergeBufferAggregator((ColumnValueSelector) selector);
    }

    @Override
    public BufferAggregator buildAggregator(final BaseLongColumnValueSelector selector)
    {
      return new Bitmap64ExactCountBuildBufferAggregator(selector);
    }
  }
}
