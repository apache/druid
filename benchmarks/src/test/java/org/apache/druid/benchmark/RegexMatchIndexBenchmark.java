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

import com.google.common.collect.ImmutableMap;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.DefaultBitmapResultFactory;
import org.apache.druid.query.filter.ColumnIndexSelector;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.RegexDimFilter;
import org.apache.druid.query.filter.SearchQueryDimFilter;
import org.apache.druid.query.search.ContainsSearchQuerySpec;
import org.apache.druid.segment.data.BitmapSerdeFactory;
import org.apache.druid.segment.data.FrontCodedIndexed;
import org.apache.druid.segment.data.FrontCodedIndexedWriter;
import org.apache.druid.segment.data.GenericIndexed;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.serde.StringUtf8ColumnIndexSupplier;
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMedium;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Measures bitmap index computation for regex-style filters (REGEXP_LIKE, LIKE, CONTAINS_STRING, ICONTAINS_STRING) on a
 * string column with a path-like dictionary. Each dictionary value appears in exactly one row.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class RegexMatchIndexBenchmark
{
  private static final String DIM = "dim";
  private static final String[] TOP = {"api", "static", "admin", "internal"};
  private static final String[] SERVICES = {"orders", "users", "billing", "search", "inventory", "auth"};
  private static final String[] EXTENSIONS = {".json", ".xml", ".html", ""};

  /**
   * One in this many values contains the rare literal "timeout".
   */
  private static final int RARE_EVERY = 1000;

  private static final Map<String, DimFilter> FILTERS = ImmutableMap.<String, DimFilter>builder()
      .put("regexExact", new RegexDimFilter(DIM, "^/api/v2/orders/00000042\\.json\\z", null))
      .put("regexPrefix", new RegexDimFilter(DIM, "^/api/v2/.*", null))
      .put("regexPrefixMore", new RegexDimFilter(DIM, "^/api/.*\\.json\\z", null))
      .put("regexContainsRare", new RegexDimFilter(DIM, ".*timeout.*", null))
      .put("regexContainsCommon", new RegexDimFilter(DIM, "json", null))
      .put("regexContainsPlain", new RegexDimFilter(DIM, "timeout", null))
      .put("regexRequiredLiterals", new RegexDimFilter(DIM, "timeout/\\d+\\.json", null))
      .put("regexUnsupported", new RegexDimFilter(DIM, "[a-z]+\\d{3}", null))
      .put("likePrefix", new LikeDimFilter(DIM, "/api/v2/%", null, null))
      .put("likeContains", new LikeDimFilter(DIM, "%timeout%", null, null))
      .put("likeMulti", new LikeDimFilter(DIM, "/api/%orders%.json", null, null))
      .put("likePrefixSuffix", new LikeDimFilter(DIM, "/api/v2/%.json", null, null))
      .put("likeSuffix", new LikeDimFilter(DIM, "%.json", null, null))
      .put("likeContainsMulti", new LikeDimFilter(DIM, "%orders%timeout%", null, null))
      .put("contains", new SearchQueryDimFilter(DIM, new ContainsSearchQuerySpec("timeout", true), null))
      .put("icontains", new SearchQueryDimFilter(DIM, new ContainsSearchQuerySpec("TIMEOUT", false), null))
      .put("notRegexPrefix", new NotDimFilter(new RegexDimFilter(DIM, "^/api/v2/.*", null)))
      .put("notRegexContainsRare", new NotDimFilter(new RegexDimFilter(DIM, ".*timeout.*", null)))
      .put("notLikePrefix", new NotDimFilter(new LikeDimFilter(DIM, "/api/v2/%", null, null)))
      .put("notLikeContains", new NotDimFilter(new LikeDimFilter(DIM, "%timeout%", null, null)))
      .build();

  @Param({"100000", "1000000"})
  int cardinality;

  @Param({"generic", "frontCoded"})
  String encoding;

  @Param({
      "regexExact",
      "regexPrefix",
      "regexPrefixMore",
      "regexContainsRare",
      "regexContainsCommon",
      "regexContainsPlain",
      "regexRequiredLiterals",
      "regexUnsupported",
      "likePrefix",
      "likeContains",
      "likeMulti",
      "likePrefixSuffix",
      "likeSuffix",
      "likeContainsMulti",
      "contains",
      "icontains",
      "notRegexPrefix",
      "notRegexContainsRare",
      "notLikePrefix",
      "notLikeContains"
  })
  String filterName;

  ColumnIndexSelector selector;
  Filter filter;

  @Setup
  public void setup() throws IOException
  {
    final BitmapFactory bitmapFactory = new RoaringBitmapFactory();
    final BitmapSerdeFactory serdeFactory = RoaringBitmapSerdeFactory.getInstance();
    final List<String> values = generateSortedValues(cardinality);

    final Supplier<Indexed<ByteBuffer>> dictionary;
    switch (encoding) {
      case "generic":
        final GenericIndexed<ByteBuffer> genericIndexed = GenericIndexed.fromIterable(
            () -> values.stream().map(StringUtils::toUtf8ByteBuffer).iterator(),
            GenericIndexed.UTF8_STRATEGY
        );
        dictionary = genericIndexed::singleThreaded;
        break;
      case "frontCoded":
        final FrontCodedIndexed frontCodedIndexed = makeFrontCoded(values).get();
        dictionary = () -> frontCodedIndexed;
        break;
      default:
        throw new IAE("unknown encoding[%s]", encoding);
    }

    final List<ImmutableBitmap> bitmapList = new ArrayList<>(values.size());
    for (int i = 0; i < values.size(); i++) {
      final MutableBitmap mutableBitmap = bitmapFactory.makeEmptyMutableBitmap();
      mutableBitmap.add(i);
      bitmapList.add(bitmapFactory.makeImmutableBitmap(mutableBitmap));
    }
    final GenericIndexed<ImmutableBitmap> bitmaps = GenericIndexed.fromIterable(
        bitmapList,
        serdeFactory.getObjectStrategy()
    );

    final int numRows = values.size();
    selector = new MockColumnIndexSelector(
        bitmapFactory,
        new StringUtf8ColumnIndexSupplier<>(bitmapFactory, dictionary::get, bitmaps, null)
    )
    {
      @Override
      public int getNumRows()
      {
        return numRows;
      }
    };

    final DimFilter dimFilter = FILTERS.get(filterName);
    if (dimFilter == null) {
      throw new IAE("unknown filter[%s]", filterName);
    }
    filter = dimFilter.toFilter();
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public ImmutableBitmap computeIndex()
  {
    final BitmapColumnIndex index = filter.getBitmapColumnIndex(selector);
    if (index == null) {
      throw new IllegalStateException("no index for filter " + filterName);
    }
    return index.computeBitmapResult(new DefaultBitmapResultFactory(selector.getBitmapFactory()), false);
  }

  /**
   * Generates distinct path-like values such as {@code /api/v2/orders/00001234.json}, sorted in UTF-8 byte order
   * (the values are ASCII, so {@link String} order matches).
   */
  private static List<String> generateSortedValues(int cardinality)
  {
    final Random random = new Random(42);
    final TreeSet<String> sorted = new TreeSet<>();
    for (int i = 0; i < cardinality; i++) {
      final String top = TOP[random.nextInt(TOP.length)];
      final int version = 1 + random.nextInt(3);
      final String service = SERVICES[random.nextInt(SERVICES.length)];
      final String extension = EXTENSIONS[random.nextInt(EXTENSIONS.length)];
      final String rare = i % RARE_EVERY == 0 ? "/timeout" : "";
      sorted.add(StringUtils.format("/%s/v%d/%s%s/%08d%s", top, version, service, rare, i, extension));
    }
    sorted.add("/api/v2/orders/00000042.json");
    return new ArrayList<>(sorted);
  }

  private static Supplier<FrontCodedIndexed> makeFrontCoded(List<String> sortedValues) throws IOException
  {
    final FrontCodedIndexedWriter writer = new FrontCodedIndexedWriter(
        new OnHeapMemorySegmentWriteOutMedium(),
        ByteOrder.nativeOrder(),
        16,
        FrontCodedIndexed.DEFAULT_VERSION
    );
    writer.open();
    for (String value : sortedValues) {
      writer.write(StringUtils.toUtf8(value));
    }
    final ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(writer.getSerializedSize()))
                                        .order(ByteOrder.nativeOrder());
    writer.writeTo(
        new WritableByteChannel()
        {
          @Override
          public int write(ByteBuffer src)
          {
            final int size = src.remaining();
            buffer.put(src);
            return size;
          }

          @Override
          public boolean isOpen()
          {
            return true;
          }

          @Override
          public void close()
          {
          }
        },
        null
    );
    buffer.flip();
    return FrontCodedIndexed.read(buffer, ByteOrder.nativeOrder());
  }
}
