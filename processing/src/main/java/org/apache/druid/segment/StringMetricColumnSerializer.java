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

import com.google.common.base.Preconditions;
import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.objects.Object2IntMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.column.StringEncodingStrategies;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.ColumnCapacityExceededException;
import org.apache.druid.segment.data.CompressedVSizeColumnarIntsSerializer;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.data.DictionaryWriter;
import org.apache.druid.segment.data.FixedIndexedIntWriter;
import org.apache.druid.segment.data.SingleValueColumnarIntsSerializer;
import org.apache.druid.segment.data.VSizeColumnarIntsSerializer;
import org.apache.druid.segment.file.SegmentFileBuilder;
import org.apache.druid.segment.serde.DictionaryEncodedColumnPartSerde;
import org.apache.druid.segment.serde.Serializer;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Single-pass {@link GenericColumnSerializer} for {@link ValueType#STRING} metric columns.
 * <p>
 * Stages per-row unsorted dictionary IDs in {@link FixedIndexedIntWriter} backed by {@link SegmentWriteOutMedium},
 * then sorts distinct strings, remaps row IDs, and delegates to {@link DictionaryEncodedColumnPartSerde} during
 * finalization.
 */
public class StringMetricColumnSerializer implements GenericColumnSerializer<Object>
{
  private static final int NULL_SENTINEL_ID = -1;

  private final String columnName;
  private final SegmentWriteOutMedium segmentWriteOutMedium;
  private final String filenameBase;
  private final IndexSpec indexSpec;

  @Nullable
  private FixedIndexedIntWriter unsortedIdsWriter;
  @Nullable
  private Object2IntMap<String> stringToUnsortedId;
  @Nullable
  private List<String> unsortedStrings;

  private boolean opened = false;
  private boolean finalized = false;
  private boolean hasNulls = false;
  private int numRows = 0;

  @Nullable
  private DictionaryEncodedColumnPartSerde columnPartSerde;
  @Nullable
  private Serializer delegateSerializer;

  public StringMetricColumnSerializer(
      final String columnName,
      final SegmentWriteOutMedium segmentWriteOutMedium,
      final String filenameBase,
      final IndexSpec indexSpec
  )
  {
    this.columnName = columnName;
    this.segmentWriteOutMedium = segmentWriteOutMedium;
    this.filenameBase = filenameBase;
    this.indexSpec = indexSpec;
  }

  @Override
  public void open() throws IOException
  {
    Preconditions.checkState(!opened, "Column[%s] serializer already opened", columnName);
    this.unsortedIdsWriter = new FixedIndexedIntWriter(segmentWriteOutMedium, false);
    this.unsortedIdsWriter.open();
    this.stringToUnsortedId = new Object2IntOpenHashMap<>();
    this.stringToUnsortedId.defaultReturnValue(NULL_SENTINEL_ID);
    this.unsortedStrings = new ArrayList<>();
    this.opened = true;
    this.finalized = false;
    this.hasNulls = false;
    this.numRows = 0;
  }

  @Override
  public void serialize(final ColumnValueSelector<?> selector) throws IOException
  {
    Preconditions.checkState(opened, "Column[%s] serializer is not open", columnName);
    Preconditions.checkState(!finalized, "Column[%s] serializer already finalized", columnName);

    if (numRows == Integer.MAX_VALUE) {
      throw new ColumnCapacityExceededException(columnName);
    }

    final String value = DimensionHandlerUtils.convertObjectToString(selector.getObject());
    if (value == null) {
      hasNulls = true;
      Objects.requireNonNull(unsortedIdsWriter).write(NULL_SENTINEL_ID);
    } else {
      int unsortedId = Objects.requireNonNull(stringToUnsortedId).getInt(value);
      if (unsortedId == NULL_SENTINEL_ID) {
        if (Objects.requireNonNull(unsortedStrings).size() >= Integer.MAX_VALUE - 1) {
          throw new ColumnCapacityExceededException(columnName);
        }
        unsortedId = unsortedStrings.size();
        unsortedStrings.add(value);
        stringToUnsortedId.put(value, unsortedId);
      }
      Objects.requireNonNull(unsortedIdsWriter).write(unsortedId);
    }
    numRows++;
  }

  @Override
  public long getSerializedSize() throws IOException
  {
    finalizeSerialization();
    return Objects.requireNonNull(delegateSerializer).getSerializedSize();
  }

  @Override
  public void writeTo(final WritableByteChannel channel, final SegmentFileBuilder fileBuilder) throws IOException
  {
    finalizeSerialization();
    Objects.requireNonNull(delegateSerializer).writeTo(channel, fileBuilder);
  }

  public DictionaryEncodedColumnPartSerde getColumnPartSerde() throws IOException
  {
    finalizeSerialization();
    return Preconditions.checkNotNull(columnPartSerde, "columnPartSerde");
  }

  private void finalizeSerialization() throws IOException
  {
    if (finalized) {
      return;
    }
    Preconditions.checkState(opened, "Column[%s] serializer is not open", columnName);

    final int numDistinctNonNull = Objects.requireNonNull(unsortedStrings).size();
    // DictionaryEncodedColumnPartSerde.Deserializer.read unconditionally calls dictionary.get(0),
    // so ensure at least a null entry exists for zero-row or all-null columns.
    final int nullOffset = (hasNulls || numRows == 0) ? 1 : 0;
    final int cardinality = numDistinctNonNull + nullOffset;

    final StringEncodingStrategy encodingStrategy = indexSpec.getStringDictionaryEncoding();
    final Integer[] sortedOrder = new Integer[numDistinctNonNull];
    for (int i = 0; i < numDistinctNonNull; i++) {
      sortedOrder[i] = i;
    }

    if (StringEncodingStrategy.FRONT_CODED.equals(Objects.requireNonNull(encodingStrategy).getType())) {
      final byte[][] utf8Bytes = new byte[numDistinctNonNull][];
      for (int i = 0; i < numDistinctNonNull; i++) {
        utf8Bytes[i] = StringUtils.toUtf8(unsortedStrings.get(i));
      }
      Arrays.sort(
          sortedOrder,
          (a, b) -> StringUtils.compareUtf8UsingJavaStringOrdering(utf8Bytes[a], utf8Bytes[b])
      );
    } else {
      Arrays.sort(sortedOrder, (a, b) -> Objects.requireNonNull(unsortedStrings).get(a).compareTo(unsortedStrings.get(b)));
    }

    final DictionaryWriter<String> dictionaryWriter = StringEncodingStrategies.getStringDictionaryWriter(
        encodingStrategy,
        segmentWriteOutMedium,
        StringUtils.format("%s.dim_values", filenameBase)
    );
    dictionaryWriter.open();

    final int[] unsortedToSortedId = new int[numDistinctNonNull];
    if (nullOffset == 1) {
      dictionaryWriter.write(null);
    }
    for (int i = 0; i < numDistinctNonNull; i++) {
      final int unsortedId = sortedOrder[i];
      dictionaryWriter.write(unsortedStrings.get(unsortedId));
      unsortedToSortedId[unsortedId] = i + nullOffset;
    }

    if (!dictionaryWriter.isSorted()) {
      throw new ISE("Dictionary for column[%s] is not sorted", columnName);
    }

    // Release distinct string structures before replaying row IDs.
    Objects.requireNonNull(stringToUnsortedId).clear();
    stringToUnsortedId = null;
    unsortedStrings.clear();
    unsortedStrings = null;

    final CompressionStrategy compressionStrategy = indexSpec.getDimensionCompression();
    final SingleValueColumnarIntsSerializer encodedValueSerializer;
    if (compressionStrategy != CompressionStrategy.UNCOMPRESSED) {
      encodedValueSerializer = CompressedVSizeColumnarIntsSerializer.create(
          columnName,
          segmentWriteOutMedium,
          StringUtils.format("%s.forward_dim", filenameBase),
          cardinality,
          Objects.requireNonNull(compressionStrategy),
          segmentWriteOutMedium.getCloser()
      );
    } else {
      encodedValueSerializer = new VSizeColumnarIntsSerializer(segmentWriteOutMedium, cardinality);
    }
    encodedValueSerializer.open();

    final IntIterator iterator = Objects.requireNonNull(unsortedIdsWriter).getIterator();
    while (iterator.hasNext()) {
      final int unsortedId = iterator.nextInt();
      if (unsortedId == NULL_SENTINEL_ID) {
        encodedValueSerializer.addValue(0);
      } else {
        encodedValueSerializer.addValue(unsortedToSortedId[unsortedId]);
      }
    }
    unsortedIdsWriter = null;

    this.columnPartSerde = DictionaryEncodedColumnPartSerde
        .serializerBuilder()
        .withDictionary(dictionaryWriter)
        .withValue(encodedValueSerializer, false, compressionStrategy != CompressionStrategy.UNCOMPRESSED)
        .withBitmapSerdeFactory(Objects.requireNonNull(indexSpec.getBitmapSerdeFactory()))
        .withBitmapIndex(null)
        .withByteOrder(IndexIO.BYTE_ORDER)
        .withColumnFormatSpec(indexSpec.getStringColumnFormatSpec())
        .build();
    this.delegateSerializer = this.columnPartSerde.getSerializer();
    this.finalized = true;
  }
}
