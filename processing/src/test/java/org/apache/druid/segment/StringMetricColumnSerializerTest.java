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

import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.io.smoosh.FileSmoosher;
import org.apache.druid.java.util.common.io.smoosh.SmooshedFileMapper;
import org.apache.druid.query.monomorphicprocessing.RuntimeShapeInspector;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.column.ColumnDescriptor;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.StringEncodingStrategy;
import org.apache.druid.segment.column.StringUtf8DictionaryEncodedColumn;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.CompressionStrategy;
import org.apache.druid.segment.file.SegmentFileChannel;
import org.apache.druid.segment.vector.NoFilterVectorOffset;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class StringMetricColumnSerializerTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void testNullEmptyRepeatedAndUnicodeStrings() throws IOException
  {
    final List<String> values = Arrays.asList(
        null,
        "",
        "banana",
        "apple",
        "banana",
        null,
        "",
        "😀",
        "\uE000",
        "αβγ",
        "😀"
    );

    verifyRoundTrip(values, IndexSpec.getDefault().getEffectiveSpec());
  }

  @Test
  public void testAllNullInput() throws IOException
  {
    final List<String> values = Arrays.asList(null, null, null);
    verifyRoundTrip(values, IndexSpec.getDefault().getEffectiveSpec());
  }

  @Test
  public void testZeroRowInput() throws IOException
  {
    verifyRoundTrip(Collections.emptyList(), IndexSpec.getDefault().getEffectiveSpec());
  }

  @Test
  public void testFrontCodedAndUncompressedEncodings() throws IOException
  {
    final List<String> values = Arrays.asList("a", "ab", "abc", "", null, "😀", "\uE000", "z");

    final IndexSpec frontCodedUncompressed = IndexSpec
        .builder()
        .withDimensionCompression(CompressionStrategy.UNCOMPRESSED)
        .withStringDictionaryEncoding(new StringEncodingStrategy.FrontCoded(4, (byte) 1))
        .build()
        .getEffectiveSpec();
    verifyRoundTrip(values, frontCodedUncompressed);

    final IndexSpec utf8Compressed = IndexSpec
        .builder()
        .withDimensionCompression(CompressionStrategy.LZ4)
        .withStringDictionaryEncoding(new StringEncodingStrategy.Utf8())
        .build()
        .getEffectiveSpec();
    verifyRoundTrip(values, utf8Compressed);
  }

  @Test
  public void testHighCardinality() throws IOException
  {
    final int count = 100_000;
    final List<String> values = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      values.add(StringUtils.format("val_%06d", count - i));
    }
    verifyRoundTrip(values, IndexSpec.getDefault().getEffectiveSpec());
  }

  @Test
  public void testRepeatedGetSerializedSizeAndLifecycleValidation() throws IOException
  {
    final File tmpDir = temporaryFolder.newFolder();
    try (
        final Closer closer = Closer.create();
        final SegmentWriteOutMedium writeOutMedium =
            OffHeapMemorySegmentWriteOutMediumFactory.instance().makeSegmentWriteOutMedium(tmpDir)
    ) {
      final StringMetricColumnSerializer serializer = new StringMetricColumnSerializer(
          "metric_col",
          writeOutMedium,
          "metric_col",
          IndexSpec.getDefault().getEffectiveSpec()
      );
      final SettableStringSelector selector = new SettableStringSelector();
      selector.set("a");

      // Serialize before open() fails
      Assertions.assertThrows(IllegalStateException.class, () -> serializer.serialize(selector));

      serializer.open();
      serializer.serialize(selector);
      selector.set("b");
      serializer.serialize(selector);

      final long size1 = serializer.getSerializedSize();
      final long size2 = serializer.getSerializedSize();
      Assertions.assertEquals(size1, size2);

      // Serialize after finalization fails
      Assertions.assertThrows(IllegalStateException.class, () -> serializer.serialize(selector));

      final File smooshDir = temporaryFolder.newFolder();
      try (final FileSmoosher smoosher = new FileSmoosher(smooshDir)) {
        try (final SegmentFileChannel channel = smoosher.addWithChannel("metric_col", size1)) {
          serializer.writeTo(channel, smoosher);
        }
      }

      try (final SmooshedFileMapper mapper = closer.register(SmooshedFileMapper.load(smooshDir))) {
        final ColumnDescriptor descriptor = new DefaultObjectMapper().readValue(
            new DefaultObjectMapper().writeValueAsBytes(
                ColumnDescriptor.builder()
                                .setValueType(ValueType.STRING)
                                .setHasMultipleValues(false)
                                .addSerde(serializer.getColumnPartSerde())
                                .build()
            ),
            ColumnDescriptor.class
        );
        Assertions.assertNotNull(descriptor);
        final ColumnHolder holder = descriptor.read(Objects.requireNonNull(mapper.mapFile("metric_col")), ColumnConfig.DEFAULT, mapper, null);
        Assertions.assertEquals(ValueType.STRING, holder.getCapabilities().getType());
      }
    }
  }

  private void verifyRoundTrip(final List<String> values, final IndexSpec indexSpec) throws IOException
  {
    final File tmpDir = temporaryFolder.newFolder();
    final File smooshDir = temporaryFolder.newFolder();
    final ColumnDescriptor descriptor;

    try (
        final Closer closer = Closer.create();
        final SegmentWriteOutMedium writeOutMedium =
            OffHeapMemorySegmentWriteOutMediumFactory.instance().makeSegmentWriteOutMedium(tmpDir)
    ) {
      closer.register(writeOutMedium);
      final StringMetricColumnSerializer serializer = new StringMetricColumnSerializer(
          "metric_col",
          writeOutMedium,
          "metric_col",
          indexSpec
      );
      serializer.open();

      final SettableStringSelector selector = new SettableStringSelector();
      for (final String value : values) {
        selector.set(value);
        serializer.serialize(selector);
      }

      final long serializedSize = serializer.getSerializedSize();
      Assertions.assertEquals(serializedSize, serializer.getSerializedSize());

      descriptor = ColumnDescriptor.builder()
                                   .setValueType(ValueType.STRING)
                                   .setHasMultipleValues(false)
                                   .addSerde(serializer.getColumnPartSerde())
                                   .build();

      try (final FileSmoosher smoosher = new FileSmoosher(smooshDir)) {
        try (final SegmentFileChannel channel = smoosher.addWithChannel("metric_col", serializedSize)) {
          serializer.writeTo(channel, smoosher);
        }
      }
    }

    // Re-serialize descriptor through Jackson to verify serde metadata round-trip
    final DefaultObjectMapper jsonMapper = new DefaultObjectMapper();
    final ColumnDescriptor deserializedDescriptor = jsonMapper.readValue(
        jsonMapper.writeValueAsBytes(descriptor),
        ColumnDescriptor.class
    );

    try (final SmooshedFileMapper mapper = SmooshedFileMapper.load(smooshDir)) {
      final ByteBuffer columnBuffer = mapper.mapFile("metric_col");
      final ColumnHolder holder = deserializedDescriptor.read(Objects.requireNonNull(columnBuffer), ColumnConfig.DEFAULT, mapper, null);
      Assertions.assertEquals(ValueType.STRING, holder.getCapabilities().getType());
      Assertions.assertFalse(holder.getCapabilities().hasMultipleValues().isTrue());

      try (final StringUtf8DictionaryEncodedColumn column = (StringUtf8DictionaryEncodedColumn) holder.getColumn()) {
        Assertions.assertEquals(values.size(), column.length());

        // Verify ColumnValueSelector
        final SimpleAscendingOffset offset = new SimpleAscendingOffset(values.size());
        final ColumnValueSelector<?> valueSelector = column.makeColumnValueSelector(offset);
        final DimensionSelector dimSelector = column.makeDimensionSelector(offset, null);
        for (String value : values) {
          Assertions.assertEquals(value, valueSelector.getObject());
          Assertions.assertEquals(value, dimSelector.getObject());
          offset.increment();
        }

        // Verify SingleValueDimensionVectorSelector
        if (!values.isEmpty()) {
          final NoFilterVectorOffset vectorOffset = new NoFilterVectorOffset(512, 0, values.size());
          final SingleValueDimensionVectorSelector vectorSelector =
              column.makeSingleValueDimensionVectorSelector(vectorOffset);
          int idx = 0;
          while (!vectorOffset.isDone()) {
            final int[] ids = vectorSelector.getRowVector();
            for (int i = 0; i < vectorOffset.getCurrentVectorSize(); i++) {
              Assertions.assertEquals(values.get(idx++), vectorSelector.lookupName(ids[i]));
            }
            vectorOffset.advance();
          }
          Assertions.assertEquals(values.size(), idx);
        }
      }
    }
  }

  private static final class SettableStringSelector extends ObjectColumnSelector<String>
  {
    @Nullable
    private String value;

    public void set(final String value)
    {
      this.value = value;
    }

    @Override
    @Nullable
    public String getObject()
    {
      return value;
    }

    @Override
    public Class<String> classOfObject()
    {
      return String.class;
    }

    @Override
    public void inspectRuntimeShape(final RuntimeShapeInspector inspector)
    {
      // no-op
    }
  }
}
