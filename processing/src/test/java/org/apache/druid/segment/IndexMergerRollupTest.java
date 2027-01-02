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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.StringMaxAggregatorFactory;
import org.apache.druid.query.aggregation.StringMinAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.DoubleFirstAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.FloatFirstAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.LongFirstAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.first.StringFirstAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.DoubleLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.FloatLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.LongLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.StringLastAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.data.IncrementalIndexTest;
import org.apache.druid.segment.incremental.IncrementalIndex;
import org.apache.druid.segment.serde.NoIndexesColumnIndexSupplier;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.writeout.OffHeapMemorySegmentWriteOutMediumFactory;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class IndexMergerRollupTest extends InitializedNullHandlingTest
{

  private IndexMerger indexMerger;
  private IndexIO indexIO;
  private IndexSpec indexSpec;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @BeforeEach
  public void setUp()
  {
    indexMerger = TestHelper
        .getTestIndexMergerV9(OffHeapMemorySegmentWriteOutMediumFactory.instance());
    indexIO = TestHelper.getTestIndexIO();
    indexSpec = IndexSpec.getDefault();
  }

  private void testFirstLastRollup(
      AggregatorFactory[] aggregatorFactories
  ) throws Exception
  {
    List<Map<String, Object>> eventsList = Arrays.asList(
        new HashMap<>(
            ImmutableMap.of(
                "d", "d1",
                "m", "m2",
                "l", 124L,
                "f", 124.0F,
                "dl", 124.5D
            )),
        new HashMap<>(
            ImmutableMap.of(
                "d", "d1",
                "m", "m2",
                "l", 124L,
                "f", 124.0F,
                "dl", 124.5D
            ))
    );

    final File tempDir = temporaryFolder.newFolder("rollup");

    List<QueryableIndex> indexes = new ArrayList<>();
    Instant time = Instant.now();

    for (Map<String, Object> events : eventsList) {
      IncrementalIndex toPersist = IncrementalIndexTest.createIndex(aggregatorFactories);

      toPersist.add(new MapBasedInputRow(time.toEpochMilli(), ImmutableList.of("d"), events));
      indexes.add(indexIO.loadIndex(indexMerger.persist(toPersist, tempDir, indexSpec, null)));
    }

    File indexFile = indexMerger
        .mergeQueryableIndex(indexes, true, aggregatorFactories, tempDir, indexSpec, null, -1);
    try (QueryableIndex mergedIndex = indexIO.loadIndex(indexFile)) {
      Assertions.assertEquals(1, mergedIndex.getNumRows(), "Number of rows should be 1");
    }
  }

  @Test
  public void testFirstRollup() throws Exception
  {
    AggregatorFactory[] aggregatorFactories = new AggregatorFactory[]{
        new StringFirstAggregatorFactory("m", "m", null, 1024),
        new LongFirstAggregatorFactory("l", "l", null),
        new FloatFirstAggregatorFactory("f", "f", null),
        new DoubleFirstAggregatorFactory("dl", "dl", null),
    };
    testFirstLastRollup(aggregatorFactories);
  }

  @Test
  public void testLastRollup() throws Exception
  {
    AggregatorFactory[] aggregatorFactories = new AggregatorFactory[]{
        new StringLastAggregatorFactory("m", "m", null, 1024),
        new LongLastAggregatorFactory("l", "l", null),
        new FloatLastAggregatorFactory("f", "f", null),
        new DoubleLastAggregatorFactory("dl", "dl", null),
    };
    testFirstLastRollup(aggregatorFactories);
  }

  @Test
  public void testStringMinMaxRollupAndMerge() throws Exception
  {
    final AggregatorFactory[] aggregatorFactories = new AggregatorFactory[]{
        new StringMinAggregatorFactory("min_m", "m"),
        new StringMaxAggregatorFactory("max_m", "m")
    };

    final File tempDir = temporaryFolder.newFolder("string_minmax_rollup");
    final long timestamp = 1_700_000_000_000L;

    final IncrementalIndex index1 = IncrementalIndexTest.createIndex(aggregatorFactories);
    index1.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k1", "m", "banana")));
    index1.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k1", "m", "apple")));
    index1.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k2")));
    index1.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k3", "m", "😀")));

    final IncrementalIndex index2 = IncrementalIndexTest.createIndex(aggregatorFactories);
    index2.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k1", "m", "")));
    index2.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k1")));
    index2.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k2")));
    index2.add(new MapBasedInputRow(timestamp, ImmutableList.of("d"), ImmutableMap.of("d", "k3", "m", "\uE000")));

    final List<QueryableIndex> indexes = new ArrayList<>();
    indexes.add(indexIO.loadIndex(indexMerger.persist(index1, new File(tempDir, "s1"), indexSpec, null)));
    indexes.add(indexIO.loadIndex(indexMerger.persist(index2, new File(tempDir, "s2"), indexSpec, null)));

    final File mergedDir = indexMerger.mergeQueryableIndex(
        indexes,
        true,
        aggregatorFactories,
        new File(tempDir, "merged"),
        indexSpec,
        null,
        -1
    );

    try (QueryableIndex mergedIndex = indexIO.loadIndex(mergedDir)) {
      Assertions.assertEquals(3, mergedIndex.getNumRows());
      Assertions.assertEquals(ColumnType.STRING, Objects.requireNonNull(mergedIndex.getColumnHolder("min_m")).getCapabilities().toColumnType());
      Assertions.assertEquals(ColumnType.STRING, Objects.requireNonNull(mergedIndex.getColumnHolder("max_m")).getCapabilities().toColumnType());
      Assertions.assertInstanceOf(
          NoIndexesColumnIndexSupplier.class,
          Objects.requireNonNull(mergedIndex.getColumnHolder("min_m")).getIndexSupplier()
      );
      // Metrics must not be registered in availableDimensions
      Assertions.assertEquals(ImmutableList.of("d"), ImmutableList.copyOf(mergedIndex.getAvailableDimensions()));

      final QueryableIndexCursorFactory cursorFactory = new QueryableIndexCursorFactory(mergedIndex);

      // Non-vectorized scan
      try (final CursorHolder holder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
        final Cursor cursor = holder.asCursor();
        Assertions.assertNotNull(cursor);
        final DimensionSelector dSel = cursor.getColumnSelectorFactory()
                                             .makeDimensionSelector(DefaultDimensionSpec.of("d"));
        final ColumnValueSelector<?> minSel = cursor.getColumnSelectorFactory().makeColumnValueSelector("min_m");
        final ColumnValueSelector<?> maxSel = cursor.getColumnSelectorFactory().makeColumnValueSelector("max_m");
        final DimensionSelector minDimSel = cursor.getColumnSelectorFactory()
                                                  .makeDimensionSelector(DefaultDimensionSpec.of("min_m"));

        final Map<String, String> mins = new HashMap<>();
        final Map<String, String> maxs = new HashMap<>();
        final Map<String, String> minDims = new HashMap<>();
        while (!cursor.isDone()) {
          final String key = String.valueOf(dSel.getObject());
          mins.put(key, (String) minSel.getObject());
          maxs.put(key, (String) maxSel.getObject());
          minDims.put(key, (String) minDimSel.getObject());
          cursor.advance();
        }

        Assertions.assertEquals("", mins.get("k1"));
        Assertions.assertEquals("banana", maxs.get("k1"));
        Assertions.assertEquals("", minDims.get("k1"));

        Assertions.assertNull(mins.get("k2"));
        Assertions.assertTrue(mins.containsKey("k2"));
        Assertions.assertNull(maxs.get("k2"));
        Assertions.assertNull(minDims.get("k2"));

        // String.compareTo ordering: surrogate pair "😀" (0xD83D) < "\uE000" (0xE000)
        Assertions.assertEquals("😀", mins.get("k3"));
        Assertions.assertEquals("\uE000", maxs.get("k3"));
      }

      // SelectorFilter on STRING metric column (tests NO_BITMAP_INDEX fallback to scan)
      final CursorBuildSpec filteredSpec = CursorBuildSpec
          .builder()
          .setFilter(new SelectorDimFilter("max_m", "banana", null).toFilter())
          .build();
      try (final CursorHolder holder = cursorFactory.makeCursorHolder(filteredSpec)) {
        final Cursor cursor = holder.asCursor();
        Assertions.assertNotNull(cursor);
        final DimensionSelector dSel = cursor.getColumnSelectorFactory()
                                             .makeDimensionSelector(DefaultDimensionSpec.of("d"));
        Assertions.assertFalse(cursor.isDone());
        Assertions.assertEquals("k1", dSel.getObject());
        cursor.advance();
        Assertions.assertTrue(cursor.isDone());
      }

      // Vectorized scan
      try (final CursorHolder holder = cursorFactory.makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
        Assertions.assertTrue(holder.canVectorize());
        final VectorCursor vectorCursor = holder.asVectorCursor();
        Assertions.assertNotNull(vectorCursor);
        final SingleValueDimensionVectorSelector dVec =
            vectorCursor.getColumnSelectorFactory().makeSingleValueDimensionSelector(DefaultDimensionSpec.of("d"));
        final SingleValueDimensionVectorSelector minVec =
            vectorCursor.getColumnSelectorFactory().makeSingleValueDimensionSelector(DefaultDimensionSpec.of("min_m"));

        final Map<String, String> vecMins = new HashMap<>();
        while (!vectorCursor.isDone()) {
          final int[] dIds = dVec.getRowVector();
          final int[] minIds = minVec.getRowVector();
          for (int i = 0; i < vectorCursor.getCurrentVectorSize(); i++) {
            vecMins.put(dVec.lookupName(dIds[i]), minVec.lookupName(minIds[i]));
          }
          vectorCursor.advance();
        }
        Assertions.assertEquals("", vecMins.get("k1"));
        Assertions.assertNull(vecMins.get("k2"));
        Assertions.assertTrue(vecMins.containsKey("k2"));
        Assertions.assertEquals("😀", vecMins.get("k3"));
      }
    }
    finally {
      for (final QueryableIndex index : indexes) {
        index.close();
      }
    }
  }
}
