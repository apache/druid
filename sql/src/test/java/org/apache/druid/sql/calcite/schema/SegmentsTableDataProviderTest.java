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

package org.apache.druid.sql.calcite.schema;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Provider;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.segment.metadata.AvailableSegmentMetadata;
import org.apache.druid.segment.vector.VectorCursor;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.apache.druid.server.system.table.SegmentsTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableCursorFactory;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.timeline.CompactionState;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.SegmentStatusInCluster;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public class SegmentsTableDataProviderTest
{
  private static final DataSegment FOO_1 =
      DataSegment.builder(SegmentId.of("foo", Intervals.of("2000/2001"), "v1", null)).build();
  private static final DataSegment FOO_2 =
      DataSegment.builder(SegmentId.of("foo", Intervals.of("2001/2002"), "v1", null)).build();
  private static final DataSegment FOO_3 =
      DataSegment.builder(SegmentId.of("foo", Intervals.of("2002/2003"), "v1", null)).build();
  private static final DataSegment BAR_1 =
      DataSegment.builder(SegmentId.of("bar", Intervals.of("2000/2001"), "v1", null)).build();
  private static final DataSegment BAZ_1 =
      DataSegment.builder(SegmentId.of("baz", Intervals.of("2000/2001"), "v1", null)).build();

  private static final SystemTableColumnSelection ALL_COLUMNS =
      SystemTableColumnSelection.all(SegmentsTableDescriptor.ROW_SIGNATURE);

  /**
   * A datasource filter reaches both views, the Coordinator segments are fetched only when the rows are read, and
   * their response closes once its rows are read, for callers that don't close the iterator.
   */
  @Test
  public void testDatasourceFilterIsPushedIntoBothLocalViews()
  {
    final AtomicBoolean closed = new AtomicBoolean();
    final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
    final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
    Mockito.when(metadataView.getSegments(Set.of("foo")))
           .thenReturn(CloseableIterators.wrap(Collections.emptyIterator(), () -> closed.set(true)));
    Mockito.when(metadataCache.iterateSegmentMetadata(Set.of("foo"))).thenReturn(Collections.emptyIterator());

    final SegmentsTableDataProvider provider = new SegmentsTableDataProvider(
        (Provider<BrokerSegmentMetadataCache>) () -> metadataCache,
        metadataView,
        new DefaultObjectMapper()
    );
    final List<Filter> filters = List.of(new SelectorFilter("datasource", "foo"));
    final Iterable<Object[]> rows = rows(provider, filters, ALL_COLUMNS);
    Mockito.verify(metadataView, Mockito.never()).getSegments(ArgumentMatchers.any());

    Assertions.assertTrue(toRows(rows).isEmpty());
    Mockito.verify(metadataView).getSegments(Set.of("foo"));
    Mockito.verify(metadataCache).iterateSegmentMetadata(Set.of("foo"));
    Mockito.verify(metadataCache, Mockito.never()).getTotalSegments();
    Assertions.assertTrue(closed.get());
  }

  /**
   * Filters that allow no datasource return no rows without reading either view.
   */
  @Test
  public void testDisjointFiltersReadNoSegments()
  {
    final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
    final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
    final SegmentsTableDataProvider provider = new SegmentsTableDataProvider(
        () -> metadataCache,
        metadataView,
        new DefaultObjectMapper()
    );

    final List<Filter> filters =
        List.of(new SelectorFilter("datasource", "foo"), new SelectorFilter("datasource", "bar"));
    Assertions.assertTrue(toRows(rows(provider, filters, ALL_COLUMNS)).isEmpty());
    Mockito.verifyNoInteractions(metadataCache, metadataView);
  }

  /**
   * Each pass tracks its own published segments, so a segment no longer published shows up as available.
   */
  @Test
  public void testEachPassTracksItsOwnPublishedSegments()
  {
    final DataSegment segment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2000/2001"), "v1", null)
    ).build();
    final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
    final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
    Mockito.when(metadataView.getSegments((Set<String>) null))
           .thenReturn(
               CloseableIterators.withEmptyBaggage(
                   List.of(new SegmentStatusInCluster(segment, false, 1, 10L, false, true)).iterator()
               )
           )
           .thenReturn(CloseableIterators.withEmptyBaggage(Collections.emptyIterator()));
    Mockito.when(metadataCache.iterateSegmentMetadata(null)).thenAnswer(
        ignored -> List.of(
            AvailableSegmentMetadata.builder(segment, 0, Collections.emptySet(), null, 10).build()
        ).iterator()
    );
    Mockito.when(metadataCache.getTotalSegments()).thenReturn(1);

    final Iterable<Object[]> rows = rows(
        new SegmentsTableDataProvider(() -> metadataCache, metadataView, new DefaultObjectMapper()),
        Collections.emptyList(),
        ALL_COLUMNS
    );
    final int isPublished = SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("is_published");

    final List<Object[]> firstPass = toRows(rows);
    Assertions.assertEquals(1, firstPass.size());
    Assertions.assertEquals(1L, firstPass.get(0)[isPublished]);
    final List<Object[]> secondPass = toRows(rows);
    Assertions.assertEquals(1, secondPass.size());
    Assertions.assertEquals(0L, secondPass.get(0)[isPublished]);
  }

  /**
   * Filters on exact segment fields select segments before their rows are built, both for published segments and for
   * segments that are only available.
   */
  @Test
  public void testExactSegmentFieldsAreFilteredBeforeRowsAreBuilt()
  {
    final DataSegment matchingSegment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2000/2001"), "v1", null)
    ).build();
    final DataSegment otherSegment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2001/2002"), "v2", null)
    ).build();
    final List<DataSegment> segments = List.of(matchingSegment, otherSegment);
    final Map<String, String> filters = Map.of(
        "segment_id", matchingSegment.getId().toString(),
        "start", matchingSegment.getInterval().getStart().toString(),
        "end", matchingSegment.getInterval().getEnd().toString(),
        "version", matchingSegment.getVersion()
    );

    for (final boolean published : new boolean[]{true, false}) {
      final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
      final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
      Mockito.when(metadataView.getSegments((Set<String>) null)).thenAnswer(
          ignored -> CloseableIterators.withEmptyBaggage(
              published
              ? segments.stream().map(s -> new SegmentStatusInCluster(s, false, 1, 10L, false, true)).iterator()
              : Collections.emptyIterator()
          )
      );
      Mockito.when(metadataCache.iterateSegmentMetadata(null)).thenAnswer(
          ignored -> published
                     ? Collections.emptyIterator()
                     : segments.stream()
                               .map(s -> AvailableSegmentMetadata.builder(s, 0, Set.of(), null, 10).build())
                               .iterator()
      );
      Mockito.when(metadataCache.getTotalSegments()).thenReturn(segments.size());
      final SegmentsTableDataProvider provider = new SegmentsTableDataProvider(
          () -> metadataCache,
          metadataView,
          new DefaultObjectMapper()
      );

      for (final Map.Entry<String, String> filter : filters.entrySet()) {
        final String message = filter.getKey() + (published ? " of published segments" : " of available segments");
        final List<Object[]> rows = toRows(
            rows(provider, List.of(new SelectorFilter(filter.getKey(), filter.getValue())), ALL_COLUMNS)
        );
        Assertions.assertEquals(1, rows.size(), message);
        Assertions.assertEquals(matchingSegment.getId().toString(), rows.get(0)[0], message);
      }
    }
  }

  @Test
  public void testComplexColumnsUseBindableJsonRepresentation()
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final DataSegment segment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2000/2001"), "v", null)
    ).dimensions(List.of("dim1"))
                            .metrics(List.of("metric1"))
                            .build();
    final Object[] rawRow = new Object[SegmentsTableDescriptor.ROW_SIGNATURE.size()];
    rawRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("segment_id")] = segment.getId();
    rawRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("datasource")] = segment.getDataSource();
    rawRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("shard_spec")] = segment.getShardSpec();
    rawRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("dimensions")] = segment.getDimensions();
    rawRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("metrics")] = segment.getMetrics();

    final Object[] row = SegmentsTableDataProvider.projectRow(rawRow, null, mapper);

    Assertions.assertEquals(segment.getId().toString(), row[0]);
    Assertions.assertEquals("[\"dim1\"]", row[15]);
    Assertions.assertEquals("[\"metric1\"]", row[16]);
  }

  /**
   * A query that reads only some columns gets rows holding those columns and {@code datasource}, which rows are
   * authorized by, so JSON columns it doesn't read aren't serialized.
   */
  @Test
  public void testRowsHoldOnlyQueriedColumnsAndDatasource() throws Exception
  {
    final DataSegment segment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2000/2001"), "v1", null)
    ).dimensions(List.of("dim1")).build();
    final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
    final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
    final List<SegmentStatusInCluster> segments =
        List.of(new SegmentStatusInCluster(segment, false, 1, 10L, false, true));
    Mockito.when(metadataView.getSegments((Set<String>) null))
           .thenAnswer(ignored -> CloseableIterators.withEmptyBaggage(segments.iterator()));
    Mockito.when(metadataCache.iterateSegmentMetadata(null)).thenAnswer(ignored -> Collections.emptyIterator());
    final ObjectMapper mapper = Mockito.mock(ObjectMapper.class);

    final List<Object[]> rows = toRows(
        rows(
            new SegmentsTableDataProvider(() -> metadataCache, metadataView, mapper),
            Collections.emptyList(),
            SystemTableColumnSelection.of(
                SegmentsTableDescriptor.ROW_SIGNATURE,
                Set.of("segment_id"),
                new SegmentsTableDescriptor().getAuthorizationColumns()
            )
        )
    );

    final Object[] expectedRow = new Object[SegmentsTableDescriptor.ROW_SIGNATURE.size()];
    expectedRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("segment_id")] = segment.getId().toString();
    expectedRow[SegmentsTableDescriptor.ROW_SIGNATURE.indexOf("datasource")] = "foo";
    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(expectedRow, rows.get(0));
    Mockito.verify(mapper, Mockito.never()).writeValueAsString(Mockito.any());
  }

  /**
   * Row groups hold the same values as the Bindable implementation's rows, for every column and for a subset of
   * columns, however many rows a group holds.
   * A row group is refilled from group to group, so a column that one row sets and a later row leaves null, such as
   * {@code last_compaction_state}, must be cleared.
   */
  @Test
  public void testRowGroupsHoldTheSameValuesAsBindableRows() throws Exception
  {
    final DataSegment publishedSegment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2000/2001"), "v1", null)
    ).dimensions(List.of("dim1")).lastCompactionState(
        new CompactionState(null, null, null, null, null, null, null, null, null)
    ).build();
    final DataSegment publishedAndAvailableSegment = DataSegment.builder(
        SegmentId.of("foo", Intervals.of("2001/2002"), "v1", null)
    ).build();
    final DataSegment realtimeSegment = DataSegment.builder(
        SegmentId.of("bar", Intervals.of("2002/2003"), "v2", null)
    ).binaryVersion(9).build();
    // Follows the realtime segment, so a row group refilled with it must set binary_version back to null.
    final DataSegment realtimeSegmentWithoutBinaryVersion = DataSegment.builder(
        SegmentId.of("bar", Intervals.of("2003/2004"), "v2", null)
    ).build();
    final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
    final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
    Mockito.when(metadataView.getSegments((Set<String>) null)).thenAnswer(
        ignored -> CloseableIterators.withEmptyBaggage(
            List.of(
                new SegmentStatusInCluster(publishedSegment, false, 2, null, false, true),
                new SegmentStatusInCluster(publishedAndAvailableSegment, true, null, 5L, false, true)
            ).iterator()
        )
    );
    final AvailableSegmentMetadata publishedAndAvailable =
        AvailableSegmentMetadata.builder(publishedAndAvailableSegment, 0, Set.of(), null, 7).build();
    Mockito.when(metadataCache.getAvailableSegmentMetadata("foo", publishedAndAvailableSegment.getId()))
           .thenReturn(publishedAndAvailable);
    Mockito.when(metadataCache.iterateSegmentMetadata(null)).thenAnswer(
        ignored -> List.of(
            publishedAndAvailable,
            AvailableSegmentMetadata.builder(realtimeSegment, 1, Set.of(), null, 3).build(),
            AvailableSegmentMetadata.builder(realtimeSegmentWithoutBinaryVersion, 1, Set.of(), null, 4).build()
        ).iterator()
    );
    Mockito.when(metadataCache.getTotalSegments()).thenReturn(4);
    final ObjectMapper mapper = new DefaultObjectMapper();
    final SegmentsTableDataProvider provider = new SegmentsTableDataProvider(() -> metadataCache, metadataView, mapper);

    final List<SystemTableColumnSelection> columnSelections = List.of(
        ALL_COLUMNS,
        SystemTableColumnSelection.of(
            SegmentsTableDescriptor.ROW_SIGNATURE,
            Set.of("segment_id", "num_rows", "last_compaction_state", "binary_version"),
            new SegmentsTableDescriptor().getAuthorizationColumns()
        )
    );
    final List<Object[]> bindableRows = new ArrayList<>();
    try (Closer closer = Closer.create()) {
      SegmentsTableDataProvider.getRawRows(metadataCache, metadataView, null, closer)
                               .forEach(row -> bindableRows.add(SegmentsTableDataProvider.projectRow(row, null, mapper)));
    }
    Assertions.assertEquals(4, bindableRows.size());

    for (final SystemTableColumnSelection columns : columnSelections) {
      final List<Object[]> expectedRows = new ArrayList<>();
      for (final Object[] bindableRow : bindableRows) {
        final Object[] expectedRow = new Object[bindableRow.length];
        for (int column = 0; column < expectedRow.length; column++) {
          expectedRow[column] = columns.isRead(column) ? bindableRow[column] : null;
        }
        expectedRows.add(expectedRow);
      }
      for (final int maxRows : new int[]{1, 2, 3, 10}) {
        final List<Object[]> rows = toRows(
            SystemTableRowGroup.toRows(provider.getRowGroups(List.of(), columns, maxRows), columns)
        );
        Assertions.assertEquals(expectedRows.size(), rows.size(), columns + " in groups of " + maxRows);
        for (int i = 0; i < rows.size(); i++) {
          Assertions.assertArrayEquals(expectedRows.get(i), rows.get(i), columns + " in groups of " + maxRows);
        }
      }
    }
  }

  /**
   * Available segments that are also published aren't repeated, whatever order the published segments' datasources
   * come in, and available segments that aren't published are written, including those of a datasource without
   * published segments.
   */
  @Test
  public void testAvailableSegmentsThatArePublishedAreNotRepeated()
  {
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        SegmentsTableDescriptor.ROW_SIGNATURE,
        Set.of("segment_id", "is_published"),
        Set.of()
    );
    final int segmentId = SegmentsTableDescriptor.COL_SEGMENT_ID.index;
    final int isPublished = SegmentsTableDescriptor.COL_IS_PUBLISHED.index;

    final List<Object[]> rows = toRows(rows(interleavedSegmentsProvider(), List.of(), columns));

    final List<List<Object>> idsAndPublished = new ArrayList<>();
    for (final Object[] row : rows) {
      idsAndPublished.add(List.of(row[segmentId], row[isPublished]));
    }
    Assertions.assertEquals(
        List.of(
            List.of(FOO_1.getId().toString(), 1L),
            List.of(BAR_1.getId().toString(), 1L),
            List.of(FOO_2.getId().toString(), 1L),
            List.of(FOO_3.getId().toString(), 0L),
            List.of(BAZ_1.getId().toString(), 0L)
        ),
        idsAndPublished
    );
  }

  /**
   * A vectorized query reads the provider's refilled row groups without the rows the caller may not read, and reads
   * them all again after a reset.
   */
  @Test
  public void testVectorizedQueryReadsAuthorizedRowsOfRefilledRowGroups()
  {
    final SystemTableCursorFactory cursorFactory = new SystemTableCursorFactory(
        interleavedSegmentsProvider(),
        SegmentsTableDescriptor.ROW_SIGNATURE,
        new SegmentsTableDescriptor().getAuthorizationColumns(),
        new SystemTableAccess(row -> !"bar".equals(row[SegmentsTableDescriptor.COL_DATASOURCE.index]))
    );
    final CursorBuildSpec spec = CursorBuildSpec
        .builder()
        .setPhysicalColumns(Set.of("segment_id", "is_published"))
        .setQueryContext(QueryContext.of(QueryContext.ofMap(QueryContextParameters.VECTOR_SIZE, 2)))
        .build();
    final List<List<Object>> expected = List.of(
        List.of(FOO_1.getId().toString(), 1L),
        List.of(FOO_2.getId().toString(), 1L),
        List.of(FOO_3.getId().toString(), 0L),
        List.of(BAZ_1.getId().toString(), 0L)
    );

    try (CursorHolder holder = cursorFactory.makeCursorHolder(spec)) {
      Assertions.assertTrue(holder.canVectorize());
      final VectorCursor cursor = holder.asVectorCursor();
      final VectorObjectSelector segmentId = cursor.getColumnSelectorFactory().makeObjectSelector("segment_id");
      final VectorValueSelector isPublished = cursor.getColumnSelectorFactory().makeValueSelector("is_published");

      // The provider's groups are [foo1, bar1], [foo2, foo3] and [baz1], and bar1 is removed from the first.
      final List<Integer> batchSizes = new ArrayList<>();
      final List<List<Object>> rows = new ArrayList<>();
      while (!cursor.isDone()) {
        batchSizes.add(cursor.getCurrentVectorSize());
        for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
          rows.add(List.of(segmentId.getObjectVector()[i], isPublished.getLongVector()[i]));
        }
        cursor.advance();
      }
      Assertions.assertEquals(List.of(1, 2, 1), batchSizes);
      Assertions.assertEquals(expected, rows);

      cursor.reset();
      final List<List<Object>> rowsAfterReset = new ArrayList<>();
      while (!cursor.isDone()) {
        for (int i = 0; i < cursor.getCurrentVectorSize(); i++) {
          rowsAfterReset.add(List.of(segmentId.getObjectVector()[i], isPublished.getLongVector()[i]));
        }
        cursor.advance();
      }
      Assertions.assertEquals(expected, rowsAfterReset);
    }
  }

  /**
   * Returns a provider of foo1, bar1 and foo2, published in that order with their datasources interleaved, and of foo1,
   * foo2, foo3, bar1 and baz1, available in that order.
   */
  private static SegmentsTableDataProvider interleavedSegmentsProvider()
  {
    final BrokerSegmentMetadataCache metadataCache = Mockito.mock(BrokerSegmentMetadataCache.class);
    final MetadataSegmentView metadataView = Mockito.mock(MetadataSegmentView.class);
    // The published segments' datasources are interleaved.
    Mockito.when(metadataView.getSegments((Set<String>) null)).thenAnswer(
        ignored -> CloseableIterators.withEmptyBaggage(
            List.of(FOO_1, BAR_1, FOO_2).stream()
                .map(segment -> new SegmentStatusInCluster(segment, false, 1, 10L, false, true))
                .iterator()
        )
    );
    // Copies of the published segments' ids, as the Broker's cache holds its own.
    Mockito.when(metadataCache.iterateSegmentMetadata(null)).thenAnswer(
        ignored -> List.of(FOO_1, FOO_2, FOO_3, BAR_1, BAZ_1).stream()
                       .map(segment -> segment.withVersion(segment.getVersion()))
                       .map(segment -> AvailableSegmentMetadata.builder(segment, 1, Set.of(), null, 10).build())
                       .iterator()
    );
    return new SegmentsTableDataProvider(() -> metadataCache, metadataView, new DefaultObjectMapper());
  }

  private static Iterable<Object[]> rows(
      final SegmentsTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns
  )
  {
    return SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, 2), columns);
  }

  /**
   * Returns the rows with the values of their string columns converted to strings, as queries read them.
   */
  private static List<Object[]> toRows(final Iterable<Object[]> rows)
  {
    final List<Object[]> result = new ArrayList<>();
    for (final Object[] row : rows) {
      for (int column = 0; column < row.length; column++) {
        if (row[column] != null && !(row[column] instanceof Long)) {
          row[column] = row[column].toString();
        }
      }
      result.add(row);
    }
    return result;
  }
}
