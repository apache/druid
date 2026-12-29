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

package org.apache.druid.query.filter;

import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.data.input.StringTuple;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.segment.virtual.NestedFieldVirtualColumn;
import org.apache.druid.timeline.ClusterGroupTuples;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentDetail;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.DimensionRangeShardSpec;
import org.apache.druid.timeline.partition.ShardSpec;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

class FilterSegmentPrunerTest
{
  @Test
  void testNullFilter()
  {
    Throwable t = Assertions.assertThrows(
        DruidException.class,
        () -> new FilterSegmentPruner(null, null, null)
    );
    Assertions.assertEquals("filter must not be null", t.getMessage());
  }

  @Test
  void testPrune()
  {
    DimFilter range_a = new RangeFilter("dim1", ColumnType.STRING, null, "aaa", null, null, null);
    DimFilter expression_b = new ExpressionDimFilter("dim2 == 'c'", null, TestExprMacroTable.INSTANCE);

    String interval1 = "2026-02-18T00:00:00Z/2026-02-19T00:00:00Z";
    String interval2 = "2026-02-19T00:00:00Z/2026-02-20T00:00:00Z";

    DataSegment seg1 = makeDataSegment(interval1, makeRange("dim1", 0, null, "abc"));
    DataSegment seg2 = makeDataSegment(interval1, makeRange("dim1", 1, "abc", "lmn"));
    DataSegment seg3 = makeDataSegment(interval1, makeRange("dim1", 2, "lmn", null));
    DataSegment seg4 = makeDataSegment(interval2, makeRange("dim2", 0, null, "b"));
    DataSegment seg5 = makeDataSegment(interval2, makeRange("dim2", 1, "b", "j"));
    DataSegment seg6 = makeDataSegment(interval2, makeRange("dim2", 2, "j", "s"));
    DataSegment seg7 = makeDataSegment(interval2, makeRange("dim2", 3, "s", "t"));

    List<DataSegment> segs = List.of(seg1, seg2, seg3, seg4, seg5, seg6, seg7);

    FilterSegmentPruner prunerRange = new FilterSegmentPruner(range_a, null, null);
    FilterSegmentPruner prunerEmptyFields = new FilterSegmentPruner(range_a, Collections.emptySet(), null);
    FilterSegmentPruner prunerExpression = new FilterSegmentPruner(expression_b, null, null);

    // prune twice to exercise cache
    Assertions.assertEquals(Set.of(seg1, seg4, seg5, seg6, seg7), prunerRange.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.of(seg1, seg4, seg5, seg6, seg7), prunerRange.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerExpression.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerExpression.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerEmptyFields.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerEmptyFields.prune(segs, Function.identity()));
  }

  @Test
  void testPruneVirtualColumn()
  {
    VirtualColumns shardVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    VirtualColumns shardVirtualColumnsDifferentName = VirtualColumns.create(
        new ExpressionVirtualColumn("vdifferentname", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    String interval1 = "2026-02-18T00:00:00Z/2026-02-19T00:00:00Z";

    DataSegment seg1 = makeDataSegment(
        interval1,
        makeRange(List.of("vdim1"), shardVirtualColumns, 0, null, StringTuple.create("abcfoo"))
    );
    DataSegment seg2 = makeDataSegment(
        interval1,
        makeRange(List.of("vdim1"), shardVirtualColumns, 1, StringTuple.create("abcfoo"), StringTuple.create("lmnfoo"))
    );
    // same virtual column with a different name in this segment
    DataSegment seg3 = makeDataSegment(
        interval1,
        makeRange(List.of("vdifferentname"), shardVirtualColumnsDifferentName, 2, StringTuple.create("lmnfoo"), null)
    );

    List<DataSegment> segs = List.of(seg1, seg2, seg3);

    // same expression, same name
    VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    DimFilter range_a = new RangeFilter("vdim1", ColumnType.STRING, null, "aaa", null, null, null);
    FilterSegmentPruner prunerRange = new FilterSegmentPruner(range_a, null, queryVirtualColumns);
    FilterSegmentPruner prunerEmptyFields = new FilterSegmentPruner(range_a, Collections.emptySet(), queryVirtualColumns);
    // prune twice to exercise cache
    Assertions.assertEquals(Set.of(seg1), prunerRange.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.of(seg1), prunerRange.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerEmptyFields.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerEmptyFields.prune(segs, Function.identity()));

    // same expression, different name
    queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v0", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    range_a = new RangeFilter("v0", ColumnType.STRING, null, "aaa", null, null, null);
    prunerRange = new FilterSegmentPruner(range_a, null, queryVirtualColumns);
    prunerEmptyFields = new FilterSegmentPruner(range_a, Collections.emptySet(), queryVirtualColumns);

    // prune twice to exercise cache
    Assertions.assertEquals(Set.of(seg1), prunerRange.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.of(seg1), prunerRange.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerEmptyFields.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.copyOf(segs), prunerEmptyFields.prune(segs, Function.identity()));
  }

  @Test
  void testCombineWithFilterPruner()
  {
    DimFilter filterA = new RangeFilter("dim1", ColumnType.STRING, null, "aaa", null, null, null);
    DimFilter filterB = new RangeFilter("dim2", ColumnType.STRING, null, "bbb", null, null, null);

    FilterSegmentPruner prunerA = new FilterSegmentPruner(filterA, null, VirtualColumns.EMPTY);
    FilterSegmentPruner prunerB = new FilterSegmentPruner(filterB, null, VirtualColumns.EMPTY);

    SegmentPruner combined = prunerA.combine(prunerB);
    Assertions.assertInstanceOf(FilterSegmentPruner.class, combined);

    // combined pruner should prune based on both filters
    String interval1 = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    DataSegment includedByBoth = makeDataSegment(interval1, makeRange("dim1", 0, null, "abc"));
    DataSegment excludedByDim1 = makeDataSegment(interval1, makeRange("dim1", 1, "lmn", null));
    DataSegment excludedByDim2 = makeDataSegment(interval1, makeRange("dim2", 0, "ccc", null));

    Assertions.assertTrue(combined.include(includedByBoth));
    Assertions.assertFalse(combined.include(excludedByDim1));
    Assertions.assertFalse(combined.include(excludedByDim2));
  }

  @Test
  void testCombineWithCompositePruner()
  {
    DimFilter filterA = new RangeFilter("dim1", ColumnType.STRING, null, "aaa", null, null, null);
    DimFilter filterB = new RangeFilter("dim2", ColumnType.STRING, null, "bbb", null, null, null);

    FilterSegmentPruner filterPrunerA = new FilterSegmentPruner(filterA, null, VirtualColumns.EMPTY);
    FilterSegmentPruner filterPrunerB = new FilterSegmentPruner(filterB, null, VirtualColumns.EMPTY);

    Set<SegmentPruner> pruners = new LinkedHashSet<>();
    pruners.add(filterPrunerB);
    CompositeSegmentPruner composite = new CompositeSegmentPruner(pruners);

    // FilterSegmentPruner.combine(CompositeSegmentPruner) should delegate to composite
    SegmentPruner combined = filterPrunerA.combine(composite);
    Assertions.assertInstanceOf(CompositeSegmentPruner.class, combined);

    String interval1 = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    DataSegment excludedByDim1 = makeDataSegment(interval1, makeRange("dim1", 0, "lmn", null));
    Assertions.assertFalse(combined.include(excludedByDim1));
  }

  @Test
  void testRequiredSegmentDetails()
  {
    final FilterSegmentPruner pruner = new FilterSegmentPruner(
        new EqualityFilter("dim1", ColumnType.STRING, "abc", null),
        null,
        null
    );

    Assertions.assertEquals(EnumSet.of(SegmentDetail.CLUSTER_GROUPS), pruner.getRequiredSegmentDetails());
  }

  @Test
  void testCombineWithUnknownPrunerType()
  {
    DimFilter filterA = new RangeFilter("dim1", ColumnType.STRING, null, "aaa", null, null, null);
    FilterSegmentPruner filterPruner = new FilterSegmentPruner(filterA, null, VirtualColumns.EMPTY);

    SegmentPruner other = new SegmentPruner()
    {
      @Override
      public boolean include(DataSegment segment)
      {
        return false;
      }

      @Override
      public EnumSet<SegmentDetail> getRequiredSegmentDetails()
      {
        return SegmentDetail.none();
      }

      @Override
      public SegmentPruner combine(SegmentPruner other)
      {
        return this;
      }
    };

    SegmentPruner combined = filterPruner.combine(other);
    Assertions.assertInstanceOf(CompositeSegmentPruner.class, combined);
  }

  @Test
  void testPruneVirtualColumnWithDependentVirtualColumn()
  {
    VirtualColumns shardVirtualColumns = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.a", "n0", ColumnType.STRING),
        new ExpressionVirtualColumn("e0", "lower(\"n0\")", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    // same expressions, different names
    VirtualColumns shardVirtualColumnsDifferentNames = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.a", "n1", ColumnType.STRING),
        new ExpressionVirtualColumn("e1", "lower(\"n1\")", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    VirtualColumns shardVirtualColumnsDifferent = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.b", "n0", ColumnType.STRING),
        new ExpressionVirtualColumn("e0", "lower(\"n0\")", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    String interval1 = "2026-02-18T00:00:00Z/2026-02-19T00:00:00Z";
    String interval2 = "2026-02-19T00:00:00Z/2026-02-20T00:00:00Z";
    String interval3 = "2026-02-20T00:00:00Z/2026-02-21T00:00:00Z";
    DataSegment seg1 = makeDataSegment(
        interval1,
        makeRange(List.of("e0"), shardVirtualColumns, 0, null, StringTuple.create("f"))
    );
    DataSegment seg2 = makeDataSegment(
        interval1,
        makeRange(List.of("e0"), shardVirtualColumns, 1, StringTuple.create("f"), null)
    );
    // same partitioning but different names in these segments
    DataSegment seg3 = makeDataSegment(
        interval2,
        makeRange(List.of("e1"), shardVirtualColumnsDifferentNames, 0, null, StringTuple.create("f"))
    );
    DataSegment seg4 = makeDataSegment(
        interval2,
        makeRange(List.of("e1"), shardVirtualColumnsDifferentNames, 1, StringTuple.create("f"), null)
    );
    DataSegment seg5 = makeDataSegment(
        interval3,
        makeRange(List.of("e0"), shardVirtualColumnsDifferent, 0, null, StringTuple.create("f"))
    );
    DataSegment seg6 = makeDataSegment(
        interval3,
        makeRange(List.of("e0"), shardVirtualColumnsDifferent, 1, StringTuple.create("f"), null)
    );

    List<DataSegment> segs = List.of(seg1, seg2, seg3, seg4, seg5, seg6);

    // query uses its own names
    VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.a", "v0", ColumnType.STRING),
        new ExpressionVirtualColumn("v1", "lower(\"v0\")", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    // lower($.a) < "f" should prune the second half of the range (seg2 and seg4)
    DimFilter filter = new RangeFilter("v1", ColumnType.STRING, null, "f", false, true, null);
    FilterSegmentPruner pruner = new FilterSegmentPruner(filter, null, queryVirtualColumns);

    // prune twice to exercise cache
    Assertions.assertEquals(Set.of(seg1, seg3, seg5, seg6), pruner.prune(segs, Function.identity()));
    Assertions.assertEquals(Set.of(seg1, seg3, seg5, seg6), pruner.prune(segs, Function.identity()));

  }

  @Test
  void testEqualsAndHashcode()
  {
    EqualsVerifier.forClass(FilterSegmentPruner.class)
                  .usingGetClass()
                  .withIgnoredFields("rangeCache", "virtualColumnEquivalenceCache", "derivedRangeSetCache")
                  .verify();
  }

  @Test
  void testPruneNumericRange()
  {
    // Regression test for https://github.com/apache/druid/issues/19408
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment segLargeIds = makeDataSegment(interval, makeRange("id", 0, "100", "200"));

    final DimFilter filter = new RangeFilter("id", ColumnType.LONG, 80L, null, false, false, null);
    final FilterSegmentPruner pruner = new FilterSegmentPruner(filter, null, null);

    Assertions.assertTrue(pruner.include(segLargeIds));
  }

  @Test
  void testPruneNumericEquality()
  {
    // Regression test for https://github.com/apache/druid/issues/19408. The string "1" is not within the
    // ["1.1", "1.9"] shard range, but the LONG value 1L matches rows with values like "1.1" or "1.9", so the
    // segment must not be pruned.
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment seg = makeDataSegment(interval, makeRange("id", 0, "1.1", "1.9"));

    final DimFilter filter = new EqualityFilter("id", ColumnType.LONG, 1L, null);
    final FilterSegmentPruner pruner = new FilterSegmentPruner(filter, null, null);

    Assertions.assertTrue(pruner.include(seg));
  }

  @Test
  void testPruneNumericIn()
  {
    // Regression test for https://github.com/apache/druid/issues/19408. The strings "1" and "2" are not within the
    // ["1.1", "1.9"] shard range, but the LONG values 1L and 2L match rows with values like "1.1" or "1.9", so the
    // segment must not be pruned.
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment seg = makeDataSegment(interval, makeRange("id", 0, "1.1", "1.9"));

    final DimFilter filter = new TypedInFilter("id", ColumnType.LONG, List.of(1L, 2L), null, null);
    final FilterSegmentPruner pruner = new FilterSegmentPruner(filter, null, null);

    Assertions.assertTrue(pruner.include(seg));
  }

  @Test
  void testPruneClusterGroupTuples()
  {
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final RowSignature clusteringColumns = RowSignature.builder().add("dim1", ColumnType.STRING).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        List.of(List.of("abc"), List.of("xyz"))
    );

    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    final DimFilter matchingFilter = new EqualityFilter("dim1", ColumnType.STRING, "abc", null);
    final DimFilter nonMatchingFilter = new EqualityFilter("dim1", ColumnType.STRING, "foo", null);

    Assertions.assertTrue(new FilterSegmentPruner(matchingFilter, null, null).include(seg));
    Assertions.assertFalse(new FilterSegmentPruner(nonMatchingFilter, null, null).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesMultipleColumns()
  {
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final RowSignature clusteringColumns = RowSignature.builder()
                                                         .add("dim1", ColumnType.STRING)
                                                         .add("dim2", ColumnType.STRING)
                                                         .build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        List.of(List.of("abc", "xyz"), List.of("def", "uvw"))
    );

    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    // matches the first tuple on both columns
    final DimFilter matchingFilter = new AndDimFilter(
        new EqualityFilter("dim1", ColumnType.STRING, "abc", null),
        new EqualityFilter("dim2", ColumnType.STRING, "xyz", null)
    );
    Assertions.assertTrue(new FilterSegmentPruner(matchingFilter, null, null).include(seg));

    // each value individually matches a tuple, but not the same tuple, so the combination must prune
    final DimFilter mismatchedCombinationFilter = new AndDimFilter(
        new EqualityFilter("dim1", ColumnType.STRING, "abc", null),
        new EqualityFilter("dim2", ColumnType.STRING, "uvw", null)
    );
    Assertions.assertFalse(new FilterSegmentPruner(mismatchedCombinationFilter, null, null).include(seg));

    // constraining only one of the two clustering columns still matches via the second tuple
    final DimFilter singleColumnFilter = new EqualityFilter("dim2", ColumnType.STRING, "uvw", null);
    Assertions.assertTrue(new FilterSegmentPruner(singleColumnFilter, null, null).include(seg));

    // neither tuple matches
    final DimFilter nonMatchingFilter = new AndDimFilter(
        new EqualityFilter("dim1", ColumnType.STRING, "abc", null),
        new EqualityFilter("dim2", ColumnType.STRING, "foo", null)
    );
    Assertions.assertFalse(new FilterSegmentPruner(nonMatchingFilter, null, null).include(seg));
  }

  @Test
  void testClusterGroupTuplesSkipsNonStringColumns()
  {
    // Numeric columns are skipped for pruning (see druid issue #19408), so this must not prune.
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final RowSignature clusteringColumns = RowSignature.builder().add("id", ColumnType.LONG).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(clusteringColumns, List.of(List.of(100L), List.of(200L)));

    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);
    final DimFilter filter = new EqualityFilter("id", ColumnType.LONG, 999L, null);

    Assertions.assertTrue(new FilterSegmentPruner(filter, null, null).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesVirtualColumn()
  {
    final VirtualColumns clusterVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final RowSignature clusteringColumns = RowSignature.builder().add("vdim1", ColumnType.STRING).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        clusterVirtualColumns,
        List.of(List.of("abcfoo"), List.of("xyzfoo"))
    );

    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    // same expression, same name
    VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final DimFilter matchingFilter = new EqualityFilter("vdim1", ColumnType.STRING, "abcfoo", null);
    final DimFilter nonMatchingFilter = new EqualityFilter("vdim1", ColumnType.STRING, "deffoo", null);
    Assertions.assertTrue(new FilterSegmentPruner(matchingFilter, null, queryVirtualColumns).include(seg));
    Assertions.assertFalse(new FilterSegmentPruner(nonMatchingFilter, null, queryVirtualColumns).include(seg));

    // same expression, different name: still resolved via virtual column equivalence
    queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v0", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final DimFilter matchingFilterDifferentName = new EqualityFilter("v0", ColumnType.STRING, "abcfoo", null);
    final DimFilter nonMatchingFilterDifferentName = new EqualityFilter("v0", ColumnType.STRING, "deffoo", null);
    Assertions.assertTrue(new FilterSegmentPruner(matchingFilterDifferentName, null, queryVirtualColumns).include(seg));
    Assertions.assertFalse(new FilterSegmentPruner(nonMatchingFilterDifferentName, null, queryVirtualColumns).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesVirtualColumnSameNameDifferentExpressionNeverPrunes()
  {
    final VirtualColumns clusterVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final RowSignature clusteringColumns = RowSignature.builder().add("vdim1", ColumnType.STRING).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        clusterVirtualColumns,
        List.of(List.of("abcfoo"), List.of("xyzfoo"))
    );

    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    // query's vdim1 is a different expression, so it has no equivalent on the segment side and must never prune,
    // even though the filter value would not match any tuple if it were (incorrectly) compared directly
    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'bar')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final DimFilter nonMatchingFilter = new EqualityFilter("vdim1", ColumnType.STRING, "nomatch", null);
    Assertions.assertTrue(new FilterSegmentPruner(nonMatchingFilter, null, queryVirtualColumns).include(seg));

    final DimFilter matchingFilter = new EqualityFilter("vdim1", ColumnType.STRING, "abcfoo", null);
    Assertions.assertTrue(new FilterSegmentPruner(matchingFilter, null, queryVirtualColumns).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesVirtualColumnNoQueryVirtualColumnPrunesDirectly()
  {
    // The segment's cluster groups record "vdim1" as derived from an expression, but cluster group virtual
    // columns are directly queryable. A query with no virtual column of its own named "vdim1" doesn't shadow it,
    // so the filter value can be compared directly against the tuple's virtual-column-derived value.
    final VirtualColumns clusterVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "concat(dim1, 'foo')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final RowSignature clusteringColumns = RowSignature.builder().add("vdim1", ColumnType.STRING).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        clusterVirtualColumns,
        List.of(List.of("abcfoo"), List.of("xyzfoo"))
    );

    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    final DimFilter matchingLookingFilter = new EqualityFilter("vdim1", ColumnType.STRING, "abcfoo", null);
    final DimFilter nonMatchingLookingFilter = new EqualityFilter("vdim1", ColumnType.STRING, "deffoo", null);

    // no query virtual columns at all, and "vdim1" isn't shadowed, so it's matched directly by name
    Assertions.assertTrue(new FilterSegmentPruner(matchingLookingFilter, null, null).include(seg));
    Assertions.assertFalse(new FilterSegmentPruner(nonMatchingLookingFilter, null, null).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesShadowedByQueryVirtualColumnNeverPrunes()
  {
    // "dim1" is a plain materialized clustering column with no virtual columns on the segment side. If the query
    // defines its own virtual column named "dim1", it shadows the real column, so the query is no longer
    // referring to the materialized clustering values and the segment must never prune, even for a filter value
    // that looks like it wouldn't match any of the real tuple values.
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final RowSignature clusteringColumns = RowSignature.builder().add("dim1", ColumnType.STRING).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        List.of(List.of("abc"), List.of("xyz"))
    );

    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("dim1", "concat(dim2, 'zzz')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    final DimFilter nonMatchingLookingFilter = new EqualityFilter("dim1", ColumnType.STRING, "nomatch", null);
    Assertions.assertTrue(new FilterSegmentPruner(nonMatchingLookingFilter, null, queryVirtualColumns).include(seg));

    final DimFilter matchingLookingFilter = new EqualityFilter("dim1", ColumnType.STRING, "abc", null);
    Assertions.assertTrue(new FilterSegmentPruner(matchingLookingFilter, null, queryVirtualColumns).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesTransitivelyShadowedByQueryVirtualColumnNeverPrunes()
  {
    // The segment's cluster group is keyed by virtual column "v0" = "dim1", i.e. the real physical "dim1" column.
    // The query defines its own virtual column "dim1" = "dim2", which shadows the physical column, plus a second
    // virtual column "q" = "dim1" that therefore transitively reads "dim2", not the real "dim1". Matching "q"
    // against "v0" by comparing raw, unresolved expression text ("dim1" == "dim1") would wrongly treat them as
    // equivalent, even though "q" doesn't actually read the column "v0" reads. Equivalence must be resolved
    // through the query's own virtual column dependency graph, so pruning on "q" must never occur here.
    final VirtualColumns clusterVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v0", "dim1", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final RowSignature clusteringColumns = RowSignature.builder().add("v0", ColumnType.STRING).build();
    final ClusterGroupTuples tuples = new ClusterGroupTuples(
        clusteringColumns,
        clusterVirtualColumns,
        List.of(List.of("abc"), List.of("xyz"))
    );

    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    final DataSegment seg = makeDataSegment(interval, makeRange("dim1", 0, null, null), tuples);

    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("dim1", "dim2", ColumnType.STRING, TestExprMacroTable.INSTANCE),
        new ExpressionVirtualColumn("q", "dim1", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    // A filter value that matches none of the tuple's "v0" values must still never prune, since "q" doesn't
    // actually read what "v0" reads.
    final DimFilter nonMatchingLookingFilter = new EqualityFilter("q", ColumnType.STRING, "nomatch", null);
    Assertions.assertTrue(new FilterSegmentPruner(nonMatchingLookingFilter, null, queryVirtualColumns).include(seg));

    // Nor should a filter value that happens to match one of the tuple's "v0" values: that match is coincidental
    // and says nothing about "dim2", which is what "q" actually reads.
    final DimFilter matchingLookingFilter = new EqualityFilter("q", ColumnType.STRING, "abc", null);
    Assertions.assertTrue(new FilterSegmentPruner(matchingLookingFilter, null, queryVirtualColumns).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfPhysicalInput()
  {
    // Clustered by lower(dim1); the query filters dim1 itself, so the domain is derived by applying lower() to the
    // filter's points.
    final DataSegment seg = makeLowerDim1ClusteredSegment(List.of("abc"), List.of("xyz"));

    // equality
    Assertions.assertTrue(include(seg, new EqualityFilter("dim1", ColumnType.STRING, "ABC", null)));
    Assertions.assertTrue(include(seg, new EqualityFilter("dim1", ColumnType.STRING, "abc", null)));
    Assertions.assertFalse(include(seg, new EqualityFilter("dim1", ColumnType.STRING, "DEF", null)));
    Assertions.assertFalse(include(seg, new SelectorDimFilter("dim1", "DEF", null)));

    // IN
    Assertions.assertTrue(include(seg, new TypedInFilter("dim1", ColumnType.STRING, List.of("DEF", "Xyz"), null, null)));
    Assertions.assertFalse(include(seg, new TypedInFilter("dim1", ColumnType.STRING, List.of("DEF", "GHI"), null, null)));
    Assertions.assertFalse(include(seg, new InDimFilter("dim1", Set.of("DEF", "GHI"))));

    // OR
    Assertions.assertTrue(
        include(
            seg,
            new OrDimFilter(
                new EqualityFilter("dim1", ColumnType.STRING, "DEF", null),
                new EqualityFilter("dim1", ColumnType.STRING, "XYZ", null)
            )
        )
    );
    Assertions.assertFalse(
        include(
            seg,
            new OrDimFilter(
                new EqualityFilter("dim1", ColumnType.STRING, "DEF", null),
                new EqualityFilter("dim1", ColumnType.STRING, "GHI", null)
            )
        )
    );

    // AND of points narrows the point set
    Assertions.assertFalse(
        include(
            seg,
            new AndDimFilter(
                new TypedInFilter("dim1", ColumnType.STRING, List.of("ABC", "DEF"), null, null),
                new TypedInFilter("dim1", ColumnType.STRING, List.of("DEF", "XYZ"), null, null)
            )
        )
    );
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfPhysicalInputRangesNeverPrune()
  {
    // lower() isn't monotonic, so ranges on the input say nothing about ranges on the clustering column.
    final DataSegment seg = makeLowerDim1ClusteredSegment(List.of("abc"), List.of("xyz"));

    Assertions.assertTrue(include(seg, new RangeFilter("dim1", ColumnType.STRING, "D", "E", false, false, null)));
    Assertions.assertTrue(include(seg, new LikeDimFilter("dim1", "D%", null, null)));
    Assertions.assertTrue(include(seg, new NotDimFilter(new EqualityFilter("dim1", ColumnType.STRING, "ABC", null))));

    // a point alongside a range also derives nothing
    Assertions.assertTrue(
        include(
            seg,
            new OrDimFilter(
                new EqualityFilter("dim1", ColumnType.STRING, "DEF", null),
                new RangeFilter("dim1", ColumnType.STRING, "D", "E", false, false, null)
            )
        )
    );
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfPhysicalInputNulls()
  {
    final DataSegment segWithoutNull = makeLowerDim1ClusteredSegment(List.of("abc"), List.of("xyz"));
    final DataSegment segWithNull = makeLowerDim1ClusteredSegment(List.of("abc"), Collections.singletonList(null));
    final DataSegment segWithEmpty = makeLowerDim1ClusteredSegment(List.of("abc"), List.of(""));

    // lower(null) is null
    final DimFilter isNull = NullFilter.forColumn("dim1");
    Assertions.assertFalse(include(segWithoutNull, isNull));
    Assertions.assertTrue(include(segWithNull, isNull));
    Assertions.assertFalse(include(segWithEmpty, isNull));

    // null and "" together coalesce to Range.atMost(""), which must still be read as two points
    final DimFilter nullOrEmpty = new TypedInFilter("dim1", ColumnType.STRING, Arrays.asList(null, ""), null, null);
    Assertions.assertFalse(include(segWithoutNull, nullOrEmpty));
    Assertions.assertTrue(include(segWithNull, nullOrEmpty));
    Assertions.assertTrue(include(segWithEmpty, nullOrEmpty));

    // null alongside other points
    final DimFilter nullOrDef = new InDimFilter("dim1", Arrays.asList(null, "DEF"), null);
    Assertions.assertFalse(include(segWithoutNull, nullOrDef));
    Assertions.assertTrue(include(segWithNull, nullOrDef));
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfPhysicalInputNumericLookingValuesNeverPrune()
  {
    // If dim1 is numeric, a string filter on "01" matches the LONG value 1, whose lower() is "1", not "01". Any
    // point that might match a number derives nothing.
    final DataSegment seg = makeLowerDim1ClusteredSegment(List.of("1"), List.of("abc"));

    for (final String value : List.of("01", "1.0", "5", "1e3", "-2", "NaN", "Infinity", "TRUE", "false", "١")) {
      Assertions.assertTrue(
          include(seg, new EqualityFilter("dim1", ColumnType.STRING, value, null)),
          value
      );
    }

    // one numeric-looking point spoils the whole set
    Assertions.assertTrue(include(seg, new TypedInFilter("dim1", ColumnType.STRING, List.of("DEF", "7"), null, null)));

    // values that contain digits but can't be numbers still prune
    Assertions.assertFalse(include(seg, new EqualityFilter("dim1", ColumnType.STRING, "user123", null)));
    Assertions.assertFalse(
        include(seg, new EqualityFilter("dim1", ColumnType.STRING, "3f2a1b4c-0d9e-4f6a-8b7c-1d2e3f4a5b6c", null))
    );
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfPhysicalInputShadowedNeverPrunes()
  {
    final DataSegment seg = makeLowerDim1ClusteredSegment(List.of("abc"), List.of("xyz"));

    // the query's dim1 is not the segment's dim1
    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("dim1", "concat(dim2, 'zzz')", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final DimFilter filter = new EqualityFilter("dim1", ColumnType.STRING, "DEF", null);
    Assertions.assertTrue(new FilterSegmentPruner(filter, null, queryVirtualColumns).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfPhysicalInputWithUnfilteredQueryEquivalent()
  {
    // The query has its own lower(dim1), but filters only on dim1, so the domain is still derived from dim1.
    final DataSegment seg = makeLowerDim1ClusteredSegment(List.of("abc"), List.of("xyz"));
    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("v0", "lower(\"dim1\")", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );

    final DimFilter nonMatching = new EqualityFilter("dim1", ColumnType.STRING, "DEF", null);
    Assertions.assertFalse(new FilterSegmentPruner(nonMatching, null, queryVirtualColumns).include(seg));

    // filterFields restricts which columns may prune
    Assertions.assertTrue(new FilterSegmentPruner(nonMatching, Set.of("v0"), queryVirtualColumns).include(seg));
  }

  @Test
  void testPruneClusterGroupTuplesExpressionOfVirtualColumnInput()
  {
    // Clustered by lower(n0), where n0 extracts $.a from obj. The query has its own extraction of $.a under another
    // name, and filters on it.
    final VirtualColumns clusterVirtualColumns = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.a", "n0", ColumnType.STRING),
        new ExpressionVirtualColumn("e0", "lower(\"n0\")", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final DataSegment seg = makeClusteredSegment(clusterVirtualColumns, "e0", List.of("abc"), List.of("xyz"));

    final VirtualColumns queryVirtualColumns = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.a", "v0", ColumnType.STRING)
    );
    Assertions.assertTrue(
        new FilterSegmentPruner(new EqualityFilter("v0", ColumnType.STRING, "ABC", null), null, queryVirtualColumns)
            .include(seg)
    );
    Assertions.assertFalse(
        new FilterSegmentPruner(new EqualityFilter("v0", ColumnType.STRING, "DEF", null), null, queryVirtualColumns)
            .include(seg)
    );
    Assertions.assertFalse(
        new FilterSegmentPruner(
            new TypedInFilter("v0", ColumnType.STRING, List.of("DEF", "GHI"), null, null),
            null,
            queryVirtualColumns
        ).include(seg)
    );
    Assertions.assertTrue(
        new FilterSegmentPruner(
            new RangeFilter("v0", ColumnType.STRING, "D", "E", false, false, null),
            null,
            queryVirtualColumns
        ).include(seg)
    );

    // the query extracts a different path, so its v0 is not the segment's n0
    final VirtualColumns differentPath = VirtualColumns.create(
        new NestedFieldVirtualColumn("obj", "$.b", "v0", ColumnType.STRING)
    );
    Assertions.assertTrue(
        new FilterSegmentPruner(new EqualityFilter("v0", ColumnType.STRING, "DEF", null), null, differentPath)
            .include(seg)
    );

    // the query has no extraction of its own; "n0" is not a column it can read
    Assertions.assertTrue(
        new FilterSegmentPruner(new EqualityFilter("n0", ColumnType.STRING, "DEF", null), null, null).include(seg)
    );
  }

  @Test
  void testPruneClusterGroupTuplesExpressionWithMultipleInputsNeverPrunes()
  {
    final VirtualColumns clusterVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim", "concat(dim1, dim2)", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final DataSegment seg = makeClusteredSegment(clusterVirtualColumns, "vdim", List.of("ab"), List.of("xy"));

    Assertions.assertTrue(include(seg, new EqualityFilter("dim1", ColumnType.STRING, "q", null)));
    Assertions.assertTrue(
        include(
            seg,
            new AndDimFilter(
                new EqualityFilter("dim1", ColumnType.STRING, "q", null),
                new EqualityFilter("dim2", ColumnType.STRING, "r", null)
            )
        )
    );
  }

  @Test
  void testPruneClusterGroupTuplesExpressionUnsuitableNeverPrunes()
  {
    final DimFilter filter = new EqualityFilter("dim1", ColumnType.STRING, "DEF", null);

    // uses its input as an array, so a multi-value row reads differently than the filter matches it
    final DataSegment arrayInput = makeClusteredSegment(
        VirtualColumns.create(
            new ExpressionVirtualColumn(
                "vdim",
                "array_to_string(dim1, ',')",
                ColumnType.STRING,
                TestExprMacroTable.INSTANCE
            )
        ),
        "vdim",
        List.of("abc"),
        List.of("xyz")
    );
    Assertions.assertTrue(include(arrayInput, filter));

    // evaluates to a non-STRING type
    final DataSegment longOutput = makeClusteredSegment(
        VirtualColumns.create(
            new ExpressionVirtualColumn("vdim", "strlen(dim1)", ColumnType.STRING, TestExprMacroTable.INSTANCE)
        ),
        "vdim",
        List.of("1"),
        List.of("2")
    );
    Assertions.assertTrue(include(longOutput, filter));
  }

  @Test
  void testPruneVirtualColumnShardSpecExpressionOfPhysicalInput()
  {
    // Range partitioning on lower(dim1) also prunes on filters of dim1.
    final VirtualColumns shardVirtualColumns = VirtualColumns.create(
        new ExpressionVirtualColumn("vdim1", "lower(dim1)", ColumnType.STRING, TestExprMacroTable.INSTANCE)
    );
    final String interval = "2026-02-18T00:00:00Z/2026-02-19T00:00:00Z";
    final DataSegment seg1 = makeDataSegment(
        interval,
        makeRange(List.of("vdim1"), shardVirtualColumns, 0, null, StringTuple.create("m"))
    );
    final DataSegment seg2 = makeDataSegment(
        interval,
        makeRange(List.of("vdim1"), shardVirtualColumns, 1, StringTuple.create("m"), null)
    );
    final List<DataSegment> segs = List.of(seg1, seg2);

    final FilterSegmentPruner equality =
        new FilterSegmentPruner(new EqualityFilter("dim1", ColumnType.STRING, "ABC", null), null, null);
    Assertions.assertEquals(Set.of(seg1), equality.prune(segs, Function.identity()));

    final FilterSegmentPruner in = new FilterSegmentPruner(
        new TypedInFilter("dim1", ColumnType.STRING, List.of("ABC", "XYZ"), null, null),
        null,
        null
    );
    Assertions.assertEquals(Set.of(seg1, seg2), in.prune(segs, Function.identity()));

    final FilterSegmentPruner range = new FilterSegmentPruner(
        new RangeFilter("dim1", ColumnType.STRING, "A", "B", false, false, null),
        null,
        null
    );
    Assertions.assertEquals(Set.of(seg1, seg2), range.prune(segs, Function.identity()));
  }

  private static boolean include(DataSegment segment, DimFilter filter)
  {
    return new FilterSegmentPruner(filter, null, null).include(segment);
  }

  /**
   * Returns a segment with a single cluster group column {@code vdim1 = lower(dim1)} and the given tuples.
   */
  @SafeVarargs
  private DataSegment makeLowerDim1ClusteredSegment(List<Object>... tuples)
  {
    return makeClusteredSegment(
        VirtualColumns.create(
            new ExpressionVirtualColumn("vdim1", "lower(dim1)", ColumnType.STRING, TestExprMacroTable.INSTANCE)
        ),
        "vdim1",
        tuples
    );
  }

  @SafeVarargs
  private DataSegment makeClusteredSegment(
      VirtualColumns clusterVirtualColumns,
      String clusteringColumn,
      List<Object>... tuples
  )
  {
    final ClusterGroupTuples clusterGroups = new ClusterGroupTuples(
        RowSignature.builder().add(clusteringColumn, ColumnType.STRING).build(),
        clusterVirtualColumns,
        List.of(tuples)
    );
    final String interval = "2026-01-01T00:00:00Z/2026-01-02T00:00:00Z";
    return makeDataSegment(interval, makeRange("dim1", 0, null, null), clusterGroups);
  }

  private ShardSpec makeRange(
      String column,
      int partitionNumber,
      @Nullable String start,
      @Nullable String end
  )
  {
    return makeRange(
        List.of(column),
        partitionNumber,
        start == null ? null : StringTuple.create(start),
        end == null ? null : StringTuple.create(end)
    );
  }

  private ShardSpec makeRange(
      List<String> columns,
      int partitionNumber,
      @Nullable StringTuple start,
      @Nullable StringTuple end
  )
  {
    return makeRange(
        columns,
        null,
        partitionNumber,
        start,
        end
    );
  }

  private ShardSpec makeRange(
      List<String> columns,
      VirtualColumns virtualColumns,
      int partitionNumber,
      @Nullable StringTuple start,
      @Nullable StringTuple end
  )
  {
    return new DimensionRangeShardSpec(
        columns,
        virtualColumns,
        start,
        end,
        partitionNumber,
        0
    );
  }

  private DataSegment makeDataSegment(String intervalString, ShardSpec shardSpec)
  {
    Interval interval = Intervals.of(intervalString);
    return DataSegment.builder(SegmentId.of("prune-test", interval, "0", shardSpec))
                      .shardSpec(shardSpec)
                      .build();
  }

  private DataSegment makeDataSegment(String intervalString, ShardSpec shardSpec, ClusterGroupTuples clusterGroups)
  {
    Interval interval = Intervals.of(intervalString);
    return DataSegment.builder(SegmentId.of("prune-test", interval, "0", shardSpec))
                      .shardSpec(shardSpec)
                      .clusterGroups(clusterGroups)
                      .build();
  }
}
