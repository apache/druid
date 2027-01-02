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

package org.apache.druid.query.planning;

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.GlobalTableDataSource;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.JoinAlgorithm;
import org.apache.druid.query.JoinDataSource;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.query.union.UnionQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.JoinConditionAnalysis;
import org.apache.druid.segment.join.JoinType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class RequireTimeConditionAnalyzerTest
{
  private static final QuerySegmentSpec BOUNDED = new MultipleIntervalSegmentSpec(
      ImmutableList.of(Intervals.of("2000/3000"))
  );
  private static final QuerySegmentSpec ETERNITY = new MultipleIntervalSegmentSpec(Intervals.ONLY_ETERNITY);
  private static final TableDataSource TABLE_FOO = new TableDataSource("foo");
  private static final TableDataSource TABLE_BAR = new TableDataSource("bar");
  private static final GlobalTableDataSource GLOBAL_TABLE = new GlobalTableDataSource("broadcastFoo");
  private static final LookupDataSource LOOKUP_LOOKYLOO = new LookupDataSource("lookyloo");
  private static final InlineDataSource INLINE = InlineDataSource.fromIterable(
      ImmutableList.of(new Object[0]),
      RowSignature.builder().add("column", ColumnType.STRING).build()
  );

  @Test
  public void testBoundedScanOnTableIsSatisfied()
  {
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(scan(TABLE_FOO, BOUNDED)));
  }

  @Test
  public void testEternityScanOnTableIsNotSatisfied()
  {
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(scan(TABLE_FOO, ETERNITY)));
  }

  @Test
  public void testNestedSubqueryWithBoundedInnerIsSatisfied()
  {
    // Outer query is unbounded, inner is bounded. The walker must descend into the
    // QueryDataSource to find the bound (v33+ regression shape from #17407).
    GroupByQuery inner = groupBy(TABLE_FOO, BOUNDED);
    GroupByQuery outer = groupBy(new QueryDataSource(inner), ETERNITY);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testBoundedOuterOverUnboundedQueryDataSourceIsNotSatisfied()
  {
    // Non-collapsible QueryDataSource outside any join. ScanQuery.mayCollapseQueryDataSource()
    // is false, so the outer Scan cannot absorb the inner Scan: the physical TABLE_FOO scan
    // runs under the inner query's ETERNITY segment spec regardless of the outer's bound.
    // Guards Frank's follow-up P1 on #20441.
    ScanQuery inner = scan(TABLE_FOO, ETERNITY);
    ScanQuery outer = scan(new QueryDataSource(inner), BOUNDED);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testBoundedOuterGroupByOverUnboundedInnerGroupByIsNotSatisfied()
  {
    // Nested groupBy: GroupByQuery.mayCollapseQueryDataSource() returns true for a groupBy
    // over a QueryDataSource(groupBy), but that flag is not interval pushdown. At runtime,
    // GroupByQueryQueryToolChest.mergeGroupByResultsWithoutPushDown executes the inner query
    // with its original ETERNITY interval before processing results through the outer,
    // so the physical TABLE_FOO scan happens over ETERNITY regardless of the outer bound.
    // Guards Frank's second follow-up P1 on #20441 (comment 4219000942).
    GroupByQuery inner = groupBy(TABLE_FOO, ETERNITY);
    GroupByQuery outer = groupBy(new QueryDataSource(inner), BOUNDED);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testGlobalLookupIsSatisfied()
  {
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(scan(LOOKUP_LOOKYLOO, ETERNITY)));
  }

  @Test
  public void testDirectGlobalTableWithEternityIsNotSatisfied()
  {
    // GlobalTableDataSource extends TableDataSource and remains segment-backed when queried
    // directly (see GlobalTableDataSource javadoc). The isGlobal() flag only indicates the
    // broadcast-join path is available on a join's right side; it does not mean there is no
    // physical scan. An unbounded direct scan must still be rejected.
    final RequireTimeConditionAnalyzer.Result result =
        RequireTimeConditionAnalyzer.analyze(scan(GLOBAL_TABLE, ETERNITY));
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("broadcastFoo", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.TOP_LEVEL, result.getPosition());
  }

  @Test
  public void testDirectGlobalTableWithBoundedIsSatisfied()
  {
    // Bounded direct scan of a broadcast table is fine: the outer segment spec reaches the
    // physical scan since there is no QueryDataSource or join leg between them.
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(scan(GLOBAL_TABLE, BOUNDED)));
  }

  @Test
  public void testJoinLeftLegGlobalTableUnderUnboundedOuterIsNotSatisfied()
  {
    // Left-leg GlobalTableDataSource under an ETERNITY outer: the broadcast table is scanned
    // as segments on the left side (same as a regular TableDataSource) and the outer provides
    // no bound. Must be rejected rather than exempted via isGlobal().
    final ScanQuery query = scan(join(GLOBAL_TABLE, LOOKUP_LOOKYLOO), ETERNITY);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(query);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("broadcastFoo", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.TOP_LEVEL, result.getPosition());
  }

  @Test
  public void testJoinRightLegGlobalTableIsSatisfied()
  {
    // Right-leg GlobalTableDataSource is materialized via JoinableFactory as an IndexedTable
    // rather than scanned as segments, so the right-side-join exemption applies and the
    // query is accepted even though isGlobal() no longer short-circuits at the leaf check.
    final ScanQuery query = scan(join(TABLE_FOO, GLOBAL_TABLE), BOUNDED);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testGlobalInlineIsSatisfied()
  {
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(scan(INLINE, ETERNITY)));
  }

  @Test
  public void testJoinWithBoundedLeftAndLookupRightIsSatisfied()
  {
    ScanQuery query = scan(join(TABLE_FOO, LOOKUP_LOOKYLOO), BOUNDED);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testJoinWithBoundedOuterButRightLegHasNoIndependentBoundIsNotSatisfied()
  {
    // Right leg's physical leaf (TABLE_BAR) crosses a join-leg boundary before finding
    // any bounded ancestor, so requireTimeCondition is not satisfied. Guards
    // testRequireTimeConditionSemiJoinNegative in CalciteQueryTest.
    ScanQuery query = scan(join(TABLE_FOO, TABLE_BAR), BOUNDED);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testJoinWithLimitWrappedUnboundedRightIsNotSatisfied()
  {
    // Right leg is an unbounded QueryDataSource (SQL equivalent: SELECT ... FROM bar LIMIT 10,
    // where LIMIT blocks Calcite from pushing a __time predicate into the inner scan).
    // The physical leaf must still cross the join-leg boundary before reaching the bounded
    // outer scan, so the query must be rejected.
    QueryDataSource limitWrapper = new QueryDataSource(scan(TABLE_BAR, ETERNITY));
    ScanQuery query = scan(join(TABLE_FOO, limitWrapper), BOUNDED);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testNestedJoinWithDeepUnboundedLegIsNotSatisfied()
  {
    // Join(TABLE_FOO, Join(TABLE_FOO, TABLE_BAR)) under a bounded outer scan. The deepest
    // right leg crosses two join-leg boundaries before reaching the bounded ancestor;
    // walker descent must be transitive through nested JoinDataSources.
    ScanQuery query = scan(join(TABLE_FOO, join(TABLE_FOO, TABLE_BAR)), BOUNDED);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testJoinRightLegHasOwnBoundedInnerQueryIsSatisfied()
  {
    // Right leg is a QueryDataSource whose inner query owns a bounded segment spec.
    // That inner query is the innermost owner of its physical leaf and applies its
    // own interval at runtime independently of the outer, so the leg is bounded even
    // though the right-leg boundary is crossed above it. Guards against over-rejection.
    QueryDataSource boundedRight = new QueryDataSource(scan(TABLE_BAR, BOUNDED));
    ScanQuery query = scan(join(TABLE_FOO, boundedRight), BOUNDED);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testIntermediateQueryDataSourceBoundIsRespected()
  {
    // outer(ETERNITY) -> QDS -> middle(BOUNDED) -> QDS -> inner(ETERNITY)
    // Only the innermost query owns the physical scan at runtime; the middle layer's
    // bound does not reach the leaf. Must be rejected.
    ScanQuery inner = scan(TABLE_FOO, ETERNITY);
    ScanQuery middle = scan(new QueryDataSource(inner), BOUNDED);
    ScanQuery outer = scan(new QueryDataSource(middle), ETERNITY);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testFourLevelNestingBoundedAtDeepestIsSatisfied()
  {
    // outer(ETERNITY) -> QDS -> q3(ETERNITY) -> QDS -> q2(ETERNITY) -> QDS -> q1(BOUNDED, TABLE_FOO).
    // Four layers of unbounded wrappers above a bounded innermost scan. The walker must descend
    // all the way to q1 to find the bound; any premature stop would reject this.
    final ScanQuery q1 = scan(TABLE_FOO, BOUNDED);
    final ScanQuery q2 = scan(new QueryDataSource(q1), ETERNITY);
    final ScanQuery q3 = scan(new QueryDataSource(q2), ETERNITY);
    final ScanQuery outer = scan(new QueryDataSource(q3), ETERNITY);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testFourLevelNestingBoundedOnlyAtMiddleIsNotSatisfied()
  {
    // outer(ETERNITY) -> QDS -> q3(BOUNDED) -> QDS -> q2(ETERNITY) -> QDS -> q1(ETERNITY, TABLE_FOO).
    // A bound two layers up from the physical scan does not reach the leaf: only the innermost
    // query owns the scan at runtime. Must be rejected, and the offender position must be
    // NESTED_SUBQUERY (walker rejects at q1, which has multiple query ancestors).
    final ScanQuery q1 = scan(TABLE_FOO, ETERNITY);
    final ScanQuery q2 = scan(new QueryDataSource(q1), ETERNITY);
    final ScanQuery q3 = scan(new QueryDataSource(q2), BOUNDED);
    final ScanQuery outer = scan(new QueryDataSource(q3), ETERNITY);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("foo", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.NESTED_SUBQUERY, result.getPosition());
  }

  @Test
  public void testIntermediateBoundedInnerUnderUnboundedOuterIsSatisfied()
  {
    // outer(ETERNITY) -> QDS -> inner(BOUNDED, scan on TABLE_FOO). The inner's bound
    // is the physical scan's segment spec at runtime; the outer merely post-processes.
    ScanQuery inner = scan(TABLE_FOO, BOUNDED);
    ScanQuery outer = scan(new QueryDataSource(inner), ETERNITY);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testDeepSubqueryChainWithUnboundedJoinRightLegReportsJoinRight()
  {
    // Three bounded subquery layers wrap a Join whose right leg is a bare unbounded table.
    // Shape: outer(BOUNDED) -> QDS -> q2(BOUNDED) -> QDS -> q1(BOUNDED) -> Join(TABLE_FOO, TABLE_BAR).
    // The subquery bounds do not reach past the join's right-leg boundary at runtime, so the
    // walker rejects at the right leg and reports JOIN_RIGHT with leaf 'bar'.
    final ScanQuery q1 = scan(join(TABLE_FOO, TABLE_BAR), BOUNDED);
    final ScanQuery q2 = scan(new QueryDataSource(q1), BOUNDED);
    final ScanQuery outer = scan(new QueryDataSource(q2), BOUNDED);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("bar", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.JOIN_RIGHT, result.getPosition());
  }

  @Test
  public void testDeeplyNestedJoinWithUnboundedSubqueryOnRightLegReportsNestedSubquery()
  {
    // Five-layer mix: a bounded chain wraps a Join whose right leg is itself a subquery chain
    // ending in an unbounded physical scan.
    // Shape: outer(BOUNDED) -> QDS -> mid(BOUNDED) -> Join(
    //          left:  TABLE_FOO
    //          right: QDS -> r2(BOUNDED) -> QDS -> r1(ETERNITY) -> TABLE_BAR
    //        ).
    // The right-leg bound on r2 does not reach TABLE_BAR because only r1 (innermost query
    // ancestor) owns the physical scan at runtime, and r1 is ETERNITY. The walker rejects at
    // r1; because there are multiple Query ancestors, position is NESTED_SUBQUERY.
    final ScanQuery r1 = scan(TABLE_BAR, ETERNITY);
    final ScanQuery r2 = scan(new QueryDataSource(r1), BOUNDED);
    final QueryDataSource rightLeg = new QueryDataSource(r2);
    final ScanQuery mid = scan(join(TABLE_FOO, rightLeg), BOUNDED);
    final ScanQuery outer = scan(new QueryDataSource(mid), BOUNDED);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("bar", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.NESTED_SUBQUERY, result.getPosition());
  }

  @Test
  public void testUnionOfTablesUnderBoundedOuterIsSatisfied()
  {
    // UnionDataSource over same-schema tables shares the outer query's segment spec
    // (there is no per-member Query owner). The outer is the innermost owner of every
    // leaf; its bound reaches each physical scan.
    UnionDataSource union = new UnionDataSource(ImmutableList.of(TABLE_FOO, TABLE_BAR));
    ScanQuery query = scan(union, BOUNDED);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testUnionOfTablesUnderUnboundedOuterIsNotSatisfied()
  {
    UnionDataSource union = new UnionDataSource(ImmutableList.of(TABLE_FOO, TABLE_BAR));
    ScanQuery query = scan(union, ETERNITY);
    Assertions.assertFalse(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(query));
  }

  @Test
  public void testAnalyzeBoundedScanReportsSatisfied()
  {
    final RequireTimeConditionAnalyzer.Result result =
        RequireTimeConditionAnalyzer.analyze(scan(TABLE_FOO, BOUNDED));
    Assertions.assertTrue(result.isSatisfied());
    Assertions.assertNull(result.getLeafName());
    Assertions.assertNull(result.getPosition());
  }

  @Test
  public void testAnalyzeEternityScanReportsTopLevelPosition()
  {
    final RequireTimeConditionAnalyzer.Result result =
        RequireTimeConditionAnalyzer.analyze(scan(TABLE_FOO, ETERNITY));
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("foo", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.TOP_LEVEL, result.getPosition());
  }

  @Test
  public void testAnalyzeJoinRightLegRejectionReportsJoinRight()
  {
    final ScanQuery query = scan(join(TABLE_FOO, TABLE_BAR), BOUNDED);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(query);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("bar", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.JOIN_RIGHT, result.getPosition());
  }

  @Test
  public void testAnalyzeNestedUnboundedInnerReportsNestedSubquery()
  {
    final ScanQuery inner = scan(TABLE_FOO, ETERNITY);
    final ScanQuery outer = scan(new QueryDataSource(inner), BOUNDED);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("foo", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.NESTED_SUBQUERY, result.getPosition());
  }

  // ---------------------------------------------------------------------
  // UnionQuery coverage (Apache Druid #17407 / #20441 follow-up).
  //
  // Before the ExecutionVertexShuttle UnionQuery dispatch, any shape that
  // produced `scan -> QueryDataSource -> UnionQuery{queries:[...]}` under
  // the decoupled planner crashed in traverse(Query) with a defensive
  // "Can't traverse a query[...]" because UnionQuery does not extend
  // BaseQuery. These tests pin the traversal contract: the walker descends
  // into each branch, enforces requireTimeCondition per branch, and does
  // not throw.
  // ---------------------------------------------------------------------

  @Test
  public void testUnionQueryWithAllBranchesBoundedIsSatisfied()
  {
    // scan(ETERNITY) -> QueryDataSource -> UnionQuery[ scan(foo, BOUNDED), scan(bar, BOUNDED) ].
    // Decoupled-planner shape for `(SELECT ... WHERE time>...) UNION ALL (SELECT ... WHERE time>...) LIMIT n`.
    // Before the shuttle fix the traversal threw DruidException.defensive. After the fix the walker
    // descends into each branch, each branch's own query owns the physical scan at runtime, and both
    // are bounded.
    final ScanQuery branch1 = scan(TABLE_FOO, BOUNDED);
    final ScanQuery branch2 = scan(TABLE_BAR, BOUNDED);
    final UnionQuery union = new UnionQuery(ImmutableList.of(branch1, branch2));
    final ScanQuery outer = scan(new QueryDataSource(union), ETERNITY);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testUnionQueryWithOneUnboundedBranchIsNotSatisfied()
  {
    // Same shape as above but the second branch is unbounded. The walker must visit both branches
    // (not short-circuit at the UnionQuery) and report the first offending branch's leaf.
    final ScanQuery branch1 = scan(TABLE_FOO, BOUNDED);
    final ScanQuery branch2 = scan(TABLE_BAR, ETERNITY);
    final UnionQuery union = new UnionQuery(ImmutableList.of(branch1, branch2));
    final ScanQuery outer = scan(new QueryDataSource(union), ETERNITY);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("bar", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.NESTED_SUBQUERY, result.getPosition());
  }

  @Test
  public void testNestedUnionQueryRecursesThroughBranches()
  {
    // Nested union: outer UnionQuery has one branch that is itself a UnionQuery.
    // Walker must recurse via visitUnionQuery for the inner union too. One leaf is unbounded;
    // the first offender encountered (TABLE_BAR) is reported.
    final ScanQuery innerB1 = scan(TABLE_FOO, BOUNDED);
    final ScanQuery innerB2 = scan(TABLE_BAR, ETERNITY);
    final UnionQuery innerUnion = new UnionQuery(ImmutableList.of(innerB1, innerB2));
    final ScanQuery outerBranch = scan(TABLE_FOO, BOUNDED);
    final UnionQuery outerUnion = new UnionQuery(ImmutableList.of(outerBranch, innerUnion));
    final ScanQuery outer = scan(new QueryDataSource(outerUnion), ETERNITY);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("bar", result.getLeafName());
  }

  @Test
  public void testUnionQueryOnJoinRightLegWithAllBranchesBoundedIsSatisfied()
  {
    // Edge case 4: UNION ALL appears as the right side of a JOIN.
    // Shape: outer(BOUNDED) -> Join( left=TABLE_FOO, right=QueryDataSource(UnionQuery[branch1, branch2]) ).
    // Before the shuttle fix, descending into the right-side QueryDataSource hit the UnionQuery
    // and threw. After the fix, the UnionQuery is descended; each branch's own bounded scan is
    // the innermost query ancestor of its leaf, so the per-branch bound satisfies the check even
    // though the right-leg boundary is crossed above. Mirrors
    // testJoinRightLegHasOwnBoundedInnerQueryIsSatisfied but with a UnionQuery wrapper.
    final ScanQuery branch1 = scan(TABLE_FOO, BOUNDED);
    final ScanQuery branch2 = scan(TABLE_BAR, BOUNDED);
    final UnionQuery union = new UnionQuery(ImmutableList.of(branch1, branch2));
    final QueryDataSource rightLeg = new QueryDataSource(union);
    final ScanQuery outer = scan(join(TABLE_FOO, rightLeg), BOUNDED);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testUnionQueryOnJoinRightLegWithUnboundedBranchIsNotSatisfied()
  {
    // Negative variant of the JOIN-right-side UNION case: one branch has no time filter.
    // The branch itself is the innermost query ancestor of its leaf; its ETERNITY spec
    // makes it unbounded, so the leaf is rejected. Walker must reach the branch rather
    // than crashing at the UnionQuery or short-circuiting at the join-right boundary.
    final ScanQuery branch1 = scan(TABLE_FOO, BOUNDED);
    final ScanQuery branch2 = scan(TABLE_BAR, ETERNITY);
    final UnionQuery union = new UnionQuery(ImmutableList.of(branch1, branch2));
    final QueryDataSource rightLeg = new QueryDataSource(union);
    final ScanQuery outer = scan(join(TABLE_FOO, rightLeg), BOUNDED);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("bar", result.getLeafName());
  }

  @Test
  public void testUnionQueryBranchWithInnerSubqueryBoundedAtInnermostIsSatisfied()
  {
    // Edge case 2: a subquery inside a union branch.
    // Shape: scan(ETERNITY) -> QueryDataSource -> UnionQuery[
    //           scan(ETERNITY) -> QueryDataSource -> scan(TABLE_FOO, BOUNDED),
    //           scan(TABLE_BAR, BOUNDED)
    //        ].
    // Inside the first branch, the leaf's innermost query ancestor is the inner bounded scan
    // (classical nested-subquery rule from testNestedSubqueryWithBoundedInnerIsSatisfied).
    // Walker must traverse the union, then descend the branch's own QueryDataSource all the way
    // to the inner bounded scan.
    final ScanQuery innerBranchInner = scan(TABLE_FOO, BOUNDED);
    final ScanQuery innerBranchOuter = scan(new QueryDataSource(innerBranchInner), ETERNITY);
    final ScanQuery otherBranch = scan(TABLE_BAR, BOUNDED);
    final UnionQuery union = new UnionQuery(ImmutableList.of(innerBranchOuter, otherBranch));
    final ScanQuery outer = scan(new QueryDataSource(union), ETERNITY);
    Assertions.assertTrue(RequireTimeConditionAnalyzer.hasTimeFilterOnAllLegs(outer));
  }

  @Test
  public void testUnionQueryBranchWithInnerSubqueryUnboundedAtInnermostIsNotSatisfied()
  {
    // Mirror of the above: the inner scan is unbounded. The innermost-query-owns-the-scan rule
    // (see testBoundedOuterOverUnboundedQueryDataSourceIsNotSatisfied) rejects the leaf even
    // though the branch's own outer scan is bounded.
    final ScanQuery innerBranchInner = scan(TABLE_FOO, ETERNITY);
    final ScanQuery innerBranchOuter = scan(new QueryDataSource(innerBranchInner), BOUNDED);
    final ScanQuery otherBranch = scan(TABLE_BAR, BOUNDED);
    final UnionQuery union = new UnionQuery(ImmutableList.of(innerBranchOuter, otherBranch));
    final ScanQuery outer = scan(new QueryDataSource(union), ETERNITY);
    final RequireTimeConditionAnalyzer.Result result = RequireTimeConditionAnalyzer.analyze(outer);
    Assertions.assertFalse(result.isSatisfied());
    Assertions.assertEquals("foo", result.getLeafName());
    Assertions.assertEquals(RequireTimeConditionAnalyzer.Position.NESTED_SUBQUERY, result.getPosition());
  }

  private static ScanQuery scan(DataSource ds, QuerySegmentSpec spec)
  {
    return Druids.newScanQueryBuilder().dataSource(ds).intervals(spec).build();
  }

  private static GroupByQuery groupBy(DataSource ds, QuerySegmentSpec spec)
  {
    return GroupByQuery.builder()
        .setDataSource(ds)
        .setInterval(spec)
        .setGranularity(Granularities.ALL)
        .build();
  }

  private static JoinDataSource join(DataSource left, DataSource right)
  {
    return JoinDataSource.create(
        left,
        right,
        "j.",
        JoinConditionAnalysis.forExpression("x == \"j.x\"", "j.", ExprMacroTable.nil()).getOriginalExpression(),
        JoinType.INNER,
        null,
        ExprMacroTable.nil(),
        null,
        JoinAlgorithm.BROADCAST
    );
  }
}
