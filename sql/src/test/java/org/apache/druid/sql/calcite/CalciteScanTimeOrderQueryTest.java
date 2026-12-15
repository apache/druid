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

package org.apache.druid.sql.calcite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.UOE;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.FilteredDataSource;
import org.apache.druid.query.InlineDataSource;
import org.apache.druid.query.LookupDataSource;
import org.apache.druid.query.Order;
import org.apache.druid.query.ProjectDataSource;
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnionDataSource;
import org.apache.druid.query.aggregation.CountAggregatorFactory;
import org.apache.druid.query.aggregation.DoubleSumAggregatorFactory;
import org.apache.druid.query.aggregation.FloatMaxAggregatorFactory;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.join.JoinType;
import org.apache.druid.sql.calcite.DecoupledTestConfig.QuidemTestCaseReason;
import org.apache.druid.sql.calcite.NotYetSupported.Modes;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Tests for the {@link QueryContextParameters#SQL_SCAN_TIME_ORDER} context parameter.
 */
public class CalciteScanTimeOrderQueryTest extends BaseCalciteQueryTest
{
  // foo has __time [2000-01-01, 2000-01-02, 2000-01-03, 2001-01-01, 2001-01-02, 2001-01-03],
  // dim1 ["", "10.1", "2", "1", "def", "abc"], and m1 [1, 2, 3, 4, 5, 6].

  @Test
  public void testScan()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT __time, dim1 FROM foo",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("__time", "dim1")
                .columnTypes(ColumnType.LONG, ColumnType.STRING)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{timestamp("2001-01-03"), "abc"},
            new Object[]{timestamp("2001-01-02"), "def"},
            new Object[]{timestamp("2001-01-01"), "1"},
            new Object[]{timestamp("2000-01-03"), "2"},
            new Object[]{timestamp("2000-01-02"), "10.1"},
            new Object[]{timestamp("2000-01-01"), ""}
        )
    );
  }

  @Test
  public void testScanAscendingWithoutTimeColumn()
  {
    final Map<String, Object> context = makeContext(Order.ASCENDING);

    testQuery(
        "SELECT dim1 FROM foo",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .order(Order.ASCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{""},
            new Object[]{"10.1"},
            new Object[]{"2"},
            new Object[]{"1"},
            new Object[]{"def"},
            new Object[]{"abc"}
        )
    );
  }

  @Test
  public void testFilterAndLimit()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT dim1, m1 FROM foo WHERE m1 < 6 LIMIT 2",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .filters(range("m1", ColumnType.FLOAT, null, 6.0, false, true))
                .columns("dim1", "m1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.FLOAT, ColumnType.LONG)
                .limit(2)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"def", 5.0f},
            new Object[]{"1", 4.0f}
        )
    );
  }

  @Test
  public void testLimitAndOffset()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT dim1 FROM foo LIMIT 2 OFFSET 1",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .offset(1)
                .limit(2)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"def"},
            new Object[]{"1"}
        )
    );
  }

  @Test
  public void testOuterLimit()
  {
    final Map<String, Object> context = ImmutableMap.<String, Object>builder()
                                                    .putAll(makeContext(Order.DESCENDING))
                                                    .put(QueryContextParameters.SQL_OUTER_LIMIT.getName(), 2)
                                                    .build();

    testQuery(
        "SELECT dim1 FROM foo",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .limit(2)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"abc"},
            new Object[]{"def"}
        )
    );
  }

  @Test
  public void testSubqueries()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // Subqueries that only filter and project preserve the natural order.
    testQuery(
        "SELECT dim1 FROM (SELECT dim1, m1 FROM (SELECT * FROM foo WHERE m1 > 1) WHERE m1 < 6) LIMIT 3",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .filters(range("m1", ColumnType.FLOAT, 1.0, 6.0, true, true))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .limit(3)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"def"},
            new Object[]{"1"},
            new Object[]{"2"}
        )
    );
  }

  @DecoupledTestConfig(quidemReason = QuidemTestCaseReason.IMPROVED_PLAN)
  @Test
  public void testFilterOverLimitedSubquery()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The LIMIT observes the order, so it applies to the latest rows. The outer filter doesn't reorder them.
    testQuery(
        "SELECT dim1 FROM (SELECT dim1 FROM foo LIMIT 4) WHERE dim1 <> 'def'",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(
                    new QueryDataSource(
                        newScanQueryBuilder()
                            .dataSource(CalciteTests.DATASOURCE1)
                            .intervals(querySegmentSpec(Filtration.eternity()))
                            .columns("dim1", "__time")
                            .columnTypes(ColumnType.STRING, ColumnType.LONG)
                            .limit(4)
                            .order(Order.DESCENDING)
                            .context(context)
                            .build()
                    )
                )
                .intervals(querySegmentSpec(Filtration.eternity()))
                .filters(not(equality("dim1", "def", ColumnType.STRING)))
                .columns("dim1")
                .columnTypes(ColumnType.STRING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"abc"},
            new Object[]{"1"},
            new Object[]{"2"}
        )
    );
  }

  @DecoupledTestConfig(quidemReason = QuidemTestCaseReason.IMPROVED_PLAN)
  @Test
  public void testLimitUnderAggregate()
  {
    cannotVectorize();

    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The aggregation discards the order, but the LIMIT below it still observes it.
    testQuery(
        "SELECT SUM(m1) FROM (SELECT m1 FROM foo LIMIT 2)",
        context,
        ImmutableList.of(
            GroupByQuery.builder()
                        .setDataSource(
                            new QueryDataSource(
                                newScanQueryBuilder()
                                    .dataSource(CalciteTests.DATASOURCE1)
                                    .intervals(querySegmentSpec(Filtration.eternity()))
                                    .columns("m1", "__time")
                                    .columnTypes(ColumnType.FLOAT, ColumnType.LONG)
                                    .limit(2)
                                    .order(Order.DESCENDING)
                                    .context(context)
                                    .build()
                            )
                        )
                        .setInterval(querySegmentSpec(Filtration.eternity()))
                        .setGranularity(Granularities.ALL)
                        .setAggregatorSpecs(aggregators(new DoubleSumAggregatorFactory("a0", "m1")))
                        .setContext(context)
                        .build()
        ),
        ImmutableList.of(
            new Object[]{11.0}
        )
    );
  }

  @Test
  public void testAggregateIsUnaffected()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT dim1, COUNT(*) FROM foo WHERE m1 > 3 GROUP BY dim1",
        context,
        ImmutableList.of(
            GroupByQuery.builder()
                        .setDataSource(CalciteTests.DATASOURCE1)
                        .setInterval(querySegmentSpec(Filtration.eternity()))
                        .setGranularity(Granularities.ALL)
                        .setDimFilter(range("m1", ColumnType.FLOAT, 3.0, null, true, false))
                        .setDimensions(dimensions(new DefaultDimensionSpec("dim1", "d0")))
                        .setAggregatorSpecs(aggregators(new CountAggregatorFactory("a0")))
                        .setContext(context)
                        .build()
        ),
        ImmutableList.of(
            new Object[]{"1", 1L},
            new Object[]{"abc", 1L},
            new Object[]{"def", 1L}
        )
    );
  }

  @Test
  public void testOrderByReplacesNaturalOrder()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT dim1 FROM foo ORDER BY __time LIMIT 2",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .limit(2)
                .order(Order.ASCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{""},
            new Object[]{"10.1"}
        )
    );
  }

  @NotYetSupported(Modes.DD_UNION)
  @Test
  public void testUnionAll()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The inputs of the UNION ALL are read as one table, merged in time order.
    testQuery(
        "SELECT dim1 FROM foo WHERE m1 < 3 UNION ALL SELECT dim1 FROM foo WHERE m1 > 4",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(fooUnionDataSource())
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"abc"},
            new Object[]{"def"},
            new Object[]{"10.1"},
            new Object[]{""}
        )
    );
  }

  @NotYetSupported(Modes.DD_UNION)
  @Test
  public void testUnionAllWithAliasedTime()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testBuilder()
        .sql(
            """
                SELECT __time AS t, dim1 FROM foo WHERE m1 < 3
                UNION ALL
                SELECT __time AS t, dim1 FROM foo WHERE m1 > 4"""
        )
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(fooUnionDataSource())
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("__time", "dim1")
                    .columnTypes(ColumnType.LONG, ColumnType.STRING)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{timestamp("2001-01-03"), "abc"},
                new Object[]{timestamp("2001-01-02"), "def"},
                new Object[]{timestamp("2000-01-02"), "10.1"},
                new Object[]{timestamp("2000-01-01"), ""}
            )
        )
        .run();
  }

  @NotYetSupported(Modes.DD_UNION)
  @Test
  public void testUnionAllWithTimeInDifferentFields()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The second input's "t" isn't __time, so each input carries __time in an extra field. The order is by __time.
    testBuilder()
        .sql(
            """
                SELECT __time AS t, dim1 FROM foo WHERE m1 < 3
                UNION ALL
                SELECT TIME_FLOOR(__time, 'P1Y') AS t, dim1 FROM foo WHERE m1 > 4"""
        )
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(
                        new UnionDataSource(
                            ImmutableList.of(
                                new ProjectDataSource(
                                    FilteredDataSource.create(
                                        new TableDataSource(CalciteTests.DATASOURCE1),
                                        range("m1", ColumnType.FLOAT, null, 3.0, false, true)
                                    ),
                                    VirtualColumns.create(expressionVirtualColumn("u0", "\"__time\"", ColumnType.LONG))
                                ),
                                new ProjectDataSource(
                                    FilteredDataSource.create(
                                        new TableDataSource(CalciteTests.DATASOURCE1),
                                        range("m1", ColumnType.FLOAT, 4.0, null, true, false)
                                    ),
                                    VirtualColumns.create(
                                        expressionVirtualColumn(
                                            "v0",
                                            "timestamp_floor(\"__time\",'P1Y',null,'UTC')",
                                            ColumnType.LONG
                                        ),
                                        expressionVirtualColumn("u0", "\"v0\"", ColumnType.LONG)
                                    )
                                )
                            )
                        )
                    )
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("u0", "dim1", "__time")
                    .columnTypes(ColumnType.LONG, ColumnType.STRING, ColumnType.LONG)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{timestamp("2001-01-01"), "abc"},
                new Object[]{timestamp("2001-01-01"), "def"},
                new Object[]{timestamp("2000-01-02"), "10.1"},
                new Object[]{timestamp("2000-01-01"), ""}
            )
        )
        .run();
  }

  @NotYetSupported(Modes.DD_UNION)
  @Test
  public void testUnionAllWithNonTimeFieldNamedTime()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testBuilder()
        .sql(
            """
                SELECT dim1 AS __time FROM foo WHERE m1 < 3
                UNION ALL
                SELECT dim1 AS __time FROM foo WHERE m1 > 4"""
        )
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(fooUnionDataSource())
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("dim1", "__time")
                    .columnTypes(ColumnType.STRING, ColumnType.LONG)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc"},
                new Object[]{"def"},
                new Object[]{"10.1"},
                new Object[]{""}
            )
        )
        .run();
  }

  @NotYetSupported({Modes.UNION_TIME_ORDERED_LIMIT, Modes.DD_UNION})
  @Test
  public void testUnionAllWithAliasedTimeAndLimit()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testBuilder()
        .sql(
            """
                SELECT __time AS t, dim1 FROM foo WHERE m1 < 3
                UNION ALL
                SELECT __time AS t, dim1 FROM foo WHERE m1 > 4
                LIMIT 3"""
        )
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(fooUnionDataSource())
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("__time", "dim1")
                    .columnTypes(ColumnType.LONG, ColumnType.STRING)
                    .limit(3)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{timestamp("2001-01-03"), "abc"},
                new Object[]{timestamp("2001-01-02"), "def"},
                new Object[]{timestamp("2000-01-02"), "10.1"}
            )
        )
        .run();
  }

  @NotYetSupported({Modes.UNION_TIME_ORDERED_LIMIT, Modes.DD_UNION})
  @Test
  public void testUnionAllWithLimit()
  {
    final Map<String, Object> context = makeContext(Order.ASCENDING);

    testQuery(
        "SELECT __time, dim1 FROM foo WHERE m1 > 4 UNION ALL SELECT __time, dim1 FROM foo WHERE m1 < 3 LIMIT 3",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(
                    new UnionDataSource(
                        ImmutableList.of(
                            FilteredDataSource.create(
                                new TableDataSource(CalciteTests.DATASOURCE1),
                                range("m1", ColumnType.FLOAT, 4.0, null, true, false)
                            ),
                            FilteredDataSource.create(
                                new TableDataSource(CalciteTests.DATASOURCE1),
                                range("m1", ColumnType.FLOAT, null, 3.0, false, true)
                            )
                        )
                    )
                )
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("__time", "dim1")
                .columnTypes(ColumnType.LONG, ColumnType.STRING)
                .limit(3)
                .order(Order.ASCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{timestamp("2000-01-01"), ""},
            new Object[]{timestamp("2000-01-02"), "10.1"},
            new Object[]{timestamp("2001-01-02"), "def"}
        )
    );
  }

  @NotYetSupported(Modes.DD_UNION)
  @Test
  public void testNestedUnionAll()
  {
    // MSQ doesn't support nested unions, even without this parameter.
    msqIncompatible();

    final Map<String, Object> context = makeContext(Order.DESCENDING);
    final String sql = """
        SELECT m1 FROM foo WHERE m1 < 3
        UNION ALL
        SELECT m1 FROM (SELECT m1 FROM foo WHERE m1 > 2 UNION ALL SELECT m1 FROM foo WHERE m1 > 5)""";

    if (testBuilder().isDecoupledMode()) {
      testBuilder()
          .sql(sql)
          .queryContext(context)
          .expectedQueries(
              ImmutableList.of(
                  newScanQueryBuilder()
                      .dataSource(
                          new UnionDataSource(
                              ImmutableList.of(
                                  FilteredDataSource.create(
                                      new TableDataSource(CalciteTests.DATASOURCE1),
                                      range("m1", ColumnType.FLOAT, null, 3.0, false, true)
                                  ),
                                  FilteredDataSource.create(
                                      new TableDataSource(CalciteTests.DATASOURCE1),
                                      range("m1", ColumnType.FLOAT, 2.0, null, true, false)
                                  ),
                                  FilteredDataSource.create(
                                      new TableDataSource(CalciteTests.DATASOURCE1),
                                      range("m1", ColumnType.FLOAT, 5.0, null, true, false)
                                  )
                              )
                          )
                      )
                      .intervals(querySegmentSpec(Filtration.eternity()))
                      .columns("m1", "__time")
                      .columnTypes(ColumnType.FLOAT, ColumnType.LONG)
                      .order(Order.DESCENDING)
                      .context(context)
                      .build()
              )
          )
          .expectedResults(
              ImmutableList.of(
                  new Object[]{6.0f},
                  new Object[]{6.0f},
                  new Object[]{5.0f},
                  new Object[]{4.0f},
                  new Object[]{3.0f},
                  new Object[]{2.0f},
                  new Object[]{1.0f}
              )
          )
          .run();
    } else {
      // The native planner can't time-order a union with a union as an input, though it fails the same way with an
      // explicit ORDER BY __time. Ideally this would work, as it does with the decoupled planner.
      testQueryThrows(
          sql,
          context,
          DruidException.class,
          e -> Assertions.assertTrue(
              e.getMessage().contains("Unhandled Query Planning Failure"),
              e.getMessage()
          )
      );
    }
  }

  @NotYetSupported({Modes.UNION_INPUT_WITH_UNPROJECTED_SORT_COLUMN, Modes.DD_UNION})
  @Test
  public void testUnionAllOfLimitAndTable()
  {
    // MSQ doesn't support a top-level union with a limit as an input.
    msqIncompatible();

    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The union isn't time-sortable, since one input is a limit, but the limit's own input is.
    testBuilder()
        .sql("(SELECT m1 FROM foo LIMIT 2) UNION ALL (SELECT m1 FROM foo WHERE m1 > 2)")
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(CalciteTests.DATASOURCE1)
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("m1", "__time")
                    .columnTypes(ColumnType.FLOAT, ColumnType.LONG)
                    .limit(2)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build(),
                newScanQueryBuilder()
                    .dataSource(CalciteTests.DATASOURCE1)
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .filters(range("m1", ColumnType.FLOAT, 2.0, null, true, false))
                    .columns("m1")
                    .columnTypes(ColumnType.FLOAT)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            new UnorderedResultsVerifier(
                ImmutableList.of(
                    new Object[]{6.0f},
                    new Object[]{5.0f},
                    new Object[]{3.0f},
                    new Object[]{4.0f},
                    new Object[]{5.0f},
                    new Object[]{6.0f}
                ),
                ResultMatchMode.EQUALS,
                null
            )
        )
        .run();
  }

  @DecoupledTestConfig(quidemReason = QuidemTestCaseReason.UNION_ALL_QUERY)
  @NotYetSupported(Modes.DD_UNION)
  @Test
  public void testUnionAllWithAggregateIsUnaffected()
  {
    // MSQ doesn't support a top-level union of a scan and a groupBy.
    msqIncompatible();

    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // One input of the UNION ALL isn't a table, so the union isn't time-sortable.
    testBuilder()
        .sql("SELECT dim1 FROM foo WHERE m1 = 1 UNION ALL SELECT dim1 FROM foo WHERE m1 > 5 GROUP BY dim1")
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(CalciteTests.DATASOURCE1)
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .filters(equality("m1", 1.0, ColumnType.FLOAT))
                    .columns("dim1")
                    .columnTypes(ColumnType.STRING)
                    .context(context)
                    .build(),
                GroupByQuery.builder()
                            .setDataSource(CalciteTests.DATASOURCE1)
                            .setInterval(querySegmentSpec(Filtration.eternity()))
                            .setGranularity(Granularities.ALL)
                            .setDimFilter(range("m1", ColumnType.FLOAT, 5.0, null, true, false))
                            .setDimensions(dimensions(new DefaultDimensionSpec("dim1", "d0")))
                            .setContext(context)
                            .build()
            )
        )
        .expectedResults(
            new UnorderedResultsVerifier(
                ImmutableList.of(
                    new Object[]{""},
                    new Object[]{"abc"}
                ),
                ResultMatchMode.EQUALS,
                null
            )
        )
        .run();
  }

  @Test
  public void testInSubquery()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // IN is a filter, so it preserves the order, even though the planner implements it with a join.
    testQuery(
        "SELECT dim1 FROM foo WHERE dim1 IN (SELECT dim1 FROM foo WHERE m1 > 3)",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(
                    join(
                        new TableDataSource(CalciteTests.DATASOURCE1),
                        new QueryDataSource(
                            GroupByQuery.builder()
                                        .setDataSource(CalciteTests.DATASOURCE1)
                                        .setInterval(querySegmentSpec(Filtration.eternity()))
                                        .setGranularity(Granularities.ALL)
                                        .setDimFilter(range("m1", ColumnType.FLOAT, 3.0, null, true, false))
                                        .setDimensions(dimensions(new DefaultDimensionSpec("dim1", "d0")))
                                        .setContext(context)
                                        .build()
                        ),
                        "j0.",
                        equalsCondition(
                            DruidExpression.ofColumn(ColumnType.STRING, "dim1"),
                            DruidExpression.ofColumn(ColumnType.STRING, "j0.d0")
                        ),
                        JoinType.INNER
                    )
                )
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "__time")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .order(Order.DESCENDING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"abc"},
            new Object[]{"def"},
            new Object[]{"1"}
        )
    );
  }

  @Test
  public void testCorrelatedInSubqueryOverProjection()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The inner projection drops __time, so the correlated filter above it gets an input with an extra field.
    final String sql = """
        SELECT dim1 FROM (SELECT dim1, m1 FROM foo WHERE m1 > 0) f
        WHERE f.m1 IN (SELECT g.m1 FROM foo g WHERE g.dim1 = f.dim1 AND g.m1 > 3)
        LIMIT 2""";

    if (testBuilder().config.isRunningMSQ()) {
      testBuilder()
          .sql(sql)
          .queryContext(context)
          .expectedQueries(
              ImmutableList.of(
                  newScanQueryBuilder()
                      .dataSource(
                          join(
                              new QueryDataSource(
                                  newScanQueryBuilder()
                                      .dataSource(CalciteTests.DATASOURCE1)
                                      .intervals(querySegmentSpec(Filtration.eternity()))
                                      .filters(range("m1", ColumnType.FLOAT, 0.0, null, true, false))
                                      .columns("dim1", "m1", "__time")
                                      .columnTypes(ColumnType.STRING, ColumnType.FLOAT, ColumnType.LONG)
                                      .context(context)
                                      .build()
                              ),
                              new QueryDataSource(
                                  GroupByQuery.builder()
                                              .setDataSource(CalciteTests.DATASOURCE1)
                                              .setInterval(querySegmentSpec(Filtration.eternity()))
                                              .setGranularity(Granularities.ALL)
                                              .setDimFilter(
                                                  and(
                                                      range("m1", ColumnType.FLOAT, 3.0, null, true, false),
                                                      notNull("dim1")
                                                  )
                                              )
                                              .setDimensions(
                                                  dimensions(
                                                      new DefaultDimensionSpec("m1", "d0", ColumnType.FLOAT),
                                                      new DefaultDimensionSpec("dim1", "d1")
                                                  )
                                              )
                                              .setContext(context)
                                              .build()
                              ),
                              "j0.",
                              "((\"dim1\" == \"j0.d1\") && (\"m1\" == \"j0.d0\"))",
                              JoinType.INNER
                          )
                      )
                      .intervals(querySegmentSpec(Filtration.eternity()))
                      .columns("dim1", "__time")
                      .columnTypes(ColumnType.STRING, ColumnType.LONG)
                      .limit(2)
                      .order(Order.DESCENDING)
                      .context(context)
                      .build()
              )
          )
          .expectedResults(
              ImmutableList.of(
                  new Object[]{"abc"},
                  new Object[]{"def"}
              )
          )
          .run();
    } else {
      // Native can't time-order a scan of a join whose left side is a subquery. Failing beats ignoring the order.
      testQueryThrows(
          sql,
          context,
          UOE.class,
          e -> Assertions.assertTrue(
              e.getMessage().startsWith("Time-ordering on scan queries is only supported"),
              e.getMessage()
          )
      );
    }
  }

  @DecoupledTestConfig(quidemReason = QuidemTestCaseReason.EQUIV_PLAN)
  @Test
  public void testCorrelatedInSubqueryWithColumnAliases()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The correlation variable's fields are named by the alias list, not by the projection beneath it.
    testBuilder()
        .sql(
            """
                SELECT a FROM (SELECT __time, dim1, m1 FROM foo) AS f(t, a, b)
                WHERE f.b IN (SELECT g.m1 FROM foo g WHERE g.dim1 = f.a AND g.m1 > 4)
                LIMIT 2"""
        )
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(
                        join(
                            new TableDataSource(CalciteTests.DATASOURCE1),
                            new QueryDataSource(
                                GroupByQuery.builder()
                                            .setDataSource(CalciteTests.DATASOURCE1)
                                            .setInterval(querySegmentSpec(Filtration.eternity()))
                                            .setGranularity(Granularities.ALL)
                                            .setDimFilter(
                                                and(
                                                    range("m1", ColumnType.FLOAT, 4.0, null, true, false),
                                                    notNull("dim1")
                                                )
                                            )
                                            .setDimensions(
                                                dimensions(
                                                    new DefaultDimensionSpec("m1", "d0", ColumnType.FLOAT),
                                                    new DefaultDimensionSpec("dim1", "d1")
                                                )
                                            )
                                            .setContext(context)
                                            .build()
                            ),
                            "j0.",
                            "((\"dim1\" == \"j0.d1\") && (\"m1\" == \"j0.d0\"))",
                            JoinType.INNER
                        )
                    )
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("dim1", "__time")
                    .columnTypes(ColumnType.STRING, ColumnType.LONG)
                    .limit(2)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"abc"},
                new Object[]{"def"}
            )
        )
        .run();
  }

  @Test
  public void testCorrelatedInSubqueryOverProjectionWithColumnAliases()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // Like testCorrelatedInSubqueryOverProjection, but the correlation variable has aliased fields.
    final String sql = """
        SELECT a FROM (SELECT dim1, m1 FROM foo WHERE m1 > 0) AS f(a, b)
        WHERE f.b IN (SELECT g.m1 FROM foo g WHERE g.dim1 = f.a AND g.m1 > 3)
        LIMIT 2""";

    if (testBuilder().config.isRunningMSQ()) {
      testBuilder()
          .sql(sql)
          .queryContext(context)
          .expectedQueries(
              ImmutableList.of(
                  newScanQueryBuilder()
                      .dataSource(
                          join(
                              new QueryDataSource(
                                  newScanQueryBuilder()
                                      .dataSource(CalciteTests.DATASOURCE1)
                                      .intervals(querySegmentSpec(Filtration.eternity()))
                                      .filters(range("m1", ColumnType.FLOAT, 0.0, null, true, false))
                                      .columns("dim1", "m1", "__time")
                                      .columnTypes(ColumnType.STRING, ColumnType.FLOAT, ColumnType.LONG)
                                      .context(context)
                                      .build()
                              ),
                              new QueryDataSource(
                                  GroupByQuery.builder()
                                              .setDataSource(CalciteTests.DATASOURCE1)
                                              .setInterval(querySegmentSpec(Filtration.eternity()))
                                              .setGranularity(Granularities.ALL)
                                              .setDimFilter(
                                                  and(
                                                      range("m1", ColumnType.FLOAT, 3.0, null, true, false),
                                                      notNull("dim1")
                                                  )
                                              )
                                              .setDimensions(
                                                  dimensions(
                                                      new DefaultDimensionSpec("m1", "d0", ColumnType.FLOAT),
                                                      new DefaultDimensionSpec("dim1", "d1")
                                                  )
                                              )
                                              .setContext(context)
                                              .build()
                              ),
                              "j0.",
                              "((\"dim1\" == \"j0.d1\") && (\"m1\" == \"j0.d0\"))",
                              JoinType.INNER
                          )
                      )
                      .intervals(querySegmentSpec(Filtration.eternity()))
                      .columns("dim1", "__time")
                      .columnTypes(ColumnType.STRING, ColumnType.LONG)
                      .limit(2)
                      .order(Order.DESCENDING)
                      .context(context)
                      .build()
              )
          )
          .expectedResults(
              ImmutableList.of(
                  new Object[]{"abc"},
                  new Object[]{"def"}
              )
          )
          .run();
    } else {
      // Native can't time-order a scan of a join whose left side is a subquery.
      testQueryThrows(
          sql,
          context,
          UOE.class,
          e -> Assertions.assertTrue(
              e.getMessage().startsWith("Time-ordering on scan queries is only supported"),
              e.getMessage()
          )
      );
    }
  }

  @NotYetSupported(Modes.TIME_ORDERED_SCALAR_SUBQUERY)
  @Test
  public void testScalarSubqueryInSelect()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testBuilder()
        .sql("SELECT m1, (SELECT MAX(m1) FROM foo) FROM foo LIMIT 2")
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(
                        join(
                            new TableDataSource(CalciteTests.DATASOURCE1),
                            new QueryDataSource(
                                Druids.newTimeseriesQueryBuilder()
                                      .dataSource(CalciteTests.DATASOURCE1)
                                      .intervals(querySegmentSpec(Filtration.eternity()))
                                      .granularity(Granularities.ALL)
                                      .aggregators(new FloatMaxAggregatorFactory("a0", "m1"))
                                      .context(context)
                                      .build()
                            ),
                            "j0.",
                            "1",
                            JoinType.LEFT
                        )
                    )
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("m1", "j0.a0", "__time")
                    .columnTypes(ColumnType.FLOAT, ColumnType.FLOAT, ColumnType.LONG)
                    .limit(2)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{6.0f, 6.0f},
                new Object[]{5.0f, 6.0f}
            )
        )
        .run();
  }

  @Test
  public void testLimitZero()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testBuilder()
        .sql("SELECT dim1 FROM foo LIMIT 0")
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(
                        InlineDataSource.fromIterable(
                            ImmutableList.of(),
                            RowSignature.builder()
                                        .add("dim1", ColumnType.STRING)
                                        .build()
                        )
                    )
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("dim1")
                    .columnTypes(ColumnType.STRING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(ImmutableList.of())
        .run();
  }

  @Test
  public void testLimitZeroWithTimeColumnAndFilter()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testBuilder()
        .sql("SELECT __time, dim1 FROM foo WHERE m1 > 1 LIMIT 0")
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(
                        InlineDataSource.fromIterable(
                            ImmutableList.of(),
                            RowSignature.builder()
                                        .add("__time", ColumnType.LONG)
                                        .add("dim1", ColumnType.STRING)
                                        .build()
                        )
                    )
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .columns("__time", "dim1")
                    .columnTypes(ColumnType.LONG, ColumnType.STRING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(ImmutableList.of())
        .run();
  }

  @Test
  public void testAliasNamedTime()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    // The natural order is by the table's __time, not by an output column that happens to have that name.
    testBuilder()
        .sql("SELECT dim1 AS __time FROM foo WHERE m1 < 4")
        .queryContext(context)
        .expectedQueries(
            ImmutableList.of(
                newScanQueryBuilder()
                    .dataSource(CalciteTests.DATASOURCE1)
                    .intervals(querySegmentSpec(Filtration.eternity()))
                    .filters(range("m1", ColumnType.FLOAT, null, 4.0, false, true))
                    .columns("dim1", "__time")
                    .columnTypes(ColumnType.STRING, ColumnType.LONG)
                    .order(Order.DESCENDING)
                    .context(context)
                    .build()
            )
        )
        .expectedResults(
            ImmutableList.of(
                new Object[]{"2"},
                new Object[]{"10.1"},
                new Object[]{""}
            )
        )
        .run();
  }

  @Test
  public void testJoinIsUnaffected()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT f.dim1, l.v FROM foo f INNER JOIN lookup.lookyloo l ON f.dim1 = l.k",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(
                    join(
                        new TableDataSource(CalciteTests.DATASOURCE1),
                        new LookupDataSource("lookyloo"),
                        "j0.",
                        equalsCondition(
                            DruidExpression.ofColumn(ColumnType.STRING, "dim1"),
                            DruidExpression.ofColumn(ColumnType.STRING, "j0.k")
                        ),
                        JoinType.INNER
                    )
                )
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("dim1", "j0.v")
                .columnTypes(ColumnType.STRING, ColumnType.STRING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"abc", "xabc"}
        )
    );
  }

  @Test
  public void testLookupIsUnaffected()
  {
    final Map<String, Object> context = makeContext(Order.DESCENDING);

    testQuery(
        "SELECT k FROM lookup.lookyloo WHERE k = 'a'",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(new LookupDataSource("lookyloo"))
                .intervals(querySegmentSpec(Filtration.eternity()))
                .filters(equality("k", "a", ColumnType.STRING))
                .columns("k")
                .columnTypes(ColumnType.STRING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"a"}
        )
    );
  }

  @Test
  public void testNone()
  {
    final Map<String, Object> context = makeContext(Order.NONE);

    testQuery(
        "SELECT dim1 FROM foo WHERE m1 = 2",
        context,
        ImmutableList.of(
            newScanQueryBuilder()
                .dataSource(CalciteTests.DATASOURCE1)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .filters(equality("m1", 2.0, ColumnType.FLOAT))
                .columns("dim1")
                .columnTypes(ColumnType.STRING)
                .context(context)
                .build()
        ),
        ImmutableList.of(
            new Object[]{"10.1"}
        )
    );
  }

  @Test
  public void testInvalidValue()
  {
    testQueryThrows(
        "SELECT dim1 FROM foo",
        makeContext("sideways"),
        DruidException.class,
        e -> Assertions.assertEquals(
            "Query context parameter [sqlScanTimeOrder] should be one of [ascending, descending, none], "
            + "but got [sideways]",
            e.getMessage()
        )
    );
  }

  /**
   * Returns the datasource that the native planner uses for a {@code UNION ALL} of {@code foo WHERE m1 < 3} and
   * {@code foo WHERE m1 > 4}.
   */
  private static UnionDataSource fooUnionDataSource()
  {
    return new UnionDataSource(
        ImmutableList.of(
            FilteredDataSource.create(
                new TableDataSource(CalciteTests.DATASOURCE1),
                range("m1", ColumnType.FLOAT, null, 3.0, false, true)
            ),
            FilteredDataSource.create(
                new TableDataSource(CalciteTests.DATASOURCE1),
                range("m1", ColumnType.FLOAT, 4.0, null, true, false)
            )
        )
    );
  }

  protected static Map<String, Object> makeContext(final Object scanTimeOrder)
  {
    return ImmutableMap.<String, Object>builder()
                       .putAll(QUERY_CONTEXT_DEFAULT)
                       .put(QueryContextParameters.SQL_SCAN_TIME_ORDER.getName(), scanTimeOrder.toString())
                       .build();
  }
}
