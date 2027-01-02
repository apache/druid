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
import org.apache.druid.query.QueryDataSource;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.union.UnionQuery;
import org.apache.druid.sql.calcite.NotYetSupported.NotYetSupportedProcessor;
import org.apache.druid.sql.calcite.rel.CannotBuildQueryException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class DecoupledPlanningCalciteUnionQueryTest extends CalciteUnionQueryTest
{
  @RegisterExtension
  NotYetSupportedProcessor notYetSupportedProcessor = new NotYetSupportedProcessor(NotYetSupported.Scope.DECOUPLED);

  @RegisterExtension
  DecoupledExtension decoupledExtension = new DecoupledExtension(this);

  @Override
  protected QueryTestBuilder testBuilder()
  {
    return decoupledExtension.testBuilder();
  }

  @Test
  public void testUnionAllLookups()
  {
    // Lookups cannot be arms of a UnionDataSource, so the union runs one query per arm. The coupled planner rejects
    // this query outright, so the case only arises here.
    skipVectorize();
    testBuilder()
        .sql(
            "SELECT COUNT(*) FROM (\n"
            + "SELECT k FROM lookup.lookyloo\n"
            + "UNION ALL\n"
            + "SELECT k FROM lookup.lookyloo\n"
            + ")"
        )
        .expectedResults(ImmutableList.of(new Object[]{8L}))
        .run();
  }

  @Test
  public void testRequireTimeConditionUnionAllWithLimitPositive()
  {
    skipVectorize();
    testBuilder()
        .plannerConfig(PLANNER_CONFIG_REQUIRE_TIME_CONDITION)
        .sql(
            "SELECT dim1 FROM druid.foo WHERE __time >= '2000-01-01'\n"
            + "UNION ALL\n"
            + "SELECT dim1 FROM druid.numfoo WHERE __time >= '2000-01-01'\n"
            + "LIMIT 100"
        )
        .expectedResults(
            new UnorderedResultsVerifier(
                ImmutableList.of(
                    new Object[]{""},
                    new Object[]{"10.1"},
                    new Object[]{"2"},
                    new Object[]{"1"},
                    new Object[]{"def"},
                    new Object[]{"abc"},
                    new Object[]{""},
                    new Object[]{"10.1"},
                    new Object[]{"2"},
                    new Object[]{"1"},
                    new Object[]{"def"},
                    new Object[]{"abc"}
                ),
                ResultMatchMode.EQUALS,
                null
            )
        )
        .addCustomVerification(QueryVerification.ofResults(results -> {
          Assertions.assertNull(results.exception);
          Assertions.assertEquals(1, results.recordedQueries.size());
          final ScanQuery scan = Assertions.assertInstanceOf(ScanQuery.class, results.recordedQueries.get(0));
          Assertions.assertEquals(100L, scan.getScanRowsLimit());
          final QueryDataSource dataSource = Assertions.assertInstanceOf(QueryDataSource.class, scan.getDataSource());
          final UnionQuery union = Assertions.assertInstanceOf(UnionQuery.class, dataSource.getQuery());
          Assertions.assertEquals(2, union.getQueries().size());
        }))
        .run();
  }

  @Test
  public void testRequireTimeConditionUnionAllWithLimitSecondBranchMissingFilterNegative()
  {
    final CannotBuildQueryException exception = Assertions.assertThrows(
        CannotBuildQueryException.class,
        () -> testBuilder()
            .plannerConfig(PLANNER_CONFIG_REQUIRE_TIME_CONDITION)
            .sql(
                "SELECT dim1 FROM druid.foo WHERE __time >= '2000-01-01'\n"
                + "UNION ALL\n"
                + "SELECT dim1 FROM druid.numfoo\n"
                + "LIMIT 100"
            )
            .run()
    );

    Assertions.assertEquals(
        "requireTimeCondition is enabled: datasource 'numfoo' inside a nested subquery has no filter on the __time column",
        exception.getMessage()
    );
  }

  @Test
  public void testRequireTimeConditionNestedUnionAllPositive()
  {
    skipVectorize();
    testBuilder()
        .plannerConfig(PLANNER_CONFIG_REQUIRE_TIME_CONDITION)
        .sql(
            "SELECT dim1 FROM (\n"
            + "SELECT dim1 FROM druid.foo WHERE __time >= '2000-01-01' AND dim1 = 'abc'\n"
            + "UNION ALL\n"
            + "SELECT dim1 FROM druid.numfoo WHERE __time >= '2000-01-01' AND dim1 = 'abc'\n"
            + "LIMIT 1\n"
            + ") u\n"
            + "UNION ALL\n"
            + "SELECT dim1 FROM druid.foo WHERE __time >= '2000-01-01' AND dim1 = 'def'\n"
            + "LIMIT 100"
        )
        .expectedResults(
            new UnorderedResultsVerifier(
                ImmutableList.of(new Object[]{"abc"}, new Object[]{"def"}),
                ResultMatchMode.EQUALS,
                null
            )
        )
        .addCustomVerification(QueryVerification.ofResults(results -> {
          Assertions.assertNull(results.exception);
          Assertions.assertEquals(1, results.recordedQueries.size());
          final ScanQuery scan = Assertions.assertInstanceOf(ScanQuery.class, results.recordedQueries.get(0));
          Assertions.assertEquals(100L, scan.getScanRowsLimit());
          final QueryDataSource dataSource = Assertions.assertInstanceOf(QueryDataSource.class, scan.getDataSource());
          final UnionQuery union = Assertions.assertInstanceOf(UnionQuery.class, dataSource.getQuery());
          Assertions.assertEquals(2, union.getQueries().size());
          final ScanQuery nestedScan = Assertions.assertInstanceOf(ScanQuery.class, union.getQueries().get(0));
          Assertions.assertEquals(1L, nestedScan.getScanRowsLimit());
          final QueryDataSource nestedDataSource = Assertions.assertInstanceOf(
              QueryDataSource.class,
              nestedScan.getDataSource()
          );
          final UnionQuery nestedUnion = Assertions.assertInstanceOf(UnionQuery.class, nestedDataSource.getQuery());
          Assertions.assertEquals(2, nestedUnion.getQueries().size());
        }))
        .run();
  }

  @Test
  public void testRequireTimeConditionNestedUnionAllMissingInnerFilterNegative()
  {
    final CannotBuildQueryException exception = Assertions.assertThrows(
        CannotBuildQueryException.class,
        () -> testBuilder()
            .plannerConfig(PLANNER_CONFIG_REQUIRE_TIME_CONDITION)
            .sql(
                "SELECT dim1 FROM (\n"
                + "SELECT dim1 FROM druid.foo WHERE __time >= '2000-01-01' AND dim1 = 'abc'\n"
                + "UNION ALL\n"
                + "SELECT dim1 FROM druid.numfoo WHERE dim1 = 'abc'\n"
                + "LIMIT 1\n"
                + ") u\n"
                + "UNION ALL\n"
                + "SELECT dim1 FROM druid.foo WHERE __time >= '2000-01-01' AND dim1 = 'def'\n"
                + "LIMIT 100"
            )
            .run()
    );

    Assertions.assertEquals(
        "requireTimeCondition is enabled: datasource 'numfoo' inside a nested subquery has no filter on the __time column",
        exception.getMessage()
    );
  }
}
