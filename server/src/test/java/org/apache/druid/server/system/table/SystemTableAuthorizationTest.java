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

package org.apache.druid.server.system.table;

import com.google.common.collect.Lists;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.extraction.UpperExtractionFn;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.BoundDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.ExpressionDimFilter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.NullFilter;
import org.apache.druid.query.filter.OrDimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.query.filter.TypedInFilter;
import org.apache.druid.query.ordering.StringComparators;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AllowAllAuthorizer;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class SystemTableAuthorizationTest
{
  private static final int DATASOURCE_COLUMN = 1;

  private static final DimFilter SAFE = new SelectorDimFilter("supervisor_id", "supervisor-a", null);
  private static final DimFilter UNSAFE = new ExpressionDimFilter("strlen(spec) > 10", ExprMacroTable.nil());

  /**
   * Filters that compare raw values with literals are row-safe, so they may reach the service that serves the table,
   * which reads rows before they are authorized.
   */
  @Test
  public void testFiltersOnRawValuesAreRowSafe()
  {
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(SAFE));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(
        new InDimFilter("supervisor_id", Set.of("supervisor-a", "supervisor-b"))
    ));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(
        new EqualityFilter("datasource", ColumnType.STRING, "wikipedia", null)
    ));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(
        new LikeDimFilter("supervisor_id", "supervisor-%", null, null)
    ));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(bound(null)));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(
        new TypedInFilter("supervisor_id", ColumnType.STRING, List.of("supervisor-a", "supervisor-b"), null, null)
    ));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(
        new RangeFilter("supervisor_id", ColumnType.STRING, "supervisor-a", "supervisor-c", null, null, null)
    ));
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(new NullFilter("supervisor_id", null)));
  }

  /**
   * Expressions and extraction functions run code on the row, which may fail or reveal a hidden row, so filters that
   * use them aren't row-safe.
   */
  @Test
  public void testFiltersThatTransformValuesAreNotRowSafe()
  {
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(UNSAFE));
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(
        new SelectorDimFilter("supervisor_id", "SUPERVISOR-A", new UpperExtractionFn(null))
    ));
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(
        new LikeDimFilter("supervisor_id", "SUPERVISOR-%", null, new UpperExtractionFn(null))
    ));
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(bound(new UpperExtractionFn(null))));
  }

  /**
   * NOT, OR and AND filters are row-safe only if all their children are.
   * One unsafe child, even under an OR that another child would satisfy, makes the whole filter unsafe.
   */
  @Test
  public void testCompositeFiltersAreRowSafeOnlyIfAllChildrenAre()
  {
    Assertions.assertTrue(SystemTableAuthorization.isRowSafeFilter(
        new AndDimFilter(new OrDimFilter(SAFE, bound(null)), new NotDimFilter(SAFE))
    ));

    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(new NotDimFilter(UNSAFE)));
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(new OrDimFilter(SAFE, UNSAFE)));
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(new AndDimFilter(SAFE, UNSAFE)));
    // The unsafe filter is nested two levels deep.
    Assertions.assertFalse(SystemTableAuthorization.isRowSafeFilter(
        new AndDimFilter(SAFE, new OrDimFilter(SAFE, new NotDimFilter(UNSAFE)))
    ));
  }

  /**
   * Rows are filtered by READ permission on their datasource, and the authorizer is asked once per datasource.
   */
  @Test
  public void testDataSourceReadRowAuthorizerAsksOncePerDatasource()
  {
    final List<String> authorizedDataSources = new ArrayList<>();
    final Authorizer authorizer = (authenticationResult, resource, action) -> {
      authorizedDataSources.add(resource.getName());
      return "allowed".equals(resource.getName()) ? Access.OK : Access.DENIED;
    };
    final List<Object[]> rows = List.of(
        new Object[]{"s1", "allowed"},
        new Object[]{"s2", "denied"},
        new Object[]{"s3", "allowed"},
        new Object[]{"s4", "denied"}
    );

    final List<Object> ids = new ArrayList<>();
    SystemTableAuthorization.dataSourceReadRowAuthorizer(DATASOURCE_COLUMN)
                            .authorize(
                                new AuthenticationResult("test", "authorizer", "test", null),
                                new AuthorizerMapper(Map.of("authorizer", authorizer))
                            )
                            .apply(rows, SupervisorTableDescriptor.ROW_SIGNATURE)
                            .forEach(row -> ids.add(row[0]));

    Assertions.assertEquals(List.of("s1", "s3"), ids);
    Assertions.assertEquals(List.of("allowed", "denied"), authorizedDataSources);
  }

  /**
   * A row without a datasource has no resource whose permission can be checked, so it is hidden from every caller.
   * Allow-all authorization takes a shortcut that skips the permission check, so it is tested along with an authorizer
   * that allows every datasource.
   */
  @Test
  public void testDataSourceReadRowAuthorizerDropsRowsWithoutDatasource()
  {
    final Authorizer allowsEveryDatasource = (authenticationResult, resource, action) -> Access.OK;
    final Object[] rowWithoutDatasource = new Object[]{"supervisor-none", null};
    final Object[] rowWithDatasource = new Object[]{"supervisor-wikipedia", "wikipedia"};

    for (final Authorizer authorizer : List.of(new AllowAllAuthorizer(null), allowsEveryDatasource)) {
      final List<Object[]> result = Lists.newArrayList(
          SystemTableAuthorization.dataSourceReadRowAuthorizer(DATASOURCE_COLUMN)
                                  .authorize(
                                      new AuthenticationResult("test", "authorizer", "test", null),
                                      new AuthorizerMapper(Map.of("authorizer", authorizer))
                                  )
                                  .apply(
                                      List.of(rowWithoutDatasource, rowWithDatasource),
                                      SupervisorTableDescriptor.ROW_SIGNATURE
                                  )
      );

      Assertions.assertEquals(1, result.size());
      Assertions.assertSame(rowWithDatasource, result.getFirst());
    }
  }

  private static BoundDimFilter bound(@Nullable final UpperExtractionFn extractionFn)
  {
    return new BoundDimFilter(
        "supervisor_id",
        "supervisor-a",
        "supervisor-z",
        false,
        true,
        null,
        extractionFn,
        StringComparators.LEXICOGRAPHIC
    );
  }
}
