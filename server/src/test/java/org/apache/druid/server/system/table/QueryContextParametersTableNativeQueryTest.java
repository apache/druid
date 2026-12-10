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

import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.JodaUtils;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.Druids;
import org.apache.druid.query.OrderBy;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.SystemTableDataSource;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.ResponseContext;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.operator.ColumnWithDirection;
import org.apache.druid.query.operator.NaivePartitioningOperatorFactory;
import org.apache.druid.query.operator.NaiveSortOperatorFactory;
import org.apache.druid.query.operator.Operator;
import org.apache.druid.query.operator.OperatorFactory;
import org.apache.druid.query.operator.OperatorSequence;
import org.apache.druid.query.operator.ScanOperatorFactory;
import org.apache.druid.query.operator.SegmentToRowsAndColumnsOperator;
import org.apache.druid.query.operator.WindowOperatorQuery;
import org.apache.druid.query.operator.window.WindowOperatorFactory;
import org.apache.druid.query.operator.window.ranking.WindowRowNumberProcessor;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.column.ColumnAccessor;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryEngine;
import org.apache.druid.query.spec.LegacySegmentSpec;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.Access;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.Authorizer;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ResourceType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Runs native queries on {@code sys.query_context_parameters} the way the Broker reads it: through
 * {@link SystemTableSegmentWrangler}, with the access that authorizing the query attaches.
 */
public class QueryContextParametersTableNativeQueryTest
{
  private static final String TABLE = QueryContextParametersTableDescriptor.TABLE_NAME;
  private static final AuthenticationResult AUTHENTICATION_RESULT =
      new AuthenticationResult("test-user", "test", null, null);
  private static final int EFFECTIVE_VALUE = QueryContextParametersTableDescriptor.COL_EFFECTIVE_VALUE.index;
  private static final int EFFECTIVE_SOURCE = QueryContextParametersTableDescriptor.COL_EFFECTIVE_SOURCE.index;

  private final DefaultObjectMapper jsonMapper = new DefaultObjectMapper();
  private final DefaultQueryConfig queryConfig = new DefaultQueryConfig(Map.of("timeout", 30000));
  private final Properties properties = new Properties();
  private final QueryContextParametersTableDataProvider provider =
      new QueryContextParametersTableDataProvider(jsonMapper, queryConfig, properties);
  private final SystemTableSegmentWrangler wrangler = new SystemTableSegmentWrangler(
      Map.of(TABLE, provider),
      Map.of(TABLE, new QueryContextParametersTableDescriptor())
  );

  /**
   * A caller that may read the Broker configuration reads the same rows as the provider builds, array columns
   * included.
   */
  @Test
  public void testScanReturnsEveryValueToCallerThatMayReadConfig()
  {
    final List<Object[]> rows = scanAllColumns(true);
    final List<Object[]> expectedRows = providerRows();

    Assertions.assertEquals(expectedRows.size(), rows.size());
    for (int i = 0; i < rows.size(); i++) {
      Assertions.assertArrayEquals(expectedRows.get(i), rows.get(i), String.valueOf(expectedRows.get(i)[0]));
    }
    final Object[] timeout = row(rows, QueryContextParameters.TIMEOUT.getName());
    Assertions.assertEquals("30000", timeout[EFFECTIVE_VALUE]);
    Assertions.assertEquals("DEFAULT_CONTEXT_PROPERTY", timeout[EFFECTIVE_SOURCE]);
  }

  /**
   * A caller that may not read the Broker configuration reads every parameter, but no effective default.
   */
  @Test
  public void testScanHidesEffectiveDefaultsFromCallerThatMayNotReadConfig()
  {
    final List<Object[]> rows = scanAllColumns(false);
    final List<Object[]> expectedRows = providerRows();

    Assertions.assertEquals(expectedRows.size(), rows.size());
    for (int i = 0; i < rows.size(); i++) {
      final Object[] expectedRow = expectedRows.get(i);
      expectedRow[EFFECTIVE_VALUE] = null;
      expectedRow[EFFECTIVE_SOURCE] = "UNAUTHORIZED";
      Assertions.assertArrayEquals(expectedRow, rows.get(i), String.valueOf(expectedRow[0]));
    }
  }

  /**
   * Filters run on the masked values, so a caller that may not read the Broker configuration can't find rows by their
   * effective defaults, with or without ordering.
   */
  @Test
  public void testFilterOnMaskedColumnDoesNotRevealValues()
  {
    final EqualityFilter configured =
        new EqualityFilter("effective_source", ColumnType.STRING, "DEFAULT_CONTEXT_PROPERTY", null);

    Assertions.assertEquals(1, scan(true, configured, false).size());
    Assertions.assertEquals(0, scan(false, configured, false).size());
    Assertions.assertEquals(0, scan(false, configured, true).size());
  }

  /**
   * SELECT name, effective_source, ROW_NUMBER() OVER (ORDER BY name) FROM sys.query_context_parameters, run by a
   * caller that may not read the Broker configuration.
   */
  @Test
  public void testWindowQueryHidesEffectiveDefaults()
  {
    final RowSignature outputSignature = RowSignature.builder()
                                                     .add("name", ColumnType.STRING)
                                                     .add("effective_source", ColumnType.STRING)
                                                     .add("rn", ColumnType.LONG)
                                                     .build();
    final WindowOperatorQuery query = new WindowOperatorQuery(
        authorizedDataSource(false),
        new LegacySegmentSpec(Intervals.ETERNITY),
        Collections.emptyMap(),
        outputSignature,
        List.of(
            new NaiveSortOperatorFactory(List.of(ColumnWithDirection.ascending("name"))),
            new NaivePartitioningOperatorFactory(List.of()),
            new WindowOperatorFactory(new WindowRowNumberProcessor("rn"))
        ),
        List.of(new ScanOperatorFactory(null, null, null, List.of("name", "effective_source"), null, null))
    );

    final List<RowsAndColumns> results = runWindowOperators(query).toList();

    Assertions.assertEquals(1, results.size());
    final RowsAndColumns rac = results.get(0);
    final ColumnAccessor name = rac.findColumn("name").toAccessor();
    final ColumnAccessor effectiveSource = rac.findColumn("effective_source").toAccessor();
    final ColumnAccessor rowNumber = rac.findColumn("rn").toAccessor();
    Assertions.assertEquals(
        providerRows().size(),
        rac.numRows()
    );
    for (int i = 0; i < rac.numRows(); i++) {
      Assertions.assertEquals("UNAUTHORIZED", effectiveSource.getObject(i));
      Assertions.assertEquals(i + 1L, rowNumber.getLong(i));
      if (i > 0) {
        Assertions.assertTrue(((String) name.getObject(i - 1)).compareTo((String) name.getObject(i)) < 0);
      }
    }
  }

  /**
   * Returns every row of the provider with every column, read in small row groups so that the provider refills its row
   * group several times.
   */
  private List<Object[]> providerRows()
  {
    final SystemTableColumnSelection allColumns =
        SystemTableColumnSelection.all(QueryContextParametersTableDescriptor.ROW_SIGNATURE);
    final List<Object[]> rows = new ArrayList<>();
    SystemTableRowGroup.toRows(provider.getRowGroups(List.of(), allColumns, 7), allColumns).forEach(rows::add);
    return rows;
  }

  private List<Object[]> scanAllColumns(final boolean canReadConfig)
  {
    return scan(canReadConfig, null, false);
  }

  /**
   * Scans every column of the rows that match the filter, ordered by name if {@code ordered}.
   */
  private List<Object[]> scan(final boolean canReadConfig, @Nullable final DimFilter filter, final boolean ordered)
  {
    final ScanQuery query =
        Druids.newScanQueryBuilder()
              .dataSource(authorizedDataSource(canReadConfig))
              .eternityInterval()
              .filters(filter)
              .orderBy(ordered ? List.of(OrderBy.ascending("name")) : List.of())
              .columns(QueryContextParametersTableDescriptor.ROW_SIGNATURE.getColumnNames())
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_COMPACTED_LIST)
              .build();
    final ResponseContext responseContext = ResponseContext.createEmpty();
    responseContext.putTimeoutTime(JodaUtils.MAX_INSTANT);
    final List<Object[]> rows = new ArrayList<>();
    new ScanQueryEngine().process(query, toSegment(query.getDataSource()), responseContext, null).forEach(
        result -> ((List<List<?>>) result.getEvents()).forEach(row -> rows.add(row.toArray()))
    );
    return rows;
  }

  private OperatorSequence runWindowOperators(final WindowOperatorQuery query)
  {
    Operator operator = new SegmentToRowsAndColumnsOperator(toSegment(query.getDataSource()));
    for (final OperatorFactory factory : query.getLeafOperators()) {
      operator = factory.wrap(operator);
    }
    for (final OperatorFactory factory : query.getOperators()) {
      operator = factory.wrap(operator);
    }
    final Operator finalOperator = operator;
    return new OperatorSequence(() -> finalOperator);
  }

  private Segment toSegment(final DataSource dataSource)
  {
    return wrangler.getSegmentsForIntervals(dataSource, List.of(Intervals.ETERNITY)).iterator().next();
  }

  private static Object[] row(final List<Object[]> rows, final String name)
  {
    return rows.stream().filter(row -> name.equals(row[0])).findFirst().orElseThrow();
  }

  /**
   * Returns the table with the access that authorizing the query attaches.
   */
  private static SystemTableDataSource authorizedDataSource(final boolean canReadConfig)
  {
    final SystemTableAccess access = new QueryContextParametersTableDescriptor()
        .getRowAuthorizer()
        .authorize(AUTHENTICATION_RESULT, authorizerMapper(canReadConfig));
    return new SystemTableDataSource(TABLE).withAccess(access);
  }

  private static AuthorizerMapper authorizerMapper(final boolean canReadConfig)
  {
    return new AuthorizerMapper(null)
    {
      @Override
      public Authorizer getAuthorizer(final String name)
      {
        return (authenticationResult, resource, action) ->
            ResourceType.CONFIG.equals(resource.getType()) && !canReadConfig ? Access.DENIED : Access.OK;
      }
    };
  }
}
