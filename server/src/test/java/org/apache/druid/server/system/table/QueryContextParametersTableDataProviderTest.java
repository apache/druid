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
import org.apache.druid.query.DefaultQueryConfig;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.query.context.QueryContextParameter;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class QueryContextParametersTableDataProviderTest
{
  private static final RowSignature SIGNATURE = QueryContextParametersTableDescriptor.ROW_SIGNATURE;

  private final DefaultQueryConfig queryConfig = new DefaultQueryConfig(Map.of("timeout", 30000));

  /**
   * Only the selected columns are filled, with the values they have when every column is selected.
   * The provider refills one small row group, so a column that is null in some rows must not keep the value of an
   * earlier group.
   * Selecting {@code effective_source} alone fills it without {@code effective_value}.
   */
  @Test
  public void testFillsOnlySelectedColumns()
  {
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        SIGNATURE,
        Set.of("name", "value_range", "native_query_types", "statement_types", "deprecation", "effective_source"),
        Set.of()
    );

    final List<Object[]> allRows = read(newProvider(queryConfig), SystemTableColumnSelection.all(SIGNATURE), 512);
    final List<Object[]> rows = read(newProvider(queryConfig), columns, 5);

    Assertions.assertEquals(allRows.size(), rows.size());
    for (int i = 0; i < rows.size(); i++) {
      final Object[] expectedRow = new Object[SIGNATURE.size()];
      for (int column = 0; column < SIGNATURE.size(); column++) {
        expectedRow[column] = columns.isRead(column) ? allRows.get(i)[column] : null;
      }
      // Compares array values by their elements.
      Assertions.assertArrayEquals(expectedRow, rows.get(i), String.valueOf(allRows.get(i)[0]));
    }
  }

  /**
   * The Broker configuration is read only when an effective-default column is selected.
   */
  @Test
  public void testReadsBrokerConfigOnlyForEffectiveDefaults()
  {
    final QueryConfigProvider queryConfigProvider = Mockito.mock(QueryConfigProvider.class);
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        SIGNATURE,
        Set.of("name", "engines", "is_nullable"),
        Set.of()
    );

    final List<Object[]> rows = read(newProvider(queryConfigProvider), columns, 5);

    final long userSettable = QueryContextParameters.ALL
        .get()
        .values()
        .stream()
        .filter(parameter -> parameter.getVisibility() != QueryContextParameter.Visibility.SYSTEM)
        .count();
    Assertions.assertEquals(userSettable, rows.size());
    Mockito.verifyNoInteractions(queryConfigProvider);
  }

  private static QueryContextParametersTableDataProvider newProvider(final QueryConfigProvider queryConfigProvider)
  {
    return new QueryContextParametersTableDataProvider(new DefaultObjectMapper(), queryConfigProvider, new Properties());
  }

  private static List<Object[]> read(
      final QueryContextParametersTableDataProvider provider,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    final List<Object[]> rows = new ArrayList<>();
    SystemTableRowGroup.toRows(provider.getRowGroups(List.of(), columns, maxRows), columns).forEach(rows::add);
    return rows;
  }
}
