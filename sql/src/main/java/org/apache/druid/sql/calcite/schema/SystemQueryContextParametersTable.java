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
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.query.SystemTableAccess;
import org.apache.druid.query.context.QueryContextParameter;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.AuthenticationResult;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.system.table.QueryContextParametersTableDataProvider;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableCursorFactory;
import org.apache.druid.server.system.table.SystemTableRowAuthorizer;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.apache.druid.sql.calcite.table.RowSignatures;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * System table {@code sys.query_context_parameters}, listing the query context parameters declared in
 * {@link QueryContextParameters#ALL} that users can set, together with their type, default, applicability and
 * documentation. {@link QueryContextParameter.Visibility#SYSTEM} parameters, which only Druid sets, are excluded.
 *
 * <p>Its rows come from {@link QueryContextParametersTableDataProvider}, and the access of
 * {@link QueryContextParametersTableDescriptor} decides which of their values the user may read, as on the Druid
 * engine.</p>
 */
public class SystemQueryContextParametersTable extends AbstractTable
    implements ScannableTable, SystemTableDataSourceTable
{
  public static final String TABLE_NAME = QueryContextParametersTableDescriptor.TABLE_NAME;

  static final RowSignature ROW_SIGNATURE = QueryContextParametersTableDescriptor.ROW_SIGNATURE;

  private static final int[] ARRAY_COLUMNS =
      IntStream.range(0, ROW_SIGNATURE.size())
               .filter(column -> ColumnType.STRING_ARRAY.equals(ROW_SIGNATURE.getColumnType(column).orElse(null)))
               .toArray();

  private static final SystemTableRowAuthorizer ROW_AUTHORIZER =
      new QueryContextParametersTableDescriptor().getRowAuthorizer();

  private final QueryContextParametersTableDataProvider provider;
  private final AuthorizerMapper authorizerMapper;
  private final AuthenticationResult authenticationResult;
  private final boolean enableDruidEngineForSystemTables;

  public SystemQueryContextParametersTable(
      final ObjectMapper jsonMapper,
      final QueryConfigProvider queryConfigProvider,
      final Properties properties,
      final AuthorizerMapper authorizerMapper,
      final AuthenticationResult authenticationResult,
      final boolean enableDruidEngineForSystemTables
  )
  {
    this.provider = new QueryContextParametersTableDataProvider(jsonMapper, queryConfigProvider, properties);
    this.authorizerMapper = authorizerMapper;
    this.authenticationResult = authenticationResult;
    this.enableDruidEngineForSystemTables = enableDruidEngineForSystemTables;
  }

  @Override
  public RelDataType getRowType(final RelDataTypeFactory typeFactory)
  {
    return RowSignatures.toRelDataType(ROW_SIGNATURE, typeFactory);
  }

  @Override
  public Schema.TableType getJdbcTableType()
  {
    return Schema.TableType.SYSTEM_TABLE;
  }

  @Override
  @Nullable
  public DruidTable asDataSourceTable()
  {
    return enableDruidEngineForSystemTables ? new QueryContextParametersDataSourceTable() : null;
  }

  @Override
  public Enumerable<Object[]> scan(final DataContext root)
  {
    final SystemTableAccess access = ROW_AUTHORIZER.authorize(authenticationResult, authorizerMapper);
    final List<Object[]> rows = new ArrayList<>();
    // The provider doesn't fill the columns whose values the caller may not read, so it doesn't compute them.
    final SystemTableColumnSelection columns = SystemTableColumnSelection.of(
        ROW_SIGNATURE,
        SystemTableCursorFactory.unmaskedColumns(ROW_SIGNATURE, null, access),
        Set.of()
    );
    final Iterable<SystemTableRowGroup> rowGroups =
        provider.getRowGroups(List.of(), columns, SystemTableCursorFactory.ROW_GROUP_SIZE);
    for (final Object[] row : access.apply(SystemTableRowGroup.toRows(rowGroups, columns), ROW_SIGNATURE)) {
      for (final int column : ARRAY_COLUMNS) {
        if (row[column] != null) {
          row[column] = SortableStringList.of((Object[]) row[column]);
        }
      }
      rows.add(row);
    }
    return Linq4j.asEnumerable(rows);
  }

  /**
   * Value of an {@code ARRAY<VARCHAR>} column. The Bindable sort casts column values to {@link Comparable}, so array
   * values must be comparable for {@code ORDER BY} on these columns to work. Arrays compare element by element, and a
   * shorter array that is a prefix of a longer one sorts first.
   */
  static final class SortableStringList extends ArrayList<String> implements Comparable<SortableStringList>
  {
    private static SortableStringList of(final Object[] values)
    {
      final SortableStringList list = new SortableStringList();
      for (final Object value : values) {
        list.add((String) value);
      }
      return list;
    }

    @Override
    public int compareTo(final SortableStringList other)
    {
      final int common = Math.min(size(), other.size());
      for (int i = 0; i < common; i++) {
        final int comparison = get(i).compareTo(other.get(i));
        if (comparison != 0) {
          return comparison;
        }
      }
      return Integer.compare(size(), other.size());
    }
  }
}
