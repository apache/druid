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

import org.apache.druid.client.DruidServerConfig;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.SelectorDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.log.StartupLoggingConfig;
import org.apache.druid.server.security.SensitiveProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;
import java.util.Set;

public class ServerPropertiesTableDataProviderTest
{
  private static final SystemTableColumnSelection ALL_COLUMNS =
      SystemTableColumnSelection.all(ServerPropertiesTableDescriptor.ROW_SIGNATURE);

  @Test
  public void testReturnsVisiblePropertiesAndNodeMetadata()
  {
    final Properties properties = new Properties();
    properties.setProperty("druid.test.visible", "visible");
    properties.setProperty("druid.test.password", "hidden");

    final ServerPropertiesTableDataProvider supplier = supplier(properties);
    final List<Object[]> rows = toRows(rows(supplier, List.of(), ALL_COLUMNS));

    Assertions.assertEquals(1, rows.size());
    Assertions.assertArrayEquals(
        new Object[]{
            "localhost:8080",
            "overlord",
            "[overlord]",
            "druid.test.visible",
            "visible",
            null
        },
        rows.get(0)
    );
  }

  /**
   * Configured {@code druid.server.hiddenProperties} are matched as case-insensitive substrings of property names.
   */
  @Test
  public void testMasksConfiguredHiddenProperties()
  {
    final Properties properties = new Properties();
    properties.setProperty("druid.test.visible", "visible");
    properties.setProperty("druid.test.MyHiddenValue", "hidden");
    properties.setProperty("druid.myhidden.endpoint", "hidden");

    final ServerPropertiesTableDataProvider supplier = new ServerPropertiesTableDataProvider(
        new DruidNode("overlord", "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.OVERLORD),
        properties,
        new SensitiveProperties(
            new DruidServerConfig(null, null)
            {
              @Override
              public Set<String> getHiddenProperties()
              {
                return Set.of("myHidden");
              }
            },
            null
        )
    );
    final List<Object[]> rows = toRows(rows(supplier, List.of(), ALL_COLUMNS));

    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals("druid.test.visible", rows.getFirst()[3]);
  }

  /**
   * Words of the deprecated {@code druid.startup.logging.maskProperties} are hidden too, as on
   * {@code /status/properties}.
   * The word isn't one of the default hidden properties, so only the deprecated setting hides it.
   * The SQL interpreter reads {@code sys.server_properties} from that endpoint, so both paths must hide the same
   * properties.
   */
  @Test
  public void testMasksDeprecatedStartupLoggingMaskProperties()
  {
    final Properties properties = new Properties();
    properties.setProperty("druid.test.visible", "visible");
    properties.setProperty("druid.test.legacyMasked", "hidden");

    final ServerPropertiesTableDataProvider supplier = new ServerPropertiesTableDataProvider(
        new DruidNode("overlord", "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.OVERLORD),
        properties,
        new SensitiveProperties(
            new DruidServerConfig(null, null),
            new StartupLoggingConfig()
            {
              @Override
              public List<String> getMaskProperties()
              {
                return List.of("legacyMasked");
              }
            }
        )
    );
    final List<Object[]> rows = toRows(rows(supplier, List.of(), ALL_COLUMNS));

    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals("druid.test.visible", rows.getFirst()[3]);
  }

  @Test
  public void testAppliesServerAndServiceNameFilters()
  {
    final ServerPropertiesTableDataProvider supplier = supplier(new Properties());
    final Filter wrongServer = new SelectorDimFilter("server", "other:8080", null).toFilter();
    final Filter wrongService = new EqualityFilter("service_name", ColumnType.STRING, "broker", null);

    Assertions.assertTrue(toRows(rows(supplier, List.of(wrongServer), ALL_COLUMNS)).isEmpty());
    Assertions.assertTrue(toRows(rows(supplier, List.of(wrongService), ALL_COLUMNS)).isEmpty());
    Assertions.assertFalse(
        toRows(
            rows(supplier, List.of(new SelectorDimFilter("server", "localhost:8080", null).toFilter()), ALL_COLUMNS)
        ).isEmpty()
    );
    Assertions.assertFalse(
        toRows(
            rows(supplier, 
                List.of(new EqualityFilter("server", ColumnType.STRING, "localhost:8080", null)),
                ALL_COLUMNS
            )
        ).isEmpty()
    );
  }

  /**
   * An equality filter compares values as its match type. A LONG equality on "01" matches the service name "1", so the
   * provider must not drop the row by comparing the strings.
   */
  @Test
  public void testDoesNotCompareNonStringEqualityAsStrings()
  {
    final ServerPropertiesTableDataProvider supplier = supplier("1", new Properties());
    final Filter numericEquality = new EqualityFilter("service_name", ColumnType.LONG, "01", null);

    Assertions.assertFalse(toRows(rows(supplier, List.of(numericEquality), ALL_COLUMNS)).isEmpty());
  }

  @Test
  public void testReturnsPlaceholderWhenNoPropertiesExist()
  {
    final ServerPropertiesTableDataProvider supplier = supplier(new Properties());
    final List<Object[]> rows = toRows(rows(supplier, List.of(), ALL_COLUMNS));

    Assertions.assertEquals(1, rows.size());
    Assertions.assertNull(rows.get(0)[3]);
    Assertions.assertNull(rows.get(0)[4]);
    Assertions.assertNull(rows.get(0)[5]);
  }

  private static ServerPropertiesTableDataProvider supplier(final Properties properties)
  {
    return supplier("overlord", properties);
  }

  private static ServerPropertiesTableDataProvider supplier(final String serviceName, final Properties properties)
  {
    return new ServerPropertiesTableDataProvider(
        new DruidNode(serviceName, "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.OVERLORD),
        properties,
        new SensitiveProperties(new DruidServerConfig(null, null), null)
    );
  }

  private static Iterable<Object[]> rows(
      final ServerPropertiesTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns
  )
  {
    return SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, 2), columns);
  }

  private static List<Object[]> toRows(final Iterable<Object[]> rows)
  {
    final List<Object[]> result = new java.util.ArrayList<>();
    rows.forEach(result::add);
    return result;
  }
}
