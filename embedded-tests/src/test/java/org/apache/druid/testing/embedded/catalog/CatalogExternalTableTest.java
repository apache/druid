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

package org.apache.druid.testing.embedded.catalog;

import org.apache.druid.catalog.model.Columns;
import org.apache.druid.catalog.model.TableMetadata;
import org.apache.druid.catalog.model.table.TableBuilder;
import org.apache.druid.data.input.parquet.ParquetExtensionsModule;
import org.apache.druid.error.ExceptionMatcher;
import org.apache.druid.rpc.HttpResponseException;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * Verifies that the Coordinator accepts catalog external tables that use an input format contributed by an
 * extension, which requires the format definition to reach the catalog through Guice.
 */
public class CatalogExternalTableTest extends CatalogTestBase
{
  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return super.createCluster().addExtension(ParquetExtensionsModule.class);
  }

  @Test
  public void testCreateTableWithExtensionInputFormat()
  {
    final TestCatalogClient client = new TestCatalogClient(cluster);
    final TableMetadata table = externalTable("parquet_table", Map.of("type", "parquet", "binaryAsString", true));

    client.createTable(table, false);

    Assertions.assertEquals(table.spec(), client.readTable(table.id()).spec());
  }

  @Test
  public void testCreateTableWithInputFormatOfUnloadedExtension()
  {
    final TestCatalogClient client = new TestCatalogClient(cluster);
    final TableMetadata table = externalTable("orc_table", Map.of("type", "orc"));

    final Exception exception = Assertions.assertThrows(
        Exception.class,
        () -> client.createTable(table, false)
    );
    ExceptionMatcher.of(HttpResponseException.class)
                    .expectMessageContains("400 Bad Request")
                    .expectMessageContains("Input format type orc is not registered")
                    .assertThat(exception);
  }

  private static TableMetadata externalTable(String name, Map<String, Object> inputFormat)
  {
    return TableBuilder.external(name)
                       .inputSource(Map.of("type", "local", "files", List.of("/tmp/data")))
                       .inputFormat(inputFormat)
                       .column("x", Columns.STRING)
                       .build();
  }
}
