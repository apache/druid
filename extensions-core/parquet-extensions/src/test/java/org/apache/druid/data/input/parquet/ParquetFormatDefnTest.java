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

package org.apache.druid.data.input.parquet;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.catalog.model.CatalogUtils;
import org.apache.druid.catalog.model.Columns;
import org.apache.druid.catalog.model.ResolvedTable;
import org.apache.druid.catalog.model.TableDefnRegistry;
import org.apache.druid.catalog.model.table.ExternalTableDefn;
import org.apache.druid.catalog.model.table.ExternalTableSpec;
import org.apache.druid.catalog.model.table.TableBuilder;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.IAE;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class ParquetFormatDefnTest
{
  private final ObjectMapper mapper = makeMapper();
  private final TableDefnRegistry registry = new TableDefnRegistry(
      TableDefnRegistry.builtinTableDefns(),
      TableDefnRegistry.builtinInputSourceDefns(),
      CatalogUtils.concatLists(TableDefnRegistry.builtinInputFormatDefns(), List.of(new ParquetFormatDefn())),
      mapper
  );

  @Test
  public void testCatalogTable()
  {
    final ResolvedTable table = registry.resolve(
        TableBuilder.external("foo")
                    .inputSource(Map.of("type", "local", "files", List.of("/tmp/data.parquet")))
                    .inputFormat(Map.of("type", ParquetFormatDefn.TYPE_KEY, "binaryAsString", true))
                    .column("x", Columns.STRING)
                    .build()
                    .spec()
    );
    table.validate();

    final ExternalTableSpec spec = ((ExternalTableDefn) table.defn()).convert(table);
    final ParquetInputFormat format = (ParquetInputFormat) spec.inputFormat;
    Assertions.assertTrue(format.getBinaryAsString());
  }

  @Test
  public void testCatalogTableWithInvalidBinaryAsString()
  {
    final ResolvedTable table = registry.resolve(
        TableBuilder.external("foo")
                    .inputSource(Map.of("type", "local", "files", List.of("/tmp/data.parquet")))
                    .inputFormat(Map.of("type", ParquetFormatDefn.TYPE_KEY, "binaryAsString", "not a boolean"))
                    .column("x", Columns.STRING)
                    .build()
                    .spec()
    );

    Assertions.assertThrows(IAE.class, table::validate);
  }

  private static ObjectMapper makeMapper()
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new ParquetExtensionsModule().getJacksonModules());
    mapper.setInjectableValues(new InjectableValues.Std().addValue(Configuration.class, new Configuration()));
    return mapper;
  }
}
