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

package org.apache.druid.inputsource.hdfs;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.catalog.model.ColumnSpec;
import org.apache.druid.catalog.model.Columns;
import org.apache.druid.catalog.model.ResolvedTable;
import org.apache.druid.catalog.model.TableDefnRegistry;
import org.apache.druid.catalog.model.table.TableBuilder;
import org.apache.druid.catalog.model.table.TableFunction;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.storage.hdfs.HdfsStorageDruidModule;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class HdfsInputSourceDefnTest
{
  private final ObjectMapper mapper = makeMapper();

  /**
   * Neither the Parquet nor the ORC extension is loaded, so the registry has no definition for their formats.
   */
  private final TableDefnRegistry registry = new TableDefnRegistry(
      TableDefnRegistry.builtinTableDefns(),
      List.of(new HdfsInputSourceDefn()),
      TableDefnRegistry.builtinInputFormatDefns(),
      mapper
  );

  @Test
  public void testFormatOfExtensionWhichIsNotLoaded()
  {
    final TableFunction fn = registry.inputSourceDefnFor(HdfsInputSourceDefn.TYPE_KEY).adHocTableFn();

    for (String format : List.of("parquet", "orc")) {
      final DruidException e = Assertions.assertThrows(
          DruidException.class,
          () -> fn.apply(
              "hdfs",
              Map.of("paths", List.of("hdfs://localhost:8020/data"), "format", format),
              List.of(new ColumnSpec("x", "VARCHAR", null)),
              mapper
          )
      );
      Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
      Assertions.assertEquals(
          "Format [" + format + "] requires the [druid-" + format + "-extensions] extension to be loaded",
          e.getMessage()
      );
    }
  }

  /**
   * The function declares the arguments of the Parquet and ORC formats even without the extensions that define them, so
   * that using one gets a meaningful error instead of an unknown argument.
   */
  @Test
  public void testExtensionFormatParametersWithoutExtensions()
  {
    final TableFunction fn = registry.inputSourceDefnFor(HdfsInputSourceDefn.TYPE_KEY).adHocTableFn();

    for (String parameter : List.of("binaryAsString", "pruneColumns", "directRead")) {
      Assertions.assertEquals(1, fn.parameters().stream().filter(param -> parameter.equals(param.name())).count());
      assertInvalidInput(
          fn,
          Map.of("paths", List.of("hdfs://localhost:8020/data"), "format", "parquet", parameter, true),
          "Format [parquet] requires the [druid-parquet-extensions] extension to be loaded"
      );
      assertInvalidInput(
          fn,
          Map.of("paths", List.of("hdfs://localhost:8020/data"), "format", "csv", parameter, true),
          "Format [csv] does not support parameters [" + parameter + "]"
      );
    }
  }

  @Test
  public void testCatalogTableIsRejected()
  {
    final ResolvedTable table = registry.resolve(
        TableBuilder.external("foo")
                    .inputSource(Map.of("type", HdfsInputSourceDefn.TYPE_KEY, "paths", "hdfs://localhost:8020/data"))
                    .inputFormat(Map.of("type", "json"))
                    .column("x", Columns.STRING)
                    .build()
                    .spec()
    );

    final DruidException e = Assertions.assertThrows(DruidException.class, table::validate);
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
    Assertions.assertEquals("Catalog tables do not support the [hdfs] input source", e.getMessage());
  }

  private void assertInvalidInput(TableFunction fn, Map<String, Object> args, String message)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> fn.apply("hdfs", args, List.of(new ColumnSpec("x", "VARCHAR", null)), mapper)
    );
    Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
    Assertions.assertEquals(message, e.getMessage());
  }

  private static ObjectMapper makeMapper()
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new HdfsStorageDruidModule().getJacksonModules());
    mapper.setInjectableValues(
        new InjectableValues.Std()
            .addValue(Configuration.class, new Configuration())
            .addValue(HdfsInputSourceConfig.class, new HdfsInputSourceConfig(null))
    );
    return mapper;
  }
}
