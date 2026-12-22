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
  /**
   * Parquet and ORC come from other extensions, which this mapper does not know about.
   */
  @Test
  public void testFormatOfExtensionWhichIsNotLoaded()
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new HdfsStorageDruidModule().getJacksonModules());
    mapper.setInjectableValues(
        new InjectableValues.Std()
            .addValue(Configuration.class, new Configuration())
            .addValue(HdfsInputSourceConfig.class, new HdfsInputSourceConfig(null))
    );
    final TableFunction fn =
        HdfsOperatorConversion.createRegistry(mapper).inputSourceDefnFor(HdfsInputSourceDefn.TYPE_KEY).adHocTableFn();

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
}
