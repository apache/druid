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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.google.common.base.Throwables;
import org.apache.druid.catalog.model.ColumnSpec;
import org.apache.druid.catalog.model.table.BaseTableFunction.Parameter;
import org.apache.druid.catalog.model.table.InputFormatDefn;
import org.apache.druid.catalog.model.table.InputFormats;
import org.apache.druid.catalog.model.table.TableFunction.ParameterDefn;
import org.apache.druid.catalog.model.table.TableFunction.ParameterType;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.java.util.common.IAE;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Definitions of the file formats which the {@code HDFS} table function supports.
 *
 * <p>Parquet and ORC live in other extensions, so they are created by their JSON type name instead of by class. This
 * keeps this extension free of a dependency on them; the one which is used must be loaded.
 */
public class HdfsInputFormats
{
  public static final String BINARY_AS_STRING_PARAMETER = "binaryAsString";
  public static final String PRUNE_COLUMNS_PARAMETER = "pruneColumns";
  public static final String DIRECT_READ_PARAMETER = "directRead";

  static final List<InputFormatDefn> DEFNS = List.of(
      new InputFormats.CsvFormatDefn(),
      new InputFormats.DelimitedFormatDefn(),
      new InputFormats.JsonFormatDefn(),
      new ExtensionFormatDefn(
          "parquet",
          "druid-parquet-extensions",
          List.of(BINARY_AS_STRING_PARAMETER, PRUNE_COLUMNS_PARAMETER, DIRECT_READ_PARAMETER)
      ),
      new ExtensionFormatDefn("orc", "druid-orc-extensions", List.of(BINARY_AS_STRING_PARAMETER))
  );

  private HdfsInputFormats()
  {
  }

  /**
   * A format whose SQL parameters are all optional booleans, named the same as the JSON properties they set.
   */
  private static class ExtensionFormatDefn extends InputFormats.BaseFormatDefn
  {
    private final String type;
    private final String extension;

    ExtensionFormatDefn(String type, String extension, List<String> booleanParameters)
    {
      super(
          booleanParameters.stream()
                           .<ParameterDefn>map(name -> new Parameter(name, ParameterType.BOOLEAN, true))
                           .toList()
      );
      this.type = type;
      this.extension = extension;
    }

    @Override
    public String typeValue()
    {
      return type;
    }

    @Override
    protected Class<? extends InputFormat> inputFormatClass()
    {
      return InputFormat.class;
    }

    @Override
    public InputFormat convertFromArgs(Map<String, Object> args, List<ColumnSpec> columns, ObjectMapper jsonMapper)
    {
      final Map<String, Object> jsonMap = new HashMap<>();
      jsonMap.put(InputFormat.TYPE_PROPERTY, type);
      for (ParameterDefn parameter : parameters()) {
        final Object value = args.get(parameter.name());
        // Leave an omitted parameter out, so that the format applies its own default.
        if (value != null) {
          jsonMap.put(parameter.name(), value);
        }
      }

      return convert(jsonMap, jsonMapper);
    }

    @Override
    public InputFormat convert(Map<String, Object> jsonMap, ObjectMapper jsonMapper)
    {
      try {
        return super.convert(jsonMap, jsonMapper);
      }
      catch (IAE e) {
        if (Throwables.getCausalChain(e).stream().anyMatch(InvalidTypeIdException.class::isInstance)) {
          throw InvalidInput.exception(e, "Format [%s] requires the [%s] extension to be loaded", type, extension);
        }

        throw e;
      }
    }
  }
}
