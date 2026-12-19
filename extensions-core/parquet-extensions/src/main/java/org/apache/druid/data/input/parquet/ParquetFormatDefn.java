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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.catalog.model.ColumnSpec;
import org.apache.druid.catalog.model.table.BaseTableFunction.Parameter;
import org.apache.druid.catalog.model.table.InputFormats;
import org.apache.druid.catalog.model.table.TableFunction.ParameterType;
import org.apache.druid.data.input.InputFormat;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Definition of the {@link ParquetInputFormat} for catalog tables and for table functions such as {@code HDFS}.
 * Only {@code binaryAsString} can be given as a table function argument.
 */
public class ParquetFormatDefn extends InputFormats.BaseFormatDefn
{
  public static final String TYPE_KEY = "parquet";
  public static final String BINARY_AS_STRING_PARAMETER = "binaryAsString";

  public ParquetFormatDefn()
  {
    super(List.of(new Parameter(BINARY_AS_STRING_PARAMETER, ParameterType.BOOLEAN, true)));
  }

  @Override
  public String typeValue()
  {
    return TYPE_KEY;
  }

  @Override
  protected Class<? extends InputFormat> inputFormatClass()
  {
    return ParquetInputFormat.class;
  }

  @Override
  public InputFormat convertFromArgs(Map<String, Object> args, List<ColumnSpec> columns, ObjectMapper jsonMapper)
  {
    final Map<String, Object> jsonMap = new HashMap<>();
    jsonMap.put(InputFormat.TYPE_PROPERTY, TYPE_KEY);
    final Object binaryAsString = args.get(BINARY_AS_STRING_PARAMETER);
    // Leave an omitted argument out, so that the format applies its own default.
    if (binaryAsString != null) {
      jsonMap.put(BINARY_AS_STRING_PARAMETER, binaryAsString);
    }

    return convert(jsonMap, jsonMapper);
  }
}
