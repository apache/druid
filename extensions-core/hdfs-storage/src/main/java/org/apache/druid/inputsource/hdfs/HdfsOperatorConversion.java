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
import com.google.inject.Inject;
import org.apache.druid.catalog.model.TableDefnRegistry;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.sql.calcite.external.DruidUserDefinedTableMacroConversion;

import java.util.List;

/**
 * Registers the {@code HDFS} table function, which reads files through {@link HdfsInputSource}:
 *
 * <pre>{@code
 * SELECT * FROM TABLE(HDFS(paths => ARRAY['hdfs://host/dir'], format => 'parquet')) EXTEND (x VARCHAR, y BIGINT)
 * }</pre>
 */
public class HdfsOperatorConversion extends DruidUserDefinedTableMacroConversion
{
  public static final String FUNCTION_NAME = "hdfs";

  @Inject
  public HdfsOperatorConversion(@Json final ObjectMapper jsonMapper)
  {
    super(FUNCTION_NAME, createRegistry(jsonMapper), HdfsInputSourceDefn.TYPE_KEY, jsonMapper);
  }

  /**
   * The injectable registry knows only the built-in sources and formats, and extensions cannot add to it. This one
   * holds only the HDFS input source and the formats of {@link HdfsInputFormats}.
   */
  static TableDefnRegistry createRegistry(ObjectMapper jsonMapper)
  {
    return new TableDefnRegistry(null, List.of(new HdfsInputSourceDefn()), HdfsInputFormats.DEFNS, jsonMapper);
  }
}
