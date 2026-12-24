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

package org.apache.druid.msq.input.external;

import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ExternalInputSliceReaderTest
{
  @Test
  public void testInputRowSchemaFiltersToDeclaredColumns()
  {
    final RowSignature signature = RowSignature.builder()
                                               .add("ts", ColumnType.LONG)
                                               .add("user_id", ColumnType.STRING)
                                               .add("amount", ColumnType.DOUBLE)
                                               .build();
    final InputRowSchema schema = ExternalInputSliceReader.inputRowSchema(signature);

    // Readers that can skip columns (Parquet, Druid segments) read only the declared columns and __time.
    Assertions.assertTrue(schema.getColumnsFilter() instanceof ColumnsFilter.InclusionBased);
    for (String column : new String[]{"__time", "ts", "user_id", "amount"}) {
      Assertions.assertTrue(schema.getColumnsFilter().apply(column), column);
    }

    Assertions.assertFalse(schema.getColumnsFilter().apply("undeclared"));
  }
}
