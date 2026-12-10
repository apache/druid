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

import org.apache.druid.error.DruidException;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

public class SystemTableColumnTest
{
  @Test
  public void testToRowSignature()
  {
    Assertions.assertEquals(
        RowSignature.builder().add("first", ColumnType.STRING).add("second", ColumnType.LONG).build(),
        SystemTableColumn.toRowSignature(
            new SystemTableColumn("first", ColumnType.STRING, 0),
            new SystemTableColumn("second", ColumnType.LONG, 1)
        )
    );
  }

  @Test
  public void testToRowSignatureRejectsWrongIndex()
  {
    Assertions.assertThrows(
        DruidException.class,
        () -> SystemTableColumn.toRowSignature(
            new SystemTableColumn("first", ColumnType.STRING, 0),
            new SystemTableColumn("second", ColumnType.LONG, 2)
        )
    );
  }

  /**
   * Every column of sys.segments is in its signature, at its index.
   */
  @Test
  public void testSegmentsTableColumnsMatchSignature() throws IllegalAccessException
  {
    int columns = 0;
    for (final Field field : SegmentsTableDescriptor.class.getFields()) {
      if (field.getType() == SystemTableColumn.class) {
        final SystemTableColumn column = (SystemTableColumn) field.get(null);
        Assertions.assertEquals(column.index, SegmentsTableDescriptor.ROW_SIGNATURE.indexOf(column.name), column.name);
        Assertions.assertEquals(
            column.type,
            SegmentsTableDescriptor.ROW_SIGNATURE.getColumnType(column.index).orElseThrow(),
            column.name
        );
        columns++;
      }
    }
    Assertions.assertEquals(SegmentsTableDescriptor.ROW_SIGNATURE.size(), columns);
  }
}
