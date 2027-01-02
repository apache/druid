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

package org.apache.druid.data.input.orc;

import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.segment.AutoTypeColumnIndexer;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.hadoop.hive.serde2.io.DateWritable;
import org.apache.orc.TypeDescription;
import org.apache.orc.mapred.OrcList;
import org.apache.orc.mapred.OrcStruct;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.Date;
import java.util.Arrays;
import java.util.Map;

public class OrcStructFlattenerMakerTest extends InitializedNullHandlingTest
{
  private static final String DATE = "2038-12-25T00:00:00.000Z";

  @Test
  public void testRootDateCanBeAutoTyped()
  {
    final OrcStructFlattenerMaker flattener = new OrcStructFlattenerMaker(false, true);
    assertDateCanBeAutoTyped(flattener.getRootField(dateRow(), "date"));
  }

  @Test
  public void testJsonPathDateCanBeAutoTyped()
  {
    final OrcStructFlattenerMaker flattener = new OrcStructFlattenerMaker(false, true);
    assertDateCanBeAutoTyped(flattener.makeJsonPathExtractor("$.date").apply(dateRow()));
  }

  @Test
  public void testNestedDatesBecomeStrings()
  {
    final TypeDescription schema = TypeDescription.fromString("struct<nested:struct<date:date>,dates:array<date>>");
    final OrcStruct row = new OrcStruct(schema);
    final OrcList<DateWritable> dates = new OrcList<>(schema.getChildren().get(1));
    dates.add(dateValue());
    dates.add(null);
    row.setFieldValue("nested", dateRow());
    row.setFieldValue("dates", dates);
    final OrcStructFlattenerMaker flattener = new OrcStructFlattenerMaker(false, true);

    Assertions.assertEquals(
        Map.of("nested", Map.of("date", DATE), "dates", Arrays.asList(DATE, null)),
        flattener.toMap(row)
    );
  }

  @Test
  public void testNullDateRemainsNull()
  {
    final OrcStruct row = new OrcStruct(TypeDescription.fromString("struct<date:date>"));
    final OrcStructFlattenerMaker flattener = new OrcStructFlattenerMaker(false, true);
    Assertions.assertNull(flattener.getRootField(row, "date"));
    Assertions.assertNull(flattener.makeJsonPathExtractor("$.date").apply(row));
  }

  private static OrcStruct dateRow()
  {
    final OrcStruct row = new OrcStruct(TypeDescription.fromString("struct<date:date>"));
    row.setFieldValue("date", dateValue());
    return row;
  }

  private static DateWritable dateValue()
  {
    return new DateWritable(new Date(DateTimes.of(DATE).getMillis()));
  }

  private static void assertDateCanBeAutoTyped(Object value)
  {
    Assertions.assertEquals(DATE, value);
    final AutoTypeColumnIndexer indexer = new AutoTypeColumnIndexer("date", null, null);
    indexer.processRowValsToUnsortedEncodedKeyComponent(value, true);
    Assertions.assertEquals(ColumnType.STRING, indexer.getLogicalType());
  }
}
