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

package org.apache.druid.segment.virtual;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.nested.NestedPathFinder;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

public class NestedFieldVirtualColumnTest
{
  private static final ObjectMapper JSON_MAPPER = new DefaultObjectMapper();

  @Test
  public void testSerde() throws JsonProcessingException
  {
    NestedFieldVirtualColumn there = new NestedFieldVirtualColumn("nested", "$.x.y.z", "v0", ColumnType.LONG);
    String json = JSON_MAPPER.writeValueAsString(there);
    NestedFieldVirtualColumn andBackAgain = JSON_MAPPER.readValue(json, NestedFieldVirtualColumn.class);
    Assertions.assertEquals(there, andBackAgain);
  }

  @Test
  public void testSerdeArrayParts() throws JsonProcessingException
  {
    NestedFieldVirtualColumn there = new NestedFieldVirtualColumn("nested", "$.x.y.z[1]", "v0", ColumnType.LONG);
    String json = JSON_MAPPER.writeValueAsString(there);
    NestedFieldVirtualColumn andBackAgain = JSON_MAPPER.readValue(json, NestedFieldVirtualColumn.class);
    Assertions.assertEquals(there, andBackAgain);
  }

  @Test
  public void testBothPathAndPartsDefined()
  {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new NestedFieldVirtualColumn(
            "nested",
            "v0",
            ColumnType.LONG,
            NestedPathFinder.parseJsonPath("$.x.y.z"),
            false,
            "$.x.y.z",
            false
        ),
        "Cannot define both 'path' and 'pathParts'"
    );
  }

  @Test
  public void testNoPathAndPartsDefined()
  {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> new NestedFieldVirtualColumn(
            "nested",
            "v0",
            ColumnType.LONG,
            null,
            null,
            null,
            null
        ),
        "Must define exactly one of 'path' or 'pathParts'"
    );
  }

  @Test
  public void testEquivalence()
  {
    NestedFieldVirtualColumn v1 = new NestedFieldVirtualColumn("nested", "$.x.y.z", "v0", ColumnType.LONG);
    NestedFieldVirtualColumn v2 = new NestedFieldVirtualColumn("nested", "$.x.y.z", "v1", ColumnType.LONG);
    NestedFieldVirtualColumn v3 = new NestedFieldVirtualColumn("nested", "$.x.y.z[0]", "v0", ColumnType.LONG);
    Assertions.assertNotEquals(v1, v2);
    Assertions.assertEquals(v1.getEquivalanceKey(), v2.getEquivalanceKey());
    Assertions.assertNotEquals(v1, v3);
    Assertions.assertNotEquals(v1.getEquivalanceKey(), v3.getEquivalanceKey());
  }

  @Test
  public void testCacheKeyExpectedType()
  {
    final NestedFieldVirtualColumn string = new NestedFieldVirtualColumn("nested", "$.x", "v0", ColumnType.STRING);
    final NestedFieldVirtualColumn array = new NestedFieldVirtualColumn("nested", "$.x", "v0", ColumnType.STRING_ARRAY);
    final NestedFieldVirtualColumn untyped = new NestedFieldVirtualColumn("nested", "$.x", "v0", null);
    Assertions.assertArrayEquals(
        string.getCacheKey(),
        new NestedFieldVirtualColumn("nested", "$.x", "v0", ColumnType.STRING).getCacheKey()
    );
    Assertions.assertFalse(Arrays.equals(string.getCacheKey(), array.getCacheKey()));
    Assertions.assertFalse(Arrays.equals(string.getCacheKey(), untyped.getCacheKey()));
  }

  @Test
  public void testWithOutputName()
  {
    NestedFieldVirtualColumn original = new NestedFieldVirtualColumn("nested", "$.x.y.z", "v0", ColumnType.LONG);
    Assertions.assertTrue(original.supportsOutputNameRewrite());
    NestedFieldVirtualColumn renamed = original.withOutputName("declared");
    Assertions.assertEquals(
        new NestedFieldVirtualColumn("nested", "$.x.y.z", "declared", ColumnType.LONG),
        renamed
    );
    // Everything except the output name is identical, which the name-independent equivalence key certifies.
    Assertions.assertEquals(original.getEquivalanceKey(), renamed.getEquivalanceKey());
  }

  @Test
  public void testEqualsAndHashcode()
  {
    EqualsVerifier.forClass(NestedFieldVirtualColumn.class)
                  .withNonnullFields("fieldSpec", "outputName")
                  .withIgnoredFields("hasNegativeArrayIndex")
                  .usingGetClass()
                  .verify();
  }
}
