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

package org.apache.druid.utils;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SimilarNamesTest
{
  private static final List<String> FUNCTIONS = List.of(
      "JSON_MERGE",
      "JSON_PATHS",
      "JSON_VALUE",
      "PARSE_JSON",
      "TRY_PARSE_JSON",
      "TIME_FLOOR",
      "TIME_CEIL",
      "DATE_TRUNC",
      "ARRAY_CONCAT_AGG"
  );

  @Test
  void testDistance()
  {
    assertEquals(List.of("TIME_FLOOR"), SimilarNames.find("TIME_FLOR", FUNCTIONS, 3));
    assertEquals(List.of("DATE_TRUNC"), SimilarNames.find("DATE_TRUNCATE", FUNCTIONS, 3));
    // 4 edits are allowed for a 10-character name, 5 are too many.
    assertEquals(List.of("TIME_FLOOR"), SimilarNames.find("TIME_FXXXX", FUNCTIONS, 3));
    assertEquals(List.of(), SimilarNames.find("TIME_XXXXX", FUNCTIONS, 3));
  }

  @Test
  void testCaseInsensitive()
  {
    assertEquals(List.of("TIME_FLOOR"), SimilarNames.find("time_flor", FUNCTIONS, 3));
    assertEquals(List.of("PARSE_JSON"), SimilarNames.find("json_parse", List.of("PARSE_JSON"), 3, '_'));
  }

  @Test
  void testOrderAndLimit()
  {
    assertEquals(
        List.of("JSON_MERGE", "JSON_PATHS", "JSON_VALUE"),
        SimilarNames.find("JSON_PARSE", FUNCTIONS, 3)
    );
    assertEquals(List.of("JSON_MERGE"), SimilarNames.find("JSON_PARSE", FUNCTIONS, 1));
  }

  @Test
  void testWordOrder()
  {
    // Words in a different order come first, then the names found by distance.
    assertEquals(
        List.of("PARSE_JSON", "JSON_MERGE", "JSON_PATHS"),
        SimilarNames.find("JSON_PARSE", FUNCTIONS, 3, '_')
    );
    assertEquals(List.of("TIME_FLOOR"), SimilarNames.find("FLOOR_TIME", FUNCTIONS, 3, '_'));
    assertEquals(List.of("A_B_C", "C_B_A"), SimilarNames.find("B_A_C", List.of("C_B_A", "A_B_C", "A_B"), 3, '_'));
  }

  @Test
  void testWordOrderNeedsSameWords()
  {
    // TRY_PARSE_JSON has a word more than JSON_PARSE.
    assertEquals(List.of(), SimilarNames.find("JSON_PARSE", List.of("TRY_PARSE_JSON"), 3, '_'));
    // A single word does not match by word order.
    assertEquals(List.of(), SimilarNames.find("ABCDEFGH", List.of("HGFEDCBA"), 3, '_'));
    // Without a word separator, words in a different order are not matched.
    assertEquals(List.of(), SimilarNames.find("FLOOR_TIME", FUNCTIONS, 3));
  }

  @Test
  void testNoDuplicates()
  {
    // AB_AA matches both by word order and by distance, but is suggested once.
    assertEquals(List.of("AB_AA"), SimilarNames.find("AA_AB", List.of("AB_AA"), 3, '_'));
  }
}
