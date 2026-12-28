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

package org.apache.druid.java.util.common.parsers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.BinaryNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class JSONFlattenerMakerTest
{
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private static final String BOOKS_JSON = """
      {"book": [
        {"author": "missing"},
        {"author": "value", "isbn": "1234", "edition": {"isbn": "ABCD"}, "pages": [1]},
        {"author": "explicitNull", "isbn": null, "edition": {"isbn": null}, "pages": [null]},
        {"author": "nullParent", "isbn": false, "edition": null, "pages": []}
      ]}
      """;
  private static final JSONFlattenerMaker FLATTENER_MAKER = new JSONFlattenerMaker(true, false);
  private static final JSONFlattenerMaker FLATTENER_MAKER_NESTED = new JSONFlattenerMaker(true, true);

  @Test
  public void testStrings() throws JsonProcessingException
  {
    JsonNode node;
    Object result;

    String s1 = "hello";
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(s1));
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(s1, result);

    String s2 = "hello \uD900";
    String s2Json = "\"hello \uD900\"";
    node = OBJECT_MAPPER.readTree(s2Json);
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    // normal equals doesn't pass for this, so check using the same
    Assertions.assertArrayEquals(StringUtils.toUtf8(s2), StringUtils.toUtf8((String) result));
  }

  @Test
  public void testNumbers() throws JsonProcessingException
  {
    JsonNode node;
    Object result;
    final int i1 = 123;
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(i1));
    Assertions.assertTrue(node.isInt());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals((long) i1, result);

    Long l1 = 1L + Integer.MAX_VALUE;
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(l1));
    Assertions.assertTrue(node.isLong());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(l1, result);

    Float f1 = 230.333f;
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(f1));
    Assertions.assertTrue(node.isNumber());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(230.333, result);

    // float.max value plus some (using float max constant, even in a comment makes checkstyle sad)
    Double d1 = 0x1.fffffeP+127 + 100.0;
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(d1));
    Assertions.assertTrue(node.isDouble());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(d1, result);

    BigInteger bigInt = new BigInteger(String.valueOf(Long.MAX_VALUE));
    BigInteger bigInt2 = new BigInteger(String.valueOf(Long.MAX_VALUE));
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(bigInt.add(bigInt2)));
    Assertions.assertTrue(node.isBigInteger());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(bigInt.add(bigInt).doubleValue(), result);
  }

  @Test
  public void testBoolean() throws JsonProcessingException
  {
    Boolean bool = true;
    JsonNode node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(bool));
    Assertions.assertTrue(node.isBoolean());
    Object result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(bool, result);
  }

  @Test
  public void testBinary()
  {
    byte[] data = new byte[]{0x01, 0x02, 0x03};
    // make binary node directly for test, object mapper used in tests deserializes to TextNode with base64 string
    JsonNode node = new BinaryNode(data);
    Object result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(data, result);
  }

  @Test
  public void testNested() throws JsonProcessingException
  {
    JsonNode node;
    Object result;
    List<Integer> intArray = ImmutableList.of(1, 2, 3);
    List<Long> expectedIntArray = ImmutableList.of(1L, 2L, 3L);
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(intArray));
    Assertions.assertTrue(node.isArray());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(expectedIntArray, result);

    Map<String, Object> theMap =
        ImmutableMap.<String, Object>builder()
                    .put("bool", true)
                    .put("int", 1)
                    .put("long", 1L)
                    .put("float", 0.11f)
                    .put("double", 0.33)
                    .put("binary", new byte[]{0x01, 0x02, 0x03})
                    .put("list", ImmutableList.of("foo", "bar", "baz"))
                    .put("anotherList", intArray)
                    .build();

    Map<String, Object> expectedMap =
        ImmutableMap.<String, Object>builder()
                    .put("bool", true)
                    .put("int", 1L)
                    .put("long", 1L)
                    .put("float", 0.11)
                    .put("double", 0.33)
                    .put("binary", StringUtils.encodeBase64String(new byte[]{0x01, 0x02, 0x03}))
                    .put("list", ImmutableList.of("foo", "bar", "baz"))
                    .put("anotherList", expectedIntArray)
                    .build();
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(theMap));
    Assertions.assertTrue(node.isObject());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(expectedMap, result);

    List<?> theList = ImmutableList.of(
        theMap,
        theMap
    );
    List<?> expectedList = ImmutableList.of(
        expectedMap,
        expectedMap
    );
    node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(theList));
    Assertions.assertTrue(node.isArray());
    result = FLATTENER_MAKER.finalizeConversionForMap(node);
    Assertions.assertEquals(expectedList, result);
  }

  @Test
  public void testDiscovery() throws JsonProcessingException
  {
    Map<String, Object> theMap =
        ImmutableMap.<String, Object>builder()
                    .put("bool", true)
                    .put("int", 1)
                    .put("long", 1L)
                    .put("float", 0.11f)
                    .put("double", 0.33)
                    .put("binary", new byte[]{0x01, 0x02, 0x03})
                    .put("list", ImmutableList.of("foo", "bar", "baz"))
                    .put("anotherList", ImmutableList.of(1, 2, 3))
                    .put("nested", ImmutableMap.of("x", 1L, "y", 2L, "z", 3L))
                    .build();

    JsonNode node = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(theMap));
    Assertions.assertTrue(node.isObject());
    Assertions.assertEquals(
        ImmutableSet.of("bool", "int", "long", "float", "double", "binary", "list", "anotherList"),
        ImmutableSet.copyOf(FLATTENER_MAKER.discoverRootFields(node))
    );
    Assertions.assertEquals(
        ImmutableSet.of("bool", "int", "long", "float", "double", "binary", "list", "anotherList", "nested"),
        ImmutableSet.copyOf(FLATTENER_MAKER_NESTED.discoverRootFields(node))
    );
  }

  @Test
  public void testCharsetFix()
  {
    final CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder();
    Assertions.assertEquals("hello", JSONFlattenerMaker.charsetFix("hello", encoder));
    Assertions.assertEquals("Apache® Druid", JSONFlattenerMaker.charsetFix("Apache® Druid", encoder));
    Assertions.assertEquals("hello?", JSONFlattenerMaker.charsetFix("hello\uD900", encoder));
    Assertions.assertEquals("hello?", JSONFlattenerMaker.charsetFix("hello\uD83D", encoder));
    Assertions.assertEquals("hello?", JSONFlattenerMaker.charsetFix("hello\uDCAF", encoder));
    Assertions.assertEquals("hello💯", JSONFlattenerMaker.charsetFix("hello\uD83D\uDCAF", encoder));
    Assertions.assertEquals("héllö", JSONFlattenerMaker.charsetFix("héllö", encoder));
  }

  @Test
  public void testJsonPathFieldExistenceFilter() throws JsonProcessingException
  {
    final JsonNode books = OBJECT_MAPPER.readTree(BOOKS_JSON);
    Assertions.assertEquals(
        List.of("value", "explicitNull", "nullParent"),
        readPath("$..book[?(@.isbn)].author", books)
    );
    Assertions.assertEquals(List.of("missing"), readPath("$.book[?(!@.isbn)].author", books));
  }

  @Test
  public void testJsonPathNestedFieldExistenceFilter() throws JsonProcessingException
  {
    final JsonNode books = OBJECT_MAPPER.readTree(BOOKS_JSON);
    Assertions.assertEquals(
        List.of("value", "explicitNull"),
        readPath("$.book[?(@.edition.isbn)].author", books)
    );
  }

  @Test
  public void testJsonPathPreservesMissingValues() throws JsonProcessingException
  {
    final JsonNode books = OBJECT_MAPPER.readTree(BOOKS_JSON);
    Assertions.assertEquals(
        List.of("missing", "explicitNull"),
        readPath("$.book[?(@.isbn == null)].author", books)
    );
    Assertions.assertEquals(
        Arrays.asList(null, "1234", null, false),
        readPath("$.book[*].isbn", books)
    );
    Assertions.assertEquals(
        Arrays.asList(null, "ABCD", null, null),
        readPath("$.book[?(@.author)].edition.isbn", books)
    );
    Assertions.assertEquals(
        Arrays.asList(1L, null, null),
        readPath("$.book[*].pages[0]", books)
    );
    Assertions.assertNull(readPath("$.book[0].edition.isbn", books));
    Assertions.assertNull(readPath("$.book[2].isbn", books));
  }

  private static Object readPath(final String expr, final JsonNode node)
  {
    return FLATTENER_MAKER.makeJsonPathExtractor(expr).apply(node);
  }
}
