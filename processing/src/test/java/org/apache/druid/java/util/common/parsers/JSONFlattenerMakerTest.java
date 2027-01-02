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
import java.util.function.Function;

public class JSONFlattenerMakerTest
{
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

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
  public void testJsonPathFilterByFieldPresence() throws JsonProcessingException
  {
    final JsonNode books = OBJECT_MAPPER.readTree(
        """
        {"book":[
          {"author":"A","isbn":"123"},
          {"author":"B"},
          {"author":"C","isbn":null}
        ]}
        """
    );
    Assertions.assertEquals(
        List.of("A", "C"),
        FLATTENER_MAKER.makeJsonPathExtractor("$..book[?(@.isbn)].author").apply(books)
    );
    Assertions.assertEquals(
        List.of("B"),
        FLATTENER_MAKER.makeJsonPathExtractor("$.book[?(!@.isbn)].author").apply(books)
    );
    Assertions.assertEquals(
        List.of("A"),
        FLATTENER_MAKER.makeJsonPathExtractor("$.book[?(@.isbn != null)].author").apply(books)
    );
  }

  @Test
  public void testJsonPathFilterPreservesMissingValuesInProjections() throws JsonProcessingException
  {
    final JsonNode input = OBJECT_MAPPER.readTree(
        """
        {"book":[
          {"id":1,"publisher":{"name":"A"}},
          {"id":2},
          {"publisher":{"name":"B"}},
          {"id":3,"publisher":{"name":"C"}}
        ]}
        """
    );
    Assertions.assertEquals(
        Arrays.asList("A", null, "B", "C"),
        FLATTENER_MAKER.makeJsonPathExtractor("$.book[*].publisher.name").apply(input)
    );
    Assertions.assertEquals(
        Arrays.asList("A", null, "C"),
        FLATTENER_MAKER.makeJsonPathExtractor("$.book[?(@.id)].publisher.name").apply(input)
    );
    Assertions.assertEquals(
        List.of(1L, 3L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.book[ ?( @.publisher.name && @.id ) ].id").apply(input)
    );
  }

  @Test
  public void testJsonPathFilterOnMissingAndNullInputs() throws JsonProcessingException
  {
    final JsonNode input = OBJECT_MAPPER.readTree(
        """
        {"empty":null,"items":[null,{},{"id":1}]}
        """
    );
    Assertions.assertEquals(
        List.of(),
        FLATTENER_MAKER.makeJsonPathExtractor("$.absent[?(!@.id)]").apply(input)
    );
    Assertions.assertEquals(
        List.of(),
        FLATTENER_MAKER.makeJsonPathExtractor("$.empty[?(!@.id)]").apply(input)
    );
    Assertions.assertEquals(
        Arrays.asList(null, Map.of()),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(!@.id)]").apply(input)
    );
  }

  @Test
  public void testJsonPathFilterInFunctionArgument() throws JsonProcessingException
  {
    final JsonNode books = OBJECT_MAPPER.readTree(
        """
        {"book":[
          {"isbn":"X","price":3,"label":["ISBN-"]},
          {"price":5},
          {"isbn":"Y","price":7},
          {"price":9}
        ]}
        """
    );
    final Function<JsonNode, Object> price = FLATTENER_MAKER.makeJsonPathExtractor("$.sum($.book[?(@.isbn)].price)");
    Assertions.assertEquals(10D, price.apply(books));
    Assertions.assertEquals(
        2D,
        price.apply(OBJECT_MAPPER.readTree("""
            {"book":[{"price":11},{"isbn":"Z","price":2}]}
            """))
    );
    Assertions.assertEquals(
        List.of("ISBN-XY"),
        FLATTENER_MAKER.makeJsonPathExtractor("$.book[?(@.label)].label.concat($.book[*].isbn)").apply(books)
    );
  }

  @Test
  public void testJsonPathProjectionInsideFilter() throws JsonProcessingException
  {
    final JsonNode data = OBJECT_MAPPER.readTree(
        """
        {"items":[
          {"id":1,"list":[{"p":{"k":2}},{}]},
          {"id":2,"list":[{"p":{"k":3}},{"p":null}]},
          {"id":3}
        ]}
        """
    );
    Assertions.assertEquals(
        List.of(1L, 2L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.list[*].p.k size 2)].id").apply(data)
    );
    Assertions.assertEquals(
        List.of(1L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.list[?(!@.p)] size 1)].id").apply(data)
    );
    // Every item has an id. Adding this check must not change an inner value comparison.
    Assertions.assertEquals(
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.list[?(@.p == null)] size 0)].id").apply(data),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.id && @.list[?(@.p == null)] size 0)].id").apply(data)
    );
    Assertions.assertEquals(
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[*].list[?(@.p == null)]").apply(data),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.id)].list[?(@.p == null)]").apply(data)
    );
  }

  @Test
  public void testJsonPathComparisonInsideFilter() throws JsonProcessingException
  {
    final JsonNode input = OBJECT_MAPPER.readTree(
        """
        {"items":[{"id":1,"key":null},{"id":2},{"id":3,"key":true,"obj":{"n":1}}]}
        """
    );
    // A comparison must keep Druid's existing handling of missing properties.
    Assertions.assertEquals(
        List.of(1L, 2L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.obj.keys() size 0)].id").apply(input)
    );
    Assertions.assertEquals(
        List.of(1L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.key && @.obj.keys() size 0)].id").apply(input)
    );
  }

  @Test
  public void testJsonPathNestedFilterKeepsValueComparisons() throws JsonProcessingException
  {
    final JsonNode data = OBJECT_MAPPER.readTree(
        """
        {"items":[{"id":1,"list":[{}]},{"id":2,"list":[{"obj":{"key":1}}]}]}
        """
    );

    // Every item has an id. Checking for it must not change how keys() handles a missing object.
    Assertions.assertEquals(
        List.of(1L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.id && @.list[?(@.obj.keys() size 0)] size 1)].id")
                       .apply(data)
    );
  }

  @Test
  public void testJsonPathNestedFiltersOnSameList() throws JsonProcessingException
  {
    final JsonNode data = OBJECT_MAPPER.readTree(
        """
        {"items":[
          {"id":1,"list":[{"tags":[{}]},{}]},
          {"id":2,"list":[{"tags":[{"key":null}]}]},
          {"id":3,"list":[{"flag":true}]}
        ]}
        """
    );
    // The first filter may short-circuit. The second one must still use its own predicate.
    final String expression =
        "$.items[?(@.list[?(@.flag)] size 1 || @.list[?(@.tags[?(!@.key)] size 1)] size 1)].id";
    Assertions.assertEquals(List.of(1L, 3L), FLATTENER_MAKER.makeJsonPathExtractor(expression).apply(data));
  }

  @Test
  public void testJsonPathEmptyNestedSelection() throws JsonProcessingException
  {
    final JsonNode data = OBJECT_MAPPER.readTree(
        """
        {"items":[{"id":1,"tags":[]},{"id":2,"tags":null},{"id":3},{"id":4,"tags":[{}]}]}
        """
    );
    // A missing path selects no entries. Filtering an explicit null is invalid, not an empty list.
    Assertions.assertEquals(
        List.of(1L, 3L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.tags[?(!@.key)] size 0)].id").apply(data)
    );
    // An invalid target must not prevent evaluation of the other side of the OR.
    Assertions.assertEquals(
        List.of(1L, 2L, 3L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.tags[?(!@.key)] size 0 || @.id == 2)].id").apply(data)
    );
  }

  @Test
  public void testJsonPathCountFilteredChildren() throws JsonProcessingException
  {
    final JsonNode data = OBJECT_MAPPER.readTree(
        """
        {"book":[{"isbn":null,"authors":["A","B"]},{"authors":["C"]},{"isbn":"X","authors":["D"]}],
         "shelf":{"book":[{"authors":["E"]},{"isbn":"Y","authors":["F","G"]}]}}
        """
    );
    // Count the authors of matching books. size() evaluates its argument against the shelf.
    Assertions.assertEquals(
        3,
        FLATTENER_MAKER.makeJsonPathExtractor("$.length($.book[?(@.isbn)].authors)").apply(data)
    );
    Assertions.assertEquals(
        2,
        FLATTENER_MAKER.makeJsonPathExtractor("$.shelf.size($.book[?(@.isbn)].authors)").apply(data)
    );
  }

  @Test
  public void testJsonPathDocumentReferencesInsideFilters() throws JsonProcessingException
  {
    final JsonNode data = OBJECT_MAPPER.readTree(
        """
        {"target":1,"items":[
          {"id":1,"target":2,"tags":[{"code":1,"flag":null}],"label":["tag-"]},
          {"id":2,"target":1,"tags":[{"code":2,"flag":true}]}
        ]}
        """
    );
    // The inner predicate must read target from the document, even if the item also has a target.
    Assertions.assertEquals(
        List.of(1L),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.tags[?(@.flag && @.code == $.target)] size 1)].id")
                       .apply(data)
    );
    Assertions.assertEquals(
        List.of("tag-1"),
        FLATTENER_MAKER.makeJsonPathExtractor("$.items[?(@.id == $.target)].label.concat($.items[?(@.label)].id)")
                       .apply(data)
    );
  }

  @Test
  public void testJsonPathQuotedFilterText() throws JsonProcessingException
  {
    final JsonNode input = OBJECT_MAPPER.readTree(
        """
        {"[?(@.id)]":[{"k":1},{"id":2},{"id":3,"k":false}],"book":[{"id":1},{"id":2,"k":1}]}
        """
    );
    Assertions.assertEquals(
        List.of(1L, false),
        FLATTENER_MAKER.makeJsonPathExtractor("$['[?(@.id)]'][?(@['k'])].k").apply(input)
    );
    Assertions.assertEquals(
        "\"[?(@.id)]\"2",
        FLATTENER_MAKER.makeJsonPathExtractor("$.concat(\t\"[?(@.id)]\",$.book[?(@.k)].id)").apply(input)
    );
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
}
