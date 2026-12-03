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

package org.apache.druid.data.input.impl;

import com.fasterxml.jackson.core.JsonParser.Feature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathFieldType;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.utils.CompressionUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class JsonInputFormatTest
{
  @Test
  public void testSerde() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(
            true,
            ImmutableList.of(
                new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz", "baz"),
                new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz2", "baz2"),
                new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg", "$.o.mg"),
                new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg2", "$.o.mg2"),
                new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg", ".o.mg"),
                new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg2", ".o.mg2"),
                new JSONPathFieldSpec(JSONPathFieldType.TREE, "tree_omg", null, Arrays.asList("o", "mg")),
                new JSONPathFieldSpec(JSONPathFieldType.TREE, "tree_omg2", null, Arrays.asList("o", "mg2"))
            )
        ),
        ImmutableMap.of(Feature.ALLOW_COMMENTS.name(), true, Feature.ALLOW_UNQUOTED_FIELD_NAMES.name(), false),
        true,
        false,
        false
    );
    final byte[] bytes = mapper.writeValueAsBytes(format);
    final JsonInputFormat fromJson = (JsonInputFormat) mapper.readValue(bytes, InputFormat.class);
    Assertions.assertEquals(format, fromJson);
  }

  @Test
  public void testWithLineSplittable()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(
            true,
            ImmutableList.of(
                new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz", "baz"),
                new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz2", "baz2"),
                new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg", "$.o.mg"),
                new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg2", "$.o.mg2"),
                new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg", ".o.mg"),
                new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg2", ".o.mg2"),
                new JSONPathFieldSpec(JSONPathFieldType.TREE, "tree_omg", null, Arrays.asList("o", "mg")),
                new JSONPathFieldSpec(JSONPathFieldType.TREE, "tree_omg2", null, Arrays.asList("o", "mg2"))
            )
        ),
        ImmutableMap.of(Feature.ALLOW_COMMENTS.name(), true, Feature.ALLOW_UNQUOTED_FIELD_NAMES.name(), false),
        true,
        false,
        false
    );

    Assertions.assertTrue(format.isLineSplittable());
    Assertions.assertFalse(format.withLineSplittable(false).isLineSplittable());
  }

  @Test
  public void testWithLineSplittableStatic()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(
            true,
            ImmutableList.of(
                new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz", "baz"),
                new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz2", "baz2"),
                new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg", "$.o.mg"),
                new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg2", "$.o.mg2"),
                new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg", ".o.mg"),
                new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg2", ".o.mg2"),
                new JSONPathFieldSpec(JSONPathFieldType.TREE, "tree_omg", null, Arrays.asList("o", "mg")),
                new JSONPathFieldSpec(JSONPathFieldType.TREE, "tree_omg2", null, Arrays.asList("o", "mg2"))
            )
        ),
        ImmutableMap.of(Feature.ALLOW_COMMENTS.name(), true, Feature.ALLOW_UNQUOTED_FIELD_NAMES.name(), false),
        true,
        false,
        false
    );

    Assertions.assertTrue(format.isLineSplittable());
    Assertions.assertFalse(((JsonInputFormat) JsonInputFormat.withLineSplittable(format, false)).isLineSplittable());

    // Other formats than json are passed-through unchanged
    final InputFormat noopInputFormat = JsonInputFormat.withLineSplittable(new NoopInputFormat(), false);
    Assertions.assertInstanceOf(NoopInputFormat.class, noopInputFormat);
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(JsonInputFormat.class)
                  .usingGetClass()
                  .withPrefabValues(
                      ObjectMapper.class,
                      new ObjectMapper(),
                      new ObjectMapper()
                  )
                  .withIgnoredFields("objectMapper")
                  .verify();
  }

  @Test
  public void test_unsetUseFieldDiscovery_unsetKeepNullColumnsByDefault()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(false, null),
        null,
        null,
        null,
        null
    );
    Assertions.assertFalse(format.isKeepNullColumns());
  }

  @Test
  public void testUseFieldDiscovery_setKeepNullColumnsByDefault()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(true, null),
        null,
        null,
        null,
        null
    );
    Assertions.assertTrue(format.isKeepNullColumns());
  }

  @Test
  public void testUseFieldDiscovery_doNotChangeKeepNullColumnsUserSets()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(true, null),
        null,
        false,
        null,
        null
    );
    Assertions.assertFalse(format.isKeepNullColumns());
  }

  @Test
  public void test_getWeightedSize_withoutCompression()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(true, null),
        null,
        false,
        null,
        null
    );
    final long unweightedSize = 100L;
    Assertions.assertEquals(unweightedSize, format.getWeightedSize("file.json", unweightedSize));
  }

  @Test
  public void test_getWeightedSize_withGzCompression()
  {
    final JsonInputFormat format = new JsonInputFormat(
        new JSONPathSpec(true, null),
        null,
        false,
        null,
        null
    );
    final long unweightedSize = 100L;
    Assertions.assertEquals(
        unweightedSize * CompressionUtils.COMPRESSED_TEXT_WEIGHT_FACTOR,
        format.getWeightedSize("file.json.gz", unweightedSize)
    );
  }

  @Test
  public void testSerdeSchemaRegistryWireFormat() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final JsonInputFormat format = JsonInputFormat.create(null, null, null, null, null, true);
    Assertions.assertTrue(format.isSchemaRegistryWireFormat());

    final String json = mapper.writeValueAsString(format);
    Assertions.assertTrue(json.contains("\"schemaRegistryWireFormat\":true"), json);
    Assertions.assertEquals(format, mapper.readValue(json, InputFormat.class));

    final JsonInputFormat fromSpec = (JsonInputFormat) mapper.readValue(
        "{\"type\":\"json\",\"schemaRegistryWireFormat\":true}",
        InputFormat.class
    );
    Assertions.assertEquals(format, fromSpec);
  }

  @Test
  public void testSchemaRegistryWireFormatDefaultsToFalseAndIsOmitted() throws IOException
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final JsonInputFormat format = (JsonInputFormat) mapper.readValue("{\"type\":\"json\"}", InputFormat.class);
    Assertions.assertFalse(format.isSchemaRegistryWireFormat());
    Assertions.assertFalse(mapper.writeValueAsString(format).contains("schemaRegistryWireFormat"));
  }

  @Test
  public void testWithLineSplittablePreservesSchemaRegistryWireFormat()
  {
    final JsonInputFormat format = JsonInputFormat.create(null, null, null, null, null, true);
    Assertions.assertTrue(format.withLineSplittable(false).isSchemaRegistryWireFormat());
    Assertions.assertTrue(format.withLineSplittable(true).isSchemaRegistryWireFormat());
  }

  /**
   * Covers each reader that {@link JsonInputFormat#createReader} can choose: "lineSplittable" (batch),
   * "default" (streaming), "assumeNewlineDelimited" and "useJsonNodeReader".
   */
  @ParameterizedTest
  @ValueSource(strings = {"lineSplittable", "default", "assumeNewlineDelimited", "useJsonNodeReader"})
  public void testReadSchemaRegistryWireFormat(final String mode) throws IOException
  {
    final JsonInputFormat format = makeFormat(mode, true);
    final String payload = "{\"timestamp\":\"2019-01-01\",\"foo\":\"x\",\"baz\":4}";

    final List<InputRow> rows = readAll(format, SchemaRegistryWireFormatInputEntityTest.withHeader(42, payload));
    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals(DateTimes.of("2019-01-01"), rows.get(0).getTimestamp());
    Assertions.assertEquals("x", Iterables.getOnlyElement(rows.get(0).getDimension("foo")));
    Assertions.assertEquals("4", Iterables.getOnlyElement(rows.get(0).getDimension("baz")));

    // Data without the header is still parsed.
    final List<InputRow> plainRows = readAll(format, StringUtils.toUtf8(payload));
    Assertions.assertEquals(1, plainRows.size());
    Assertions.assertEquals("x", Iterables.getOnlyElement(plainRows.get(0).getDimension("foo")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"lineSplittable", "default", "assumeNewlineDelimited", "useJsonNodeReader"})
  public void testReadSchemaRegistryWireFormatDisabled(final String mode)
  {
    final JsonInputFormat format = makeFormat(mode, false);
    final byte[] bytes = SchemaRegistryWireFormatInputEntityTest.withHeader(
        42,
        "{\"timestamp\":\"2019-01-01\",\"foo\":\"x\"}"
    );
    // JsonLineReader reports a ParseException. JsonReader and JsonNodeReader currently surface a RuntimeException,
    // because Jackson's encoding detection treats the leading zero bytes as UTF-32 and fails with a
    // CharConversionException, which those readers do not convert to a ParseException.
    final Exception e = Assertions.assertThrows(Exception.class, () -> readAll(format, bytes));
    if ("lineSplittable".equals(mode) || "assumeNewlineDelimited".equals(mode)) {
      Assertions.assertInstanceOf(ParseException.class, e);
    }
  }

  private static JsonInputFormat makeFormat(final String mode, final boolean schemaRegistryWireFormat)
  {
    switch (mode) {
      case "lineSplittable":
        return new JsonInputFormat(null, null, null, true, null, null, schemaRegistryWireFormat);
      case "default":
        return new JsonInputFormat(null, null, null, false, null, null, schemaRegistryWireFormat);
      case "assumeNewlineDelimited":
        return new JsonInputFormat(null, null, null, false, true, null, schemaRegistryWireFormat);
      case "useJsonNodeReader":
        return new JsonInputFormat(null, null, null, false, null, true, schemaRegistryWireFormat);
      default:
        throw new IllegalArgumentException(mode);
    }
  }

  private static List<InputRow> readAll(final JsonInputFormat format, final byte[] bytes) throws IOException
  {
    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("foo", "baz"))),
            ColumnsFilter.all()
        ),
        new ByteEntity(bytes),
        null
    );
    final List<InputRow> rows = new ArrayList<>();
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      while (iterator.hasNext()) {
        rows.add(iterator.next());
      }
    }
    return rows;
  }
}
