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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser.Feature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.InputEntity;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.utils.CompressionUtils;

import javax.annotation.Nullable;
import java.io.File;
import java.util.Collections;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;

public class JsonInputFormat extends NestedInputFormat
{
  public static final String TYPE_KEY = "json";
  private final Map<String, Boolean> featureSpec;
  private final ObjectMapper objectMapper;
  private final Boolean keepNullColumns;

  /**
   * Indicates whether or not the given InputEntity should be split by lines before parsing it.
   * If it is set to true, the InputEntity must be split by lines first.
   * If it is set to false, unlike what you could imagine, it means that the InputEntity doesn't have to be split by lines first, but it can still contain multiple lines.
   * A created InputEntityReader from this format will determine by itself if line splitting is necessary.
   *
   * This parameter should always be true for batch ingestion and false for streaming ingestion.
   * For more information, see: https://github.com/apache/druid/pull/10383.
   */
  private final boolean lineSplittable;

  /**
   * If true, overrides the behavior controlled by lineSplittable and the parsing will assume that the input
   * is newline delimited. This is to allow streaming ingestion to use the newline delimited parser when the
   * input is known to follow that format, since this allows for more flexible handling of parse errors (i.e.,
   * an invalid JSON event on one line will not prevent other events on different lines from being ingested).
   */
  private final boolean assumeNewlineDelimited;

  /**
   * If true, use the JsonNodeReader when parsing non-newline delimited JSON. This parser splits the input string
   * into JsonNode objects, parsing each JsonNode into a separate InputRow, instead of parsing the input string
   * into several InputRow at the same time. This allows for more flexible handling of parse errors, where timestamp
   * parsing errors do not prevent other events in the same string from being ingested, and allows valid events prior to
   * encountering invalid JSON syntax to be ingested as well.
   */
  private final boolean useJsonNodeReader;

  /**
   * If true, strip the Confluent Schema Registry wire format header (a {@code 0x00} magic byte followed by a 4-byte
   * schema ID) from the input before parsing it, if present. Input that does not begin with the magic byte is parsed
   * as-is. See {@link SchemaRegistryWireFormatInputEntity}.
   *
   * The header is stripped once per {@link InputEntity}: once per record in streaming ingestion, where this option
   * is intended to be used, but once per file in batch ingestion, not once per line.
   */
  private final boolean schemaRegistryWireFormat;

  @JsonCreator
  public static JsonInputFormat create(
      @JsonProperty("flattenSpec") @Nullable JSONPathSpec flattenSpec,
      @JsonProperty("featureSpec") @Nullable Map<String, Boolean> featureSpec,
      @JsonProperty("keepNullColumns") @Nullable Boolean keepNullColumns,
      @JsonProperty("assumeNewlineDelimited") @Nullable Boolean assumeNewlineDelimited,
      @JsonProperty("useJsonNodeReader") @Nullable Boolean useJsonNodeReader,
      @JsonProperty("schemaRegistryWireFormat") @Nullable Boolean schemaRegistryWireFormat
  )
  {
    return new JsonInputFormat(
        flattenSpec,
        featureSpec,
        keepNullColumns,
        true,
        assumeNewlineDelimited,
        useJsonNodeReader,
        schemaRegistryWireFormat
    );
  }

  public JsonInputFormat(
      @Nullable JSONPathSpec flattenSpec,
      @Nullable Map<String, Boolean> featureSpec,
      @Nullable Boolean keepNullColumns,
      @Nullable Boolean assumeNewlineDelimited,
      @Nullable Boolean useJsonNodeReader
  )
  {
    this(flattenSpec, featureSpec, keepNullColumns, true, assumeNewlineDelimited, useJsonNodeReader, null);
  }

  public JsonInputFormat(
      @Nullable JSONPathSpec flattenSpec,
      Map<String, Boolean> featureSpec,
      Boolean keepNullColumns,
      boolean lineSplittable,
      Boolean assumeNewlineDelimited,
      Boolean useJsonNodeReader
  )
  {
    this(flattenSpec, featureSpec, keepNullColumns, lineSplittable, assumeNewlineDelimited, useJsonNodeReader, null);
  }

  public JsonInputFormat(
      @Nullable JSONPathSpec flattenSpec,
      Map<String, Boolean> featureSpec,
      Boolean keepNullColumns,
      boolean lineSplittable,
      Boolean assumeNewlineDelimited,
      Boolean useJsonNodeReader,
      @Nullable Boolean schemaRegistryWireFormat
  )
  {
    super(flattenSpec);
    this.featureSpec = featureSpec == null ? Collections.emptyMap() : featureSpec;
    this.objectMapper = new ObjectMapper();
    this.keepNullColumns = keepNullColumns;
    for (Entry<String, Boolean> entry : this.featureSpec.entrySet()) {
      Feature feature = Feature.valueOf(entry.getKey());
      objectMapper.configure(feature, entry.getValue());
    }
    this.lineSplittable = lineSplittable;
    this.assumeNewlineDelimited = assumeNewlineDelimited != null && assumeNewlineDelimited;
    this.useJsonNodeReader = useJsonNodeReader != null && useJsonNodeReader;
    if (this.assumeNewlineDelimited && this.useJsonNodeReader) {
      throw new IAE("useJsonNodeReader cannot be set to true when assumeNewlineDelimited is true.");
    }
    this.schemaRegistryWireFormat = schemaRegistryWireFormat != null && schemaRegistryWireFormat;
  }

  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_EMPTY)
  public Map<String, Boolean> getFeatureSpec()
  {
    return featureSpec;
  }

  boolean isLineSplittable()
  {
    return lineSplittable;
  }

  public boolean isKeepNullColumns()
  {
    if (keepNullColumns != null) {
      return keepNullColumns;
    } else {
      return getFlattenSpec() != null && getFlattenSpec().isUseFieldDiscovery();
    }
  }

  @JsonProperty("keepNullColumns")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  private Boolean getKeepNullColumnsConfigured()
  {
    return keepNullColumns;
  }

  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public boolean isAssumeNewlineDelimited()
  {
    return assumeNewlineDelimited;
  }

  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public boolean isUseJsonNodeReader()
  {
    return useJsonNodeReader;
  }

  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public boolean isSchemaRegistryWireFormat()
  {
    return schemaRegistryWireFormat;
  }

  @Override
  public boolean isSplittable()
  {
    return false;
  }

  @Override
  public InputEntityReader createReader(InputRowSchema inputRowSchema, InputEntity entity, File temporaryDirectory)
  {
    final InputEntity source = schemaRegistryWireFormat ? new SchemaRegistryWireFormatInputEntity(entity) : entity;
    if (this.lineSplittable || this.assumeNewlineDelimited) {
      return new JsonLineReader(inputRowSchema, source, getFlattenSpec(), objectMapper, isKeepNullColumns());
    } else if (this.useJsonNodeReader) {
      return new JsonNodeReader(inputRowSchema, source, getFlattenSpec(), objectMapper, isKeepNullColumns());
    } else {
      return new JsonReader(inputRowSchema, source, getFlattenSpec(), objectMapper, isKeepNullColumns());
    }
  }

  @Override
  public long getWeightedSize(String path, long size)
  {
    return size * CompressionUtils.estimatedCompressionFactor(CompressionUtils.Format.fromFileName(path));
  }

  /**
   * Create a new JsonInputFormat object based on the given parameter
   *
   * sub-classes may need to override this method to create an object with correct sub-class type
   */
  public JsonInputFormat withLineSplittable(boolean lineSplittable)
  {
    return new JsonInputFormat(
        this.getFlattenSpec(),
        this.getFeatureSpec(),
        keepNullColumns,
        lineSplittable,
        assumeNewlineDelimited,
        useJsonNodeReader,
        schemaRegistryWireFormat
    );
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    JsonInputFormat that = (JsonInputFormat) o;
    return lineSplittable == that.lineSplittable
           && assumeNewlineDelimited == that.assumeNewlineDelimited
           && useJsonNodeReader == that.useJsonNodeReader
           && schemaRegistryWireFormat == that.schemaRegistryWireFormat
           && Objects.equals(featureSpec, that.featureSpec)
           && Objects.equals(keepNullColumns, that.keepNullColumns);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(
        super.hashCode(),
        featureSpec,
        keepNullColumns,
        lineSplittable,
        assumeNewlineDelimited,
        useJsonNodeReader,
        schemaRegistryWireFormat
    );
  }

  @Override
  public String toString()
  {
    return "JsonInputFormat{" +
           "featureSpec=" + featureSpec +
           ", keepNullColumns=" + isKeepNullColumns() +
           ", lineSplittable=" + lineSplittable +
           ", assumeNewlineDelimited=" + assumeNewlineDelimited +
           ", useJsonNodeReader=" + useJsonNodeReader +
           ", schemaRegistryWireFormat=" + schemaRegistryWireFormat +
           '}';
  }

  /**
   * If the provided format is {@link JsonInputFormat}, return a version with {@link #withLineSplittable(boolean)}
   * called. Otherwise return the provided format itself. This is a hack in order to get the same "json" input format
   * to use {@link JsonReader} by default for streaming ingestion, and {@link JsonLineReader} by default for batch
   * file-based ingestion.
   */
  public static InputFormat withLineSplittable(InputFormat format, boolean lineSplittable)
  {
    if (format instanceof JsonInputFormat) {
      return ((JsonInputFormat) format).withLineSplittable(lineSplittable);
    } else {
      return format;
    }
  }
}
