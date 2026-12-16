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

package org.apache.druid.data.input.kafkainput;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.data.input.kafka.KafkaRecordEntity;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.TestUtils;
import org.apache.druid.indexing.input.InputRowSchemas;
import org.apache.druid.indexing.seekablestream.SettableByteEntity;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathFieldType;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.ExpressionProcessing;
import org.apache.druid.query.Druids;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.UnnestDataSource;
import org.apache.druid.query.aggregation.LongSumAggregatorFactory;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.segment.transform.BaseTransformer;
import org.apache.druid.segment.transform.ScanTransformSpec;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class KafkaInputFormatTest
{
  private static final long TIMESTAMP_MILLIS = DateTimes.of("2021-06-24").getMillis();
  private static final String TOPIC = "sample";
  private static final byte[] SIMPLE_JSON_KEY_BYTES = StringUtils.toUtf8(
      TestUtils.singleQuoteToStandardJson(
          "{'key': 'sampleKey'}"
      )
  );
  private static final byte[] SIMPLE_JSON_VALUE_BYTES = StringUtils.toUtf8(
      TestUtils.singleQuoteToStandardJson(
          "{"
          + "    'timestamp': '2021-06-25',"
          + "    'bar': null,"
          + "    'foo': 'x',"
          + "    'baz': 4,"
          + "    'o': {'mg': 1}"
          + "}"
      )
  );

  private static final Iterable<Header> SAMPLE_HEADERS = ImmutableList.of(
      new Header()
      {
        @Override
        public String key()
        {
          return "encoding";
        }

        @Override
        public byte[] value()
        {
          return "application/json".getBytes(StandardCharsets.UTF_8);
        }
      },
      new Header()
      {
        @Override
        public String key()
        {
          return "kafkapkc";
        }

        @Override
        public byte[] value()
        {
          return "pkc-bar".getBytes(StandardCharsets.UTF_8);
        }
      }
  );
  private KafkaInputFormat format;

  @BeforeEach
  public void setUp()
  {
    format = new KafkaInputFormat(
        new KafkaStringHeaderFormat(null),
        // Key Format
        new JsonInputFormat(
            new JSONPathSpec(true, ImmutableList.of()),
            null,
            null,
            false,
            false
        ),
        // Value Format
        new JsonInputFormat(
            new JSONPathSpec(
                true,
                ImmutableList.of(
                    new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz", "baz"),
                    new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz2", "baz2"),
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg", "$.o.mg"),
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg2", "$.o.mg2"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg", ".o.mg"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg2", ".o.mg2")
                )
            ),
            null,
            null,
            false,
            false
        ),
        "kafka.newheader.",
        "kafka.newkey.key",
        "kafka.newts.timestamp",
        "kafka.newtopic.topic",
        "kafka.new.partition",
        "kafka.new.offset",
        null
    );
  }

  @Test
  public void testSerde() throws JsonProcessingException
  {
    final ObjectMapper mapper = new ObjectMapper();
    KafkaInputFormat kif = new KafkaInputFormat(
        new KafkaStringHeaderFormat(null),
        // Key Format
        new JsonInputFormat(
            new JSONPathSpec(true, ImmutableList.of()),
            null,
            null,
            false,
            false
        ),
        // Value Format
        new JsonInputFormat(
            new JSONPathSpec(
                true,
                ImmutableList.of(
                    new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz", "baz"),
                    new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz2", "baz2"),
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg", "$.o.mg"),
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg2", "$.o.mg2"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg", ".o.mg"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg2", ".o.mg2")
                )
            ),
            null,
            null,
            false,
            false
        ),
        "kafka.newheader.",
        "kafka.newkey.key",
        "kafka.newts.timestamp",
        "kafka.newtopic.topic",
        "kafka.new.partition",
        "kafka.new.offset",
        null
    );
    Assertions.assertEquals(format, kif);

    final byte[] formatBytes = mapper.writeValueAsBytes(format);
    final byte[] kifBytes = mapper.writeValueAsBytes(kif);
    Assertions.assertArrayEquals(formatBytes, kifBytes);
  }

  @Test
  public void testWithHeaderKeyAndValue() throws IOException
  {
    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(SIMPLE_JSON_KEY_BYTES, SIMPLE_JSON_VALUE_BYTES, headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();
        Assertions.assertEquals(
            Arrays.asList(
                "bar",
                "foo",
                "kafka.newheader.encoding",
                "kafka.newheader.kafkapkc",
                "kafka.newts.timestamp",
                "kafka.newtopic.topic"
            ),
            row.getDimensions()
        );
        // Payload verifications
        // this isn't super realistic, since most of these columns are not actually defined in the dimensionSpec
        // but test reading them anyway since it isn't technically illegal
        
        Assertions.assertEquals(DateTimes.of("2021-06-25"), row.getTimestamp());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("root_baz")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("path_omg")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("jq_omg")));
        Assertions.assertEquals(ImmutableMap.of("mg", 1L), row.getRaw("o"));

        verifyHeader(row);

        // Key verification
        Assertions.assertEquals("sampleKey", Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));

        Assertions.assertTrue(row.getDimension("root_baz2").isEmpty());
        Assertions.assertTrue(row.getDimension("path_omg2").isEmpty());
        Assertions.assertTrue(row.getDimension("jq_omg2").isEmpty());

        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }
  }

  @Test
  //Headers cannot be null, so testing only no key use case!
  public void testWithOutKey() throws IOException
  {
    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity = makeInputEntity(null, SIMPLE_JSON_VALUE_BYTES, headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();

        // Key verification
        Assertions.assertTrue(row.getDimension("kafka.newkey.key").isEmpty());
        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }

  }

  @Test
  public void testTimestampFromHeader() throws IOException
  {
    final Iterable<Header> sampleHeaderWithTs = Iterables.unmodifiableIterable(
        Iterables.concat(
            SAMPLE_HEADERS,
            ImmutableList.of(
                new Header()
                {
                  @Override
                  public String key()
                  {
                    return "headerTs";
                  }

                  @Override
                  public byte[] value()
                  {
                    return "2021-06-24".getBytes(StandardCharsets.UTF_8);
                  }
                }
            )
        )
    );
    Headers headers = new RecordHeaders(sampleHeaderWithTs);
    KafkaRecordEntity inputEntity =
        makeInputEntity(SIMPLE_JSON_KEY_BYTES, SIMPLE_JSON_VALUE_BYTES, headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("kafka.newheader.headerTs", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();
        // Payload verifications
        // this isn't super realistic, since most of these columns are not actually defined in the dimensionSpec
        // but test reading them anyway since it isn't technically illegal

        Assertions.assertEquals(DateTimes.of("2021-06-24"), row.getTimestamp());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("root_baz")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("path_omg")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("jq_omg")));
        Assertions.assertEquals(ImmutableMap.of("mg", 1L), row.getRaw("o"));

        verifyHeader(row);

        // Key verification
        Assertions.assertEquals("sampleKey", Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));

        Assertions.assertTrue(row.getDimension("root_baz2").isEmpty());
        Assertions.assertTrue(row.getDimension("path_omg2").isEmpty());
        Assertions.assertTrue(row.getDimension("jq_omg2").isEmpty());
        Assertions.assertTrue(row.getDimension("jq_omg2").isEmpty());
        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }
  }

  @Test
  public void testWithOutKeyAndHeaderSpecs() throws IOException
  {
    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(null, SIMPLE_JSON_VALUE_BYTES, headers);

    KafkaInputFormat localFormat = new KafkaInputFormat(
        null,
        null,
        // Value Format
        new JsonInputFormat(
            new JSONPathSpec(
                true,
                ImmutableList.of(
                    new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz", "baz"),
                    new JSONPathFieldSpec(JSONPathFieldType.ROOT, "root_baz2", "baz2"),
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg", "$.o.mg"),
                    new JSONPathFieldSpec(JSONPathFieldType.PATH, "path_omg2", "$.o.mg2"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg", ".o.mg"),
                    new JSONPathFieldSpec(JSONPathFieldType.JQ, "jq_omg2", ".o.mg2")
                )
            ),
            null,
            null,
            false,
            false
        ),
        "kafka.newheader.", "kafka.newkey.", "kafka.newts.", "kafka.newtopic.",
        "kafka.new.partition", "kafka.new.offset",
        null
    );

    final InputEntityReader reader = localFormat.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();

        // Key verification
        // this isn't super realistic, since most of these columns are not actually defined in the dimensionSpec
        // but test reading them anyway since it isn't technically illegal
        Assertions.assertTrue(row.getDimension("kafka.newkey.key").isEmpty());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("root_baz")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("path_omg")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("jq_omg")));
        Assertions.assertEquals(ImmutableMap.of("mg", 1L), row.getRaw("o"));
        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }

  }

  @Test
  public void testWithMultipleMixedRecords() throws IOException
  {
    final byte[][] keys = new byte[5][];
    final byte[][] values = new byte[5][];

    for (int i = 0; i < keys.length; i++) {
      keys[i] = StringUtils.toUtf8(
          "{\n"
          + "    \"key\": \"sampleKey-" + i + "\"\n"
          + "}"
      );
    }
    keys[2] = null;

    for (int i = 0; i < values.length; i++) {
      values[i] = StringUtils.toUtf8(
          "{\n"
          + "    \"timestamp\": \"2021-06-2" + i + "\",\n"
          + "    \"bar\": null,\n"
          + "    \"foo\": \"x\",\n"
          + "    \"baz\": 4,\n"
          + "    \"index\": " + i + ",\n"
          + "    \"o\": {\n"
          + "        \"mg\": 1\n"
          + "    }\n"
          + "}"
      );
    }

    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    SettableByteEntity<KafkaRecordEntity> settableByteEntity = new SettableByteEntity<>();

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        settableByteEntity,
        null
    );

    for (int i = 0; i < keys.length; i++) {
      headers = headers.add(new RecordHeader("indexH", String.valueOf(i).getBytes(StandardCharsets.UTF_8)));

      KafkaRecordEntity inputEntity = makeInputEntity(keys[i], values[i], headers);
      settableByteEntity.setEntity(inputEntity);

      final int numExpectedIterations = 1;
      try (CloseableIterator<InputRow> iterator = reader.read()) {
        int numActualIterations = 0;
        while (iterator.hasNext()) {

          final InputRow row = iterator.next();

          // Payload verification
          // this isn't super realistic, since most of these columns are not actually defined in the dimensionSpec
          // but test reading them anyway since it isn't technically illegal
          Assertions.assertEquals(DateTimes.of("2021-06-2" + i), row.getTimestamp());
          Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
          Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
          Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("root_baz")));
          Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("path_omg")));
          Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("jq_omg")));
          Assertions.assertEquals(ImmutableMap.of("mg", 1L), row.getRaw("o"));
          Assertions.assertEquals(String.valueOf(i), Iterables.getOnlyElement(row.getDimension("index")));

          // Header verification
          Assertions.assertEquals(
              "application/json",
              Iterables.getOnlyElement(row.getDimension("kafka.newheader.encoding"))
          );
          Assertions.assertEquals("pkc-bar", Iterables.getOnlyElement(row.getDimension("kafka.newheader.kafkapkc")));
          Assertions.assertEquals(
              String.valueOf(DateTimes.of("2021-06-24").getMillis()),
              Iterables.getOnlyElement(row.getDimension("kafka.newts.timestamp"))
          );
          Assertions.assertEquals(
              TOPIC,
              Iterables.getOnlyElement(row.getDimension("kafka.newtopic.topic"))
          );
          Assertions.assertEquals(String.valueOf(i), Iterables.getOnlyElement(row.getDimension("kafka.newheader.indexH")));


          // Key verification
          if (i == 2) {
            Assertions.assertEquals(Collections.emptyList(), row.getDimension("kafka.newkey.key"));
          } else {
            Assertions.assertEquals("sampleKey-" + i, Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));
          }

          Assertions.assertTrue(row.getDimension("root_baz2").isEmpty());
          Assertions.assertTrue(row.getDimension("path_omg2").isEmpty());
          Assertions.assertTrue(row.getDimension("jq_omg2").isEmpty());

          numActualIterations++;
        }

        Assertions.assertEquals(numExpectedIterations, numActualIterations);
      }
    }
  }

  @Test
  public void testMissingTimestampThrowsException() throws IOException
  {
    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(SIMPLE_JSON_KEY_BYTES, SIMPLE_JSON_VALUE_BYTES, headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("time", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    try (CloseableIterator<InputRow> iterator = reader.read()) {
      while (iterator.hasNext()) {
        Throwable t = Assertions.assertThrows(ParseException.class, iterator::next);
        Assertions.assertTrue(
            t.getMessage().startsWith("Timestamp[null] is unparseable! Event: {")
        );
      }
    }
  }

  @Test
  public void testWithSchemaDiscovery() throws IOException
  {
    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(SIMPLE_JSON_KEY_BYTES, SIMPLE_JSON_VALUE_BYTES, headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            DimensionsSpec.builder().useSchemaDiscovery(true).build(),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();
        Assertions.assertEquals(
            Arrays.asList(
                "kafka.newtopic.topic",
                "foo",
                "kafka.newts.timestamp",
                "kafka.newkey.key",
                "kafka.new.partition",
                "root_baz",
                "o",
                "bar",
                "kafka.newheader.kafkapkc",
                "path_omg",
                "jq_omg",
                "jq_omg2",
                "baz",
                "kafka.new.offset",
                "root_baz2",
                "kafka.newheader.encoding",
                "path_omg2"
            ),
            row.getDimensions()
        );

        // Payload verifications
        Assertions.assertEquals(DateTimes.of("2021-06-25"), row.getTimestamp());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("root_baz")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("path_omg")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("jq_omg")));
        Assertions.assertEquals(ImmutableMap.of("mg", 1L), row.getRaw("o"));

        verifyHeader(row);

        // Key verification
        Assertions.assertEquals("sampleKey", Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));

        Assertions.assertTrue(row.getDimension("root_baz2").isEmpty());
        Assertions.assertTrue(row.getDimension("path_omg2").isEmpty());
        Assertions.assertTrue(row.getDimension("jq_omg2").isEmpty());

        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }
  }

  @Test
  public void testKeyInCsvFormat() throws IOException
  {
    format = new KafkaInputFormat(
        new KafkaStringHeaderFormat(null),
        // Key Format
        new CsvInputFormat(
            // name of the field doesn't matter, it just has to be something
            Collections.singletonList("foo"),
            null,
            false,
            false,
            0,
            null
        ),
        // Value Format
        new JsonInputFormat(
            new JSONPathSpec(true, ImmutableList.of()),
            null,
            null,
            false,
            false
        ),
        "kafka.newheader.",
        "kafka.newkey.key",
        "kafka.newts.timestamp",
        "kafka.newtopic.topic",
        "kafka.new.partition",
        "kafka.new.offset",
        null
    );

    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(
            // x,y,z are ignored; key will be "sampleKey"
            StringUtils.toUtf8("sampleKey,x,y,z"),
            SIMPLE_JSON_VALUE_BYTES,
            headers
        );

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newkey.key",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();
        Assertions.assertEquals(
            Arrays.asList(
                "bar",
                "foo",
                "kafka.newkey.key",
                "kafka.newheader.encoding",
                "kafka.newheader.kafkapkc",
                "kafka.newts.timestamp",
                "kafka.newtopic.topic"
            ),
            row.getDimensions()
        );
        // Payload verifications
        // this isn't super realistic, since most of these columns are not actually defined in the dimensionSpec
        // but test reading them anyway since it isn't technically illegal

        Assertions.assertEquals(DateTimes.of("2021-06-25"), row.getTimestamp());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertTrue(row.getDimension("bar").isEmpty());

        verifyHeader(row);

        // Key verification
        Assertions.assertEquals("sampleKey", Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));

        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }
  }

  @Test
  public void testValueInCsvFormat() throws IOException
  {
    format = new KafkaInputFormat(
        new KafkaStringHeaderFormat(null),
        // Key Format
        new JsonInputFormat(
            new JSONPathSpec(true, ImmutableList.of()),
            null,
            null,
            false,
            false
        ),
        // Value Format
        new CsvInputFormat(
            Arrays.asList("foo", "bar", "timestamp", "baz"),
            null,
            false,
            false,
            0,
            null
        ),
        "kafka.newheader.",
        "kafka.newkey.key",
        "kafka.newts.timestamp",
        "kafka.newtopic.topic",
        "kafka.new.partition",
        "kafka.new.offset",
        null
    );

    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(SIMPLE_JSON_KEY_BYTES, StringUtils.toUtf8("x,,2021-06-25,4"), headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(
                    ImmutableList.of(
                        "bar",
                        "foo",
                        "kafka.newheader.encoding",
                        "kafka.newheader.kafkapkc",
                        "kafka.newts.timestamp",
                        "kafka.newtopic.topic"
                    )
                )
            ),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();
        Assertions.assertEquals(
            Arrays.asList(
                "bar",
                "foo",
                "kafka.newheader.encoding",
                "kafka.newheader.kafkapkc",
                "kafka.newts.timestamp",
                "kafka.newtopic.topic"
            ),
            row.getDimensions()
        );
        // Payload verifications
        // this isn't super realistic, since most of these columns are not actually defined in the dimensionSpec
        // but test reading them anyway since it isn't technically illegal

        Assertions.assertEquals(DateTimes.of("2021-06-25"), row.getTimestamp());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertTrue(row.getDimension("bar").isEmpty());

        verifyHeader(row);

        // Key verification
        Assertions.assertEquals("sampleKey", Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));

        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }
  }

  @Test
  public void testWithPartialDeclarationSchemaDiscovery() throws IOException
  {
    // testWithHeaderKeyAndValue + partial-schema + schema discovery
    Headers headers = new RecordHeaders(SAMPLE_HEADERS);
    KafkaRecordEntity inputEntity =
        makeInputEntity(SIMPLE_JSON_KEY_BYTES, SIMPLE_JSON_VALUE_BYTES, headers);

    final InputEntityReader reader = format.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            DimensionsSpec.builder().setDimensions(
                DimensionsSpec.getDefaultSchemas(ImmutableList.of("bar", "kafka.newheader.kafkapkc"))
            ).useSchemaDiscovery(true).build(),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(inputEntity),
        null
    );

    final int numExpectedIterations = 1;
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      int numActualIterations = 0;
      while (iterator.hasNext()) {

        final InputRow row = iterator.next();

        Assertions.assertEquals(
            Arrays.asList(
                "bar",
                "kafka.newheader.kafkapkc",
                "kafka.newtopic.topic",
                "foo",
                "kafka.newts.timestamp",
                "kafka.newkey.key",
                "kafka.new.partition",
                "root_baz",
                "o",
                "path_omg",
                "jq_omg",
                "jq_omg2",
                "baz",
                "kafka.new.offset",
                "root_baz2",
                "kafka.newheader.encoding",
                "path_omg2"
            ),
            row.getDimensions()
        );

        // Payload verifications
        Assertions.assertEquals(DateTimes.of("2021-06-25"), row.getTimestamp());
        Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("baz")));
        Assertions.assertEquals("4", Iterables.getOnlyElement(row.getDimension("root_baz")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("path_omg")));
        Assertions.assertEquals("1", Iterables.getOnlyElement(row.getDimension("jq_omg")));
        Assertions.assertEquals(ImmutableMap.of("mg", 1L), row.getRaw("o"));

        verifyHeader(row);

        // Key verification
        Assertions.assertEquals("sampleKey", Iterables.getOnlyElement(row.getDimension("kafka.newkey.key")));

        Assertions.assertTrue(row.getDimension("root_baz2").isEmpty());
        Assertions.assertTrue(row.getDimension("path_omg2").isEmpty());
        Assertions.assertTrue(row.getDimension("jq_omg2").isEmpty());

        numActualIterations++;
      }

      Assertions.assertEquals(numExpectedIterations, numActualIterations);
    }
  }

  @Test
  public void testSerdeWithSchemaIdColumnName() throws JsonProcessingException
  {
    final ObjectMapper mapper = new ObjectMapper();
    final KafkaInputFormat withSchemaId = makeCsvValueFormat("kafka.schemaId");
    final KafkaInputFormat withoutSchemaId = makeCsvValueFormat(null);

    final String json = mapper.writeValueAsString(withSchemaId);
    Assertions.assertTrue(json.contains("\"schemaIdColumnName\":\"kafka.schemaId\""), json);
    Assertions.assertFalse(mapper.writeValueAsString(withoutSchemaId).contains("schemaIdColumnName"));
    Assertions.assertNotEquals(withSchemaId, withoutSchemaId);
    Assertions.assertNotEquals(withSchemaId.hashCode(), withoutSchemaId.hashCode());
    Assertions.assertEquals("kafka.schemaId", withSchemaId.getSchemaIdColumnName());
    Assertions.assertNull(withoutSchemaId.getSchemaIdColumnName());
  }

  @Test
  public void testSchemaIdColumn() throws IOException
  {
    // Schema ID 0x01020304, chosen so that no header byte is a CSV delimiter or line break
    final byte[] header = new byte[]{0x00, 0x01, 0x02, 0x03, 0x04};
    final InputRow row = readSingleRow(
        makeCsvValueFormat("kafka.schemaId"),
        makeInputEntity(null, concat(header, StringUtils.toUtf8(",2021-06-25,x")), new RecordHeaders())
    );

    Assertions.assertEquals(0x01020304, row.getRaw("kafka.schemaId"));
    Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
  }

  @Test
  public void testSchemaIdColumnWithoutWireFormat() throws IOException
  {
    final InputRow row = readSingleRow(
        makeCsvValueFormat("kafka.schemaId"),
        makeInputEntity(null, StringUtils.toUtf8("prefix,2021-06-25,x"), new RecordHeaders())
    );

    Assertions.assertNull(row.getRaw("kafka.schemaId"));
    Assertions.assertFalse(row.getDimensions().contains("kafka.schemaId"));
    Assertions.assertEquals("x", Iterables.getOnlyElement(row.getDimension("foo")));
  }

  @Test
  public void testSchemaIdColumnNotSet() throws IOException
  {
    final byte[] header = new byte[]{0x00, 0x01, 0x02, 0x03, 0x04};
    final InputRow row = readSingleRow(
        makeCsvValueFormat(null),
        makeInputEntity(null, concat(header, StringUtils.toUtf8(",2021-06-25,x")), new RecordHeaders())
    );

    Assertions.assertNull(row.getRaw("kafka.schemaId"));
    Assertions.assertFalse(row.getDimensions().contains("kafka.schemaId"));
  }

  @Test
  public void testGetSchemaRegistrySchemaId()
  {
    Assertions.assertNull(KafkaInputReader.getSchemaRegistrySchemaId(null));
    Assertions.assertNull(KafkaInputReader.getSchemaRegistrySchemaId(new byte[0]));
    Assertions.assertNull(KafkaInputReader.getSchemaRegistrySchemaId(new byte[]{0x00, 0x00, 0x00, 0x01}));
    Assertions.assertNull(KafkaInputReader.getSchemaRegistrySchemaId(StringUtils.toUtf8("{\"a\":1}")));
    Assertions.assertNull(KafkaInputReader.getSchemaRegistrySchemaId(new byte[]{0x01, 0x00, 0x00, 0x00, 0x01}));
    Assertions.assertEquals(1, KafkaInputReader.getSchemaRegistrySchemaId(new byte[]{0x00, 0x00, 0x00, 0x00, 0x01}));
    Assertions.assertEquals(
        0x7FFFFFFF,
        KafkaInputReader.getSchemaRegistrySchemaId(new byte[]{0x00, 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, '{'})
    );
  }

  @Test
  public void testScanTransformKeepsMetricHiddenFromBlendedKeySet() throws IOException
  {
    ExpressionProcessing.initializeForTests();
    final DataSchema schema = DataSchema.builder()
                                        .withDataSource("metrics")
                                        .withTimestamp(new TimestampSpec("timestamp", "iso", null))
                                        .withDimensions(
                                            new DimensionsSpec(
                                                DimensionsSpec.getDefaultSchemas(ImmutableList.of("user", "tags", "tag"))
                                            )
                                        )
                                        .withAggregators(new LongSumAggregatorFactory("sum_bytes", "bytes_sent"))
                                        .withGranularity(new UniformGranularitySpec(Granularities.HOUR, Granularities.NONE, null))
                                        .build();
    final KafkaInputFormat inputFormat = new KafkaInputFormat(
        null,
        null,
        new JsonInputFormat(new JSONPathSpec(true, ImmutableList.of()), null, null, false, false),
        null,
        null,
        null,
        null,
        null,
        null,
        null
    );
    final InputRow firstRow = readSchemaRow(
        inputFormat,
        schema,
        "{\"timestamp\":\"2021-06-25\",\"user\":\"alice\",\"tags\":[\"a\",\"b\"],\"bytes_sent\":1024}"
    );
    final InputRow secondRow = readSchemaRow(
        inputFormat,
        schema,
        "{\"timestamp\":\"2021-06-25\",\"user\":\"alice\",\"tags\":[\"a\",\"b\"],\"bytes_sent\":2048}"
    );

    final MapBasedInputRow blended = (MapBasedInputRow) firstRow;
    Assertions.assertFalse(blended.getEvent().keySet().contains("bytes_sent"));
    Assertions.assertEquals(1024L, ((Number) firstRow.getRaw("bytes_sent")).longValue());
    Assertions.assertFalse(firstRow.getDimensions().contains("bytes_sent"));

    final BaseTransformer transformer = new ScanTransformSpec(
        Druids.newScanQueryBuilder()
              .dataSource(UnnestDataSource.create(
                  new TableDataSource("__input__"),
                  new ExpressionVirtualColumn("tag", "\"tags\"", ColumnType.STRING, ExprMacroTable.nil()),
                  null
              ))
              .eternityInterval()
              .columns((List<String>) null)
              .resultFormat(ScanQuery.ResultFormat.RESULT_FORMAT_LIST)
              .build()
    ).toTransformer(schema.getDimensionsSpec());

    final List<InputRow> first = transformer.transformToList(firstRow);
    final List<InputRow> second = transformer.transformToList(secondRow);
    Assertions.assertEquals(2, first.size());
    Assertions.assertEquals(2, second.size());
    for (final InputRow row : first) {
      Assertions.assertEquals(1024L, ((Number) row.getRaw("bytes_sent")).longValue());
      Assertions.assertFalse(row.getDimensions().contains("bytes_sent"));
      Assertions.assertTrue(row.getDimensions().contains("tag"));
    }
    Assertions.assertEquals(2048L, ((Number) second.get(0).getRaw("bytes_sent")).longValue());
  }

  private InputRow readSchemaRow(
      final KafkaInputFormat inputFormat,
      final DataSchema schema,
      final String json
  ) throws IOException
  {
    final InputEntityReader reader = inputFormat.createReader(
        InputRowSchemas.fromDataSchema(schema),
        newSettableByteEntity(makeInputEntity(null, StringUtils.toUtf8(json), new RecordHeaders())),
        null
    );
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      final InputRow row = iterator.next();
      Assertions.assertFalse(iterator.hasNext());
      return row;
    }
  }

  /**
   * Kafka input format whose value is CSV with a throwaway first column, which absorbs the Schema Registry header.
   */
  private static KafkaInputFormat makeCsvValueFormat(@Nullable final String schemaIdColumnName)
  {
    return new KafkaInputFormat(
        null,
        null,
        new CsvInputFormat(Arrays.asList("prefix", "timestamp", "foo"), null, false, false, 0, null),
        null,
        null,
        null,
        null,
        null,
        null,
        schemaIdColumnName
    );
  }

  private InputRow readSingleRow(final KafkaInputFormat inputFormat, final KafkaRecordEntity entity) throws IOException
  {
    final InputEntityReader reader = inputFormat.createReader(
        new InputRowSchema(
            new TimestampSpec("timestamp", "iso", null),
            DimensionsSpec.builder().useSchemaDiscovery(true).build(),
            ColumnsFilter.all()
        ),
        newSettableByteEntity(entity),
        null
    );

    try (CloseableIterator<InputRow> iterator = reader.read()) {
      final InputRow row = iterator.next();
      Assertions.assertFalse(iterator.hasNext());
      return row;
    }
  }

  private static byte[] concat(final byte[] a, final byte[] b)
  {
    final byte[] result = Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  private KafkaRecordEntity makeInputEntity(byte[] key, byte[] payload, Headers headers)
  {
    return new KafkaRecordEntity(
        new ConsumerRecord<>(
            TOPIC,
            0,
            0,
            TIMESTAMP_MILLIS,
            null,
            0,
            0,
            key,
            payload,
            headers,
            Optional.empty()
        )
    );
  }

  private void verifyHeader(InputRow row)
  {
    Assertions.assertEquals("application/json", Iterables.getOnlyElement(row.getDimension("kafka.newheader.encoding")));
    Assertions.assertEquals("pkc-bar", Iterables.getOnlyElement(row.getDimension("kafka.newheader.kafkapkc")));
    Assertions.assertEquals(
        String.valueOf(DateTimes.of("2021-06-24").getMillis()),
        Iterables.getOnlyElement(row.getDimension("kafka.newts.timestamp"))
    );
    Assertions.assertEquals(
        TOPIC,
        Iterables.getOnlyElement(row.getDimension("kafka.newtopic.topic"))
    );
    Assertions.assertEquals(
        "2021-06-25",
        Iterables.getOnlyElement(row.getDimension("timestamp"))
    );
  }

  private SettableByteEntity<KafkaRecordEntity> newSettableByteEntity(KafkaRecordEntity kafkaRecordEntity)
  {
    SettableByteEntity<KafkaRecordEntity> settableByteEntity = new SettableByteEntity<>();
    settableByteEntity.setEntity(kafkaRecordEntity);
    return settableByteEntity;
  }
}
