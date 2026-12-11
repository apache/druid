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

package org.apache.druid.data.input.thrift;

import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputEntityReader;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.impl.ByteEntity;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.java.util.common.parsers.JSONPathFieldSpec;
import org.apache.druid.java.util.common.parsers.JSONPathFieldType;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.druid.java.util.common.parsers.ParseException;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TJSONProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.sql.SQLException;
import java.util.stream.Stream;

public class ThriftInputFormatTest
{
  private static final String THRIFT_CLASS = "org.apache.druid.data.input.thrift.Book";

  private Book book;
  private InputRowSchema schema;
  private JSONPathSpec flattenSpec;

  @BeforeEach
  public void setUp()
  {
    book = new Book()
        .setDate("2016-08-29")
        .setPrice(19.9)
        .setTitle("title")
        .setAuthor(new Author().setFirstName("first").setLastName("last"));

    schema = new InputRowSchema(
        new TimestampSpec("date", "auto", null),
        new DimensionsSpec(Lists.newArrayList(
            new StringDimensionSchema("title"),
            new StringDimensionSchema("lastName")
        )),
        ColumnsFilter.all()
    );

    flattenSpec = new JSONPathSpec(
        true,
        Lists.newArrayList(
            new JSONPathFieldSpec(JSONPathFieldType.ROOT, "title", "title"),
            new JSONPathFieldSpec(JSONPathFieldType.PATH, "lastName", "$.author.lastName")
        )
    );
  }

  @Test
  public void testParseCompact() throws Exception
  {
    TSerializer serializer = new TSerializer(new TCompactProtocol.Factory());
    byte[] bytes = serializer.serialize(book);
    assertParsedRow(bytes);
  }

  @Test
  public void testParseBinaryBase64() throws Exception
  {
    TSerializer serializer = new TSerializer(new TBinaryProtocol.Factory());
    byte[] bytes = StringUtils.encodeBase64(serializer.serialize(book));
    assertParsedRow(bytes);
  }

  @Test
  public void testParseJson() throws Exception
  {
    TSerializer serializer = new TSerializer(new TJSONProtocol.Factory());
    byte[] bytes = serializer.serialize(book);
    assertParsedRow(bytes);
  }

  @Test
  public void testParseWithJarPath() throws Exception
  {
    TSerializer serializer = new TSerializer(new TCompactProtocol.Factory());
    byte[] bytes = serializer.serialize(book);

    ThriftInputFormat format = new ThriftInputFormat(flattenSpec, "example/book.jar", THRIFT_CLASS);
    InputRow row = readSingleRow(format, bytes);
    Assertions.assertEquals("title", row.getDimension("title").get(0));
    Assertions.assertEquals("last", row.getDimension("lastName").get(0));
  }

  @Test
  public void testThriftClassWithoutDefaultConstructor()
  {
    final ThriftReader reader = new ThriftReader(
        schema,
        new ByteEntity(new byte[0]),
        null,
        BookWithoutDefaultConstructor.class.getName(),
        flattenSpec
    );

    final ParseException exception = Assertions.assertThrows(ParseException.class, () -> reader.toMap(new byte[0]));
    Assertions.assertInstanceOf(NoSuchMethodException.class, exception.getCause());
    Assertions.assertTrue(exception.getMessage().contains("Failed to instantiate Thrift class"));
  }

  @Test
  public void testThriftConstructorRuntimeExceptionIsPreserved()
  {
    final ThriftReader reader = new ThriftReader(
        schema,
        new ByteEntity(new byte[0]),
        null,
        BookWithThrowingConstructor.class.getName(),
        flattenSpec
    );

    final IllegalStateException exception = Assertions.assertThrows(
        IllegalStateException.class,
        () -> reader.toMap(new byte[0])
    );
    Assertions.assertSame(BookWithThrowingConstructor.FAILURE, exception);
  }

  @Test
  public void testUnexpectedCheckedConstructorFailureIsFatal()
  {
    final ThriftInputFormat format = new ThriftInputFormat(
        flattenSpec,
        null,
        BookWithUnexpectedCheckedFailure.class.getName()
    );

    final RuntimeException exception = Assertions.assertThrowsExactly(
        RuntimeException.class,
        () -> readSingleRow(format, new byte[0])
    );
    Assertions.assertSame(BookWithUnexpectedCheckedFailure.FAILURE, exception.getCause());
  }

  @ParameterizedTest
  @MethodSource("constructorParseFailures")
  public void testConstructorParseFailureIsPreserved(
      final Class<? extends Book> thriftClass,
      final Exception expectedCause,
      final String expectedMessage
  )
  {
    final ThriftReader reader = new ThriftReader(
        schema,
        new ByteEntity(new byte[0]),
        null,
        thriftClass.getName(),
        flattenSpec
    );

    final ParseException exception = Assertions.assertThrows(ParseException.class, () -> reader.toMap(new byte[0]));
    Assertions.assertSame(expectedCause, exception.getCause());
    Assertions.assertEquals(expectedMessage, exception.getMessage());
  }

  public static Stream<Arguments> constructorParseFailures()
  {
    return Stream.of(
        Arguments.of(
            BookWithIoFailure.class,
            BookWithIoFailure.FAILURE,
            "Failed to deserialize Thrift data"
        ),
        Arguments.of(
            BookWithThriftFailure.class,
            BookWithThriftFailure.FAILURE,
            "Failed to deserialize Thrift data"
        ),
        Arguments.of(
            BookWithClassNotFoundFailure.class,
            BookWithClassNotFoundFailure.FAILURE,
            "Thrift class [" + BookWithClassNotFoundFailure.class.getName() + "] not found"
        ),
        Arguments.of(
            BookWithInstantiationFailure.class,
            BookWithInstantiationFailure.FAILURE,
            "Failed to instantiate Thrift class [" + BookWithInstantiationFailure.class.getName() + "]"
        ),
        Arguments.of(
            BookWithIllegalAccessFailure.class,
            BookWithIllegalAccessFailure.FAILURE,
            "Failed to instantiate Thrift class [" + BookWithIllegalAccessFailure.class.getName() + "]"
        )
    );
  }

  @Test
  public void testSerde() throws Exception
  {
    ObjectMapper mapper = new DefaultObjectMapper();
    for (Module module : new ThriftExtensionsModule().getJacksonModules()) {
      mapper.registerModule(module);
    }

    ThriftInputFormat format = new ThriftInputFormat(flattenSpec, null, THRIFT_CLASS);
    String json = mapper.writeValueAsString(format);
    ThriftInputFormat deserialized = (ThriftInputFormat) mapper.readValue(json, org.apache.druid.data.input.InputFormat.class);

    Assertions.assertEquals(format, deserialized);
  }

  @Test
  public void testIsSplittable()
  {
    ThriftInputFormat format = new ThriftInputFormat(null, null, THRIFT_CLASS);
    Assertions.assertFalse(format.isSplittable());
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(ThriftInputFormat.class).usingGetClass().verify();
  }

  private void assertParsedRow(byte[] bytes) throws IOException
  {
    ThriftInputFormat format = new ThriftInputFormat(flattenSpec, null, THRIFT_CLASS);
    InputRow row = readSingleRow(format, bytes);
    Assertions.assertEquals("title", row.getDimension("title").get(0));
    Assertions.assertEquals("last", row.getDimension("lastName").get(0));
  }

  private InputRow readSingleRow(ThriftInputFormat format, byte[] bytes) throws IOException
  {
    InputEntityReader reader = format.createReader(schema, new ByteEntity(bytes), null);
    try (CloseableIterator<InputRow> iterator = reader.read()) {
      Assertions.assertTrue(iterator.hasNext());
      InputRow row = iterator.next();
      Assertions.assertFalse(iterator.hasNext());
      return row;
    }
  }

  public static class BookWithoutDefaultConstructor extends Book
  {
    public BookWithoutDefaultConstructor(String title)
    {
      setTitle(title);
    }
  }

  public static class BookWithThrowingConstructor extends Book
  {
    private static final IllegalStateException FAILURE = new IllegalStateException("Thrift constructor failed");

    public BookWithThrowingConstructor()
    {
      throw FAILURE;
    }
  }

  public static class BookWithUnexpectedCheckedFailure extends Book
  {
    private static final SQLException FAILURE = new SQLException("Thrift constructor failed");

    public BookWithUnexpectedCheckedFailure() throws SQLException
    {
      throw FAILURE;
    }
  }

  public static class BookWithIoFailure extends Book
  {
    private static final IOException FAILURE = new IOException("Thrift constructor failed");

    public BookWithIoFailure() throws IOException
    {
      throw FAILURE;
    }
  }

  public static class BookWithThriftFailure extends Book
  {
    private static final TException FAILURE = new TException("Thrift constructor failed");

    public BookWithThriftFailure() throws TException
    {
      throw FAILURE;
    }
  }

  public static class BookWithClassNotFoundFailure extends Book
  {
    private static final ClassNotFoundException FAILURE = new ClassNotFoundException("Thrift constructor failed");

    public BookWithClassNotFoundFailure() throws ClassNotFoundException
    {
      throw FAILURE;
    }
  }

  public static class BookWithInstantiationFailure extends Book
  {
    private static final InstantiationException FAILURE = new InstantiationException("Thrift constructor failed");

    public BookWithInstantiationFailure() throws InstantiationException
    {
      throw FAILURE;
    }
  }

  public static class BookWithIllegalAccessFailure extends Book
  {
    private static final IllegalAccessException FAILURE = new IllegalAccessException("Thrift constructor failed");

    public BookWithIllegalAccessFailure() throws IllegalAccessException
    {
      throw FAILURE;
    }
  }
}
