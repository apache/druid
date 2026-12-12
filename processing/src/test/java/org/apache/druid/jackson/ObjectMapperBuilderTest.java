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

package org.apache.druid.jackson;

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import org.apache.druid.java.util.common.DateTimes;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

public class ObjectMapperBuilderTest
{
  @Test
  public void testPreservesSuppliedMapper() throws Exception
  {
    final DefaultObjectMapper original = new DefaultObjectMapper(new SmileFactory(), null);
    original.setInjectableValues(new InjectableValues.Std().addValue(String.class, "injected"));

    final DefaultObjectMapper mapper = new ObjectMapperBuilder<>(original)
        .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
        .build();

    Assertions.assertSame(original, mapper);
    Assertions.assertInstanceOf(SmileFactory.class, mapper.getFactory());

    final DateTime timestamp = DateTimes.of("2026-01-01T00:00:00Z");
    final InjectedBean value = mapper.readValue(
        mapper.writeValueAsBytes(Collections.singletonMap("timestamp", timestamp)),
        InjectedBean.class
    );
    Assertions.assertEquals(timestamp, value.timestamp);
    Assertions.assertEquals("injected", value.injected);
  }

  @Test
  public void testConfiguresCopyWithoutChangingOriginal() throws Exception
  {
    final ObjectMapper original = new ObjectMapper();
    final String json = "{\"included\":\"initial\",\"field\":\"field\"}";
    Assertions.assertEquals(json, original.writeValueAsString(new FieldBean()));
    Assertions.assertEquals("changed", original.readValue("{\"field\":\"changed\"}", FieldBean.class).field);

    final ObjectMapper copy = new ObjectMapperBuilder<>(original.copy())
        .disable(MapperFeature.AUTO_DETECT_FIELDS)
        .build();

    Assertions.assertEquals("{\"included\":\"initial\"}", copy.writeValueAsString(new FieldBean()));
    Assertions.assertThrows(
        UnrecognizedPropertyException.class,
        () -> copy.readValue("{\"field\":\"changed\"}", FieldBean.class)
    );
    Assertions.assertEquals(json, original.writeValueAsString(new FieldBean()));
    Assertions.assertEquals("changed", original.readValue("{\"field\":\"changed\"}", FieldBean.class).field);
  }

  public static class InjectedBean
  {
    @JsonProperty
    public DateTime timestamp;

    @JacksonInject
    public String injected;
  }

  @JsonPropertyOrder({"included", "field"})
  public static class FieldBean
  {
    @JsonProperty
    public String included = "initial";

    public String field = "field";
  }
}
