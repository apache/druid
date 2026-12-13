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

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.deser.DeserializationProblemHandler;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.util.LinkedNode;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import org.apache.druid.guice.DruidSecondaryModule;
import org.apache.druid.guice.StartupInjectorBuilder;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.DateTimes;
import org.joda.time.DateTime;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Properties;

public class JacksonModuleTest
{
  @Test
  public void testJsonMapperBindingsShareInstance()
  {
    final Injector injector = new StartupInjectorBuilder().withEmptyProperties().build();
    final JsonMapper mapper = injector.getInstance(Key.get(JsonMapper.class, Json.class));

    Assertions.assertSame(mapper, injector.getInstance(Key.get(ObjectMapper.class, Json.class)));
    Assertions.assertSame(mapper, injector.getInstance(ObjectMapper.class));

    final Injector mainInjector = Guice.createInjector(injector.getInstance(DruidSecondaryModule.class));
    Assertions.assertSame(mapper, mainInjector.getInstance(Key.get(JsonMapper.class, Json.class)));
    Assertions.assertSame(mapper, mainInjector.getInstance(Key.get(ObjectMapper.class, Json.class)));
    Assertions.assertSame(mapper, mainInjector.getInstance(ObjectMapper.class));
  }

  @Test
  public void testRebuildSmileMapper() throws Exception
  {
    final DefaultObjectMapper mapper = (DefaultObjectMapper) new JacksonModule().smileMapper(new Properties());
    final JsonMapper rebuilt = mapper.rebuild().enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY).build();
    final DateTime time = DateTimes.of("2026-12-13T00:00:00Z");

    Assertions.assertNotSame(mapper, rebuilt);
    Assertions.assertInstanceOf(DefaultObjectMapper.class, rebuilt);
    Assertions.assertInstanceOf(SmileFactory.class, rebuilt.getFactory());
    Assertions.assertFalse(mapper.isEnabled(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY));
    Assertions.assertTrue(rebuilt.isEnabled(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY));
    Assertions.assertArrayEquals(mapper.writeValueAsBytes(time), rebuilt.writeValueAsBytes(time));
    Assertions.assertEquals(time, rebuilt.readValue(rebuilt.writeValueAsBytes(time), DateTime.class));
  }

  @Test
  public void testNullServiceNameInProperties()
  {
    JacksonModule module = new JacksonModule();
    verifyUnknownServiceName((DefaultObjectMapper) module.jsonMapper(new Properties()));
    verifyUnknownServiceName((DefaultObjectMapper) module.smileMapper(new Properties()));
    verifyUnknownServiceName((DefaultObjectMapper) module.jsonMapperOnlyNonNullValue(new Properties()));
  }

  @Test
  public void testNullProperties()
  {
    JacksonModule module = new JacksonModule();
    verifyUnknownServiceName((DefaultObjectMapper) module.jsonMapper(null));
    verifyUnknownServiceName((DefaultObjectMapper) module.smileMapper(null));
    verifyUnknownServiceName((DefaultObjectMapper) module.jsonMapperOnlyNonNullValue(null));
  }

  @Test
  public void testServiceNameInProperties()
  {
    JacksonModule module = new JacksonModule();
    Properties properties = new Properties();
    properties.setProperty("druid.service", "myService_1");
    verifyServiceName((DefaultObjectMapper) module.jsonMapper(properties), "myService_1");
    properties.setProperty("druid.service", "myService_2");
    verifyServiceName((DefaultObjectMapper) module.smileMapper(properties), "myService_2");
    properties.setProperty("druid.service", "myService_3");
    verifyServiceName((DefaultObjectMapper) module.jsonMapperOnlyNonNullValue(properties), "myService_3");
  }

  private void verifyUnknownServiceName(DefaultObjectMapper objectMapper)
  {
    verifyServiceName(objectMapper, null);
  }

  private void verifyServiceName(DefaultObjectMapper objectMapper, String expectedServiceName)
  {
    LinkedNode<DeserializationProblemHandler> handlers = objectMapper.getDeserializationConfig().getProblemHandlers();
    Assertions.assertNull(handlers.next());
    DefaultObjectMapper.DefaultDeserializationProblemHandler handler =
        (DefaultObjectMapper.DefaultDeserializationProblemHandler) handlers.value();
    Assertions.assertEquals(expectedServiceName, handler.getServiceName());
  }
}
