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

package org.apache.druid.emitter.dropwizard;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import org.apache.druid.emitter.dropwizard.reporters.DropwizardConsoleReporter;
import org.apache.druid.emitter.dropwizard.reporters.DropwizardJMXReporter;
import org.apache.druid.guice.JsonConfigTesterBase;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

public class DropwizardEmitterConfigTest extends JsonConfigTesterBase<DropwizardEmitterConfig>
{
  private ObjectMapper mapper = new DefaultObjectMapper();

  @BeforeEach
  public void setUp() throws IllegalAccessException
  {
    super.setup();
    testProperties.setProperty(getPropertyKey("reporters"), "[{\"type\":\"jmx\", \"domain\" : \"mydomain\"}]");
    propertyValues.put(getPropertyKey("reporters"), "[DropwizardJMXReporter{domain='mydomain'}]");
    propertyValues.put(getPropertyKey("includeHost"), "true");
    mapper.setInjectableValues(new InjectableValues.Std().addValue(
        ObjectMapper.class,
        new DefaultObjectMapper()
    ));
  }

  @Test
  public void testSimpleInjection()
  {
    configProvider.inject(testProperties, configurator);
    DropwizardEmitterConfig config = configProvider.get();
    Assertions.assertEquals(propertyValues.get(getPropertyKey("reporters")), config.getReporters().toString());
    Assertions.assertEquals(propertyValues.get(getPropertyKey("prefix")), config.getPrefix());
    Assertions.assertEquals(propertyValues.get(getPropertyKey("includeHost")), String.valueOf(config.getIncludeHost()));
    Assertions.assertEquals(
        propertyValues.get(getPropertyKey("dimensionMapPath")),
        String.valueOf(config.getDimensionMapPath())
    );
    Assertions.assertEquals(propertyValues.get(getPropertyKey("alertEmitters")), config.getAlertEmitters().toString());
    Assertions.assertEquals(
        propertyValues.get(getPropertyKey("maxMetricsRegistrySize")),
        String.valueOf(config.getMaxMetricsRegistrySize())
    );
  }

  @Test
  public void testSerDeserDropwizardEmitterConfig() throws IOException
  {
    DropwizardEmitterConfig dropwizardEmitterConfig = new DropwizardEmitterConfig(
        Lists.newArrayList(new DropwizardConsoleReporter(), new DropwizardJMXReporter()),
        "my-prefix",
        false,
        "my/config/path",
        null,
        400
    );
    String dropwizardEmitterConfigString = mapper.writeValueAsString(dropwizardEmitterConfig);
    DropwizardEmitterConfig dropwizardEmitterConfigExpected = mapper.readerFor(DropwizardEmitterConfig.class).readValue(
        dropwizardEmitterConfigString
    );
    Assertions.assertEquals(dropwizardEmitterConfigExpected, dropwizardEmitterConfig);
  }

  @Test
  public void testSerde()
  {
    propertyValues.put(getPropertyKey("reporters"), "[{\"type\":\"jmx\"}]");
    propertyValues.put(getPropertyKey("prefix"), "test-prefix");
    propertyValues.put(getPropertyKey("includeHost"), "true");
    propertyValues.forEach(testProperties::setProperty);
    configProvider.inject(testProperties, configurator);
    DropwizardEmitterConfig config = configProvider.get();
    Assertions.assertTrue(config.getIncludeHost(), "IncludeHost");
    Assertions.assertEquals("test-prefix", config.getPrefix());
    Assertions.assertEquals(1, config.getReporters().size());
    Assertions.assertTrue(config.getReporters().get(0) instanceof DropwizardJMXReporter, "jmx reporter");
  }

}
