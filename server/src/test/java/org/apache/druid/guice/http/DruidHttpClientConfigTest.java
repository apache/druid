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

package org.apache.druid.guice.http;

import com.fasterxml.jackson.databind.InjectableValues;
import com.google.inject.ProvisionException;
import jakarta.validation.Validation;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.http.client.HttpClientConfig.CompressionCodec;
import org.apache.druid.java.util.http.client.pool.ResourcePool;
import org.apache.druid.utils.RuntimeInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Properties;

/**
 * Covers reading the connection pool knobs and the response compression codec out of runtime.properties, which is how
 * an operator moves off the default pooling implementation, turns strict connection validation on, or pins the
 * client to a single response encoding.
 */
public class DruidHttpClientConfigTest
{
  private static final String PROPERTY_BASE = "druid.broker.http";

  @Test
  public void testPoolImplementationDefaultsToRetaining()
  {
    Assertions.assertEquals(ResourcePool.Implementation.RETAINING, configure(new Properties()).getPoolImplementation());
  }

  @Test
  public void testPoolImplementationCanBeSwitchedToAdaptive()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".poolImplementation", "adaptive");

    Assertions.assertEquals(ResourcePool.Implementation.ADAPTIVE, configure(properties).getPoolImplementation());
  }

  /**
   * Either casing is accepted, since the constant is upper case while the value serialises lower case.
   */
  @Test
  public void testPoolImplementationIsNotCaseSensitive()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".poolImplementation", "ADAPTIVE");

    Assertions.assertEquals(ResourcePool.Implementation.ADAPTIVE, configure(properties).getPoolImplementation());
  }

  /**
   * A misspelled implementation fails the service at startup rather than silently leaving the default in place.
   */
  @Test
  public void testUnknownPoolImplementationIsRejected()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".poolImplementation", "invalid");

    Assertions.assertThrows(RuntimeException.class, () -> configure(properties));
  }

  @Test
  public void testCompressionCodecDefaultsToNull()
  {
    Assertions.assertNull(configure(new Properties()).getCompressionCodec());
  }

  @Test
  public void testCompressionCodec()
  {
    for (CompressionCodec codec : new CompressionCodec[]{CompressionCodec.IDENTITY, CompressionCodec.GZIP, CompressionCodec.ZSTD}) {
      final Properties properties = new Properties();
      properties.setProperty(PROPERTY_BASE + ".compressionCodec", codec.getEncodingString());
      Assertions.assertEquals(codec, configure(properties).getCompressionCodec());
    }
  }

  @Test
  public void testDurationDefaultsPreserveExistingValues()
  {
    final DruidHttpClientConfig config = configure(new Properties());
    Assertions.assertEquals(900_000L, config.getReadTimeout().toMillis());
    Assertions.assertEquals(240_000L, config.getUnusedConnectionTimeout().toMillis());
    Assertions.assertEquals(10_000L, config.getConnectTimeout().toMillis());
    Assertions.assertEquals(500L, config.getClientConnectTimeout());
  }

  @Test
  public void testHumanReadableDurationProperties()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".readTimeout", "30s");
    properties.setProperty(PROPERTY_BASE + ".unusedConnectionTimeout", "5s");
    properties.setProperty(PROPERTY_BASE + ".connectTimeout", "2s");
    properties.setProperty(PROPERTY_BASE + ".clientConnectTimeout", "250ms");

    final DruidHttpClientConfig config = configure(properties);
    Assertions.assertEquals(30_000L, config.getReadTimeout().toMillis());
    Assertions.assertEquals(5_000L, config.getUnusedConnectionTimeout().toMillis());
    Assertions.assertEquals(2_000L, config.getConnectTimeout().toMillis());
    Assertions.assertEquals(250L, config.getClientConnectTimeout());
  }

  @Test
  public void testLegacyDurationPropertiesRemainValid()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".readTimeout", "pt15m");
    properties.setProperty(PROPERTY_BASE + ".unusedConnectionTimeout", "PT4M");
    properties.setProperty(PROPERTY_BASE + ".connectTimeout", "P2W");
    properties.setProperty(PROPERTY_BASE + ".clientConnectTimeout", "500");

    final DruidHttpClientConfig config = configure(properties);
    Assertions.assertEquals(900_000L, config.getReadTimeout().toMillis());
    Assertions.assertEquals(240_000L, config.getUnusedConnectionTimeout().toMillis());
    Assertions.assertEquals(1_209_600_000L, config.getConnectTimeout().toMillis());
    Assertions.assertEquals(500L, config.getClientConnectTimeout());
  }

  @Test
  public void testClientConnectTimeoutRetainsFullLegacyLongRange()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".clientConnectTimeout", String.valueOf(Long.MAX_VALUE));
    Assertions.assertEquals(Long.MAX_VALUE, configure(properties).getClientConnectTimeout());
  }

  @ParameterizedTest
  @ValueSource(strings = {"-5s", "P1M"})
  public void testInvalidDurationPropertiesAreRejected(String input)
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".readTimeout", input);
    Assertions.assertThrows(ProvisionException.class, () -> configure(properties), input);
  }

  @Test
  public void testNullClientConnectTimeoutIsRejectedByValidation() throws Exception
  {
    final DruidHttpClientConfig config = new DefaultObjectMapper().setInjectableValues(
        new InjectableValues.Std().addValue(RuntimeInfo.class, new RuntimeInfo())
    ).readValue(
        "{\"clientConnectTimeout\":null}",
        DruidHttpClientConfig.class
    );
    try (var factory = Validation.buildDefaultValidatorFactory()) {
      final var violations = factory.getValidator().validate(config);
      Assertions.assertEquals(1, violations.size());
      Assertions.assertEquals("clientConnectTimeout", violations.iterator().next().getPropertyPath().toString());
    }
  }

  @Test
  public void testCompressionCodecIsNotCaseSensitive()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".compressionCodec", "ZStd");

    Assertions.assertEquals(CompressionCodec.ZSTD, configure(properties).getCompressionCodec());
  }

  /**
   * A misspelled codec fails the service at startup with a message that lists the supported codecs.
   */
  @Test
  public void testUnknownCompressionCodecIsRejected()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".compressionCodec", "zst");

    final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> configure(properties));
    Assertions.assertTrue(
        e.getMessage().contains("Invalid compression codec[zst]. Supported codecs are: [identity, gzip, zstd]."),
        e.getMessage()
    );
  }

  @Test
  public void testEmptyClientConnectTimeoutIsRejected()
  {
    final Properties properties = new Properties();
    properties.setProperty(PROPERTY_BASE + ".clientConnectTimeout", "");
    Assertions.assertThrows(ProvisionException.class, () -> configure(properties));
  }

  private static DruidHttpClientConfig configure(Properties properties)
  {
    try (var factory = Validation.buildDefaultValidatorFactory()) {
      final JsonConfigurator configurator = new JsonConfigurator(
          new DefaultObjectMapper().setInjectableValues(
              new InjectableValues.Std().addValue(RuntimeInfo.class, new RuntimeInfo())
          ),
          factory.getValidator()
      );
      final JsonConfigProvider<DruidHttpClientConfig> provider =
          JsonConfigProvider.of(PROPERTY_BASE, DruidHttpClientConfig.class);
      provider.inject(properties, configurator);
      return provider.get();
    }
  }
}
