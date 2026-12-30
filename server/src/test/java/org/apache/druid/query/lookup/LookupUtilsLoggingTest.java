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

package org.apache.druid.query.lookup;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import com.fasterxml.jackson.dataformat.smile.SmileGenerator;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.testing.junit.LoggerCaptureExtension;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;
import java.util.Map;

public class LookupUtilsLoggingTest
{
  private static final String SECRET_URI = "jdbc:postgresql://secret-host:5432/secret-db";
  private static final String SECRET_USER = "secret-db-user";
  private static final String SECRET_PASSWORD = "super-secret-password";

  @RegisterExtension
  public final LoggerCaptureExtension logger = new LoggerCaptureExtension(LookupUtils.class);

  @Test
  public void testUnknownLookupTypeDoesNotLogSensitiveConfig()
  {
    final ObjectMapper mapper = newJsonMapperWithSourceInLocation();
    final Map<String, Object> input = ImmutableMap.of(
        "bad-jdbc-lookup", jdbcCachedNamespaceConfig(),
        "good-map-lookup", validMapLookupConfig()
    );

    final Map<String, LookupExtractorFactoryContainer> result =
        LookupUtils.tryConvertObjectMapToLookupConfigMap(input, mapper);

    Assertions.assertEquals(1, result.size());
    Assertions.assertTrue(result.containsKey("good-map-lookup"));

    final List<LogEvent> events = logger.getLogEvents();
    Assertions.assertEquals(1, events.size());
    Assertions.assertEquals(Level.WARN, events.get(0).getLevel());
    final String message = events.get(0).getMessage().getFormattedMessage();
    Assertions.assertTrue(message.contains("bad-jdbc-lookup"), message);
    Assertions.assertTrue(message.contains("cachedNamespace"), message);
    Assertions.assertTrue(message.contains(LookupExtractorFactory.class.getName()), message);
    Assertions.assertTrue(message.contains(LookupUtils.class.getName()), message);
    Assertions.assertFalse(message.contains("at [Source:"), message);
    assertDoesNotContainSecrets(message);
  }

  @Test
  public void testInvalidFieldValueDoesNotLogSensitiveConfig()
  {
    final ObjectMapper mapper = newJsonMapperWithSourceInLocation();
    final Map<String, Object> badMapConfig = ImmutableMap.of(
        "version", "v1",
        "lookupExtractorFactory", ImmutableMap.of(
            "type", "map",
            "map", ImmutableMap.of("k1", SECRET_USER),
            "isOneToOne", SECRET_PASSWORD
        )
    );

    final Map<String, LookupExtractorFactoryContainer> result =
        LookupUtils.tryConvertObjectMapToLookupConfigMap(ImmutableMap.of("bad-map-lookup", badMapConfig), mapper);

    Assertions.assertTrue(result.isEmpty());

    final List<LogEvent> events = logger.getLogEvents();
    Assertions.assertEquals(1, events.size());
    Assertions.assertEquals(Level.WARN, events.get(0).getLevel());
    final String message = events.get(0).getMessage().getFormattedMessage();
    Assertions.assertTrue(message.contains("bad-map-lookup"), message);
    Assertions.assertTrue(message.contains("InvalidFormatException"), message);
    Assertions.assertTrue(message.contains(LookupUtils.class.getName()), message);
    assertDoesNotContainSecrets(message);
  }

  @Test
  public void testDebugLoggingRedactsRawSourceForBothFailurePaths()
  {
    final LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
    final Configuration configuration = loggerContext.getConfiguration();
    final String loggerName = LookupUtils.class.getName();
    final boolean hadExplicitLogger = configuration.getLoggers().containsKey(loggerName);
    final Level previousLevel = configuration.getLoggerConfig(loggerName).getLevel();

    if (hadExplicitLogger) {
      configuration.getLoggerConfig(loggerName).setLevel(Level.DEBUG);
    } else {
      configuration.addLogger(loggerName, new LoggerConfig(loggerName, Level.DEBUG, true));
    }
    loggerContext.updateLoggers();
    try {
      final ObjectMapper mapper = newJsonMapperWithSourceInLocation();

      // InvalidTypeIdException path
      final Map<String, LookupExtractorFactoryContainer> unknownTypeResult =
          LookupUtils.tryConvertObjectMapToLookupConfigMap(
              ImmutableMap.of("debug-jdbc-lookup", jdbcCachedNamespaceConfig()),
              mapper
          );
      Assertions.assertTrue(unknownTypeResult.isEmpty());
      assertWarnAndRedactedDebugEvents(InvalidTypeIdException.class);

      logger.clearLogEvents();

      // General IOException path (InvalidFormatException on boolean field while map value holds a secret)
      final Map<String, Object> badMapConfig = ImmutableMap.of(
          "version", "v1",
          "lookupExtractorFactory", ImmutableMap.of(
              "type", "map",
              "map", ImmutableMap.of("k1", SECRET_PASSWORD),
              "isOneToOne", "not-a-boolean"
          )
      );
      final Map<String, LookupExtractorFactoryContainer> invalidFormatResult =
          LookupUtils.tryConvertObjectMapToLookupConfigMap(
              ImmutableMap.of("debug-map-lookup", badMapConfig),
              mapper
          );
      Assertions.assertTrue(invalidFormatResult.isEmpty());
      assertWarnAndRedactedDebugEvents(InvalidFormatException.class);
    }
    finally {
      if (hadExplicitLogger) {
        configuration.getLoggerConfig(loggerName).setLevel(previousLevel);
      } else {
        configuration.removeLogger(loggerName);
      }
      loggerContext.updateLoggers();
    }
  }

  @Test
  public void testSmileMapperDoesNotLogSensitiveConfig()
  {
    final SmileFactory smileFactory = new SmileFactory();
    smileFactory.configure(SmileGenerator.Feature.ENCODE_BINARY_AS_7BIT, false);
    smileFactory.delegateToTextual(true);
    final ObjectMapper smileMapper = new DefaultObjectMapper(smileFactory, "druid/historical");
    smileMapper.registerModules(new LookupSerdeModule().getJacksonModules());

    final Map<String, Object> input = ImmutableMap.of(
        "bad-smile-lookup", jdbcCachedNamespaceConfig(),
        "good-smile-lookup", validMapLookupConfig()
    );

    final Map<String, LookupExtractorFactoryContainer> result =
        LookupUtils.tryConvertObjectMapToLookupConfigMap(input, smileMapper);

    Assertions.assertEquals(1, result.size());
    Assertions.assertTrue(result.containsKey("good-smile-lookup"));

    final List<LogEvent> events = logger.getLogEvents();
    Assertions.assertEquals(1, events.size());
    Assertions.assertEquals(Level.WARN, events.get(0).getLevel());
    final String message = events.get(0).getMessage().getFormattedMessage();
    Assertions.assertTrue(message.contains("bad-smile-lookup"), message);
    Assertions.assertTrue(message.contains("cachedNamespace"), message);
    Assertions.assertFalse(message.contains("at [Source:"), message);
    assertDoesNotContainSecrets(message);
  }

  private void assertWarnAndRedactedDebugEvents(final Class<? extends Throwable> expectedThrownClass)
  {
    final List<LogEvent> events = logger.getLogEvents();
    Assertions.assertEquals(2, events.size());
    Assertions.assertEquals(Level.WARN, events.get(0).getLevel());
    Assertions.assertEquals(Level.DEBUG, events.get(1).getLevel());
    Assertions.assertInstanceOf(expectedThrownClass, events.get(1).getThrown());

    for (final LogEvent event : events) {
      assertDoesNotContainSecrets(event.getMessage().getFormattedMessage());
      if (event.getThrown() != null) {
        assertDoesNotContainSecrets(event.getThrown().getMessage());
      }
    }
  }

  private static void assertDoesNotContainSecrets(final String text)
  {
    Assertions.assertFalse(text.contains(SECRET_URI), text);
    Assertions.assertFalse(text.contains(SECRET_USER), text);
    Assertions.assertFalse(text.contains(SECRET_PASSWORD), text);
  }

  private static ObjectMapper newJsonMapperWithSourceInLocation()
  {
    final JsonFactory factory = JsonFactory.builder()
                                           .enable(StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION)
                                           .build();
    final DefaultObjectMapper mapper = new DefaultObjectMapper(factory, "druid/historical");
    mapper.registerModules(new LookupSerdeModule().getJacksonModules());
    return mapper;
  }

  private static Map<String, Object> validMapLookupConfig()
  {
    return ImmutableMap.of(
        "version", "v1",
        "lookupExtractorFactory", ImmutableMap.of(
            "type", "map",
            "map", ImmutableMap.of("k1", "v1")
        )
    );
  }

  private static Map<String, Object> jdbcCachedNamespaceConfig()
  {
    return ImmutableMap.of(
        "version", "v1",
        "lookupExtractorFactory", ImmutableMap.of(
            "type", "cachedNamespace",
            "extractionNamespace", ImmutableMap.of(
                "type", "jdbc",
                "table", "my_table",
                "keyColumn", "k",
                "valueColumn", "v",
                "pollPeriod", "PT30S",
                "connectorConfig", ImmutableMap.of(
                    "connectURI", SECRET_URI,
                    "user", SECRET_USER,
                    "password", SECRET_PASSWORD
                )
            )
        )
    );
  }
}
