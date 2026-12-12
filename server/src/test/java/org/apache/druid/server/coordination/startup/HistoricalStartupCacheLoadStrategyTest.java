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


package org.apache.druid.server.coordination.startup;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.module.guice.ObjectMapperModule;
import com.google.common.base.Throwables;
import com.google.inject.Guice;
import com.google.inject.Injector;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.DruidGuiceExtensions;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.JsonConfigurator;
import org.apache.druid.guice.LazySingleton;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.TestSegmentUtils;
import org.apache.druid.segment.loading.SegmentLoaderConfig;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.utils.RuntimeInfo;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Properties;

class HistoricalStartupCacheLoadStrategyTest
{
  private static final DateTime NOW = DateTimes.of("2026-12-01T12:00:00Z");

  private final ObjectMapper jsonMapper = new DefaultObjectMapper().setInjectableValues(
      new InjectableValues.Std().addValue(RuntimeInfo.class, new RuntimeInfo())
  );

  @Test
  void testDefaultIsEager() throws Exception
  {
    Assertions.assertInstanceOf(
        HistoricalStartupCacheLoadStrategy.Eager.class,
        readConfig("{}").getStartupCacheLoadStrategy()
    );
  }

  /**
   * The eager and lazy strategies are stateless, so the fallback and configured types reuse one shared instance
   * instead of creating a new one on every {@link SegmentLoaderConfig#getStartupCacheLoadStrategy()} call.
   */
  @Test
  void testEagerAndLazyStrategiesAreShared() throws Exception
  {
    final SegmentLoaderConfig defaults = readConfig("{}");
    Assertions.assertSame(HistoricalStartupCacheLoadStrategy.Eager.INSTANCE, defaults.getStartupCacheLoadStrategy());
    Assertions.assertSame(defaults.getStartupCacheLoadStrategy(), defaults.getStartupCacheLoadStrategy());
    Assertions.assertSame(
        HistoricalStartupCacheLoadStrategy.Lazy.INSTANCE,
        readConfig("""
            {"lazyLoadOnStart": true}
            """).getStartupCacheLoadStrategy()
    );
    Assertions.assertSame(
        HistoricalStartupCacheLoadStrategy.Eager.INSTANCE,
        readConfig("""
            {"startupLoadStrategy": {"type": "eager"}}
            """).getStartupCacheLoadStrategy()
    );
    Assertions.assertSame(
        HistoricalStartupCacheLoadStrategy.Lazy.INSTANCE,
        readConfig("""
            {"startupLoadStrategy": {"type": "lazy"}}
            """).getStartupCacheLoadStrategy()
    );
  }

  @Test
  void testLazyLoadOnStartSelectsLazy() throws Exception
  {
    Assertions.assertInstanceOf(
        HistoricalStartupCacheLoadStrategy.Lazy.class,
        readConfig("""
            {"lazyLoadOnStart": true}
            """).getStartupCacheLoadStrategy()
    );
  }

  /**
   * lazyLoadOnStart is null unless configured, so SegmentLocalCacheManager can warn whenever it is set, even to false.
   */
  @Test
  void testConfiguredLazyLoadOnStart() throws Exception
  {
    final SegmentLoaderConfig unset = readConfig("{}");
    Assertions.assertNull(unset.isLazyLoadOnStart());

    final SegmentLoaderConfig disabled = readConfig("""
        {"lazyLoadOnStart": false}
        """);
    Assertions.assertEquals(Boolean.FALSE, disabled.isLazyLoadOnStart());
    Assertions.assertSame(HistoricalStartupCacheLoadStrategy.Eager.INSTANCE, disabled.getStartupCacheLoadStrategy());

    final SegmentLoaderConfig enabled = readConfig("""
        {"lazyLoadOnStart": true}
        """);
    Assertions.assertEquals(Boolean.TRUE, enabled.isLazyLoadOnStart());
    Assertions.assertEquals(Boolean.TRUE, enabled.toBuilder().build().isLazyLoadOnStart());
  }

  @Test
  void testExplicitStrategyOverridesLazyLoadOnStart() throws Exception
  {
    final SegmentLoaderConfig config = readConfig(
        """
        {"lazyLoadOnStart": true, "startupLoadStrategy": {"type": "eager"}}
        """
    );

    Assertions.assertInstanceOf(HistoricalStartupCacheLoadStrategy.Eager.class, config.getStartupCacheLoadStrategy());
  }

  @Test
  void testRecent() throws Exception
  {
    final DateTime before = DateTimes.nowUtc();
    final SegmentLoaderConfig config = readConfig(
        """
        {"startupLoadStrategy": {"type": "recent", "period": "P1D"}}
        """
    );
    final DateTime after = DateTimes.nowUtc();

    final HistoricalStartupCacheLoadStrategy.Recent strategy = Assertions.assertInstanceOf(
        HistoricalStartupCacheLoadStrategy.Recent.class,
        config.getStartupCacheLoadStrategy()
    );
    Assertions.assertEquals(new Period("P1D"), strategy.getPeriod());
    // The window starts one period before the config was deserialized, i.e. before startup, and never ends.
    final DateTime start = strategy.getEagerLoadingInterval().getStart();
    Assertions.assertFalse(start.isBefore(before.minusDays(1)));
    Assertions.assertFalse(start.isAfter(after.minusDays(1)));
    Assertions.assertEquals(DateTimes.MAX, strategy.getEagerLoadingInterval().getEnd());
  }

  /**
   * The period has no default because no single period suits every cluster.
   */
  @Test
  void testRecentRequiresPeriod()
  {
    final JsonMappingException e = Assertions.assertThrows(
        JsonMappingException.class,
        () -> readConfig("""
            {"startupLoadStrategy": {"type": "recent"}}
            """)
    );
    final Throwable rootCause = Throwables.getRootCause(e);
    Assertions.assertInstanceOf(DruidException.class, rootCause);
    Assertions.assertEquals(
        "druid.segmentCache.startupLoadStrategy.period must be configured for Historical startup "
        + "strategy[recent].",
        rootCause.getMessage()
    );
  }

  /**
   * A period that is not positive would move the start of the eager window to or past startup, making ordinary
   * segments lazy instead of eager.
   * Mixed-sign periods are rejected when they add up to no time at all.
   */
  @ParameterizedTest
  @CsvSource({"P-7D,P-7D", "P0D,PT0S", "P1DT-24H,P1DT-24H"})
  void testRecentRejectsNonPositivePeriod(final String period, final String normalizedPeriod)
  {
    final JsonMappingException e = Assertions.assertThrows(
        JsonMappingException.class,
        () -> readConfig(StringUtils.format(
            """
            {"startupLoadStrategy": {"type": "recent", "period": "%s"}}
            """,
            period
        ))
    );
    final Throwable rootCause = Throwables.getRootCause(e);
    Assertions.assertInstanceOf(DruidException.class, rootCause);
    Assertions.assertEquals(
        StringUtils.format(
            "druid.segmentCache.startupLoadStrategy.period[%s] must be positive for Historical startup "
            + "strategy[recent].",
            normalizedPeriod
        ),
        rootCause.getMessage()
    );
  }

  @Test
  void testUnknownStrategyFailsDeserialization()
  {
    final JsonMappingException e = Assertions.assertThrows(
        JsonMappingException.class,
        () -> readConfig("""
            {"startupLoadStrategy": {"type": "loadSomeLazily"}}
            """)
    );
    Assertions.assertTrue(e.getMessage().contains("loadSomeLazily"), e.getMessage());
  }

  @Test
  void testMissingTypeFailsDeserialization()
  {
    Assertions.assertThrows(
        JsonMappingException.class,
        () -> readConfig("""
            {"startupLoadStrategy": {"period": "P1D"}}
            """)
    );
  }

  @Test
  void testCopyPreservesStrategy() throws Exception
  {
    final SegmentLoaderConfig config = readConfig(
        """
        {"startupLoadStrategy": {"type": "recent", "period": "P3D"}}
        """
    );

    Assertions.assertSame(
        config.getStartupCacheLoadStrategy(),
        config.toBuilder().build().getStartupCacheLoadStrategy()
    );
  }

  /**
   * A per-task ephemeral cache never bootstraps from disk, so it drops both settings.
   * Dropping lazyLoadOnStart also keeps it from logging the deprecation warning for every task.
   */
  @Test
  void testEphemeralVirtualStorageDropsStrategy() throws Exception
  {
    final SegmentLoaderConfig config = readConfig(
        """
        {"lazyLoadOnStart": true, "startupLoadStrategy": {"type": "recent", "period": "P3D"}}
        """
    );

    final SegmentLoaderConfig ephemeral = config.toEphemeralVirtualStorage();
    Assertions.assertNull(ephemeral.isLazyLoadOnStart());
    Assertions.assertSame(HistoricalStartupCacheLoadStrategy.Eager.INSTANCE, ephemeral.getStartupCacheLoadStrategy());
  }

  /**
   * Runtime properties are bound through {@link JsonConfigurator}, which turns
   * {@code druid.segmentCache.startupLoadStrategy.type} and {@code .period} into a nested JSON object.
   */
  @Test
  void testBindFromRuntimeProperties()
  {
    final Properties props = new Properties();
    props.setProperty("druid.segmentCache.startupLoadStrategy.type", "recent");
    props.setProperty("druid.segmentCache.startupLoadStrategy.period", "P7D");

    final Injector injector = Guice.createInjector(
        binder -> {
          binder.install(new ObjectMapperModule().withObjectMapper(new DefaultObjectMapper()));
          binder.install(new DruidGuiceExtensions());
          binder.bind(Validator.class).toInstance(Validation.buildDefaultValidatorFactory().getValidator());
          binder.bind(JsonConfigurator.class).in(LazySingleton.class);
          binder.bind(Properties.class).toInstance(props);
          JsonConfigProvider.bind(binder, "druid.segmentCache", SegmentLoaderConfig.class);
        }
    );

    final HistoricalStartupCacheLoadStrategy.Recent strategy = Assertions.assertInstanceOf(
        HistoricalStartupCacheLoadStrategy.Recent.class,
        injector.getInstance(SegmentLoaderConfig.class).getStartupCacheLoadStrategy()
    );
    Assertions.assertEquals(new Period("P7D"), strategy.getPeriod());
  }

  @Test
  void testEagerAndLazyStrategies()
  {
    final DataSegment segment = TestSegmentUtils.makeSegment("foo", "v1", Intervals.of("2020/2021"));

    Assertions.assertFalse(HistoricalStartupCacheLoadStrategy.Eager.INSTANCE.shouldLoadLazily(segment));
    Assertions.assertTrue(HistoricalStartupCacheLoadStrategy.Lazy.INSTANCE.shouldLoadLazily(segment));
  }

  /**
   * The eager window is [now - period, +inf), so a segment is eager only if it ends after now - period.
   */
  @Test
  void testRecentShouldLoadLazily()
  {
    final HistoricalStartupCacheLoadStrategy.Recent strategy =
        new HistoricalStartupCacheLoadStrategy.Recent(new Period("P7D"), NOW);
    Assertions.assertEquals(
        new Interval(DateTimes.of("2026-11-24T12:00:00Z"), DateTimes.MAX),
        strategy.getEagerLoadingInterval()
    );

    // Entirely inside the window.
    Assertions.assertFalse(shouldLoadLazily(strategy, "2026-11-30/2026-12-01"));
    // Starts before the window but ends inside it.
    Assertions.assertFalse(shouldLoadLazily(strategy, "2026-11-01/2026-11-25"));
    // Covers the whole window.
    Assertions.assertFalse(shouldLoadLazily(strategy, "2026-01-01/2027-01-01"));
    // Contains now.
    Assertions.assertFalse(shouldLoadLazily(strategy, "2026-12-01/2026-12-02"));
    // Ends exactly where the window starts.
    Assertions.assertTrue(shouldLoadLazily(strategy, "2026-11-23T12:00:00Z/2026-11-24T12:00:00Z"));
    // Entirely before the window.
    Assertions.assertTrue(shouldLoadLazily(strategy, "2020/2021"));
    // Starts exactly at now.
    Assertions.assertFalse(shouldLoadLazily(strategy, "2026-12-01T12:00:00Z/2026-12-02"));
    // Entirely in the future.
    Assertions.assertFalse(shouldLoadLazily(strategy, "2027-01-01/2027-01-02"));
  }

  private static boolean shouldLoadLazily(
      final HistoricalStartupCacheLoadStrategy.Recent strategy,
      final String interval
  )
  {
    return strategy.shouldLoadLazily(TestSegmentUtils.makeSegment("foo", "v1", Intervals.of(interval)));
  }

  private SegmentLoaderConfig readConfig(final String json) throws Exception
  {
    return jsonMapper.readValue(json, SegmentLoaderConfig.class);
  }
}
