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

package org.apache.druid.guice;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Guice;
import com.google.inject.Injector;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.query.DruidProcessingConfigTest.MockRuntimeInfo;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.groupby.GroupByQueryConfig;
import org.apache.druid.query.lookup.LookupConfig;
import org.apache.druid.utils.RuntimeInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Properties;
import java.util.stream.Stream;

public class RuntimeInfoConfigTest
{
  @Test
  public void testInjectedDefaults()
  {
    final Injector injector = makeInjector(new Properties());
    Assertions.assertEquals(4, injector.getInstance(LookupConfig.class).getNumLookupLoadingThreads());
    final GroupByQueryConfig groupByConfig = injector.getInstance(GroupByQueryConfig.class);
    final DruidProcessingConfig processingConfig = injector.getInstance(DruidProcessingConfig.class);
    Assertions.assertEquals(30_000_000, groupByConfig.getActualMaxSelectorDictionarySize(processingConfig));
    Assertions.assertEquals(90_000_000, groupByConfig.getActualMaxMergingDictionarySize(processingConfig));
  }

  @Test
  public void testQueryOverridesRetainInjectedHeap()
  {
    final Injector injector = makeInjector(new Properties());
    final GroupByQueryConfig config = injector.getInstance(GroupByQueryConfig.class).withOverrides(
        GroupByQuery.builder()
                    .setDataSource("test")
                    .setInterval(Intervals.of("2000/P1D"))
                    .setGranularity(Granularities.ALL)
                    .build()
    );
    final DruidProcessingConfig processingConfig = injector.getInstance(DruidProcessingConfig.class);
    Assertions.assertEquals(30_000_000, config.getActualMaxSelectorDictionarySize(processingConfig));
    Assertions.assertEquals(90_000_000, config.getActualMaxMergingDictionarySize(processingConfig));
  }

  @Test
  public void testExplicitSettingsOverrideInjectedDefaults()
  {
    final Properties properties = new Properties();
    properties.setProperty("druid.lookup.numLookupLoadingThreads", "3");
    properties.setProperty("druid.query.groupBy.maxSelectorDictionarySize", "17");
    properties.setProperty("druid.query.groupBy.maxMergingDictionarySize", "19");
    final Injector injector = makeInjector(properties);
    Assertions.assertEquals(3, injector.getInstance(LookupConfig.class).getNumLookupLoadingThreads());
    final GroupByQueryConfig config = injector.getInstance(GroupByQueryConfig.class);
    final DruidProcessingConfig processingConfig = injector.getInstance(DruidProcessingConfig.class);
    Assertions.assertEquals(17, config.getActualMaxSelectorDictionarySize(processingConfig));
    Assertions.assertEquals(19, config.getActualMaxMergingDictionarySize(processingConfig));
  }

  @ParameterizedTest
  @MethodSource("mappersWithoutRuntimeInfo")
  public void testMissingRuntimeInfoUsesJvmDefaults(final ObjectMapper mapper) throws Exception
  {
    final LookupConfig lookupConfig = mapper.readValue("{}", LookupConfig.class);
    Assertions.assertEquals(
        Math.max(1, Runtime.getRuntime().availableProcessors() / 2),
        lookupConfig.getNumLookupLoadingThreads()
    );
    final GroupByQueryConfig groupByConfig = mapper.readValue("{}", GroupByQueryConfig.class);
    final DruidProcessingConfig processingConfig = new DruidProcessingConfig();
    Assertions.assertTrue(groupByConfig.getActualMaxSelectorDictionarySize(processingConfig) > 0);
    Assertions.assertTrue(groupByConfig.getActualMaxMergingDictionarySize(processingConfig) > 0);
  }

  public static Stream<ObjectMapper> mappersWithoutRuntimeInfo()
  {
    final Injector injector = new StartupInjectorBuilder().withProperties(new Properties()).forTests().build();
    Assertions.assertNull(injector.getInstance(RuntimeInfo.class));
    final ObjectMapper testInjectorMapper = injector.getInstance(ObjectMapper.class);
    testInjectorMapper.setInjectableValues(new GuiceInjectableValues(injector));
    DruidSecondaryModule.setupAnnotationIntrospector(testInjectorMapper, new GuiceAnnotationIntrospector());
    return Stream.of(
        new DefaultObjectMapper(),
        new DefaultObjectMapper().setInjectableValues(new InjectableValues.Std().addValue("unrelated", "value")),
        testInjectorMapper
    );
  }

  private static Injector makeInjector(final Properties properties)
  {
    final Injector startupInjector = new StartupInjectorBuilder().withProperties(properties).build();
    return Guice.createInjector(
        startupInjector.getInstance(DruidSecondaryModule.class),
        binder -> {
          binder.bind(RuntimeInfo.class).toInstance(new MockRuntimeInfo(8, 8_000_000_000L, 600_000_000));
          JsonConfigProvider.bind(binder, "druid.lookup", LookupConfig.class);
          JsonConfigProvider.bind(binder, "druid.query.groupBy", GroupByQueryConfig.class);
          JsonConfigProvider.bind(binder, "druid.processing", DruidProcessingConfig.class);
        }
    );
  }
}
