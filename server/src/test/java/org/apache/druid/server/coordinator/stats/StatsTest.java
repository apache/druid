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

package org.apache.druid.server.coordinator.stats;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.jackson.JacksonUtils;
import org.apache.druid.java.util.emitter.core.LoggingEmitter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

public class StatsTest
{
  /**
   * Checks every copy of the list on the classpath, since the test jar of {@code druid-processing} has its own.
   */
  @Test
  public void testLoggingEmitterAllowsAllEmittedStats() throws IOException, IllegalAccessException
  {
    final List<String> emittedMetrics = new ArrayList<>();
    for (Class<?> statGroup : Stats.class.getDeclaredClasses()) {
      for (Field field : statGroup.getFields()) {
        if (field.get(null) instanceof CoordinatorStat stat && stat.shouldEmit()) {
          emittedMetrics.add(stat.getMetricName());
        }
      }
    }
    Assertions.assertFalse(emittedMetrics.isEmpty());

    final List<URL> allowLists = Collections.list(
        LoggingEmitter.class.getClassLoader().getResources("loggingEmitterAllowedMetrics.json")
    );
    Assertions.assertFalse(allowLists.isEmpty());

    for (URL allowList : allowLists) {
      final Set<String> allowedMetrics =
          new ObjectMapper().readValue(allowList, JacksonUtils.TYPE_REFERENCE_MAP_STRING_OBJECT).keySet();
      final List<String> missingMetrics =
          emittedMetrics.stream().filter(metric -> !allowedMetrics.contains(metric)).toList();
      Assertions.assertEquals(List.of(), missingMetrics, allowList.toString());
    }
  }
}
