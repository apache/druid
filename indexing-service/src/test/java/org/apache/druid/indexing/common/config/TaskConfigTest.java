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

package org.apache.druid.indexing.common.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.realtime.appenderator.SwappedIndexReleaseConfig;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TaskConfigTest
{
  private final ObjectMapper jsonMapper = new DefaultObjectMapper();

  @Test
  void testVirtualStoragePartialDownloadsEnabledDefaultsToTrue() throws Exception
  {
    final TaskConfig config = jsonMapper.readValue("{}", TaskConfig.class);
    Assertions.assertTrue(config.isVirtualStoragePartialDownloadsEnabled());
  }

  @Test
  void testVirtualStoragePartialDownloadsEnabledFromJson() throws Exception
  {
    final TaskConfig config =
        jsonMapper.readValue("{\"virtualStoragePartialDownloadsEnabled\": false}", TaskConfig.class);
    Assertions.assertFalse(config.isVirtualStoragePartialDownloadsEnabled());
  }

  @Test
  void testSwappedIndexReleaseDefaults() throws Exception
  {
    final TaskConfig config = jsonMapper.readValue("{}", TaskConfig.class);
    Assertions.assertEquals(SwappedIndexReleaseConfig.DEFAULT, config.getSwappedIndexRelease());
    Assertions.assertTrue(config.getSwappedIndexRelease().isEnabled());
    Assertions.assertEquals(Period.minutes(5), config.getSwappedIndexRelease().getTimeout());
    Assertions.assertEquals(
        SwappedIndexReleaseConfig.TimeoutAction.ALERT,
        config.getSwappedIndexRelease().getOnTimeout()
    );
  }

  @Test
  void testSwappedIndexReleaseFromJson() throws Exception
  {
    final TaskConfig config = jsonMapper.readValue(
        "{\"swappedIndexRelease\": {\"enabled\": false, \"timeout\": \"PT1M\", \"onTimeout\": \"FAIL\","
        + " \"pollPeriod\": \"PT0.5S\"}}",
        TaskConfig.class
    );
    Assertions.assertEquals(
        new SwappedIndexReleaseConfig(
            false,
            Period.minutes(1),
            SwappedIndexReleaseConfig.TimeoutAction.FAIL,
            Period.millis(500)
        ),
        config.getSwappedIndexRelease()
    );
  }
}
