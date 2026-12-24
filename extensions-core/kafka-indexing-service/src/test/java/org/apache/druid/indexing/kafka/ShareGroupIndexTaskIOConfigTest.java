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

package org.apache.druid.indexing.kafka;

import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexing.kafka.supervisor.KafkaSupervisorIOConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

public class ShareGroupIndexTaskIOConfigTest
{
  @Test
  public void testDefaultPollTimeout()
  {
    final ShareGroupIndexTaskIOConfig config = createConfig(Map.of("bootstrap.servers", "localhost:9092"));
    Assertions.assertEquals(KafkaSupervisorIOConfig.DEFAULT_POLL_TIMEOUT_MILLIS, config.getPollTimeout());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "auto.offset.reset",
      "enable.auto.commit",
      "group.instance.id",
      "isolation.level",
      "partition.assignment.strategy",
      "interceptor.classes",
      "session.timeout.ms",
      "heartbeat.interval.ms",
      "group.protocol",
      "group.remote.assignor"
  })
  public void testRejectsPropertyUnsupportedByShareGroups(String key)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> createConfig(Map.of("bootstrap.servers", "localhost:9092", key, "value"))
    );
    Assertions.assertTrue(e.getMessage().contains("consumerProperties[" + key + "]"), e.getMessage());
  }

  @Test
  public void testRejectionNamesShareGroupConfigs()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> createConfig(Map.of(
            "bootstrap.servers", "localhost:9092",
            "auto.offset.reset", "earliest",
            "isolation.level", "read_committed",
            "enable.auto.commit", "false"
        ))
    );
    Assertions.assertEquals(
        "Kafka share groups do not support consumerProperties[auto.offset.reset, enable.auto.commit, isolation.level]."
        + " Remove them. Set the Kafka share group configs[share.auto.offset.reset, share.isolation.level] instead.",
        e.getMessage()
    );
  }

  @ParameterizedTest
  @CsvSource({
      "group.id, other-group",
      "share.acknowledgement.mode, implicit",
      "share.acquire.mode, batch_optimized"
  })
  public void testRejectsConflictingDruidManagedProperty(String key, String value)
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> createConfig(Map.of("bootstrap.servers", "localhost:9092", key, value))
    );
    Assertions.assertTrue(e.getMessage().startsWith("consumerProperties[" + key + "] must be ["), e.getMessage());
  }

  @Test
  public void testAcceptsDruidManagedPropertiesWithRequiredValues()
  {
    final ShareGroupIndexTaskIOConfig config = createConfig(Map.of(
        "bootstrap.servers", "localhost:9092",
        ConsumerConfig.GROUP_ID_CONFIG, "group",
        ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit",
        ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, "record_limit"
    ));
    Assertions.assertEquals("group", config.getConsumerProperties().get(ConsumerConfig.GROUP_ID_CONFIG));
  }

  private static ShareGroupIndexTaskIOConfig createConfig(Map<String, Object> consumerProperties)
  {
    return new ShareGroupIndexTaskIOConfig(
        "topic",
        "group",
        consumerProperties,
        new JsonInputFormat(null, null, null, null, null),
        null
    );
  }
}
