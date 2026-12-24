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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Maps;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;

import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

final class ShareGroupConsumerProperties
{
  static final String ACKNOWLEDGEMENT_MODE = "explicit";
  static final String ACQUIRE_MODE = "record_limit";

  // Kafka's share consumer rejects these consumer configs.
  private static final Set<String> UNSUPPORTED_CONFIGS = Set.of(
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
  );

  private static final Map<String, String> SHARE_GROUP_CONFIGS = Map.of(
      "auto.offset.reset", "share.auto.offset.reset",
      "isolation.level", "share.isolation.level",
      "session.timeout.ms", "share.session.timeout.ms",
      "heartbeat.interval.ms", "share.heartbeat.interval.ms"
  );

  private ShareGroupConsumerProperties()
  {
  }

  static Properties resolve(ShareGroupIndexTaskIOConfig ioConfig, ObjectMapper mapper)
  {
    final Properties properties = new Properties();
    KafkaRecordSupplier.addConsumerPropertiesFromConfig(properties, mapper, ioConfig.getConsumerProperties());
    // Dynamic config providers resolve only on the task, so check the resolved properties again.
    validate(Maps.fromProperties(properties), ioConfig.getGroupId());
    properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, ioConfig.getGroupId());
    properties.setProperty(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, ACKNOWLEDGEMENT_MODE);
    properties.setProperty(ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, ACQUIRE_MODE);
    return properties;
  }

  static void validate(Map<String, ?> consumerProperties, String groupId)
  {
    final Set<String> unsupported = new TreeSet<>(consumerProperties.keySet());
    unsupported.retainAll(UNSUPPORTED_CONFIGS);
    if (!unsupported.isEmpty()) {
      final Set<String> groupConfigs = unsupported.stream()
                                                  .map(SHARE_GROUP_CONFIGS::get)
                                                  .filter(Objects::nonNull)
                                                  .collect(Collectors.toCollection(TreeSet::new));
      throw InvalidInput.exception(
          "Kafka share groups do not support consumerProperties%s. Remove them.%s",
          unsupported,
          groupConfigs.isEmpty()
          ? ""
          : StringUtils.format(" Set the Kafka share group configs%s instead.", groupConfigs)
      );
    }
    requireValue(consumerProperties, ConsumerConfig.GROUP_ID_CONFIG, groupId);
    requireValue(consumerProperties, ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, ACKNOWLEDGEMENT_MODE);
    requireValue(consumerProperties, ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, ACQUIRE_MODE);
  }

  private static void requireValue(Map<String, ?> consumerProperties, String key, String required)
  {
    final Object value = consumerProperties.get(key);
    if (value != null && !required.equals(String.valueOf(value))) {
      throw InvalidInput.exception(
          "consumerProperties[%s] must be [%s] for Kafka share group tasks, but was [%s].",
          key,
          required,
          value
      );
    }
  }
}
