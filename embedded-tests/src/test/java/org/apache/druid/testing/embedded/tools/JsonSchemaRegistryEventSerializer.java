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

package org.apache.druid.testing.embedded.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.RetryUtils;
import org.apache.druid.testing.embedded.indexing.SchemaRegistryResource;

import java.util.List;
import java.util.Map;

/**
 * Serializes events with Confluent's {@link KafkaJsonSchemaSerializer}, which writes JSON in the Schema Registry wire
 * format: a magic byte, a 4-byte schema ID and then the JSON payload. Each event is validated against
 * {@link #SCHEMA} as it is serialized.
 */
public class JsonSchemaRegistryEventSerializer implements EventSerializer
{
  private static final int MAX_INITIALIZE_RETRIES = 10;
  public static final String TYPE = "json-schema-registry";

  static final JsonSchema SCHEMA = new JsonSchema(
      "{"
      + "\"$schema\":\"http://json-schema.org/draft-07/schema#\","
      + "\"title\":\"wikipedia\","
      + "\"type\":\"object\","
      + "\"properties\":{"
      + "\"timestamp\":{\"type\":\"string\"},"
      + "\"page\":{\"type\":\"string\"},"
      + "\"language\":{\"type\":\"string\"},"
      + "\"user\":{\"type\":\"string\"},"
      + "\"unpatrolled\":{\"type\":\"string\"},"
      + "\"newPage\":{\"type\":\"string\"},"
      + "\"robot\":{\"type\":\"string\"},"
      + "\"anonymous\":{\"type\":\"string\"},"
      + "\"namespace\":{\"type\":\"string\"},"
      + "\"continent\":{\"type\":\"string\"},"
      + "\"country\":{\"type\":\"string\"},"
      + "\"region\":{\"type\":\"string\"},"
      + "\"city\":{\"type\":\"string\"},"
      + "\"added\":{\"type\":\"integer\"},"
      + "\"deleted\":{\"type\":\"integer\"},"
      + "\"delta\":{\"type\":\"integer\"}"
      + "},"
      + "\"required\":[\"timestamp\",\"page\"],"
      + "\"additionalProperties\":false"
      + "}"
  );

  private final ObjectMapper jsonMapper;
  private final CachedSchemaRegistryClient client;
  private final KafkaJsonSchemaSerializer<ObjectNode> serializer;
  private String topic;

  public JsonSchemaRegistryEventSerializer(final ObjectMapper jsonMapper, final String schemaRegistryHost)
  {
    this.jsonMapper = jsonMapper;
    this.client = SchemaRegistryResource.createSchemaRegistryClient(schemaRegistryHost);
    this.serializer = new KafkaJsonSchemaSerializer<>(
        client,
        Map.of(
            "schema.registry.url", "http://" + schemaRegistryHost,
            "auto.register.schemas", true,
            "json.fail.invalid.schema", true
        )
    );
  }

  /**
   * Registers {@link #SCHEMA} under the subject that the serializer uses for record values of the topic, retrying
   * until the schema registry is ready.
   */
  @Override
  public void initialize(final String topic)
  {
    this.topic = topic;
    try {
      RetryUtils.retry(
          () -> client.register(topic + "-value", SCHEMA),
          (e) -> true,
          MAX_INITIALIZE_RETRIES
      );
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public byte[] serialize(final List<Pair<String, Object>> event)
  {
    final ObjectNode payload = jsonMapper.createObjectNode();
    event.forEach(pair -> payload.set(pair.lhs, jsonMapper.valueToTree(pair.rhs)));
    return serializer.serialize(topic, JsonSchemaUtils.envelope(SCHEMA, payload));
  }

  @Override
  public void close()
  {
    serializer.close();
  }
}
