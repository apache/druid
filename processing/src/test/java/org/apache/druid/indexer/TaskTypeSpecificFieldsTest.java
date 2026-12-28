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

package org.apache.druid.indexer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;

public class TaskTypeSpecificFieldsTest
{
  private final ObjectMapper jsonMapper = new DefaultObjectMapper();

  @Test
  public void testSerdeAllFieldsSet() throws IOException
  {
    final TaskTypeSpecificFields fields = new TaskTypeSpecificFields(7, "sup-1", 12, 75);
    final String json = jsonMapper.writeValueAsString(fields);
    Assertions.assertEquals(fields, jsonMapper.readValue(json, TaskTypeSpecificFields.class));
  }

  @Test
  public void testSerdeSomeFieldsNull() throws IOException
  {
    final TaskTypeSpecificFields fields = new TaskTypeSpecificFields(null, "sup-1", null, 75);
    final String json = jsonMapper.writeValueAsString(fields);
    Assertions.assertFalse(json.contains("taskGroupId"), json);
    Assertions.assertFalse(json.contains("partitionCount"), json);
    Assertions.assertEquals(fields, jsonMapper.readValue(json, TaskTypeSpecificFields.class));
  }

  @Test
  public void testIsEmpty()
  {
    Assertions.assertTrue(new TaskTypeSpecificFields(null, null, null, null).isEmpty());
    Assertions.assertFalse(new TaskTypeSpecificFields(1, null, null, null).isEmpty());
    Assertions.assertFalse(new TaskTypeSpecificFields(null, "x", null, null).isEmpty());
    Assertions.assertFalse(new TaskTypeSpecificFields(null, null, 1, null).isEmpty());
    Assertions.assertFalse(new TaskTypeSpecificFields(null, null, null, 1).isEmpty());
  }

  @Test
  public void testDeserializeIgnoresUnknownProperty() throws IOException
  {
    final String json = "{\"taskGroupId\":3,\"supervisorId\":\"sup\",\"partitionCount\":2,"
                        + "\"serverPriority\":9,\"unknownField\":\"ignored\"}";
    final TaskTypeSpecificFields fields = jsonMapper.readValue(json, TaskTypeSpecificFields.class);
    Assertions.assertEquals(3, (int) fields.getTaskGroupId());
    Assertions.assertEquals("sup", fields.getSupervisorId());
    Assertions.assertEquals(2, (int) fields.getPartitionCount());
    Assertions.assertEquals(9, (int) fields.getServerPriority());
  }

  @Test
  public void testDeserializeEmptyJsonAllNull() throws IOException
  {
    final TaskTypeSpecificFields fields = jsonMapper.readValue("{}", TaskTypeSpecificFields.class);
    Assertions.assertTrue(fields.isEmpty());
    Assertions.assertNull(fields.getTaskGroupId());
    Assertions.assertNull(fields.getSupervisorId());
    Assertions.assertNull(fields.getPartitionCount());
    Assertions.assertNull(fields.getServerPriority());
  }

  @Test
  public void testEqualsAndHashCode()
  {
    final TaskTypeSpecificFields a = new TaskTypeSpecificFields(1, "s", 2, 3);
    final TaskTypeSpecificFields b = new TaskTypeSpecificFields(1, "s", 2, 3);
    final TaskTypeSpecificFields c = new TaskTypeSpecificFields(1, "s", 2, 4);
    Assertions.assertEquals(a, b);
    Assertions.assertEquals(a.hashCode(), b.hashCode());
    Assertions.assertNotEquals(a, c);
  }
}
