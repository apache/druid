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
import org.apache.druid.java.util.common.DateTimes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;

public class TaskStatusPlusTest
{
  private final ObjectMapper jsonMapper = new DefaultObjectMapper();

  @Test
  public void testSerde() throws IOException
  {
    final TaskStatusPlus status = new TaskStatusPlus(
        "testId",
        "testGroupId",
        "testType",
        DateTimes.nowUtc(),
        DateTimes.nowUtc(),
        TaskState.RUNNING,
        RunnerTaskState.RUNNING,
        1000L,
        TaskLocation.create("testHost", 1010, -1),
        "ds_test",
        null
    );
    final String json = jsonMapper.writeValueAsString(status);
    Assertions.assertEquals(status, jsonMapper.readValue(json, TaskStatusPlus.class));
  }

  @Test
  public void testJsonAttributes() throws IOException
  {
    final String json = "{\n"
                        + "\"id\": \"testId\",\n"
                        + "\"groupId\": \"testGroupId\",\n"
                        + "\"type\": \"testType\",\n"
                        + "\"createdTime\": \"2018-09-17T06:35:17.392Z\",\n"
                        + "\"queueInsertionTime\": \"2018-09-17T06:35:17.392Z\",\n"
                        + "\"statusCode\": \"RUNNING\",\n"
                        + "\"status\": \"RUNNING\",\n"
                        + "\"runnerStatusCode\": \"RUNNING\",\n"
                        + "\"duration\": 1000,\n"
                        + "\"location\": {\n"
                        + "\"host\": \"testHost\",\n"
                        + "\"port\": 1010,\n"
                        + "\"tlsPort\": -1\n"
                        + "},\n"
                        + "\"dataSource\": \"ds_test\",\n"
                        + "\"errorMsg\": null\n"
                        + "}";
    TaskStatusPlus taskStatusPlus = jsonMapper.readValue(json, TaskStatusPlus.class);
    Assertions.assertNotNull(taskStatusPlus);
    Assertions.assertNotNull(taskStatusPlus.getStatusCode());
    Assertions.assertTrue(taskStatusPlus.getStatusCode().isRunnable());
    Assertions.assertNotNull(taskStatusPlus.getRunnerStatusCode());

    String serialized = jsonMapper.writeValueAsString(taskStatusPlus);

    Assertions.assertTrue(serialized.contains("\"status\":"));
    Assertions.assertTrue(serialized.contains("\"statusCode\":"));
    Assertions.assertTrue(serialized.contains("\"runnerStatusCode\":"));
  }

  @Test
  public void testSerdeWithTaskTypeSpecificFields() throws IOException
  {
    final TaskStatusPlus status = new TaskStatusPlus(
        "testId",
        "testGroupId",
        "testType",
        DateTimes.nowUtc(),
        DateTimes.nowUtc(),
        TaskState.RUNNING,
        TaskState.RUNNING,
        RunnerTaskState.RUNNING,
        1000L,
        TaskLocation.create("testHost", 1010, -1),
        "ds_test",
        null,
        3,
        "sup-1",
        5,
        75
    );
    final String json = jsonMapper.writeValueAsString(status);
    Assertions.assertEquals(status, jsonMapper.readValue(json, TaskStatusPlus.class));
  }

  @Test
  public void testFromTaskIdentifierInfoWithFields()
  {
    final TaskTypeSpecificFields fields = new TaskTypeSpecificFields(2, "sup-x", 4, 90);
    final TaskIdentifier identifier = new TaskIdentifier("id-1", "group-1", "index_kafka");
    final TaskStatus taskStatus = TaskStatus.success("id-1");
    final TaskIdStatus idStatus = new TaskIdStatus(
        identifier,
        taskStatus,
        "wiki",
        DateTimes.of("2026-12-24T00:00:00.000Z"),
        fields
    );

    final TaskStatusPlus plus = TaskStatusPlus.fromTaskIdentifierInfo(idStatus);
    Assertions.assertEquals(2, (int) plus.getTaskGroupId());
    Assertions.assertEquals("sup-x", plus.getSupervisorId());
    Assertions.assertEquals(4, (int) plus.getPartitionCount());
    Assertions.assertEquals(90, (int) plus.getServerPriority());
  }

  @Test
  public void testFromTaskIdentifierInfoNullFields()
  {
    final TaskIdentifier identifier = new TaskIdentifier("id-2", "group-2", "index");
    final TaskStatus taskStatus = TaskStatus.success("id-2");
    final TaskIdStatus idStatus = new TaskIdStatus(
        identifier,
        taskStatus,
        "wiki",
        DateTimes.of("2026-12-24T00:00:00.000Z")
    );

    final TaskStatusPlus plus = TaskStatusPlus.fromTaskIdentifierInfo(idStatus);
    Assertions.assertNull(plus.getTaskGroupId());
    Assertions.assertNull(plus.getSupervisorId());
    Assertions.assertNull(plus.getPartitionCount());
    Assertions.assertNull(plus.getServerPriority());
  }
}
