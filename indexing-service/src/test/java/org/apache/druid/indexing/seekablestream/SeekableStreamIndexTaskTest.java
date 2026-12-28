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

package org.apache.druid.indexing.seekablestream;

import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexer.TaskTypeSpecificFields;
import org.apache.druid.indexer.granularity.UniformGranularitySpec;
import org.apache.druid.indexing.common.task.Tasks;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateTest;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.segment.indexing.DataSchema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Covers behaviour of {@link SeekableStreamIndexTask} that is independent of the task runner.
 */
public class SeekableStreamIndexTaskTest
{
  /**
   * The curated {@link TaskTypeSpecificFields} summary must report the configured Peon
   * server-selection priority ({@link SeekableStreamIndexTask#getServerPriority()}), not the
   * task lock/scheduling priority ({@link org.apache.druid.indexing.common.task.Task#getPriority()}),
   * so operators see the value they set on the ioConfig in {@code sys.tasks} and the console.
   */
  @Test
  public void testGetTaskTypeSpecificFieldsReportsServerPriorityNotLockPriority()
  {
    final int expectedServerPriority = 10;
    final TestSeekableStreamIndexTask task = new TestSeekableStreamIndexTask(
        "id",
        "supervisor",
        null,
        DataSchema.builder()
                  .withDataSource("stream")
                  .withTimestamp(TimestampSpec.DEFAULT)
                  .withDimensions(DimensionsSpec.builder().build())
                  .withGranularity(new UniformGranularitySpec(Granularities.HOUR, Granularities.NONE, null))
                  .build(),
        SeekableStreamSupervisorStateTest.createSupervisorTuningConfig().convertToTaskTuningConfig(),
        new TestSeekableStreamIndexTaskIOConfig(),
        null,
        null,
        null,
        null,
        expectedServerPriority
    );

    // Sanity-check that the lock-priority default differs from the configured serverPriority, so
    // the assertion below actually distinguishes between the two.
    Assertions.assertEquals(Tasks.DEFAULT_REALTIME_TASK_PRIORITY, task.getPriority());
    Assertions.assertNotEquals(expectedServerPriority, task.getPriority());

    final TaskTypeSpecificFields fields = task.getTaskTypeSpecificFields();
    Assertions.assertNotNull(fields);
    Assertions.assertEquals(Integer.valueOf(expectedServerPriority), fields.getServerPriority());
    Assertions.assertEquals("supervisor", fields.getSupervisorId());
  }

  /**
   * When {@code serverPriority} is not configured, the summary leaves the field null rather than
   * silently falling back to the lock priority.
   */
  @Test
  public void testGetTaskTypeSpecificFieldsLeavesServerPriorityNullWhenUnset()
  {
    final TestSeekableStreamIndexTask task = new TestSeekableStreamIndexTask(
        "id",
        "supervisor",
        null,
        DataSchema.builder()
                  .withDataSource("stream")
                  .withTimestamp(TimestampSpec.DEFAULT)
                  .withDimensions(DimensionsSpec.builder().build())
                  .withGranularity(new UniformGranularitySpec(Granularities.HOUR, Granularities.NONE, null))
                  .build(),
        SeekableStreamSupervisorStateTest.createSupervisorTuningConfig().convertToTaskTuningConfig(),
        new TestSeekableStreamIndexTaskIOConfig(),
        null,
        null
    );

    final TaskTypeSpecificFields fields = task.getTaskTypeSpecificFields();
    Assertions.assertNotNull(fields);
    Assertions.assertNull(fields.getServerPriority());
    Assertions.assertEquals("supervisor", fields.getSupervisorId());
  }
}
