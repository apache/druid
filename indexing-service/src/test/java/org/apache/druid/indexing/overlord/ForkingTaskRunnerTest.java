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

package org.apache.druid.indexing.overlord;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.TimestampSpec;
import org.apache.druid.indexer.TaskLocation;
import org.apache.druid.indexer.TaskState;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexer.granularity.ArbitraryGranularitySpec;
import org.apache.druid.indexing.common.TaskStorageDirTracker;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.indexing.common.config.TaskConfigBuilder;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.overlord.config.ForkingTaskRunnerConfig;
import org.apache.druid.indexing.seekablestream.TestSeekableStreamIndexTask;
import org.apache.druid.indexing.seekablestream.TestSeekableStreamIndexTaskIOConfig;
import org.apache.druid.indexing.seekablestream.supervisor.SeekableStreamSupervisorStateTest;
import org.apache.druid.indexing.worker.config.WorkerConfig;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.granularity.AllGranularity;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.query.DruidProcessingConfigTest.MockRuntimeInfo;
import org.apache.druid.segment.indexing.DataSchema;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.security.SensitiveProperties;
import org.apache.druid.tasklogs.NoopTaskLogs;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.utils.RuntimeInfo;
import org.assertj.core.util.Lists;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nonnull;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ForkingTaskRunnerTest
{

  private static final ObjectMapper OBJECT_MAPPER = new DefaultObjectMapper();
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void testGetJavaCommandPrefersRunJavaScriptWhenPresent() throws IOException
  {
    final File workingDir = temporaryFolder.newFolder();
    final File binDir = new File(workingDir, "bin");
    FileUtils.mkdirp(binDir);
    Assertions.assertTrue(new File(binDir, "run-java").createNewFile());

    // No configured command (null) and the run-java script is present -> use it.
    Assertions.assertEquals(
        "bin/run-java",
        ForkingTaskRunner.getJavaCommand(null, workingDir)
    );
  }

  @Test
  public void testGetJavaCommandFallsBackToJavaWhenScriptAbsent() throws IOException
  {
    final File workingDir = temporaryFolder.newFolder();
    Assertions.assertEquals(
        "java",
        ForkingTaskRunner.getJavaCommand(null, workingDir)
    );
  }

  @Test
  public void testConfigHasNoDefaultJavaCommand()
  {
    Assertions.assertNull(new ForkingTaskRunnerConfig().getJavaCommand());
  }

  @Test
  public void testGetJavaCommandRespectsExplicitOverride() throws IOException
  {
    final File workingDir = temporaryFolder.newFolder();
    final File binDir = new File(workingDir, "bin");
    FileUtils.mkdirp(binDir);
    Assertions.assertTrue(new File(binDir, "run-java").createNewFile());

    // An explicit, non-default javaCommand must be used verbatim even when the run-java script is present.
    Assertions.assertEquals(
        "/opt/jdk/bin/java",
        ForkingTaskRunner.getJavaCommand("/opt/jdk/bin/java", workingDir)
    );
  }

  // This tests the test to make sure the test fails when it should.
  @Test
  public void testPatternMatcherFailureForJavaOptions()
  {
    Assertions.assertThrows(
        AssertionError.class,
        () -> checkValues(new String[]{"not quoted has space"})
    );
  }

  @Test
  public void testPatternMatcherFailureForSpaceOnlyJavaOptions()
  {
    Assertions.assertThrows(AssertionError.class, () -> checkValues(new String[]{" "}));
  }

  @Test
  public void testPatternMatcherLeavesUnbalancedQuoteJavaOptions()
  {
    assertEquals("\"", Iterators.get(new QuotableWhiteSpaceSplitter("\"").iterator(), 0));
  }

  @Test
  public void testPatternMatcherPreservesNonBreakingSpacesJavaOptions()
  {
    // SUPER AWESOME VOODOO MAGIC. These are not normal spaces, they are non-breaking spaces.
    checkValues(new String[]{"keep me around"});
  }


  @Test
  public void testPatternMatcherForSimpleJavaOptions()
  {
    checkValues(
        new String[]{
            "test",
            "-mmm\"some quote with\"suffix",
            "test2",
            "\"completely quoted\"",
            "more",
            "☃",
            "-XX:SomeCoolOption=false",
            "-XX:SomeOption=\"with spaces\"",
            "someValues",
            "some\"strange looking\"option",
            "andOtherOptions",
            "\"\"",
            "AndMaybeEmptyQuotes",
            "keep me around"
        }
    );
    checkValues(new String[]{"\"completely quoted\""});
    checkValues(new String[]{"\"\""});
    checkValues(new String[]{"-foo=\"\""});
    checkValues(new String[]{"-foo=\"\"suffix"});
    checkValues(new String[]{"-foo=\"\t\"suffix"});
    checkValues(new String[]{"-foo=\"\t\r\n\f     \"suffix"});
    checkValues(new String[]{"-foo=\"\t\r\n\f     \""});
    checkValues(new String[]{"\"\t\r\n\f     \"suffix"});
    checkValues(new String[]{"-foo=\"\"suffix", "more"});
  }

  @Test
  public void testEmpty()
  {
    Assertions.assertTrue(ImmutableList.copyOf(new QuotableWhiteSpaceSplitter("")).isEmpty());
  }

  @Test
  public void testFarApart()
  {
    assertEquals(
        ImmutableList.of("start", "stop"), ImmutableList.copyOf(
            new QuotableWhiteSpaceSplitter(
                "start\t\t\t\t \n\f\r\n \f\f \n\r\f\n\r\t stop"
            )
        )
    );
  }

  @Test
  public void testOmitEmpty()
  {
    Assertions.assertTrue(
        ImmutableList.copyOf(
            new QuotableWhiteSpaceSplitter(" \t     \t\t\t\t \n\n \f\f \n\f\r\t")
        ).isEmpty()
    );
  }

  private static void checkValues(String[] strings)
  {
    assertEquals(
        ImmutableList.copyOf(strings),
        ImmutableList.copyOf(new QuotableWhiteSpaceSplitter(Joiner.on(" ").join(strings)))
    );
  }

  @Test
  public void testMaskedIterator()
  {
    Pair<List<String>, String> originalAndExpectedCommand = new Pair<>(
        Lists.list(
            "java -cp",
            "/path/to/somewhere:some-jars.jar",
            "/some===file",
            "/asecretFileNa=me",
            // this should not be masked but there is not way to know this not a property and probably this is an unrealistic scenario anyways
            "-Dsome.property=random",
            "-Dsome.otherproperty = random=random",
            "-Dsome.somesecret = secretvalue",
            "-Dsome.somesecret=secretvalue",
            "-Dsome.somepassword = secret=value",
            "-Dsome.some=notasecret",
            "-Dsome.otherSecret= =asfdhkj352872598====fasdlkjfa=",
            // matched by hiddenProperties words and case-insensitively, which maskProperties did not do
            "-Ddruid.s3.accessKey=accesskeyvalue",
            "-Ddruid.zk.service.pwd=pwdvalue",
            "-Dsome.PASSWORD=passwordvalue"
        ),
        "java -cp /path/to/somewhere:some-jars.jar /some===file /asecretFileNa=<masked> -Dsome.property=random -Dsome.otherproperty = random=random "
        + "-Dsome.somesecret =<masked> -Dsome.somesecret=<masked> -Dsome.somepassword =<masked> -Dsome.some=notasecret -Dsome.otherSecret=<masked> "
        + "-Ddruid.s3.accessKey=<masked> -Ddruid.zk.service.pwd=<masked> -Dsome.PASSWORD=<masked>"
    );
    assertEquals(
        originalAndExpectedCommand.rhs,
        ForkingTaskRunner.getMaskedCommand(new SensitiveProperties(null, null), originalAndExpectedCommand.lhs)
    );
  }

  @Test
  public void testGetTaskLocation() throws Exception
  {
    // Regression test for https://github.com/apache/druid/issues: SeekableStreamSupervisor uses
    // TaskRunner#getTaskLocation to locate the peon chat server of a running task. Prior to the fix,
    // ForkingTaskRunner did not override this method, so the supervisor's
    // SeekableStreamTaskLocator always saw an unknown location under the local runner and
    // Kafka/Kinesis tasks never rotated on taskDuration.
    final TaskConfig taskConfig = makeDefaultTaskConfigBuilder().build();
    final WorkerConfig workerConfig = new WorkerConfig();
    final Task task = NoopTask.create();
    final AtomicReference<TaskLocation> locationWhileRunning = new AtomicReference<>(null);
    final ObjectMapper mapper = new DefaultObjectMapper();

    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        new Properties(),
        new NoopTaskLogs(),
        mapper,
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation) throws IOException
      {
        for (String param : command) {
          if (param.endsWith(task.getId())) {
            final String basePath = getTracker().pickStorageSlot(task.getId()).getDirectory().getAbsolutePath();
            mapper.writeValue(
                Paths.get(basePath, task.getId(), "attempt", "1", "status.json").toFile(),
                TaskStatus.success(task.getId())
            );
            break;
          }
        }

        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        // While the task process is alive, its location must be visible via getTaskLocation.
        locationWhileRunning.set(this.getTaskLocation(task.getId()));
        return 0;
      }
    };

    Assertions.assertEquals(TaskLocation.unknown(), forkingTaskRunner.getTaskLocation(task.getId()));
    forkingTaskRunner.setNumProcessorsPerTask();
    forkingTaskRunner.run(task).get();

    final TaskLocation location = locationWhileRunning.get();
    Assertions.assertNotNull(location);
    Assertions.assertEquals("host", location.getHost());
    Assertions.assertTrue(location.getPort() > 0);
    Assertions.assertEquals(-1, location.getTlsPort());
  }

  @Test
  public void testTaskStatusWhenTaskProcessFails() throws ExecutionException, InterruptedException
  {
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .build();
    final WorkerConfig workerConfig = new WorkerConfig();
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        new Properties(),
        new NoopTaskLogs(),
        new DefaultObjectMapper(),
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation)
      {
        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        Assertions.assertEquals(1L, (long) this.getWorkerUsedTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCapacity(), (long) this.getWorkerTotalTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCapacity() - 1, (long) this.getWorkerIdleTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCategory(), this.getWorkerCategory());
        Assertions.assertEquals(workerConfig.getVersion(), this.getWorkerVersion());
        // Emulate task process failure
        return 1;
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    final TaskStatus status = forkingTaskRunner.run(NoopTask.create()).get();
    assertEquals(TaskState.FAILED, status.getStatusCode());
    assertEquals(
        "Task execution process exited unsuccessfully with code[1]. See middleManager logs for more details.",
        status.getErrorMsg()
    );
    Assertions.assertEquals(1L, (long) forkingTaskRunner.getWorkerFailedTaskCount());
    Assertions.assertEquals(0L, (long) forkingTaskRunner.getWorkerSuccessfulTaskCount());
  }

  @Test
  public void testTaskStatusWhenTaskProcessSucceedsTaskSucceeds() throws Exception
  {
    ObjectMapper mapper = new DefaultObjectMapper();
    Task task = NoopTask.create();
    File file = temporaryFolder.newFolder();
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .setBaseTaskDir(file.toString())
        .build();
    final WorkerConfig workerConfig = new WorkerConfig();
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        new Properties(),
        new NoopTaskLogs(),
        mapper,
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation) throws IOException
      {
        for (String param : command) {
          if (param.endsWith(task.getId())) {
            // pickStorageSlot should pick the same slot as what ForkingTaskRunner already picked
            final String basePath = getTracker().pickStorageSlot(task.getId()).getDirectory().getAbsolutePath();
            File resultFile = Paths.get(basePath, task.getId(), "attempt", "1", "status.json").toFile();
            mapper.writeValue(resultFile, TaskStatus.success(task.getId()));
            break;
          }
        }

        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        Assertions.assertEquals(1L, (long) this.getWorkerUsedTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCapacity(), (long) this.getWorkerTotalTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCapacity() - 1, (long) this.getWorkerIdleTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCategory(), this.getWorkerCategory());
        Assertions.assertEquals(workerConfig.getVersion(), this.getWorkerVersion());
        return 0;
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    final TaskStatus status = forkingTaskRunner.run(task).get();
    assertEquals(TaskState.SUCCESS, status.getStatusCode());
    Assertions.assertNull(status.getErrorMsg());
    Assertions.assertEquals(0L, (long) forkingTaskRunner.getWorkerFailedTaskCount());
    Assertions.assertEquals(1L, (long) forkingTaskRunner.getWorkerSuccessfulTaskCount());
  }

  @Test
  public void testTaskStatusWhenTaskProcessSucceedsTaskFails() throws Exception
  {
    ObjectMapper mapper = new DefaultObjectMapper();
    Task task = NoopTask.create();
    File file = temporaryFolder.newFolder();
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .setBaseTaskDir(file.toString())
        .build();
    final WorkerConfig workerConfig = new WorkerConfig();
    TaskStorageDirTracker dirTracker = TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig);
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        new Properties(),
        new NoopTaskLogs(),
        mapper,
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        dirTracker,
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation) throws IOException
      {
        for (String param : command) {
          if (param.endsWith(task.getId())) {
            final String basePath = getTracker().pickStorageSlot(task.getId()).getDirectory().getAbsolutePath();
            File resultFile = Paths.get(basePath, task.getId(), "attempt", "1", "status.json").toFile();
            mapper.writeValue(resultFile, TaskStatus.failure(task.getId(), "task failure test"));
            break;
          }
        }

        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        return 0;
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    final TaskStatus status = forkingTaskRunner.run(task).get();
    assertEquals(TaskState.FAILED, status.getStatusCode());
    assertEquals("task failure test", status.getErrorMsg());
  }

  @Test
  public void testGettingTheNextAttemptDir() throws IOException
  {
    File file = temporaryFolder.newFolder();
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .setBaseTaskDir(file.toString())
        .build();
    TaskStorageDirTracker dirTracker = TaskStorageDirTracker.fromConfigs(new WorkerConfig(), taskConfig);
    String taskId = "foo";
    assertEquals(
        1,
        ForkingTaskRunner.getNextAttemptID(new File(dirTracker.pickStorageSlot(taskId).getDirectory(), taskId))
    );
    assertEquals(
        2,
        ForkingTaskRunner.getNextAttemptID(new File(dirTracker.pickStorageSlot(taskId).getDirectory(), taskId))
    );
    assertEquals(
        3,
        ForkingTaskRunner.getNextAttemptID(new File(dirTracker.pickStorageSlot(taskId).getDirectory(), taskId))
    );
  }

  @Test
  public void testGettingTheNextAttemptDirFailsIfAttemptDirectoryCannotBeCreated() throws IOException
  {
    final File taskDir = temporaryFolder.newFile();
    final File attemptDir = new File(taskDir, "attempt");

    final ISE exception = Assertions.assertThrows(
        ISE.class,
        () -> ForkingTaskRunner.getNextAttemptID(taskDir)
    );

    Assertions.assertEquals("Error creating directory[" + attemptDir + "]", exception.getMessage());
    Assertions.assertTrue(exception.getCause() instanceof IOException);
  }

  @Test
  public void testGettingTheNextAttemptDirFailsIfAttemptCannotBeCreated() throws IOException
  {
    final File taskDir = temporaryFolder.newFolder();
    final File attemptDir = new File(taskDir, "attempt");
    FileUtils.mkdirp(attemptDir);
    final File attempt = new File(attemptDir, "1");
    Assertions.assertTrue(attempt.createNewFile());

    final ISE exception = Assertions.assertThrows(
        ISE.class,
        () -> ForkingTaskRunner.getNextAttemptID(taskDir)
    );

    Assertions.assertEquals("Error creating directory[" + attempt + "]", exception.getMessage());
    Assertions.assertTrue(exception.getCause() instanceof IOException);
  }

  @Test
  public void testJavaOptsAndJavaOptsArrayOverride() throws ExecutionException, InterruptedException,
                                                            JsonProcessingException
  {
    ObjectMapper mapper = new DefaultObjectMapper();
    final String taskContent = "{\n"
                               + "  \"type\" : \"noop\",\n"
                               + "  \"id\" : \"noop_2022-03-25T05:17:34.929Z_3a074de1-74b8-4f6e-84b5-67996144f9ac\",\n"
                               + "  \"groupId\" : \"noop_2022-03-25T05:17:34.929Z_3a074de1-74b8-4f6e-84b5-67996144f9ac\",\n"
                               + "  \"dataSource\" : \"none\",\n"
                               + "  \"runTime\" : 2500,\n"
                               + "  \"isReadyTime\" : 0,\n"
                               + "  \"isReadyResult\" : \"YES\",\n"
                               + "  \"context\" : {\n"
                               + "    \"druid.indexer.runner.javaOptsArray\" : [ \"-Xmx10g\", \"-Xms10g\" ],\n"
                               + "    \"druid.indexer.fork.property.druid.processing.numThreads\" : 4,\n"
                               + "    \"druid.indexer.runner.javaOpts\" : \"-Xmx1g -Xms1g\"\n"
                               + "  }\n"
                               + "}";
    final Task task = OBJECT_MAPPER.readValue(taskContent, NoopTask.class);
    final AtomicInteger xmxJavaOptsIndex = new AtomicInteger(-1);
    final AtomicInteger xmxJavaOptsArrayIndex = new AtomicInteger(-1);
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .build();
    final WorkerConfig workerConfig = new WorkerConfig().setCapacity(2);
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        new Properties(),
        new NoopTaskLogs(),
        mapper,
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new MockRuntimeInfo(8, 0, 0)
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation)
      {
        Assertions.assertTrue(command.contains("-XX:ActiveProcessorCount=4"));
        xmxJavaOptsIndex.set(command.indexOf("-Xmx1g"));
        xmxJavaOptsArrayIndex.set(command.indexOf("-Xmx10g"));

        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        return 1;
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    forkingTaskRunner.run(task).get();
    Assertions.assertTrue(xmxJavaOptsArrayIndex.get() > xmxJavaOptsIndex.get());
    Assertions.assertTrue(xmxJavaOptsIndex.get() >= 0);
  }

  @Test
  public void testChildNeverInheritsAdvertisedPlaintextPort() throws ExecutionException, InterruptedException
  {
    final Properties props = new Properties();
    props.setProperty("druid.advertisedPlaintextPort", "9443");
    props.setProperty("druid.indexer.fork.property.druid.advertisedPlaintextPort", "9444");
    final Task task = new NoopTask(
        null,
        null,
        null,
        1L,
        0L,
        Map.of("druid.indexer.fork.property.druid.advertisedPlaintextPort", 9445)
    );
    final AtomicReference<List<String>> childCommand = new AtomicReference<>();
    final TaskConfig taskConfig = makeDefaultTaskConfigBuilder().build();
    final WorkerConfig workerConfig = new WorkerConfig();
    final ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        props,
        new NoopTaskLogs(),
        OBJECT_MAPPER,
        new DruidNode("middleManager", "host", false, 8091, null, null, true, false, null, 9443),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation)
      {
        childCommand.set(command);
        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        return 1;
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    forkingTaskRunner.run(task).get();

    final List<String> advertisedArgs = childCommand.get()
                                                    .stream()
                                                    .filter(arg -> arg.startsWith("-Ddruid.advertisedPlaintextPort="))
                                                    .collect(Collectors.toList());
    Assertions.assertTrue(
        advertisedArgs.containsAll(
            List.of(
                "-Ddruid.advertisedPlaintextPort=9443",
                "-Ddruid.advertisedPlaintextPort=9444",
                "-Ddruid.advertisedPlaintextPort=9445"
            )
        ),
        advertisedArgs.toString()
    );
    // The JVM keeps the last -D value, so the forced -1 must come after every inherited or overridden value.
    Assertions.assertEquals("-Ddruid.advertisedPlaintextPort=-1", advertisedArgs.get(advertisedArgs.size() - 1));
  }

  @Test
  public void testInvalidTaskContextJavaOptsArray() throws JsonProcessingException
  {
    final String taskContent = "{\n"
                               + "  \"type\" : \"noop\",\n"
                               + "  \"id\" : \"noop_2022-03-25T05:17:34.929Z_3a074de1-74b8-4f6e-84b5-67996144f9ac\",\n"
                               + "  \"groupId\" : \"noop_2022-03-25T05:17:34.929Z_3a074de1-74b8-4f6e-84b5-67996144f9ac\",\n"
                               + "  \"dataSource\" : \"none\",\n"
                               + "  \"runTime\" : 2500,\n"
                               + "  \"isReadyTime\" : 0,\n"
                               + "  \"isReadyResult\" : \"YES\",\n"
                               + "  \"context\" : {\n"
                               + "    \"druid.indexer.runner.javaOptsArray\" : \"not a string array\",\n"
                               + "    \"druid.indexer.runner.javaOpts\" : \"-Xmx1g -Xms1g\"\n"
                               + "  }\n"
                               + "}";
    final Task task = OBJECT_MAPPER.readValue(taskContent, NoopTask.class);
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .build();
    final WorkerConfig workerConfig = new WorkerConfig();
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        new Properties(),
        new NoopTaskLogs(),
        OBJECT_MAPPER,
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation)
      {
        return makeTestProcessHolder(logFile, taskLocation);
      }

      @Override
      int waitForTaskProcessToComplete(Task task, ProcessHolder processHolder, File logFile, File reportsFile)
      {
        Assertions.assertEquals(1L, (long) this.getWorkerUsedTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCapacity(), (long) this.getWorkerTotalTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCapacity() - 1, (long) this.getWorkerIdleTaskSlotCount());
        Assertions.assertEquals(workerConfig.getCategory(), this.getWorkerCategory());
        Assertions.assertEquals(workerConfig.getVersion(), this.getWorkerVersion());
        return 1;
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    ExecutionException e = Assertions.assertThrows(ExecutionException.class, () -> forkingTaskRunner.run(task).get());
    Assertions.assertTrue(e.getMessage().endsWith(ForkingTaskRunnerConfig.JAVA_OPTS_ARRAY_PROPERTY
                                              + " in context of task: "
                                              + task.getId()
                                              + " must be an array of strings.")
    );
    Assertions.assertEquals(0L, (long) forkingTaskRunner.getWorkerFailedTaskCount());
    Assertions.assertEquals(0L, (long) forkingTaskRunner.getWorkerSuccessfulTaskCount());
  }

  @Test
  public void testCannotRestoreTasks() throws Exception
  {
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .setGracefulShutdownTimeout(new Period("PT1S"))
        .build();

    TaskStorageDirTracker dirTracker = TaskStorageDirTracker.fromBaseDirs(
        ImmutableList.of(
            temporaryFolder.newFolder().getAbsoluteFile(),
            temporaryFolder.newFolder().getAbsoluteFile()
        ),
        1,
        100_000_000_000_000_000L
    );
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        new WorkerConfig(),
        new Properties(),
        new NoopTaskLogs(),
        new DefaultObjectMapper(),
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        dirTracker,
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation)
      {
        return makeTestProcessHolder(logFile, taskLocation);
      }
    };

    forkingTaskRunner.setNumProcessorsPerTask();
    Task task = NoopTask.create();
    try {
      forkingTaskRunner.run(task);
      Assertions.assertTrue(forkingTaskRunner.restore().isEmpty());
    }
    finally {
      forkingTaskRunner.stop();
    }
  }

  @Test
  public void testTaskStatusWhenTaskLogUploadFails() throws Exception
  {
    class ExceptionTaskLogs extends NoopTaskLogs
    {
      @Override
      public void pushTaskLog(String taskid, File logFile)
      {
        throw new RuntimeException("Exception occurred while pushing task logs");
      }
    }
    TaskConfig taskConfig = makeDefaultTaskConfigBuilder()
        .build();
    final WorkerConfig workerConfig = new WorkerConfig();
    ExceptionTaskLogs exceptionTaskLogs = new ExceptionTaskLogs();
    ObjectMapper mapper = new DefaultObjectMapper();
    Task task = NoopTask.create();
    ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
            new ForkingTaskRunnerConfig(),
            taskConfig,
            workerConfig,
            new Properties(),
            exceptionTaskLogs,
            mapper,
            new DruidNode("middleManager", "host", false, 8091, null, true, false),
            new SensitiveProperties(null, null),
            TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
            new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation) throws IOException
      {
        for (String param : command) {
          if (param.endsWith(task.getId())) {
            final String basePath = getTracker().pickStorageSlot(task.getId()).getDirectory().getAbsolutePath();
            File resultFile = Paths.get(basePath, task.getId(), "attempt", "1", "status.json").toFile();
            mapper.writeValue(resultFile, TaskStatus.success(task.getId()));
            break;
          }
        }
        MockTestProcess mockTestProcess = new MockTestProcess()
        {
          @Override
          public int waitFor()
          {
            return 0;
          }
        };
        return new ForkingTaskRunner.ProcessHolder(mockTestProcess, logFile, taskLocation);
      }
    };
    forkingTaskRunner.setNumProcessorsPerTask();
    final TaskStatus status = forkingTaskRunner.run(task).get();
    assertEquals(TaskState.SUCCESS, status.getStatusCode());
  }

  @Test
  public void testTaskCommandIncludesServerPriorityAndSharedProperties() throws Exception
  {
    final TaskConfig taskConfig = makeDefaultTaskConfigBuilder().build();
    final WorkerConfig workerConfig = new WorkerConfig();
    final ObjectMapper mapper = new DefaultObjectMapper();
    final Properties properties = new Properties();
    properties.setProperty("druid.request.headers.headerToContextKey", "{}");
    final Task task = new TestSeekableStreamIndexTask(
        "id2",
        null,
        null,
        DataSchema.builder()
                  .withDataSource("foo")
                  .withTimestamp(TimestampSpec.DEFAULT)
                  .withDimensions(new DimensionsSpec(List.of()))
                  .withGranularity(new ArbitraryGranularitySpec(new AllGranularity(), List.of()))
                  .build(),
        SeekableStreamSupervisorStateTest.createSupervisorTuningConfig().convertToTaskTuningConfig(),
        new TestSeekableStreamIndexTaskIOConfig(),
        null,
        "1",
        null,
        null,
        2
    );

    final AtomicReference<List<String>> observedCommandRef = new AtomicReference<>(List.of());

    final ForkingTaskRunner forkingTaskRunner = new ForkingTaskRunner(
        new ForkingTaskRunnerConfig(),
        taskConfig,
        workerConfig,
        properties,
        new NoopTaskLogs(),
        mapper,
        new DruidNode("middleManager", "host", false, 8091, null, true, false),
        new SensitiveProperties(null, null),
        TaskStorageDirTracker.fromConfigs(workerConfig, taskConfig),
        new RuntimeInfo()
    )
    {
      @Override
      ProcessHolder runTaskProcess(List<String> command, File logFile, TaskLocation taskLocation) throws IOException
      {
        observedCommandRef.set(command);
        for (String param : command) {
          if (param.endsWith(task.getId())) {
            final String basePath = getTracker().pickStorageSlot(task.getId()).getDirectory().getAbsolutePath();
            File resultFile = Paths.get(basePath, task.getId(), "attempt", "1", "status.json").toFile();
            mapper.writeValue(resultFile, TaskStatus.success(task.getId()));
            break;
          }
        }
        MockTestProcess mockTestProcess = new MockTestProcess()
        {
          @Override
          public int waitFor()
          {
            return 0;
          }
        };
        return new ForkingTaskRunner.ProcessHolder(mockTestProcess, logFile, taskLocation);
      }
    };


    forkingTaskRunner.setNumProcessorsPerTask();
    final TaskStatus status = forkingTaskRunner.run(task).get();
    Assertions.assertNotNull(observedCommandRef);
    final List<String> observedCommand = observedCommandRef.get();
    Assertions.assertTrue(observedCommand.contains("-Ddruid.server.priority=2"));
    Assertions.assertTrue(observedCommand.contains("-Ddruid.request.headers.headerToContextKey={}"));
    assertEquals(TaskState.SUCCESS, status.getStatusCode());
  }

  public static TaskConfigBuilder makeDefaultTaskConfigBuilder()
  {
    return new TaskConfigBuilder()
        .setGracefulShutdownTimeout(new Period("PT0S"))
        .setDirectoryLockTimeout(new Period("PT10S"))
        .setShuffleDataLocations(ImmutableList.of());
  }

  @Nonnull
  private ForkingTaskRunner.ProcessHolder makeTestProcessHolder(File logFile, TaskLocation taskLocation)
  {
    return new ForkingTaskRunner.ProcessHolder(new MockTestProcess(), logFile, taskLocation);
  }

  private static class MockTestProcess extends Process
  {

    private final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    private final ByteArrayInputStream inputStream = new ByteArrayInputStream(new byte[1024]);
    private final ByteArrayInputStream errorStream = new ByteArrayInputStream(new byte[1024]);

    @Override
    public OutputStream getOutputStream()
    {
      return outputStream;
    }

    @Override
    public InputStream getInputStream()
    {
      return inputStream;
    }

    @Override
    public InputStream getErrorStream()
    {
      return errorStream;
    }

    @Override
    public int waitFor()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public int exitValue()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public void destroy()
    {
      final Closer closer = Closer.create();
      closer.register(outputStream);
      closer.register(inputStream);
      closer.register(errorStream);
      try {
        closer.close();
      }
      catch (IOException e) {
        throw new RE(e);
      }
    }
  }
}
