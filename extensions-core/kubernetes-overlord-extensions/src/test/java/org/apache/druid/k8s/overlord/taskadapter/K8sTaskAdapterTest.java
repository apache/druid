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

package org.apache.druid.k8s.overlord.taskadapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.NamedType;
import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodSpecBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.api.model.ResourceRequirementsBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.JobList;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.druid.error.DruidException;
import org.apache.druid.indexing.common.TestUtils;
import org.apache.druid.indexing.common.config.TaskConfig;
import org.apache.druid.indexing.common.config.TaskConfigBuilder;
import org.apache.druid.indexing.common.task.IndexTask;
import org.apache.druid.indexing.common.task.NoopTask;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.indexing.common.task.batch.parallel.ParallelIndexTuningConfig;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.k8s.overlord.KubernetesTaskRunnerConfig;
import org.apache.druid.k8s.overlord.KubernetesTaskRunnerStaticConfig;
import org.apache.druid.k8s.overlord.common.DruidK8sConstants;
import org.apache.druid.k8s.overlord.common.K8sTaskId;
import org.apache.druid.k8s.overlord.common.K8sTestUtils;
import org.apache.druid.k8s.overlord.common.KubernetesClientApi;
import org.apache.druid.k8s.overlord.common.KubernetesExecutor;
import org.apache.druid.k8s.overlord.common.KubernetesResourceNotFoundException;
import org.apache.druid.k8s.overlord.common.PeonCommandContext;
import org.apache.druid.k8s.overlord.common.TestKubernetesClient;
import org.apache.druid.server.DruidNode;
import org.apache.druid.tasklogs.NoopTaskLogs;
import org.apache.druid.tasklogs.TaskLogs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

@EnableKubernetesMockClient(crud = true)
class K8sTaskAdapterTest
{
  private KubernetesClient client;

  private final TaskConfig taskConfig;
  private final DruidNode node;
  private final ObjectMapper jsonMapper;
  private final TaskLogs taskLogs;


  public K8sTaskAdapterTest()
  {
    TestUtils utils = new TestUtils();
    jsonMapper = utils.getTestObjectMapper();
    jsonMapper.registerSubtypes(
        new NamedType(ParallelIndexTuningConfig.class, "index_parallel"),
        new NamedType(IndexTask.IndexTuningConfig.class, "index")
    );
    node = new DruidNode(
        "test",
        null,
        false,
        null,
        null,
        true,
        false
    );
    taskConfig = new TaskConfigBuilder().setBaseDir("src/test/resources").build();
    taskLogs = new NoopTaskLogs();
  }

  @Test
  void testAddingLabelsAndAnnotations() throws IOException
  {
    final PodSpec podSpec = K8sTestUtils.getDummyPodSpec();
    TestKubernetesClient testClient = new TestKubernetesClient(client, "namespace")
    {
      @SuppressWarnings("unchecked")
      @Override
      public <T> T executeRequest(KubernetesExecutor<T> executor) throws KubernetesResourceNotFoundException
      {
        return (T) new Pod()
        {
          @Override
          public PodSpec getSpec()
          {
            return podSpec;
          }
        };
      }
    };

    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .withOverlordNamespace("test_different")
                                                                              .withAnnotations(ImmutableMap.of("annotation_key", "annotation_value"))
                                                                              .withLabels(ImmutableMap.of("label_key", "label_value"))
                                                                              .build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );

    Task task = K8sTestUtils.getTask();
    Job jobFromSpec = adapter.fromTask(task);

    Assertions.assertTrue(jobFromSpec.getMetadata().getAnnotations().containsKey("annotation_key"));
    Assertions.assertTrue(jobFromSpec.getMetadata().getAnnotations().containsKey(DruidK8sConstants.TASK_ID));
    Assertions.assertFalse(jobFromSpec.getMetadata().getAnnotations().containsKey("label_key"));
    Assertions.assertFalse(jobFromSpec.getMetadata().getAnnotations().containsKey(DruidK8sConstants.OVERLORD_NAMESPACE_KEY));

    Assertions.assertTrue(jobFromSpec.getMetadata().getLabels().containsKey("label_key"));
    Assertions.assertTrue(jobFromSpec.getMetadata().getLabels().containsKey(DruidK8sConstants.LABEL_KEY));

    // SingleContainerTaskAdapter will not store OVERLORD_NAMESPACE_KEY.
    Assertions.assertFalse(jobFromSpec.getMetadata().getLabels().containsKey(DruidK8sConstants.OVERLORD_NAMESPACE_KEY));
    Assertions.assertFalse(jobFromSpec.getMetadata().getLabels().containsKey("annotation_key"));
  }

  @Test
  void testFromTaskUsesOverlordPodSourceClient() throws IOException
  {
    final Pod pod = new PodBuilder()
        .withNewMetadata()
        .withName("overlord-pod")
        .withNamespace("overlord-namespace")
        .endMetadata()
        .withSpec(K8sTestUtils.getDummyPodSpec())
        .build();
    client.pods().inNamespace("overlord-namespace").resource(pod).create();
    final KubernetesClientApi podSourceClient = new TestKubernetesClient(client, "overlord-namespace");
    final KubernetesClientApi targetClient = new TestKubernetesClient(client, "remote-task-namespace")
    {
      @Override
      public <T> T executeRequest(KubernetesExecutor<T> executor)
      {
        throw new AssertionError("fromTask should not read the Overlord pod from the target cluster client");
      }
    };
    final KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("remote-task-namespace")
                                                                              .build();
    final K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        podSourceClient,
        "overlord-namespace",
        targetClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    )
    {
      @Override
      protected String getCurrentPodName()
      {
        return "overlord-pod";
      }
    };

    final Job job = adapter.fromTask(K8sTestUtils.getTask());

    Assertions.assertNotNull(job);
    Assertions.assertNotNull(job.getSpec().getTemplate().getSpec());
  }

  @Test
  void testFromTaskWithMissingOverlordPodFailsWithActionableMessage()
  {
    final KubernetesClientApi podSourceClient = new TestKubernetesClient(client, "overlord-namespace")
    {
      @SuppressWarnings("unchecked")
      @Override
      public <T> T executeRequest(KubernetesExecutor<T> executor)
      {
        return null;
      }
    };
    final KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("remote-task-namespace")
                                                                              .build();
    final K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        podSourceClient,
        "overlord-namespace",
        new TestKubernetesClient(client, "remote-task-namespace"),
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );

    final DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> adapter.fromTask(K8sTestUtils.getTask())
    );
    Assertions.assertTrue(exception.getMessage().contains("Could not load Overlord pod"));
    Assertions.assertTrue(exception.getMessage().contains("overlord-namespace"));
    Assertions.assertTrue(exception.getMessage().contains("customTemplateAdapter"));
  }

  @Test
  public void serializingAndDeserializingATask() throws IOException
  {
    // given a task create a k8s job
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    Task task = K8sTestUtils.getTask();
    Job jobFromSpec = adapter.createJobFromPodSpec(
        K8sTestUtils.getDummyPodSpec(),
        task,
        new PeonCommandContext(new ArrayList<>(), new ArrayList<>(), new File("/tmp/"), config.getCpuCoreInMicro())
    );
    client.batch().v1().jobs().inNamespace("test").create(jobFromSpec);
    JobList jobList = client.batch().v1().jobs().inNamespace("test").list();
    Assertions.assertEquals(1, jobList.getItems().size());

    // assert that the size of the pod is 1g
    Job myJob = Iterables.getOnlyElement(jobList.getItems());
    Quantity containerMemory = myJob.getSpec().getTemplate().getSpec().getContainers().get(0).getResources().getLimits().get("memory");
    String amount = containerMemory.getAmount();
    Assertions.assertEquals(2400000000L, Long.valueOf(amount));
    Assertions.assertTrue(StringUtils.isBlank(containerMemory.getFormat())); // no units specified we talk in bytes

    Task taskFromJob = adapter.toTask(Iterables.getOnlyElement(jobList.getItems()));
    Assertions.assertEquals(task, taskFromJob);
  }

  @Test
  public void fromTask_dontSetTaskJSON() throws IOException
  {
    final PodSpec podSpec = K8sTestUtils.getDummyPodSpec();
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test")
    {
      @SuppressWarnings("unchecked")
      @Override
      public <T> T executeRequest(KubernetesExecutor<T> executor) throws KubernetesResourceNotFoundException
      {
        return (T) new Pod()
        {
          @Override
          public PodSpec getSpec()
          {
            return podSpec;
          }
        };
      }
    };

    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    // task id contains a space, as it does for datasources whose name contains a space
    Task task = new NoopTask(
        "noop_my ds_id",
        "id",
        "my ds",
        0,
        0,
        ImmutableMap.of(
            "context",
            RandomStringUtils.secure().nextAlphanumeric((int) DruidK8sConstants.MAX_ENV_VARIABLE_KBS * 20)
        )
    );
    Job job = adapter.fromTask(task);
    final Container mainContainer = job.getSpec().getTemplate().getSpec().getContainers().get(0);
    // TASK_JSON should not be set in env variables
    Assertions.assertFalse(
        mainContainer.getEnv()
                     .stream().anyMatch(env -> env.getName().equals(DruidK8sConstants.TASK_JSON_ENV))
    );

    // TASK_ID should be passed through env, so that peon.sh can pass it to CliPeon as a single --taskId argument
    Assertions.assertEquals(
        Collections.singletonList(task.getId()),
        mainContainer.getEnv()
                     .stream()
                     .filter(env -> env.getName().equals(DruidK8sConstants.TASK_ID_ENV))
                     .map(EnvVar::getValue)
                     .collect(Collectors.toList())
    );

    // --taskId should not be in the "sh -c" command string, where a task id containing a space would be split
    Assertions.assertFalse(mainContainer.getArgs().get(0).contains("--taskId"));
  }

  @Test
  public void toTask_useTaskPayloadManager() throws IOException
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();
    Task taskInTaskPayloadManager = K8sTestUtils.getTask();
    TaskLogs mockTestLogs = Mockito.mock(TaskLogs.class);
    Mockito.when(mockTestLogs.streamTaskPayload("ID")).thenReturn(com.google.common.base.Optional.of(
        new ByteArrayInputStream(jsonMapper.writeValueAsString(taskInTaskPayloadManager).getBytes(Charset.defaultCharset()))
    ));
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        mockTestLogs
    );

    Job job = new JobBuilder()
        .editMetadata().withName("job").endMetadata()
        .editSpec().editTemplate().editMetadata()
        .addToAnnotations(DruidK8sConstants.TASK_ID, "ID")
        .endMetadata().editSpec().addToContainers(new ContainerBuilder().withName("main").build()).endSpec().endTemplate().endSpec().build();

    Task taskFromJob = adapter.toTask(job);
    Assertions.assertEquals(taskInTaskPayloadManager, taskFromJob);
  }

  @Test
  public void getTaskId()
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder().build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    Job job = new JobBuilder()
        .editSpec().editTemplate().editMetadata()
        .addToAnnotations(DruidK8sConstants.TASK_ID, "ID")
        .endMetadata().endTemplate().endSpec().build();

    Assertions.assertEquals(new K8sTaskId(null, "ID"), adapter.getTaskId(job));
  }

  @Test
  public void getTaskId_noAnnotations()
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder().build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    Job job = new JobBuilder()
        .editSpec().editTemplate().editMetadata()
        .endMetadata().endTemplate().endSpec()
        .editMetadata().withName("job").endMetadata().build();

    Assertions.assertThrows(DruidException.class, () -> adapter.getTaskId(job));
  }

  @Test
  public void getTaskId_missingTaskIdAnnotation()
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder().build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    Job job = new JobBuilder()
        .editSpec().editTemplate().editMetadata()
        .addToAnnotations(DruidK8sConstants.TASK_GROUP_ID, "ID")
        .endMetadata().endTemplate().endSpec()
        .editMetadata().withName("job").endMetadata().build();

    Assertions.assertThrows(DruidException.class, () -> adapter.getTaskId(job));
  }
  @Test
  void testGrabbingTheLastXmxValueFromACommand()
  {
    List<String> commands = Lists.newArrayList("-Xmx2g", "-Xms1g", "-Xmx4g");
    Optional<Long> value = K8sTaskAdapter.getJavaOptValueBytes("-Xmx", commands);
    Assertions.assertEquals(HumanReadableBytes.parse("4g"), value.get());

    // one without Xmx
    commands = new ArrayList<>();
    Optional<Long> result = K8sTaskAdapter.getJavaOptValueBytes("-Xmx", commands);
    Assertions.assertFalse(result.isPresent());
  }

  @Test
  void testGettingContainerSize()
  {
    // nothing specified no heap no dbb should be (1g + 1g) * 1.2
    long expected = (long) ((HumanReadableBytes.parse("1g") + HumanReadableBytes.parse("1g")) * 1.2);
    PeonCommandContext context = new PeonCommandContext(
        new ArrayList<>(),
        new ArrayList<>(),
        new File("/tmp"),
        0
    );
    Assertions.assertEquals(expected, K8sTaskAdapter.getContainerMemory(context));

    context = new PeonCommandContext(
        new ArrayList<>(),
        Collections.singletonList(
            "-server -Xms512m -Xmx512m -XX:MaxDirectMemorySize=1g -Duser.timezone=UTC -Dfile.encoding=UTF-8 -Djava.io.tmpdir=/druid/data -XX:+ExitOnOutOfMemoryError -Djava.util.logging.manager=org.apache.logging.log4j.jul.LogManager"),
        new File("/tmp"),
        0
    );
    expected = (long) ((HumanReadableBytes.parse("512m") + HumanReadableBytes.parse("1g")) * 1.2);
    Assertions.assertEquals(expected, K8sTaskAdapter.getContainerMemory(context));
  }

  @Test
  void testMassagingSpec()
  {
    PodSpec spec = new PodSpec();
    List<Container> containers = new ArrayList<>();
    containers.add(new ContainerBuilder()
                       .withName("secondary").build());
    containers.add(new ContainerBuilder()
                       .withName("sidecar").build());
    containers.add(new ContainerBuilder()
                       .withName("primary").build());
    spec.setContainers(containers);
    K8sTaskAdapter.massageSpec(spec, "primary");

    List<Container> actual = spec.getContainers();
    Assertions.assertEquals(3, containers.size());
    Assertions.assertEquals("primary", actual.get(0).getName());
    Assertions.assertEquals("secondary", actual.get(1).getName());
    Assertions.assertEquals("sidecar", actual.get(2).getName());
  }

  @Test
  void testNoPrimaryFound()
  {
    PodSpec spec = new PodSpec();
    List<Container> containers = new ArrayList<>();
    containers.add(new ContainerBuilder()
                       .withName("istio-proxy").build());
    containers.add(new ContainerBuilder()
                       .withName("main").build());
    containers.add(new ContainerBuilder()
                       .withName("sidecar").build());
    spec.setContainers(containers);


    Assertions.assertThrows(IllegalArgumentException.class, () -> {
      K8sTaskAdapter.massageSpec(spec, "primary");
    });
  }

  @Test
  void testAddingMonitors() throws IOException
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    PeonCommandContext context = new PeonCommandContext(
        new ArrayList<>(),
        new ArrayList<>(),
        new File("/tmp/"),
        0
    );
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();
    K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    Task task = K8sTestUtils.getTask();
    // no monitor in overlord, no monitor override
    Container container = new ContainerBuilder()
        .withName("container").build();
    adapter.addEnvironmentVariables(container, context, task.toString());
    Assertions.assertFalse(
        container.getEnv().stream().anyMatch(x -> x.getName().equals("druid_monitoring_monitors")),
        "Didn't match, envs: " + Joiner.on(',').join(container.getEnv())
    );

    // we have an override, but nothing in the overlord
    config = KubernetesTaskRunnerConfig.builder()
                                             .withNamespace("test")
                                             .withPeonMonitors(ImmutableList.of("org.apache.druid.java.util.metrics.JvmMonitor"))
                                             .build();
    adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    adapter.addEnvironmentVariables(container, context, task.toString());
    EnvVar env = container.getEnv()
                          .stream()
                          .filter(x -> x.getName().equals("druid_monitoring_monitors"))
                          .findFirst()
                          .get();
    Assertions.assertEquals(jsonMapper.writeValueAsString(config.getPeonMonitors()), env.getValue());

    // we override what is in the overlord
    adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    container.getEnv().add(new EnvVarBuilder()
                               .withName("druid_monitoring_monitors")
                               .withValue(
                                   "'[\"org.apache.druid.java.util.metrics.JvmMonitor\", "
                                   + "\"org.apache.druid.server.metrics.TaskCountStatsMonitor\"]'")
                               .build());
    adapter.addEnvironmentVariables(container, context, task.toString());
    env = container.getEnv()
                   .stream()
                   .filter(x -> x.getName().equals("druid_monitoring_monitors"))
                   .findFirst()
                   .get();
    Assertions.assertEquals(jsonMapper.writeValueAsString(config.getPeonMonitors()), env.getValue());
  }

  @Test
  void testPeonRequiredPropertiesArePassedToTaskPod() throws IOException
  {
    // The Overlord's own pod has encapsulatedTask=false and no runner type, so the task pod must get both from the
    // adapter, with encapsulatedTask forced to true.
    final PodSpec podSpec = new PodSpecBuilder(K8sTestUtils.getDummyPodSpec())
        .editFirstContainer()
        .addNewEnv()
        .withName(DruidK8sConstants.ENCAPSULATED_TASK_ENV)
        .withValue("false")
        .endEnv()
        .endContainer()
        .build();
    final KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();
    final TestKubernetesClient testClient = podReturningClient(podSpec);
    final K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        "test",
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs,
        "k8sAndWorker"
    );

    final Container container = adapter.fromTask(K8sTestUtils.getTask())
                                       .getSpec()
                                       .getTemplate()
                                       .getSpec()
                                       .getContainers()
                                       .get(0);

    Assertions.assertEquals(List.of("true"), envValues(container, DruidK8sConstants.ENCAPSULATED_TASK_ENV));
    Assertions.assertEquals(List.of("k8sAndWorker"), envValues(container, DruidK8sConstants.RUNNER_TYPE_ENV));

    final List<String> javaOpts = Arrays.asList(
        envValues(container, DruidK8sConstants.JAVA_OPTS).get(0).split(" ")
    );
    Assertions.assertTrue(javaOpts.contains("-Ddruid.indexer.runner.type=k8sAndWorker"), javaOpts.toString());
    Assertions.assertEquals("-Ddruid.indexer.task.encapsulatedTask=true", Iterables.getLast(javaOpts));
  }

  @Test
  void testPeonRequiredPropertiesKeepExplicitRunnerTypeAndOverrideEncapsulatedTask() throws IOException
  {
    final PodSpec podSpec = new PodSpecBuilder(K8sTestUtils.getDummyPodSpec())
        .editFirstContainer()
        .addNewEnv()
        .withName(DruidK8sConstants.RUNNER_TYPE_ENV)
        .withValue("k8s")
        .endEnv()
        .endContainer()
        .build();
    final KubernetesTaskRunnerStaticConfig config =
        KubernetesTaskRunnerConfig.builder()
                                  .withNamespace("test")
                                  .withJavaOptsArray(
                                      List.of(
                                          "-Ddruid.indexer.runner.type=k8s",
                                          "-Ddruid.indexer.task.encapsulatedTask=false"
                                      )
                                  )
                                  .build();
    final TestKubernetesClient testClient = podReturningClient(podSpec);
    final K8sTaskAdapter adapter = new MultiContainerTaskAdapter(
        testClient,
        "test",
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs,
        "multik8s"
    );

    final Container container = adapter.fromTask(K8sTestUtils.getTask())
                                       .getSpec()
                                       .getTemplate()
                                       .getSpec()
                                       .getContainers()
                                       .get(0);

    Assertions.assertEquals(List.of("k8s"), envValues(container, DruidK8sConstants.RUNNER_TYPE_ENV));
    Assertions.assertEquals(List.of("true"), envValues(container, DruidK8sConstants.ENCAPSULATED_TASK_ENV));

    final List<String> javaOpts = Arrays.asList(
        envValues(container, DruidK8sConstants.JAVA_OPTS).get(0).split(" ")
    );
    Assertions.assertEquals(
        List.of("-Ddruid.indexer.runner.type=k8s"),
        javaOpts.stream().filter(opt -> opt.startsWith("-Ddruid.indexer.runner.type=")).collect(Collectors.toList())
    );
    Assertions.assertEquals(
        List.of("-Ddruid.indexer.task.encapsulatedTask=true"),
        javaOpts.stream()
                .filter(opt -> opt.startsWith("-Ddruid.indexer.task.encapsulatedTask="))
                .collect(Collectors.toList())
    );
  }

  @Test
  void testPeonRequiredPropertiesDefaultRunnerType() throws IOException
  {
    final KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();
    final K8sTaskAdapter adapter = new SingleContainerTaskAdapter(
        podReturningClient(K8sTestUtils.getDummyPodSpec()),
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );

    final Container container = adapter.fromTask(K8sTestUtils.getTask())
                                       .getSpec()
                                       .getTemplate()
                                       .getSpec()
                                       .getContainers()
                                       .get(0);

    Assertions.assertEquals(
        List.of(DruidK8sConstants.DEFAULT_RUNNER_TYPE),
        envValues(container, DruidK8sConstants.RUNNER_TYPE_ENV)
    );
  }

  private TestKubernetesClient podReturningClient(PodSpec podSpec)
  {
    return new TestKubernetesClient(client, "test")
    {
      @SuppressWarnings("unchecked")
      @Override
      public <T> T executeRequest(KubernetesExecutor<T> executor)
      {
        return (T) new PodBuilder().withSpec(podSpec).build();
      }
    };
  }

  private static List<String> envValues(Container container, String name)
  {
    return container.getEnv()
                    .stream()
                    .filter(env -> name.equals(env.getName()))
                    .map(EnvVar::getValue)
                    .collect(Collectors.toList());
  }

  @Test
  void testEphemeralStorageIsRespected() throws IOException
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "namespace");
    Pod pod = K8sTestUtils.fileToResource("ephemeralPodSpec.yaml", Pod.class);
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("namespace")
                                                                              .build();

    SingleContainerTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    NoopTask task = K8sTestUtils.createTask("id", 1);
    Job actual = adapter.createJobFromPodSpec(
        pod.getSpec(),
        task,
        new PeonCommandContext(
            Collections.singletonList("foo && bar"),
            new ArrayList<>(),
            new File("/tmp"),
            config.getCpuCoreInMicro()
        )
    );
    Job expected = K8sTestUtils.fileToResource("expectedEphemeralOutput.yaml", Job.class);
    // something is up with jdk 17, where if you compress with jdk < 17 and try and decompress you get different results,
    // this would never happen in real life, but for the jdk 17 tests this is a problem
    // could be related to: https://bugs.openjdk.org/browse/JDK-8081450
    actual.getSpec()
          .getTemplate()
          .getSpec()
          .getContainers()
          .get(0)
          .getEnv()
          .removeIf(x -> x.getName().equals("TASK_JSON"));
    expected.getSpec()
            .getTemplate()
            .getSpec()
            .getContainers()
            .get(0)
            .getEnv()
            .removeIf(x -> x.getName().equals("TASK_JSON"));
    Assertions.assertEquals(expected, actual);
  }

  @Test
  void testProbesRemoved() throws IOException
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "test");
    Pod pod = K8sTestUtils.fileToResource("probesPodSpec.yaml", Pod.class);
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("test")
                                                                              .build();

    SingleContainerTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    NoopTask task = K8sTestUtils.createTask("id", 1);
    Job actual = adapter.createJobFromPodSpec(
        pod.getSpec(),
        task,
        new PeonCommandContext(
            Collections.singletonList("foo && bar"),
            new ArrayList<>(),
            new File("/tmp"),
            config.getCpuCoreInMicro()
        )
    );
    Job expected = K8sTestUtils.fileToResource("expectedProbesRemovedOutput.yaml", Job.class);
    // something is up with jdk 17, where if you compress with jdk < 17 and try and decompress you get different results,
    // this would never happen in real life, but for the jdk 17 tests this is a problem
    // could be related to: https://bugs.openjdk.org/browse/JDK-8081450
    actual.getSpec()
          .getTemplate()
          .getSpec()
          .getContainers()
          .get(0)
          .getEnv()
          .removeIf(x -> x.getName().equals("TASK_JSON"));
    expected.getSpec()
            .getTemplate()
            .getSpec()
            .getContainers()
            .get(0)
            .getEnv()
            .removeIf(x -> x.getName().equals("TASK_JSON"));
    Assertions.assertEquals(expected, actual);
  }

  @Test
  void testCPUResourceIsRespected() throws IOException
  {
    TestKubernetesClient testClient = new TestKubernetesClient(client, "namespace");
    Pod pod = K8sTestUtils.fileToResource("ephemeralPodSpec.yaml", Pod.class);

    List<String> javaOpts = new ArrayList<>();
    javaOpts.add("-Xms1G -Xmx2G -XX:MaxDirectMemorySize=3G");
    KubernetesTaskRunnerStaticConfig config = KubernetesTaskRunnerConfig.builder()
                                                                              .withNamespace("namespace")
                                                                              .withJavaOptsArray(javaOpts)
                                                                              .withCpuCore(2000)
                                                                              .build();

    SingleContainerTaskAdapter adapter = new SingleContainerTaskAdapter(
        testClient,
        config,
        taskConfig,
        node,
        jsonMapper,
        taskLogs
    );
    NoopTask task = K8sTestUtils.createTask("id", 1);
    Job actual = adapter.createJobFromPodSpec(
        pod.getSpec(),
        task,
        new PeonCommandContext(
            Collections.singletonList("foo && bar"),
            javaOpts,
            new File("/tmp"),
            config.getCpuCoreInMicro()
        )
    );
    Job expected = K8sTestUtils.fileToResource("expectedCPUResourceOutput.yaml", Job.class);
    // something is up with jdk 17, where if you compress with jdk < 17 and try and decompress you get different results,
    // this would never happen in real life, but for the jdk 17 tests this is a problem
    // could be related to: https://bugs.openjdk.org/browse/JDK-8081450
    actual.getSpec()
          .getTemplate()
          .getSpec()
          .getContainers()
          .get(0)
          .getEnv()
          .removeIf(x -> x.getName().equals("TASK_JSON"));
    expected.getSpec()
            .getTemplate()
            .getSpec()
            .getContainers()
            .get(0)
            .getEnv()
            .removeIf(x -> x.getName().equals("TASK_JSON"));
    Assertions.assertEquals(expected, actual);

  }


  @Test
  void testEphemeralStorage()
  {
    // no resources set.
    Container container = new ContainerBuilder().build();
    ResourceRequirements result = K8sTaskAdapter.getResourceRequirements(
        container.getResources(),
        100,
        1000
    );
    // requests and limits will only have 2 items, cpu / memory
    Assertions.assertEquals(2, result.getLimits().size());
    Assertions.assertEquals(2, result.getRequests().size());

    // test with ephemeral storage
    ImmutableMap<String, Quantity> requestMap = ImmutableMap.of("ephemeral-storage", new Quantity("1Gi"));
    ImmutableMap<String, Quantity> limitMap = ImmutableMap.of("ephemeral-storage", new Quantity("10Gi"));
    container.setResources(new ResourceRequirementsBuilder().withRequests(requestMap).withLimits(limitMap).build());
    ResourceRequirements ephemeralResult = K8sTaskAdapter.getResourceRequirements(
        container.getResources(),
        100,
        1000
    );
    // you will have ephemeral storage as well.
    Assertions.assertEquals(3, ephemeralResult.getLimits().size());
    Assertions.assertEquals(3, ephemeralResult.getRequests().size());
    // cpu and memory should be fixed
    Assertions.assertEquals(result.getRequests().get("cpu"), ephemeralResult.getRequests().get("cpu"));
    Assertions.assertEquals(result.getRequests().get("memory"), ephemeralResult.getRequests().get("memory"));
    Assertions.assertEquals("1Gi", ephemeralResult.getRequests().get("ephemeral-storage").toString());

    Assertions.assertEquals(result.getLimits().get("cpu"), ephemeralResult.getLimits().get("cpu"));
    Assertions.assertEquals(result.getLimits().get("memory"), ephemeralResult.getLimits().get("memory"));
    Assertions.assertEquals("10Gi", ephemeralResult.getLimits().get("ephemeral-storage").toString());

    // we should also preserve additional properties
    container.getResources().setAdditionalProperty("additional", "some-value");
    ResourceRequirements additionalProperties = K8sTaskAdapter.getResourceRequirements(
        container.getResources(),
        100,
        1000
    );
    Assertions.assertEquals(1, additionalProperties.getAdditionalProperties().size());
  }
}
