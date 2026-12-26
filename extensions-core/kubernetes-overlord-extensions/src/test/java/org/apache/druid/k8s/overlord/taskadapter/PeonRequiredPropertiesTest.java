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

import io.fabric8.kubernetes.api.model.EnvVar;
import org.apache.druid.k8s.overlord.common.DruidK8sConstants;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class PeonRequiredPropertiesTest
{
  @Test
  public void test_resolveRunnerType()
  {
    Assertions.assertEquals("k8s", PeonRequiredProperties.resolveRunnerType(null));
    Assertions.assertEquals("k8s", PeonRequiredProperties.resolveRunnerType(""));
    Assertions.assertEquals("multik8s", PeonRequiredProperties.resolveRunnerType("multik8s"));
  }

  @Test
  public void test_applyToEnv_addsBothWhenAbsent()
  {
    final List<EnvVar> env = new ArrayList<>();
    env.add(new EnvVar("druid_service", "druid/peon", null));

    PeonRequiredProperties.applyToEnv(env, "k8sAndWorker");

    Assertions.assertEquals(
        List.of(
            new EnvVar("druid_service", "druid/peon", null),
            new EnvVar(DruidK8sConstants.ENCAPSULATED_TASK_ENV, "true", null),
            new EnvVar(DruidK8sConstants.RUNNER_TYPE_ENV, "k8sAndWorker", null)
        ),
        env
    );
  }

  @Test
  public void test_applyToEnv_keepsRunnerType_andReplacesEncapsulatedTask()
  {
    final List<EnvVar> env = new ArrayList<>();
    env.add(new EnvVar(DruidK8sConstants.RUNNER_TYPE_ENV, "k8s", null));
    env.add(new EnvVar(DruidK8sConstants.ENCAPSULATED_TASK_ENV, "false", null));

    PeonRequiredProperties.applyToEnv(env, "multik8s");
    // applying twice changes nothing more
    PeonRequiredProperties.applyToEnv(env, "multik8s");

    Assertions.assertEquals(
        List.of(
            new EnvVar(DruidK8sConstants.RUNNER_TYPE_ENV, "k8s", null),
            new EnvVar(DruidK8sConstants.ENCAPSULATED_TASK_ENV, "true", null)
        ),
        env
    );
  }

  @Test
  public void test_applyToJavaOpts_addsBothWhenAbsent()
  {
    final List<String> javaOpts = new ArrayList<>(List.of("-Xmx1g"));

    PeonRequiredProperties.applyToJavaOpts(javaOpts, "k8s");

    Assertions.assertEquals(
        List.of("-Xmx1g", "-Ddruid.indexer.runner.type=k8s", "-Ddruid.indexer.task.encapsulatedTask=true"),
        javaOpts
    );
  }

  @Test
  public void test_applyToJavaOpts_keepsRunnerType_andReplacesEncapsulatedTask()
  {
    final List<String> javaOpts = new ArrayList<>(
        List.of(
            "-Ddruid.indexer.task.encapsulatedTask=false",
            "-Ddruid.indexer.runner.type=k8sAndWorker",
            "-Ddruid.indexer.task.encapsulatedTask=false"
        )
    );

    PeonRequiredProperties.applyToJavaOpts(javaOpts, "multik8s");

    Assertions.assertEquals(
        List.of("-Ddruid.indexer.runner.type=k8sAndWorker", "-Ddruid.indexer.task.encapsulatedTask=true"),
        javaOpts
    );
  }
}
