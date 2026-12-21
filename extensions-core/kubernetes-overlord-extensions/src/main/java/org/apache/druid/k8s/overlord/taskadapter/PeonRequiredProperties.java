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
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.k8s.overlord.common.DruidK8sConstants;

import javax.annotation.Nullable;
import java.util.List;

/**
 * Sets the runtime properties every peon in a task pod needs, so users configure them only on the Overlord:
 * <ul>
 *   <li>{@code druid.indexer.runner.type}: the peon checks that it contains "k8s" to know it has no parent process to
 *   watch. Set to the Overlord's own value, unless the task pod already sets one.</li>
 *   <li>{@code druid.indexer.task.encapsulatedTask}: always {@code true}, because a peon in a task pod that doesn't
 *   report its own status can never succeed.</li>
 * </ul>
 * Env vars become properties only through the startup scripts of the official image, so adapters that control the
 * peon's {@code JAVA_OPTS} also pass them as {@code -D} options.
 */
public final class PeonRequiredProperties
{
  private static final String RUNNER_TYPE_JAVA_OPT_PREFIX = "-D" + DruidK8sConstants.RUNNER_TYPE_PROPERTY + "=";
  private static final String ENCAPSULATED_TASK_JAVA_OPT_PREFIX =
      "-D" + DruidK8sConstants.ENCAPSULATED_TASK_PROPERTY + "=";

  private PeonRequiredProperties()
  {
  }

  public static String resolveRunnerType(@Nullable String overlordRunnerType)
  {
    return overlordRunnerType == null || overlordRunnerType.isEmpty()
           ? DruidK8sConstants.DEFAULT_RUNNER_TYPE
           : overlordRunnerType;
  }

  public static void applyToEnv(List<EnvVar> env, String runnerType)
  {
    env.removeIf(envVar -> DruidK8sConstants.ENCAPSULATED_TASK_ENV.equals(envVar.getName()));
    env.add(
        new EnvVarBuilder()
            .withName(DruidK8sConstants.ENCAPSULATED_TASK_ENV)
            .withValue("true")
            .build()
    );

    if (env.stream().noneMatch(envVar -> DruidK8sConstants.RUNNER_TYPE_ENV.equals(envVar.getName()))) {
      env.add(
          new EnvVarBuilder()
              .withName(DruidK8sConstants.RUNNER_TYPE_ENV)
              .withValue(runnerType)
              .build()
      );
    }
  }

  public static void applyToJavaOpts(List<String> javaOpts, String runnerType)
  {
    if (javaOpts.stream().noneMatch(opt -> opt.startsWith(RUNNER_TYPE_JAVA_OPT_PREFIX))) {
      javaOpts.add(RUNNER_TYPE_JAVA_OPT_PREFIX + runnerType);
    }

    javaOpts.removeIf(opt -> opt.startsWith(ENCAPSULATED_TASK_JAVA_OPT_PREFIX));
    javaOpts.add(StringUtils.format("%strue", ENCAPSULATED_TASK_JAVA_OPT_PREFIX));
  }
}
