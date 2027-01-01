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

package org.apache.druid.k8s.overlord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that {@code distribution/docker/peon.sh} sets the properties the Overlord passes to task pods again after
 * {@code DRUID_CONFIG_overlord} replaces {@code runtime.properties}. The {@code customTemplateAdapter} passes them only
 * as environment variables, so they would otherwise be lost.
 */
public class PeonShellRequiredPropertiesTest
{
  /**
   * Maven runs tests with CWD set to the module directory, so this resolves
   * to the repository's {@code distribution/docker/peon.sh}.
   */
  private static final Path PEON_SH = Paths.get("../../distribution/docker/peon.sh");

  /**
   * Exact snippet that {@code peon.sh} contains, so that the tests below cannot drift from the script.
   */
  private static final String SERVICE_CONFIG_SNIPPET =
      "if [ -n \"${SCONFIG}\" ]\n"
      + "then\n"
      + "    cp -f \"${SCONFIG}\" $SERVICE_CONF_DIR/runtime.properties\n"
      + "\n"
      + "    # The copy replaces the properties set from the environment above, so set the ones the Overlord passes again\n"
      + "    if [ -n \"$druid_indexer_runner_type\" ]; then\n"
      + "        setKey $SERVICE druid.indexer.runner.type \"$druid_indexer_runner_type\"\n"
      + "    fi\n"
      + "    if [ -n \"$druid_indexer_task_encapsulatedTask\" ]; then\n"
      + "        setKey $SERVICE druid.indexer.task.encapsulatedTask \"$druid_indexer_task_encapsulatedTask\"\n"
      + "    fi\n"
      + "fi\n";

  /**
   * Stands in for the {@code setKey} function of {@code peon.sh}, which needs GNU sed.
   */
  private static final String SET_KEY_STUB =
      "set -e\n"
      + "SERVICE=overlord\n"
      + "setKey() { printf '%s=%s\\n' \"$2\" \"$3\" >> \"$SERVICE_CONF_DIR/runtime.properties\"; }\n";

  @Test
  public void test_peonShSetsOverlordPropertiesAfterCopyingServiceConfig(@TempDir Path tempDir) throws Exception
  {
    final String properties = copyServiceConfig(
        tempDir,
        Map.of("druid_indexer_runner_type", "k8s", "druid_indexer_task_encapsulatedTask", "true")
    );

    assertEquals(
        "druid.service=druid/peon\n"
        + "druid.indexer.runner.type=k8s\n"
        + "druid.indexer.task.encapsulatedTask=true\n",
        properties
    );
  }

  @Test
  public void test_peonShKeepsServiceConfigWhenEnvironmentVariablesAreUnset(@TempDir Path tempDir) throws Exception
  {
    assertEquals("druid.service=druid/peon\n", copyServiceConfig(tempDir, Map.of()));
  }

  @Test
  public void test_peonShFileContainsServiceConfigSnippet() throws IOException
  {
    assertTrue(
        Files.readString(PEON_SH).contains(SERVICE_CONFIG_SNIPPET),
        "peon.sh must set the Overlord's properties again after copying DRUID_CONFIG_overlord"
    );
  }

  /**
   * Runs the snippet and returns the resulting {@code runtime.properties}.
   */
  private static String copyServiceConfig(Path tempDir, Map<String, String> env) throws Exception
  {
    final Path serviceConfig = Files.writeString(tempDir.resolve("mounted.properties"), "druid.service=druid/peon\n");

    final ProcessBuilder pb = new ProcessBuilder("/bin/sh", "-c", SET_KEY_STUB + SERVICE_CONFIG_SNIPPET);
    pb.environment().remove("druid_indexer_runner_type");
    pb.environment().remove("druid_indexer_task_encapsulatedTask");
    pb.environment().putAll(env);
    pb.environment().put("SCONFIG", serviceConfig.toString());
    pb.environment().put("SERVICE_CONF_DIR", tempDir.toString());
    pb.redirectErrorStream(true);

    final Process p = pb.start();
    final String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertEquals(0, p.waitFor(), "Snippet exited non-zero. Output: " + output);

    return Files.readString(tempDir.resolve("runtime.properties"));
  }
}
