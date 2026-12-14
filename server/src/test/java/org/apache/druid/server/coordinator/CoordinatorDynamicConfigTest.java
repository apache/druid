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

package org.apache.druid.server.coordinator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.error.DruidException;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.server.http.SegmentLoadingMode;
import org.apache.druid.utils.JvmUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.util.Map;
import java.util.Set;

public class CoordinatorDynamicConfigTest
{
  private static final int EXPECTED_DEFAULT_MAX_SEGMENTS_IN_NODE_LOADING_QUEUE = 500;

  private final ObjectMapper mapper = TestHelper.makeJsonMapper();

  @Test
  public void testSerde() throws Exception
  {
    String jsonStr = "{\n"
                     + "  \"millisToWaitBeforeDeleting\": 1,\n"
                     + "  \"maxSegmentsToMove\": 1,\n"
                     + "  \"replicantLifetime\": 1,\n"
                     + "  \"replicationThrottleLimit\": 1,\n"
                     + "  \"balancerComputeThreads\": 2, \n"
                     + "  \"killDataSourceWhitelist\": [\"test1\",\"test2\"],\n"
                     + "  \"killTaskSlotRatio\": 0.15,\n"
                     + "  \"maxKillTaskSlots\": 2,\n"
                     + "  \"maxSegmentsInNodeLoadingQueue\": 1,\n"
                     + "  \"decommissioningNodes\": [\"host1\", \"host2\"],\n"
                     + "  \"pauseCoordination\": false,\n"
                     + "  \"replicateAfterLoadTimeout\": false,\n"
                     + "  \"turboLoadingNodes\":[\"host1\", \"host3\"],\n"
                     + "  \"cloneServers\":{\"host5\": \"host6\"}\n"
                     + "}\n";

    CoordinatorDynamicConfig actual = mapper.readValue(
        mapper.writeValueAsString(
            mapper.readValue(
                jsonStr,
                CoordinatorDynamicConfig.class
            )
        ),
        CoordinatorDynamicConfig.class
    );
    ImmutableSet<String> decommissioning = ImmutableSet.of("host1", "host2");
    ImmutableSet<String> whitelist = ImmutableSet.of("test1", "test2");
    ImmutableSet<String> turboLoadingNodes = ImmutableSet.of("host1", "host3");
    ImmutableMap<String, String> cloneServers = ImmutableMap.of("host5", "host6");
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.15,
        2,
        1,
        decommissioning,
        false,
        false,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().withDecommissioningNodes(ImmutableSet.of("host1")).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.15,
        2,
        1,
        ImmutableSet.of("host1"),
        false,
        false,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.15,
        2,
        1,
        ImmutableSet.of("host1"),
        false,
        false,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().withPauseCoordination(true).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.15,
        2,
        1,
        ImmutableSet.of("host1"),
        true,
        false,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().withReplicateAfterLoadTimeout(true).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.15,
        2,
        1,
        ImmutableSet.of("host1"),
        true,
        true,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.15,
        2,
        1,
        ImmutableSet.of("host1"),
        true,
        true,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().withKillTaskSlotRatio(0.1).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        2,
        1,
        ImmutableSet.of("host1"),
        true,
        true,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().withMaxKillTaskSlots(5).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        5,
        1,
        ImmutableSet.of("host1"),
        true,
        true,
        turboLoadingNodes,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder()
                                     .withTurboLoadingNodes(ImmutableSet.of("host3"))
                                     .withCloneServers(ImmutableMap.of("host3", "host4")).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        5,
        1,
        ImmutableSet.of("host1"),
        true,
        true,
        ImmutableSet.of("host3"),
        ImmutableMap.of("host3", "host4")
    );
  }

  @Test
  public void testDeserializationWithUnknownProperties() throws Exception
  {
    String jsonStr = "{\n"
                     + "  \"unknownProperty\": 2, \n"
                     + "  \"maxSegmentsInNodeLoadingQueue\": 15\n"
                     + "}\n";

    CoordinatorDynamicConfig dynamicConfig
        = mapper.readValue(jsonStr, CoordinatorDynamicConfig.class);
    Assertions.assertEquals(15, dynamicConfig.getMaxSegmentsInNodeLoadingQueue());
  }

  @Test
  public void testConstructorWithNullsShouldKillUnusedSegmentsInAllDataSources()
  {
    CoordinatorDynamicConfig config = new CoordinatorDynamicConfig(
        1,
        1,
        1,
        2,
        10,
        null,
        null,
        null,
        null,
        null,
        ImmutableSet.of("host1"),
        true,
        true,
        false,
        false,
        null,
        ImmutableSet.of("host1"),
        null,
        null,
        null,
        null,
        null
    );
    Assertions.assertTrue(config.getSpecificDataSourcesToKillUnusedSegmentsIn().isEmpty());
  }

  @Test
  public void testConstructorWithSpecificDataSourcesToKillShouldNotKillUnusedSegmentsInAllDatasources()
  {
    CoordinatorDynamicConfig config = new CoordinatorDynamicConfig(
        1,
        1,
        1,
        2,
        10,
        ImmutableSet.of("test1"),
        null,
        null,
        null,
        null,
        ImmutableSet.of("host1"),
        true,
        true,
        false,
        false,
        null,
        ImmutableSet.of("host1"),
        null,
        null,
        null,
        null,
        null
    );
    Assertions.assertEquals(ImmutableSet.of("test1"), config.getSpecificDataSourcesToKillUnusedSegmentsIn());
  }

  @Test
  public void testDecommissioningParametersBackwardCompatibility() throws Exception
  {
    String jsonStr = "{\n"
                     + "  \"millisToWaitBeforeDeleting\": 1,\n"
                     + "  \"maxSegmentsToMove\": 1,\n"
                     + "  \"replicantLifetime\": 1,\n"
                     + "  \"replicationThrottleLimit\": 1,\n"
                     + "  \"balancerComputeThreads\": 2, \n"
                     + "  \"killDataSourceWhitelist\": [\"test1\",\"test2\"],\n"
                     + "  \"maxSegmentsInNodeLoadingQueue\": 1,\n"
                     + "  \"turboLoadingNodes\": [\"host3\",\"host4\"],\n"
                     + "  \"cloneServers\": {\"host3\":\"host4\", \"host5\":\"host6\"}\n"
                     + "}\n";

    CoordinatorDynamicConfig actual = mapper.readValue(
        mapper.writeValueAsString(
            mapper.readValue(
                jsonStr,
                CoordinatorDynamicConfig.class
            )
        ),
        CoordinatorDynamicConfig.class
    );
    ImmutableSet<String> decommissioning = ImmutableSet.of();
    ImmutableSet<String> whitelist = ImmutableSet.of("test1", "test2");
    ImmutableSet<String> turboLoading = ImmutableSet.of("host3", "host4");
    ImmutableMap<String, String> cloneServers = ImmutableMap.of("host3", "host4", "host5", "host6");
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        Integer.MAX_VALUE,
        1,
        decommissioning,
        false,
        false,
        turboLoading,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().withDecommissioningNodes(ImmutableSet.of("host1")).build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        Integer.MAX_VALUE,
        1,
        ImmutableSet.of("host1"),
        false,
        false,
        turboLoading,
        cloneServers
    );

    actual = CoordinatorDynamicConfig.builder().build(actual);
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        Integer.MAX_VALUE,
        1,
        ImmutableSet.of("host1"),
        false,
        false,
        turboLoading,
        cloneServers
    );
  }

  @Test
  public void testSerdeWithStringInKillDataSourceWhitelist() throws Exception
  {
    String jsonStr = "{\n"
                     + "  \"millisToWaitBeforeDeleting\": 1,\n"
                     + "  \"maxSegmentsToMove\": 1,\n"
                     + "  \"replicantLifetime\": 1,\n"
                     + "  \"replicationThrottleLimit\": 1,\n"
                     + "  \"balancerComputeThreads\": 2, \n"
                     + "  \"killDataSourceWhitelist\": \"test1, test2\", \n"
                     + "  \"maxSegmentsInNodeLoadingQueue\": 1\n"
                     + "}\n";

    CoordinatorDynamicConfig actual = mapper.readValue(
        mapper.writeValueAsString(
            mapper.readValue(
                jsonStr,
                CoordinatorDynamicConfig.class
            )
        ),
        CoordinatorDynamicConfig.class
    );
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        ImmutableSet.of("test1", "test2"),
        0.1,
        Integer.MAX_VALUE,
        1,
        ImmutableSet.of(),
        false,
        false,
        ImmutableSet.of(),
        ImmutableMap.of()
    );
  }

  @Test
  public void testHandleMissingPercentOfSegmentsToConsiderPerMove() throws Exception
  {
    String jsonStr = "{\n"
                     + "  \"millisToWaitBeforeDeleting\": 1,\n"
                     + "  \"maxSegmentsToMove\": 1,\n"
                     + "  \"replicantLifetime\": 1,\n"
                     + "  \"replicationThrottleLimit\": 1,\n"
                     + "  \"balancerComputeThreads\": 2, \n"
                     + "  \"killDataSourceWhitelist\": [\"test1\",\"test2\"],\n"
                     + "  \"maxSegmentsInNodeLoadingQueue\": 1,\n"
                     + "  \"decommissioningNodes\": [\"host1\", \"host2\"],\n"
                     + "  \"pauseCoordination\": false\n"
                     + "}\n";
    CoordinatorDynamicConfig actual = mapper.readValue(
        mapper.writeValueAsString(
            mapper.readValue(jsonStr, CoordinatorDynamicConfig.class)
        ),
        CoordinatorDynamicConfig.class
    );
    ImmutableSet<String> decommissioning = ImmutableSet.of("host1", "host2");
    ImmutableSet<String> whitelist = ImmutableSet.of("test1", "test2");
    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        whitelist,
        0.1,
        Integer.MAX_VALUE,
        1,
        decommissioning,
        false,
        false,
        ImmutableSet.of(),
        ImmutableMap.of()
    );
  }

  @Test
  public void testDeserializeWithoutMaxSegmentsInNodeLoadingQueue() throws Exception
  {
    String jsonStr = "{\n"
                     + "  \"millisToWaitBeforeDeleting\": 1,\n"
                     + "  \"maxSegmentsToMove\": 1,\n"
                     + "  \"replicantLifetime\": 1,\n"
                     + "  \"replicationThrottleLimit\": 1,\n"
                     + "  \"balancerComputeThreads\": 2\n"
                     + "}\n";

    CoordinatorDynamicConfig actual = mapper.readValue(
        mapper.writeValueAsString(
            mapper.readValue(jsonStr, CoordinatorDynamicConfig.class)
        ),
        CoordinatorDynamicConfig.class
    );

    assertConfig(
        actual,
        1,
        1,
        1,
        1,
        2,
        ImmutableSet.of(),
        0.1,
        Integer.MAX_VALUE,
        EXPECTED_DEFAULT_MAX_SEGMENTS_IN_NODE_LOADING_QUEUE,
        ImmutableSet.of(),
        false,
        false,
        ImmutableSet.of(),
        ImmutableMap.of()
    );
  }

  @Test
  public void testBuilderDefaults()
  {
    CoordinatorDynamicConfig defaultConfig = CoordinatorDynamicConfig.builder().build();
    ImmutableSet<String> emptyList = ImmutableSet.of();
    assertConfig(
        defaultConfig,
        900000,
        100,
        15,
        500,
        getDefaultNumBalancerThreads(),
        emptyList,
        0.1,
        Integer.MAX_VALUE,
        EXPECTED_DEFAULT_MAX_SEGMENTS_IN_NODE_LOADING_QUEUE,
        emptyList,
        false,
        false,
        ImmutableSet.of(),
        ImmutableMap.of()
    );
  }

  @Test
  public void testBuilderWithDefaultSpecificDataSourcesToKillUnusedSegmentsInSpecified()
  {
    CoordinatorDynamicConfig defaultConfig =
        CoordinatorDynamicConfig.builder()
                                .withSpecificDataSourcesToKillUnusedSegmentsIn(ImmutableSet.of("DATASOURCE"))
                                .build();
    CoordinatorDynamicConfig config = CoordinatorDynamicConfig.builder().build(defaultConfig);
    assertConfig(
        config,
        900000,
        100,
        15,
        500,
        getDefaultNumBalancerThreads(),
        ImmutableSet.of("DATASOURCE"),
        0.1,
        Integer.MAX_VALUE,
        EXPECTED_DEFAULT_MAX_SEGMENTS_IN_NODE_LOADING_QUEUE,
        ImmutableSet.of(),
        false,
        false,
        ImmutableSet.of(),
        ImmutableMap.of()
    );
  }

  @Test
  public void testUpdate()
  {
    CoordinatorDynamicConfig current = CoordinatorDynamicConfig
        .builder()
        .withSpecificDataSourcesToKillUnusedSegmentsIn(ImmutableSet.of("x"))
        .build();

    Assertions.assertEquals(
        current,
        CoordinatorDynamicConfig.builder().build(current)
    );
  }

  @Test
  public void testTurboLoadingNodes()
  {
    CoordinatorDynamicConfig config = CoordinatorDynamicConfig
        .builder()
        .withTurboLoadingNodes(ImmutableSet.of("localhost:8083"))
        .build();

    Assertions.assertEquals(SegmentLoadingMode.NORMAL, config.getLoadingModeForServer("localhost:8082"));
    Assertions.assertEquals(SegmentLoadingMode.TURBO, config.getLoadingModeForServer("localhost:8083"));
  }

  @Test
  public void testEqualsAndHashCode()
  {
    CoordinatorDynamicConfig config1 = CoordinatorDynamicConfig.builder().build();
    CoordinatorDynamicConfig config2 = CoordinatorDynamicConfig.builder().build();
    Assertions.assertEquals(config1, config2);
    Assertions.assertEquals(config1.hashCode(), config2.hashCode());
  }

  private void assertConfig(
      CoordinatorDynamicConfig config,
      long expectedLeadingTimeMillisBeforeCanMarkAsUnusedOvershadowedSegments,
      int expectedMaxSegmentsToMove,
      int expectedReplicantLifetime,
      int expectedReplicationThrottleLimit,
      int expectedBalancerComputeThreads,
      Set<String> expectedSpecificDataSourcesToKillUnusedSegmentsIn,
      Double expectedKillTaskSlotRatio,
      @Nullable Integer expectedMaxKillTaskSlots,
      int expectedMaxSegmentsInNodeLoadingQueue,
      Set<String> decommissioningNodes,
      boolean pauseCoordination,
      boolean replicateAfterLoadTimeout,
      Set<String> turboLoadingNodes,
      Map<String, String> cloneServers
  )
  {
    Assertions.assertEquals(
        expectedLeadingTimeMillisBeforeCanMarkAsUnusedOvershadowedSegments,
        config.getMarkSegmentAsUnusedDelayMillis()
    );
    Assertions.assertEquals(expectedMaxSegmentsToMove, config.getMaxSegmentsToMove());
    Assertions.assertEquals(expectedReplicantLifetime, config.getReplicantLifetime());
    Assertions.assertEquals(expectedReplicationThrottleLimit, config.getReplicationThrottleLimit());
    Assertions.assertEquals(expectedBalancerComputeThreads, config.getBalancerComputeThreads());
    Assertions.assertEquals(
        expectedSpecificDataSourcesToKillUnusedSegmentsIn,
        config.getSpecificDataSourcesToKillUnusedSegmentsIn()
    );
    Assertions.assertEquals(expectedKillTaskSlotRatio, config.getKillTaskSlotRatio(), 0.001);
    Assertions.assertEquals((int) expectedMaxKillTaskSlots, config.getMaxKillTaskSlots());
    Assertions.assertEquals(expectedMaxSegmentsInNodeLoadingQueue, config.getMaxSegmentsInNodeLoadingQueue());
    Assertions.assertEquals(decommissioningNodes, config.getDecommissioningNodes());
    Assertions.assertEquals(pauseCoordination, config.getPauseCoordination());
    Assertions.assertEquals(replicateAfterLoadTimeout, config.getReplicateAfterLoadTimeout());
    Assertions.assertEquals(turboLoadingNodes, config.getTurboLoadingNodes());
    Assertions.assertEquals(cloneServers, config.getCloneServers());
  }

  private static int getDefaultNumBalancerThreads()
  {
    return Math.max(1, JvmUtils.getRuntimeInfo().getAvailableProcessors() / 2);
  }

  @Test
  public void testMarkOvershadowedSegmentsUnusedLimits() throws Exception
  {
    final CoordinatorDynamicConfig defaultConfig = CoordinatorDynamicConfig.builder().build();
    Assertions.assertEquals(50_000, defaultConfig.getMaxOvershadowedSegmentsToMarkUnusedPerRun());
    Assertions.assertEquals(5_000, defaultConfig.getMarkOvershadowedSegmentsUnusedBatchSize());

    final String jsonStr = "{\n"
                           + "  \"maxOvershadowedSegmentsToMarkUnusedPerRun\": 100,\n"
                           + "  \"markOvershadowedSegmentsUnusedBatchSize\": 10\n"
                           + "}\n";
    final CoordinatorDynamicConfig config = mapper.readValue(
        mapper.writeValueAsString(mapper.readValue(jsonStr, CoordinatorDynamicConfig.class)),
        CoordinatorDynamicConfig.class
    );
    Assertions.assertEquals(100, config.getMaxOvershadowedSegmentsToMarkUnusedPerRun());
    Assertions.assertEquals(10, config.getMarkOvershadowedSegmentsUnusedBatchSize());

    // build(defaults) retains values that are not overridden
    final CoordinatorDynamicConfig updated = CoordinatorDynamicConfig
        .builder()
        .withMarkOvershadowedSegmentsUnusedBatchSize(20)
        .build(config);
    Assertions.assertEquals(100, updated.getMaxOvershadowedSegmentsToMarkUnusedPerRun());
    Assertions.assertEquals(20, updated.getMarkOvershadowedSegmentsUnusedBatchSize());
  }

  @Test
  public void testMarkOvershadowedSegmentsUnusedLimitsMustBePositive()
  {
    final DruidException perRunException = Assertions.assertThrows(
        DruidException.class,
        () -> CoordinatorDynamicConfig.builder().withMaxOvershadowedSegmentsToMarkUnusedPerRun(0).build()
    );
    Assertions.assertTrue(
        perRunException.getMessage().contains("maxOvershadowedSegmentsToMarkUnusedPerRun [0] is invalid")
    );

    final DruidException batchSizeException = Assertions.assertThrows(
        DruidException.class,
        () -> CoordinatorDynamicConfig.builder().withMarkOvershadowedSegmentsUnusedBatchSize(-1).build()
    );
    Assertions.assertTrue(
        batchSizeException.getMessage().contains("markOvershadowedSegmentsUnusedBatchSize [-1] is invalid")
    );
  }

  @Test
  public void testHistoricalTierAliases() throws Exception
  {
    // Basic set and get via builder
    Map<String, Set<String>> aliases = Map.of(
        "hot", Set.of("hot_1", "hot_2"),
        "cold", Set.of("cold_1")
    );
    CoordinatorDynamicConfig config = CoordinatorDynamicConfig.builder()
                                                              .withHistoricalTierAliases(aliases)
                                                              .build();
    Assertions.assertEquals(aliases, config.getHistoricalTierAliases());

    // build(defaults) propagates aliases when not overridden
    CoordinatorDynamicConfig updated = CoordinatorDynamicConfig.builder().build(config);
    Assertions.assertEquals(aliases, updated.getHistoricalTierAliases());

    // Serde roundtrip with duplicate values in the JSON array — duplicates must be deduplicated
    String jsonWithDupes = "{"
                           + "\"historicalTierAliases\": {"
                           + "  \"hot\": [\"hot_1\", \"hot_2\", \"hot_1\"]"
                           + "}"
                           + "}";
    CoordinatorDynamicConfig deserialized = mapper.readValue(
        mapper.writeValueAsString(mapper.readValue(jsonWithDupes, CoordinatorDynamicConfig.class)),
        CoordinatorDynamicConfig.class
    );
    Assertions.assertEquals(Set.of("hot_1", "hot_2"), deserialized.getHistoricalTierAliases().get("hot"));

    // Absent field defaults to empty map
    CoordinatorDynamicConfig defaultConfig = CoordinatorDynamicConfig.builder().build();
    Assertions.assertEquals(Map.of(), defaultConfig.getHistoricalTierAliases());
  }

  @Test
  public void testHistoricalTierAliasesNoCycle()
  {
    Map<String, Set<String>> aliases = Map.of(
        "hot", Set.of("hot", "hot_2"),
        "cold", Set.of("cold_1"),
        "another", Set.of("hot")
    );

    DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> CoordinatorDynamicConfig.builder().withHistoricalTierAliases(aliases).build()
    );
    Assertions.assertTrue(exception.getMessage().contains("A virtual tier alias cannot be a physical tier."), "Throws correct virtual tier alias message");
  }

  @Test
  public void testHistoricalTierAliasesRejectsTierInMultipleAliases()
  {
    Map<String, Set<String>> aliases = Map.of(
        "hot", Set.of("tier_1", "tier_2"),
        "warm", Set.of("tier_2", "tier_3")
    );

    DruidException exception = Assertions.assertThrows(
        DruidException.class,
        () -> CoordinatorDynamicConfig.builder().withHistoricalTierAliases(aliases).build()
    );
    Assertions.assertTrue(
        exception.getMessage().contains("cannot belong to more than one alias"),
        "Throws correct multi-alias message"
    );
    Assertions.assertTrue(
        exception.getMessage().contains("tier_2"),
        "Names the offending tier"
    );
  }

  @Test
  public void testGetTierToAliasName()
  {
    Map<String, Set<String>> aliases = Map.of(
        "hot", Set.of("hot_1", "hot_2"),
        "cold", Set.of("cold_1")
    );
    CoordinatorDynamicConfig config = CoordinatorDynamicConfig.builder()
                                                              .withHistoricalTierAliases(aliases)
                                                              .build();

    Map<String, String> expected = Map.of(
        "hot_1", "hot",
        "hot_2", "hot",
        "cold_1", "cold"
    );
    Assertions.assertEquals(expected, config.getTierToAliasName());

    // No aliases configured -> empty reverse map
    Assertions.assertEquals(Map.of(), CoordinatorDynamicConfig.builder().build().getTierToAliasName());
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(CoordinatorDynamicConfig.class)
                  .withIgnoredFields("validDebugDimensions", "tierToAliasName")
                  .usingGetClass()
                  .verify();
  }
}
