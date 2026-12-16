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

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Replication status of the segments that are loaded on a single historical server.
 * The coordinator compares the number of loaded replicas of each segment with a minimum value.
 * Only replicas on other historicals count. The replica on the historical itself does not count.
 *
 * @param fullyReplicated         True if each segment on the historical has at least the minimum number of
 *                                loaded replicas on other historicals.
 * @param loadedSegments          Total number of segments that are loaded on the historical.
 * @param underReplicatedSegments Number of segments on the historical that have fewer loaded replicas on other
 *                                historicals than the minimum.
 */
public record HistoricalReplicationStatus(
    @JsonProperty("fullyReplicated") boolean fullyReplicated,
    @JsonProperty("loadedSegments") int loadedSegments,
    @JsonProperty("underReplicatedSegments") int underReplicatedSegments
)
{
}
