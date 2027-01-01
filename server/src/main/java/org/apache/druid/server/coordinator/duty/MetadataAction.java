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

package org.apache.druid.server.coordinator.duty;

import org.apache.druid.timeline.SegmentId;

import java.util.Set;

/**
 * Contains functional interfaces that are used by a {@link CoordinatorDuty} to
 * perform read or write operations on the metadata store.
 */
public final class MetadataAction
{
  @FunctionalInterface
  public interface DeleteSegments
  {
    /**
     * Marks the given segments of a datasource as unused. The update is not atomic: if it fails
     * partway, some of the segments may already be marked as unused. Failures are not thrown.
     *
     * @param segmentIds IDs of segments that all belong to the given datasource
     * @return Number of segments reported as updated. May be less than the number requested if some
     * segments were not found or if the update failed partway.
     */
    int markSegmentsAsUnused(String datasource, Set<SegmentId> segmentIds);
  }
}
