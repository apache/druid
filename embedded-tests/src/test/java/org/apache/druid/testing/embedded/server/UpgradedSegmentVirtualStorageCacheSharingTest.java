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

package org.apache.druid.testing.embedded.server;

import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.file.PartialSegmentFileMapperV10;
import org.apache.druid.server.metrics.StorageMonitor;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.junit.jupiter.api.Assertions;

import java.io.File;

/**
 * {@link UpgradedSegmentCacheSharingTest} for a Historical with virtual storage and partial downloads, which fetches
 * the parts of a segment that a query needs at the time it needs them.
 */
public class UpgradedSegmentVirtualStorageCacheSharingTest extends UpgradedSegmentCacheSharingTest
{
  private long loadsBeforeUpgrade;
  private long hitsBeforeUpgrade;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    historical.addProperty("druid.segmentCache.virtualStorage", "true")
              .addProperty("druid.segmentCache.virtualStoragePartialDownloadsEnabled", "true")
              .addProperty("druid.segmentCache.virtualStorageMetadataReservationEstimate", "2048")
              .addProperty("druid.server.maxSize", String.valueOf(100L * 1024 * 1024));

    return super.createCluster()
                // partial downloads are for segments in the V10 format, and local deep storage keeps those unzipped,
                // which is what makes it possible to fetch a part of one
                .addCommonProperty("druid.indexer.task.buildV10", "true")
                .addCommonProperty("druid.storage.type", "local");
  }

  @Override
  protected void verifyFilesOfServedSegment(File directory)
  {
    Assertions.assertTrue(
        PartialSegmentFileMapperV10.isPartialSegmentLayout(directory, IndexIO.V10_FILE_NAME),
        directory + " should have the files of a partially downloaded segment"
    );
  }

  @Override
  protected void verifyStorageMetricsBeforeUpgrade()
  {
    // the query for the appended segment had the Historical fetch the parts of it that the query reads
    loadsBeforeUpgrade = countQuiescent(StorageMonitor.VSF_LOAD_BEGIN_COUNT);
    hitsBeforeUpgrade = countQuiescent(StorageMonitor.VSF_HIT_COUNT);
    Assertions.assertTrue(loadsBeforeUpgrade > 0);
  }

  @Override
  protected void verifyStorageMetricsAfterUpgradedSegmentIsQueried()
  {
    // the query for the upgraded segment found those parts in the cache, and had nothing fetched
    Assertions.assertEquals(loadsBeforeUpgrade, countQuiescent(StorageMonitor.VSF_LOAD_BEGIN_COUNT));
    Assertions.assertTrue(countQuiescent(StorageMonitor.VSF_HIT_COUNT) > hitsBeforeUpgrade);
  }

  @Override
  protected void verifyStorageMetricsAfterAppendedSegmentIsDropped()
  {
    // the segment that the REPLACE task wrote has been queried since, and its parts did have to be fetched
    Assertions.assertTrue(countQuiescent(StorageMonitor.VSF_LOAD_BEGIN_COUNT) > loadsBeforeUpgrade);
  }
}
