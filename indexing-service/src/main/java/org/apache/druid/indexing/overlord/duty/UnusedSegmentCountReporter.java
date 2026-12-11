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

package org.apache.druid.indexing.overlord.duty;

import com.google.inject.Inject;
import org.apache.druid.indexing.overlord.IndexerMetadataStorageCoordinator;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.query.DruidMetrics;
import org.joda.time.Duration;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Reports the number of unused segments in each datasource once a week.
 */
public class UnusedSegmentCountReporter implements OverlordDuty
{
  private static final Logger log = new Logger(UnusedSegmentCountReporter.class);

  public static final String UNUSED_SEGMENT_COUNT_METRIC = "segment/unused/count";

  private static final Duration PERIOD = Duration.standardDays(7);

  private static final Duration INITIAL_DELAY = Duration.standardMinutes(1);

  private static final int NUM_DATASOURCES_TO_LOG = 10;

  private final IndexerMetadataStorageCoordinator storageCoordinator;
  private final ServiceEmitter emitter;

  @Inject
  public UnusedSegmentCountReporter(
      IndexerMetadataStorageCoordinator storageCoordinator,
      ServiceEmitter emitter
  )
  {
    this.storageCoordinator = storageCoordinator;
    this.emitter = emitter;
  }

  @Override
  public boolean isEnabled()
  {
    return true;
  }

  @Override
  public void run()
  {
    final Map<String, Long> dataSourceToUnusedCount = storageCoordinator.retrieveUnusedSegmentCountPerDatasource();

    long totalUnusedCount = 0;
    for (Map.Entry<String, Long> entry : dataSourceToUnusedCount.entrySet()) {
      totalUnusedCount += entry.getValue();
      emitter.emit(
          ServiceMetricEvent.builder()
                            .setDimension(DruidMetrics.DATASOURCE, entry.getKey())
                            .setMetric(UNUSED_SEGMENT_COUNT_METRIC, entry.getValue())
      );
    }

    final Map<String, Long> topDataSources =
        dataSourceToUnusedCount.entrySet()
                               .stream()
                               .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                               .limit(NUM_DATASOURCES_TO_LOG)
                               .collect(Collectors.toMap(
                                   Map.Entry::getKey,
                                   Map.Entry::getValue,
                                   (a, b) -> a,
                                   LinkedHashMap::new
                               ));

    log.info(
        "Found [%,d] unused segments across [%d] datasources. Top [%d] datasources: %s",
        totalUnusedCount, dataSourceToUnusedCount.size(), topDataSources.size(), topDataSources
    );
  }

  @Override
  public DutySchedule getSchedule()
  {
    return new DutySchedule(PERIOD.getMillis(), INITIAL_DELAY.getMillis());
  }
}
