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

package org.apache.druid.indexing.common.task;

import org.apache.druid.client.indexing.ClientCompactionTaskGranularitySpec;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.impl.CsvInputFormat;
import org.apache.druid.data.input.impl.DimensionsSpec;
import org.apache.druid.data.input.impl.NewSpatialDimensionSchema;
import org.apache.druid.data.input.impl.StringDimensionSchema;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.LockGranularity;
import org.apache.druid.indexing.common.task.CompactionTaskRunTestCases.CompactionTest;
import org.apache.druid.indexing.common.task.CompactionTaskRunTestCases.Configuration;
import org.apache.druid.indexing.common.task.CompactionTaskRunTestCases.ConfigurationProvider;
import org.apache.druid.indexing.common.task.CompactionTaskRunTestCases.ConfigurationSource;
import org.apache.druid.indexing.common.task.CompactionTaskRunTestCases.Selection;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.CursorHolder;
import org.apache.druid.segment.DataSegmentsWithSchemas;
import org.apache.druid.segment.DimensionSelector;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.loading.SegmentCacheManager;
import org.apache.druid.timeline.DataSegment;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.Stream;

@ConfigurationSource(NativeCompactionTaskRunTest.NativeConfigurations.class)
public class NativeCompactionTaskRunTest extends CompactionTaskRunBase
{
  public static class NativeConfigurations implements ConfigurationProvider
  {
    @Override
    public Stream<Configuration> configurations()
    {
      final List<Configuration> configurations = new ArrayList<>();

      for (final LockGranularity lockGranularity
          : new LockGranularity[]{LockGranularity.TIME_CHUNK, LockGranularity.SEGMENT}) {
        for (final boolean useCentralizedDatasourceSchema : new boolean[]{true}) {
          for (final boolean batchSegmentAllocation : new boolean[]{false, true}) {
            for (final boolean useSegmentMetadataCache : new boolean[]{false, true}) {
              for (final boolean useConcurrentLocks : new boolean[]{false, true}) {
                for (final Interval inputInterval : new Interval[]{TEST_INTERVAL, TEST_INTERVAL_DAY}) {
                  for (final Granularity segmentGranularity
                      : new Granularity[]{null, Granularities.HOUR, Granularities.SIX_HOUR}) {
                    configurations.add(
                        new Configuration(
                            lockGranularity,
                            useCentralizedDatasourceSchema,
                            batchSegmentAllocation,
                            useSegmentMetadataCache,
                            useConcurrentLocks,
                            inputInterval,
                            segmentGranularity
                        )
                    );
                  }
                }
              }
            }
          }
        }
      }
      return configurations.stream();
    }
  }

  @Override
  protected CompactionTask.Builder compactionTaskBuilder(ClientCompactionTaskGranularitySpec granularitySpec)
  {
    return new CompactionTask.Builder(DATA_SOURCE, segmentCacheManagerFactory)
        .compactionRunner(null) // default to native compaction runner
        .granularitySpec(granularitySpec);
  }

  @CompactionTest(Selection.SIX_HOUR_GRANULARITY_AND_TEST_INTERVAL)
  public void testRunBuildsSpatialDimensionFromExistingColumns(Configuration configuration) throws Exception
  {
    startCase(configuration);
    final InputFormat inputFormat = new CsvInputFormat(List.of("ts", "dim", "x", "y", "val"), "|", null, false, 0, null);
    final DimensionsSpec indexDimensions = new DimensionsSpec(
        List.of(new StringDimensionSchema("dim"), new StringDimensionSchema("x"), new StringDimensionSchema("y"))
    );
    final List<String> rows = List.of("2014-01-01T00:00:10Z,a,10,100,1\n", "2014-01-01T01:00:20Z,b,20,110,2\n");
    verifyTaskSuccessRowsAndSchemaMatch(
        runTask(buildIndexTask(DEFAULT_TIMESTAMP_SPEC, indexDimensions, inputFormat, rows, TEST_INTERVAL, false)),
        2
    );

    final DimensionsSpec compactedDimensions = new DimensionsSpec(
        List.of(new StringDimensionSchema("dim"), new NewSpatialDimensionSchema("coordinates", List.of("x", "y")))
    );
    final CompactionTask compactionTask = compactionTaskBuilder(Granularities.SIX_HOUR)
        .interval(TEST_INTERVAL, true)
        .dimensionsSpec(compactedDimensions)
        .build();
    final Pair<TaskStatus, DataSegmentsWithSchemas> resultPair = runTask(compactionTask);
    verifyTaskSuccessRowsAndSchemaMatch(resultPair, 2);

    Assertions.assertEquals(List.of("10,100", "20,110"), readColumn(resultPair.rhs.getSegments(), "coordinates"));
  }

  private List<String> readColumn(Collection<DataSegment> segments, String column) throws Exception
  {
    final SegmentCacheManager segmentCacheManager =
        segmentCacheManagerFactory.manufacturate(temporaryFolder.newFolder(), null, false, false);
    final List<String> values = new ArrayList<>();
    for (DataSegment segment : segments) {
      segmentCacheManager.load(segment);
      try (QueryableIndex index = testUtils.getTestIndexIO().loadIndex(segmentCacheManager.getSegmentFiles(segment));
           CursorHolder cursorHolder =
               new QueryableIndexCursorFactory(index).makeCursorHolder(CursorBuildSpec.FULL_SCAN)) {
        final Cursor cursor = cursorHolder.asCursor();
        final DimensionSelector selector =
            cursor.getColumnSelectorFactory().makeDimensionSelector(DefaultDimensionSpec.of(column));
        while (!cursor.isDone()) {
          values.add((String) selector.getObject());
          cursor.advance();
        }
      }
    }
    return values;
  }
}
