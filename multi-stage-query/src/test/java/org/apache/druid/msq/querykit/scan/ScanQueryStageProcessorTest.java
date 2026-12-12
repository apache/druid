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

package org.apache.druid.msq.querykit.scan;

import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.msq.querykit.InputNumberDataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryEngine;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.query.spec.SpecificSegmentSpec;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.QueryableIndexSegment;
import org.apache.druid.segment.TestIndex;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.timeline.SegmentId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ScanQueryStageProcessorTest extends InitializedNullHandlingTest
{
  @Test
  public void test_makePrefetchCursorBuildSpec_matchesProcessorCursorSpec()
  {
    final ScanQuery query =
        Druids.newScanQueryBuilder()
              .dataSource(new InputNumberDataSource(0))
              .intervals(QuerySegmentSpec.ETERNITY)
              .filters(new EqualityFilter("market", ColumnType.STRING, "spot", null))
              .columns("__time", "market", "quality")
              .build();
    final ScanQueryStageProcessor processor = new ScanQueryStageProcessor(query);
    final SegmentDescriptor descriptor = new SegmentDescriptor(Intervals.of("2011-01-12/2011-01-14"), "v1", 0);
    final QueryableIndexSegment segment =
        new QueryableIndexSegment(TestIndex.getMMappedTestIndex(), SegmentId.dummy("test"));

    final CursorBuildSpec spec = processor.makePrefetchCursorBuildSpec(segment, descriptor);
    Assertions.assertEquals(
        ScanQueryEngine.makeCursorBuildSpec(query.withQuerySegmentSpec(new SpecificSegmentSpec(descriptor)), null),
        spec
    );
    Assertions.assertEquals(descriptor.getInterval(), spec.getInterval());
  }
}
