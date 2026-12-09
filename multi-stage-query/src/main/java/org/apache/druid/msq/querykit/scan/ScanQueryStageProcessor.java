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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.google.common.base.Preconditions;
import org.apache.druid.collections.ResourceHolder;
import org.apache.druid.frame.channel.WritableFrameChannel;
import org.apache.druid.frame.processor.FrameProcessor;
import org.apache.druid.frame.write.FrameWriterFactory;
import org.apache.druid.msq.exec.FrameContext;
import org.apache.druid.msq.querykit.BaseLeafStageProcessor;
import org.apache.druid.msq.querykit.InputNumberDataSource;
import org.apache.druid.msq.querykit.InputPruner;
import org.apache.druid.msq.querykit.ReadableInput;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Druids;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.scan.ScanQueryEngine;
import org.apache.druid.query.spec.QuerySegmentSpec;
import org.apache.druid.query.spec.SpecificSegmentSpec;
import org.apache.druid.segment.CursorBuildSpec;
import org.apache.druid.segment.Segment;
import org.apache.druid.segment.SegmentMapFunction;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.loading.AcquireMode;
import org.apache.druid.sql.calcite.filtration.Filtration;

@JsonTypeName("scan")
public class ScanQueryStageProcessor extends BaseLeafStageProcessor
{
  private final ScanQuery query;

  /**
   * Shared by all the {@link ScanQueryFrameProcessor}s created from this factory. Allows a limited scan to stop reading
   * once rows can no longer contribute to the result. It holds that execution's state, so {@link #execute} may be
   * called at most once per instance.
   */
  private final ScanLimitTracker limitTracker;

  @JsonCreator
  public ScanQueryStageProcessor(@JsonProperty("query") ScanQuery query)
  {
    super(query);
    this.query = Preconditions.checkNotNull(query, "query");
    this.limitTracker = ScanLimitTracker.create(query);
  }

  public static ScanQueryStageProcessor makeScanStageProcessor(
      VirtualColumns virtualColumns,
      RowSignature signature,
      DimFilter dimFilter)
  {
    Filtration filtration = Filtration.create(dimFilter).optimizeFilterOnly(signature);
    DimFilter newFilter = filtration.getDimFilter();

    ScanQuery scanQuery = Druids.newScanQueryBuilder()
        .dataSource(new InputNumberDataSource(0))
        .intervals(QuerySegmentSpec.ETERNITY)
        .filters(newFilter)
        .virtualColumns(virtualColumns)
        .columns(signature.getColumnNames())
        .columnTypes(signature.getColumnTypes())
        .build();
    return new ScanQueryStageProcessor(scanQuery);
  }

  public static ScanQueryStageProcessor makeSegmentMapFnProcessor(RowSignature signature, DataSource dataSource)
  {
    ScanQuery scanQuery = Druids.newScanQueryBuilder()
        .dataSource(dataSource)
        .intervals(QuerySegmentSpec.ETERNITY)
        .columns(signature.getColumnNames())
        .columnTypes(signature.getColumnTypes())
        .build();
    return new ScanQueryStageProcessor(scanQuery);
  }

  @JsonProperty
  public ScanQuery getQuery()
  {
    return query;
  }

  @Override
  protected FrameProcessor<Object> makeProcessor(
      ReadableInput baseInput,
      SegmentMapFunction segmentMapFn,
      ResourceHolder<WritableFrameChannel> outputChannelHolder,
      ResourceHolder<FrameWriterFactory> frameWriterFactoryHolder,
      FrameContext frameContext
  )
  {
    return new ScanQueryFrameProcessor(
        query,
        limitTracker,
        frameContext.jsonMapper(),
        baseInput,
        segmentMapFn,
        outputChannelHolder,
        frameWriterFactoryHolder
    );
  }

  @Override
  protected InputPruner getInputPruner()
  {
    return limitTracker;
  }

  @Override
  protected CursorBuildSpec makePrefetchCursorBuildSpec(final Segment mappedSegment, final SegmentDescriptor descriptor)
  {
    // The spec that ScanQueryFrameProcessor.runWithSegment builds its cursor with.
    return ScanQueryEngine.makeCursorBuildSpec(query.withQuerySegmentSpec(new SpecificSegmentSpec(descriptor)), null);
  }

  @Override
  protected AcquireMode getDefaultAcquireMode()
  {
    // Scan reads segments through the async cursor API, so acquire them partially: only the columns the query
    // touches are downloaded.
    return AcquireMode.PARTIAL;
  }

  @Override
  public boolean usesProcessingBuffers()
  {
    return false;
  }
}
