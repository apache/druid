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

package org.apache.druid.indexing.common.actions;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.overlord.LockResult;
import org.apache.druid.indexing.overlord.SegmentPublishResult;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.segment.realtime.appenderator.SegmentIdWithShardSpec;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TaskActionReturnTypeReferenceTest
{
  @Test
  public void testReturnTypeReferencesResolveToExpectedTypes()
  {
    final TypeFactory typeFactory = DefaultObjectMapper.INSTANCE.getTypeFactory();
    final Map<Class<? extends TaskAction<?>>, JavaType> expectedTypes =
        ImmutableMap.<Class<? extends TaskAction<?>>, JavaType>builder()
            .put(CheckPointDataSourceMetadataAction.class, typeFactory.constructType(Boolean.class))
            .put(LockListAction.class, typeFactory.constructCollectionType(List.class, TaskLock.class))
            .put(LockReleaseAction.class, typeFactory.constructType(Void.class))
            .put(MarkSegmentToUpgradeAction.class, typeFactory.constructType(Integer.class))
            .put(MarkSegmentsAsUnusedAction.class, typeFactory.constructType(Integer.class))
            .put(ResetDataSourceMetadataAction.class, typeFactory.constructType(Boolean.class))
            .put(RetrieveSegmentsByIdAction.class, typeFactory.constructCollectionType(Set.class, DataSegment.class))
            .put(RetrieveUnusedSegmentsAction.class, typeFactory.constructCollectionType(List.class, DataSegment.class))
            .put(
                RetrieveUpgradedFromSegmentIdsAction.class,
                typeFactory.constructType(UpgradedFromSegmentsResponse.class)
            )
            .put(
                RetrieveUpgradedToSegmentIdsAction.class,
                typeFactory.constructType(UpgradedToSegmentsResponse.class)
            )
            .put(
                RetrieveUsedSegmentsAction.class,
                typeFactory.constructCollectionType(Collection.class, DataSegment.class)
            )
            .put(SegmentAllocateAction.class, typeFactory.constructType(SegmentIdWithShardSpec.class))
            .put(SegmentLockAcquireAction.class, typeFactory.constructType(LockResult.class))
            .put(SegmentLockTryAcquireAction.class, typeFactory.constructCollectionType(List.class, LockResult.class))
            .put(SegmentMetadataUpdateAction.class, typeFactory.constructType(Void.class))
            .put(SegmentNukeAction.class, typeFactory.constructType(Integer.class))
            .put(SegmentTransactionalAppendAction.class, typeFactory.constructType(SegmentPublishResult.class))
            .put(SegmentTransactionalInsertAction.class, typeFactory.constructType(SegmentPublishResult.class))
            .put(SegmentTransactionalReplaceAction.class, typeFactory.constructType(SegmentPublishResult.class))
            .put(TimeChunkLockAcquireAction.class, typeFactory.constructType(TaskLock.class))
            .put(TimeChunkLockTryAcquireAction.class, typeFactory.constructType(TaskLock.class))
            .put(UpdateLocationAction.class, typeFactory.constructType(Void.class))
            .put(UpdateStatusAction.class, typeFactory.constructType(Void.class))
            .build();

    for (final Map.Entry<Class<? extends TaskAction<?>>, JavaType> entry : expectedTypes.entrySet()) {
      final Class<? extends TaskAction<?>> actionClass = entry.getKey();
      final TaskAction<?> action = Mockito.mock(actionClass, Mockito.CALLS_REAL_METHODS);
      Assertions.assertSame(
          action.getReturnTypeReference(),
          action.getReturnTypeReference(),
          actionClass.getSimpleName()
      );
      final JavaType resolvedType = typeFactory.constructType(action.getReturnTypeReference());
      Assertions.assertEquals(entry.getValue(), resolvedType, actionClass.getSimpleName());
    }
  }
}
