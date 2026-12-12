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

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

public class TaskActionReturnTypeReferenceTest
{
  @Test
  public void testReturnTypeReferencesAreCached()
  {
    final List<Class<? extends TaskAction<?>>> actionClasses = List.of(
        CheckPointDataSourceMetadataAction.class,
        LockListAction.class,
        LockReleaseAction.class,
        MarkSegmentToUpgradeAction.class,
        MarkSegmentsAsUnusedAction.class,
        ResetDataSourceMetadataAction.class,
        RetrieveSegmentsByIdAction.class,
        RetrieveUnusedSegmentsAction.class,
        RetrieveUpgradedFromSegmentIdsAction.class,
        RetrieveUpgradedToSegmentIdsAction.class,
        RetrieveUsedSegmentsAction.class,
        SegmentAllocateAction.class,
        SegmentLockAcquireAction.class,
        SegmentLockTryAcquireAction.class,
        SegmentMetadataUpdateAction.class,
        SegmentNukeAction.class,
        SegmentTransactionalAppendAction.class,
        SegmentTransactionalInsertAction.class,
        SegmentTransactionalReplaceAction.class,
        TimeChunkLockAcquireAction.class,
        TimeChunkLockTryAcquireAction.class,
        UpdateLocationAction.class,
        UpdateStatusAction.class
    );

    for (final Class<? extends TaskAction<?>> actionClass : actionClasses) {
      final TaskAction<?> action = Mockito.mock(actionClass, Mockito.CALLS_REAL_METHODS);
      final TypeReference<?> first = action.getReturnTypeReference();
      final TypeReference<?> second = action.getReturnTypeReference();
      Assertions.assertNotNull(first, actionClass.getSimpleName());
      Assertions.assertSame(first, second, actionClass.getSimpleName());
    }
  }
}
