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

package org.apache.druid.segment;

import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.timeline.SegmentId;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class SegmentReferenceTest
{
  private static final SegmentDescriptor DESCRIPTOR = new SegmentDescriptor(Intervals.ETERNITY, "v1", 0);

  @Test
  void testCloseClosesAndDropsTheSegment() throws IOException
  {
    final AtomicInteger closes = new AtomicInteger();
    final Segment segment = new Segment()
    {
      @Override
      public SegmentId getId()
      {
        return SegmentId.dummy("test");
      }

      @Override
      public Interval getDataInterval()
      {
        return Intervals.ETERNITY;
      }

      @Override
      public <T> T as(@Nonnull Class<T> clazz)
      {
        return null;
      }

      @Override
      public void close()
      {
        closes.incrementAndGet();
      }
    };
    final SegmentReference reference = new SegmentReference(DESCRIPTOR, Optional.of(segment));

    reference.close();

    Assertions.assertEquals(1, closes.get());
    Assertions.assertTrue(reference.getSegmentReference().isEmpty());

    SegmentReference.missing(DESCRIPTOR).close();
  }
}
