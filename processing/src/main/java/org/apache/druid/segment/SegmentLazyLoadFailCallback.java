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

import org.apache.druid.timeline.DataSegment;

public interface SegmentLazyLoadFailCallback
{
  void execute();

  /**
   * Returns a callback that does for {@code segment} what this one does for the segment it was made for. It is for a
   * segment that is served out of the same lazily loaded files as that one, and so fails to load when it does.
   * <p>
   * The default is {@link #NOOP}, for a callback that is not about any segment in particular.
   */
  default SegmentLazyLoadFailCallback forSegment(DataSegment segment)
  {
    return NOOP;
  }

  SegmentLazyLoadFailCallback NOOP = () -> {};
}
