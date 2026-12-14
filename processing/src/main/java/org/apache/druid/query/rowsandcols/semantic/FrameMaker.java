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

package org.apache.druid.query.rowsandcols.semantic;

import org.apache.druid.frame.Frame;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.segment.column.RowSignature;

import java.util.List;

public interface FrameMaker
{
  static FrameMaker fromRAC(RowsAndColumns rac)
  {
    FrameMaker retVal = rac.as(FrameMaker.class);
    if (retVal == null) {
      retVal = new DefaultFrameMaker(rac);
    }
    return retVal;
  }

  RowSignature computeSignature();

  Frame toColumnBasedFrame();

  /**
   * Writes a complete batch, in order, as one or more frames. Implementations that guarantee a single frame
   * can use the default implementation.
   */
  default Iterable<Frame> toColumnBasedFrames()
  {
    return List.of(toColumnBasedFrame());
  }
}
