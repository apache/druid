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

package org.apache.druid.query.aggregation.datasketches.kll.sql;

import org.apache.calcite.rex.RexNode;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.sql.calcite.planner.Calcites;

/**
 * Lets the SQL functions that read quantiles sketches, such as {@code DS_GET_QUANTILE}, also read KLL sketches.
 */
public class KllSketchSqlUtils
{
  private KllSketchSqlUtils()
  {
    // No instantiation.
  }

  /**
   * Whether an expression returns a {@link org.apache.datasketches.kll.KllDoublesSketch}.
   */
  public static boolean isKllDoublesSketch(final RexNode rexNode)
  {
    return KllSketchModule.DOUBLES_TYPE.equals(Calcites.getColumnTypeForRelDataType(rexNode.getType()));
  }
}
