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

package org.apache.druid.query.aggregation.histogram.sql;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregator;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramCountsPostAggregator;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.OperatorConversions;
import org.apache.druid.sql.calcite.expression.PostAggregatorVisitor;
import org.apache.druid.sql.calcite.expression.SqlOperatorConversion;
import org.apache.druid.sql.calcite.planner.PlannerContext;

import javax.annotation.Nullable;

/**
 * SQL function that returns the bucket counts of a fixed buckets histogram, such as one built by
 * {@link FixedBucketsHistogramObjectSqlAggregator}, as an array of longs.
 */
public class FixedBucketsHistogramCountsOperatorConversion implements SqlOperatorConversion
{
  private static final String FUNCTION_NAME = "FIXED_BUCKETS_HISTOGRAM_COUNTS";
  private static final SqlFunction SQL_FUNCTION = OperatorConversions
      .operatorBuilder(FUNCTION_NAME)
      .operandTypes(SqlTypeFamily.ANY)
      .returnTypeArrayWithNullableElements(SqlTypeName.BIGINT)
      .build();

  @Override
  public SqlOperator calciteOperator()
  {
    return SQL_FUNCTION;
  }

  @Nullable
  @Override
  public DruidExpression toDruidExpression(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final RexNode rexNode
  )
  {
    // Only usable on the result of an aggregation.
    plannerContext.setPlanningError(
        "%s can only be applied to a fixed buckets histogram aggregation, such as FIXED_BUCKETS_HISTOGRAM",
        FUNCTION_NAME
    );
    return null;
  }

  @Nullable
  @Override
  public PostAggregator toPostAggregator(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final RexNode rexNode,
      final PostAggregatorVisitor postAggregatorVisitor
  )
  {
    final RexNode histogram = ((RexCall) rexNode).getOperands().get(0);

    if (!(histogram instanceof RexInputRef)) {
      // The histogram post-aggregators read aggregators by name, so the operand must be an aggregator itself.
      return null;
    }

    final int index = ((RexInputRef) histogram).getIndex();
    final ColumnType type = rowSignature.getColumnType(index).orElse(null);

    if (!FixedBucketsHistogramAggregator.TYPE.equals(type)) {
      // Grouping dimensions and other aggregators are input refs too, but they are not histograms.
      return null;
    }

    return new FixedBucketsHistogramCountsPostAggregator(
        postAggregatorVisitor.getOutputNamePrefix() + postAggregatorVisitor.getAndIncrementCounter(),
        rowSignature.getColumnName(index)
    );
  }
}
