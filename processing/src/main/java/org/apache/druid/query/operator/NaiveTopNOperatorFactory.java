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

package org.apache.druid.query.operator;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.druid.error.InvalidInput;

import java.util.List;
import java.util.Objects;

/**
 * Makes a {@link NaiveTopNOperator}, which sorts its input like {@link NaiveSortOperatorFactory}.
 * It returns only the rows of the sorted data that an offset and a limit select.
 * The planner uses it for {@code ORDER BY ... LIMIT ... OFFSET ...}.
 */
public class NaiveTopNOperatorFactory extends AbstractSortOperatorFactory
{
  private final OffsetLimit offsetLimit;

  @JsonCreator
  public NaiveTopNOperatorFactory(
      @JsonProperty("columns") final List<ColumnWithDirection> sortColumns,
      @JsonProperty("offsetLimit") final OffsetLimit offsetLimit
  )
  {
    super(sortColumns);
    if (offsetLimit == null) {
      throw InvalidInput.exception("naiveTopN requires an offsetLimit");
    }
    this.offsetLimit = offsetLimit;
  }

  @JsonProperty("offsetLimit")
  public OffsetLimit getOffsetLimit()
  {
    return offsetLimit;
  }

  @Override
  public Operator wrap(final Operator op)
  {
    return new NaiveTopNOperator(op, sortColumns, offsetLimit);
  }

  @Override
  public boolean validateEquivalent(final OperatorFactory other)
  {
    return other instanceof NaiveTopNOperatorFactory
           && super.validateEquivalent(other)
           && Objects.equals(offsetLimit, ((NaiveTopNOperatorFactory) other).offsetLimit);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(sortColumns, offsetLimit);
  }

  @Override
  public boolean equals(final Object obj)
  {
    return super.equals(obj) && Objects.equals(offsetLimit, ((NaiveTopNOperatorFactory) obj).offsetLimit);
  }

  @Override
  public String toString()
  {
    return "NaiveTopNOperatorFactory{sortColumns=" + sortColumns + ", offsetLimit=" + offsetLimit + "}";
  }
}
