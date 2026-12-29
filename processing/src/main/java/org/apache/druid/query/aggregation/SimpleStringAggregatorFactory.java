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

package org.apache.druid.query.aggregation;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.math.expr.Expr;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.math.expr.Parser;
import org.apache.druid.query.aggregation.firstlast.first.StringFirstAggregatorFactory;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.segment.BaseObjectColumnValueSelector;
import org.apache.druid.segment.ColumnInspector;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.NilColumnValueSelector;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.Types;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorColumnSelectorFactory;
import org.apache.druid.segment.vector.VectorObjectSelector;
import org.apache.druid.segment.vector.VectorValueSelector;
import org.apache.druid.segment.virtual.ExpressionPlan;
import org.apache.druid.segment.virtual.ExpressionPlanner;
import org.apache.druid.segment.virtual.ExpressionSelectors;
import org.apache.druid.segment.virtual.ExpressionVectorSelectors;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Abstract base class for {@link AggregatorFactory} implementations that consume string (or string-coercible)
 * inputs and produce a {@link ColumnType#STRING} result.
 */
public abstract class SimpleStringAggregatorFactory extends AggregatorFactory
{
  public static final int DEFAULT_MAX_STRING_SIZE = StringFirstAggregatorFactory.DEFAULT_MAX_STRING_SIZE;
  public static final Comparator<String> VALUE_COMPARATOR = Comparator.nullsFirst(Comparator.naturalOrder());

  protected final String name;
  @Nullable
  protected final String fieldName;
  @Nullable
  protected final String expression;
  protected final int maxStringBytes;
  protected final ExprMacroTable macroTable;
  protected final Supplier<Expr> fieldExpression;

  public SimpleStringAggregatorFactory(
      final ExprMacroTable macroTable,
      final String name,
      @Nullable final String fieldName,
      @Nullable final String expression,
      @Nullable final Integer maxStringBytes
  )
  {
    Preconditions.checkNotNull(name, "Must have a valid, non-null aggregator name");
    Preconditions.checkArgument(
        fieldName == null ^ expression == null,
        "Must have a valid, non-null fieldName or expression"
    );
    if (maxStringBytes != null && maxStringBytes < 0) {
      throw new IAE("maxStringBytes must be greater than or equal to 0");
    }

    this.macroTable = macroTable;
    this.name = name;
    this.fieldName = fieldName;
    this.expression = expression;
    this.maxStringBytes = maxStringBytes == null ? DEFAULT_MAX_STRING_SIZE : maxStringBytes;
    this.fieldExpression = Parser.lazyParse(expression, macroTable);
  }

  protected BaseObjectColumnValueSelector<?> selector(final ColumnSelectorFactory metricFactory)
  {
    if (fieldName != null) {
      return metricFactory.makeColumnValueSelector(fieldName);
    } else {
      return ExpressionSelectors.makeStringColumnValueSelector(metricFactory, fieldExpression.get());
    }
  }

  @Override
  public Aggregator factorize(final ColumnSelectorFactory metricFactory)
  {
    final BaseObjectColumnValueSelector<?> valueSelector = selector(metricFactory);
    if (valueSelector instanceof NilColumnValueSelector) {
      return nilAggregator();
    }
    return buildAggregator(valueSelector);
  }

  @Override
  public BufferAggregator factorizeBuffered(final ColumnSelectorFactory metricFactory)
  {
    final BaseObjectColumnValueSelector<?> valueSelector = selector(metricFactory);
    if (valueSelector instanceof NilColumnValueSelector) {
      return nilBufferAggregator();
    }
    return buildBufferAggregator(valueSelector);
  }

  @Override
  public VectorAggregator factorizeVector(final VectorColumnSelectorFactory selectorFactory)
  {
    final Expr expr = fieldExpression.get();
    if (expr != null) {
      final VectorObjectSelector objectSelector = ExpressionVectorSelectors.makeVectorObjectSelector(
        selectorFactory,
        expr,
        ColumnType.STRING
      );
      return buildVectorAggregator(objectSelector);
    }

    final ColumnCapabilities capabilities = selectorFactory.getColumnCapabilities(Objects.requireNonNull(fieldName));
    if (capabilities == null) {
      return nilVectorAggregator();
    }
    if (Types.isNumeric(capabilities)) {
      final VectorValueSelector valueSelector = selectorFactory.makeValueSelector(fieldName);
      final VectorObjectSelector objectSelector = ExpressionVectorSelectors.castValueSelectorToObject(
          selectorFactory.getReadableVectorInspector(),
          fieldName,
          valueSelector,
          capabilities.toColumnType(),
          ColumnType.STRING
      );
      return buildVectorAggregator(objectSelector);
    }
    if (capabilities.is(ValueType.STRING)
        && capabilities.isDictionaryEncoded().isTrue()
        && !capabilities.hasMultipleValues().isTrue()) {
      final SingleValueDimensionVectorSelector sSelector =
          selectorFactory.makeSingleValueDimensionSelector(DefaultDimensionSpec.of(fieldName));
      if (sSelector.nameLookupPossibleInAdvance()) {
        return buildSingleDimensionVectorAggregator(sSelector);
      }
    }
    final VectorObjectSelector vSelector = selectorFactory.makeObjectSelector(fieldName);
    return buildVectorAggregator(vSelector);
  }

  @Override
  public boolean canVectorize(final ColumnInspector columnInspector)
  {
    final Expr expr = fieldExpression.get();
    if (expr != null) {
      final ExpressionPlan plan = ExpressionPlanner.plan(columnInspector, expr);
      return plan.is(ExpressionPlan.Trait.VECTORIZABLE);
    }
    return true;
  }

  @Override
  public Comparator<String> getComparator()
  {
    return VALUE_COMPARATOR;
  }

  @Override
  @Nullable
  public Object deserialize(@Nullable final Object object)
  {
    return DimensionHandlerUtils.convertObjectToString(object);
  }

  @Override
  @Nullable
  public Object finalizeComputation(@Nullable final Object object)
  {
    return object;
  }

  @Override
  public ColumnType getIntermediateType()
  {
    return ColumnType.STRING;
  }

  @Override
  public ColumnType getResultType()
  {
    return ColumnType.STRING;
  }

  @Override
  public int getMaxIntermediateSize()
  {
    return Integer.BYTES + maxStringBytes;
  }

  @Override
  public List<String> requiredFields()
  {
    return fieldName != null
           ? Collections.singletonList(fieldName)
           : fieldExpression.get().analyzeInputs().getRequiredBindingsList();
  }

  @Override
  public AggregatorFactory getMergingFactory(final AggregatorFactory other)
      throws AggregatorFactoryNotMergeableException
  {
    if (other.getName().equals(this.getName())
        && this.getClass() == other.getClass()
        && this.maxStringBytes == ((SimpleStringAggregatorFactory) other).maxStringBytes) {
      return getCombiningFactory();
    } else {
      throw new AggregatorFactoryNotMergeableException(this, other);
    }
  }

  @Override
  @JsonProperty
  public String getName()
  {
    return name;
  }

  @Nullable
  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public String getFieldName()
  {
    return fieldName;
  }

  @Nullable
  @JsonProperty
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public String getExpression()
  {
    return expression;
  }

  @JsonProperty
  public int getMaxStringBytes()
  {
    return maxStringBytes;
  }

  @Override
  public boolean equals(final Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final SimpleStringAggregatorFactory that = (SimpleStringAggregatorFactory) o;
    return maxStringBytes == that.maxStringBytes
           && Objects.equals(name, that.name)
           && Objects.equals(fieldName, that.fieldName)
           && Objects.equals(expression, that.expression);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(name, fieldName, expression, maxStringBytes);
  }

  protected abstract Aggregator buildAggregator(BaseObjectColumnValueSelector<?> selector);

  protected abstract BufferAggregator buildBufferAggregator(BaseObjectColumnValueSelector<?> selector);

  protected abstract VectorAggregator buildVectorAggregator(VectorObjectSelector selector);

  protected abstract VectorAggregator buildSingleDimensionVectorAggregator(
      SingleValueDimensionVectorSelector selector
  );

  protected abstract Aggregator nilAggregator();

  protected abstract BufferAggregator nilBufferAggregator();

  protected abstract VectorAggregator nilVectorAggregator();
}
