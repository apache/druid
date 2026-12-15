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

import com.fasterxml.jackson.annotation.JacksonInject;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.cache.CacheKeyBuilder;
import org.apache.druid.segment.BaseObjectColumnValueSelector;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.DimensionHandlerUtils;
import org.apache.druid.segment.NilColumnValueSelector;
import org.apache.druid.segment.vector.SingleValueDimensionVectorSelector;
import org.apache.druid.segment.vector.VectorObjectSelector;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;

/**
 * {@link AggregatorFactory} for computing the lexicographical minimum of string values.
 */
@JsonTypeName("stringMin")
public class StringMinAggregatorFactory extends SimpleStringAggregatorFactory
{
  private static final Aggregator NIL_AGGREGATOR = new StringMinAggregator(
      NilColumnValueSelector.instance(),
      0
  )
  {
    @Override
    public void aggregate()
    {
      // no-op
    }
  };

  private static final BufferAggregator NIL_BUFFER_AGGREGATOR = new StringMinBufferAggregator(
      NilColumnValueSelector.instance(),
      0
  )
  {
    @Override
    public void aggregate(final ByteBuffer buf, final int position)
    {
      // no-op
    }
  };

  private static final VectorAggregator NIL_VECTOR_AGGREGATOR = new VectorAggregator()
  {
    @Override
    public void init(final ByteBuffer buf, final int position)
    {
      buf.putInt(position, StringMinBufferAggregator.NULL_FLAG);
    }

    @Override
    public void aggregate(final ByteBuffer buf, final int position, final int startRow, final int endRow)
    {
      // no-op
    }

    @Override
    public void aggregate(
        final ByteBuffer buf,
        final int numRows,
        final int[] positions,
        @Nullable final int[] rows,
        final int positionOffset
    )
    {
      // no-op
    }

    @Nullable
    @Override
    public Object get(final ByteBuffer buf, final int position)
    {
      return null;
    }

    @Override
    public void close()
    {
      // no-op
    }
  };

  private final Supplier<byte[]> cacheKey;

  @JsonCreator
  public StringMinAggregatorFactory(
      @JsonProperty("name") final String name,
      @JsonProperty("fieldName") @Nullable final String fieldName,
      @JsonProperty("expression") @Nullable final String expression,
      @JsonProperty("maxStringBytes") @Nullable final Integer maxStringBytes,
      @JacksonInject final ExprMacroTable macroTable
  )
  {
    super(macroTable, name, fieldName, expression, maxStringBytes);
    this.cacheKey = Suppliers.memoize(
        () -> new CacheKeyBuilder(AggregatorUtil.STRING_MIN_CACHE_TYPE_ID)
            .appendString(fieldName)
            .appendByteArray(
                fieldExpression.get() == null ? StringUtils.EMPTY_BYTES : fieldExpression.get().getCacheKey()
            )
            .appendInt(this.maxStringBytes)
            .build()
    );
  }

  public StringMinAggregatorFactory(final String name, final String fieldName)
  {
    this(name, fieldName, null, null, ExprMacroTable.nil());
  }

  public StringMinAggregatorFactory(
      final String name,
      final String fieldName,
      @Nullable final Integer maxStringBytes
  )
  {
    this(name, fieldName, null, maxStringBytes, ExprMacroTable.nil());
  }

  @Override
  protected Aggregator buildAggregator(final BaseObjectColumnValueSelector<?> selector)
  {
    return new StringMinAggregator(selector, maxStringBytes);
  }

  @Override
  protected BufferAggregator buildBufferAggregator(final BaseObjectColumnValueSelector<?> selector)
  {
    return new StringMinBufferAggregator(selector, maxStringBytes);
  }

  @Override
  protected VectorAggregator buildVectorAggregator(final VectorObjectSelector selector)
  {
    return new StringMinVectorAggregator(selector, maxStringBytes);
  }

  @Override
  protected VectorAggregator buildSingleDimensionVectorAggregator(
      final SingleValueDimensionVectorSelector selector
  )
  {
    return new SingleStringMinDimensionVectorAggregator(selector, maxStringBytes);
  }

  @Override
  protected Aggregator nilAggregator()
  {
    return NIL_AGGREGATOR;
  }

  @Override
  protected BufferAggregator nilBufferAggregator()
  {
    return NIL_BUFFER_AGGREGATOR;
  }

  @Override
  protected VectorAggregator nilVectorAggregator()
  {
    return NIL_VECTOR_AGGREGATOR;
  }

  @Override
  @Nullable
  public Object combine(@Nullable final Object lhs, @Nullable final Object rhs)
  {
    return StringMinAggregator.combineValues(lhs, rhs);
  }

  @Override
  @SuppressWarnings("rawtypes")
  public AggregateCombiner<String> makeAggregateCombiner()
  {
    return new ObjectAggregateCombiner<>()
    {
      @Nullable
      private String min;

      @Override
      public void reset(final ColumnValueSelector selector)
      {
        min = DimensionHandlerUtils.convertObjectToString(selector.getObject());
      }

      @Override
      public void fold(final ColumnValueSelector selector)
      {
        final String candidate = DimensionHandlerUtils.convertObjectToString(selector.getObject());
        if (candidate != null && (min == null || candidate.compareTo(min) < 0)) {
          min = candidate;
        }
      }

      @Nullable
      @Override
      public String getObject()
      {
        return min;
      }

      @Override
      public Class<String> classOfObject()
      {
        return String.class;
      }
    };
  }

  @Override
  public AggregatorFactory getCombiningFactory()
  {
    return new StringMinAggregatorFactory(name, name, null, maxStringBytes, macroTable);
  }

  @Override
  public AggregatorFactory withName(final String newName)
  {
    return new StringMinAggregatorFactory(newName, fieldName, expression, maxStringBytes, macroTable);
  }

  @Override
  public byte[] getCacheKey()
  {
    return cacheKey.get();
  }

  @Override
  public String toString()
  {
    return "StringMinAggregatorFactory{" +
           "fieldName='" + fieldName + '\'' +
           ", expression='" + expression + '\'' +
           ", name='" + name + '\'' +
           ", maxStringBytes=" + maxStringBytes +
           '}';
  }
}
