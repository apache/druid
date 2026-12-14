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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableSet;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.math.expr.ExprMacroTable;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.ResourceLimitExceededException;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.DimFilters;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.query.rowsandcols.MapOfColumnsRowsAndColumns;
import org.apache.druid.query.rowsandcols.RowsAndColumns;
import org.apache.druid.query.rowsandcols.TestRowsAndColumns;
import org.apache.druid.query.rowsandcols.semantic.DefaultRowsAndColumnsDecorator;
import org.apache.druid.query.rowsandcols.semantic.RowsAndColumnsDecorator;
import org.apache.druid.query.rowsandcols.semantic.TestRowsAndColumnsDecorator;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

@SuppressWarnings("unchecked")
public class ScanOperatorFactoryTest
{
  @Test
  public void testEquals()
  {
    // The limit on materialized bytes comes from the query context, not the plan, so equal plans are equal without it.
    EqualsVerifier.forClass(ScanOperatorFactory.class)
                  .usingGetClass()
                  .withIgnoredFields("maxMaterializedBytes")
                  .verify();
  }

  /**
   * Scans take the limit on the bytes that they materialize from the query's {@code maxBytesMaterializedInWindow},
   * which isn't part of the plan, so the plan's JSON and equality don't change.
   */
  @Test
  public void testScansLimitMaterializedBytesToQueryContext() throws JsonProcessingException
  {
    final ScanOperatorFactory scan = new ScanOperatorFactory(
        null,
        DimFilters.not(DimFilters.dimEquals("value", "missing")),
        null,
        List.of("value"),
        null,
        null
    );
    final NaiveSortOperatorFactory sort = new NaiveSortOperatorFactory(List.of(ColumnWithDirection.ascending("value")));

    final List<OperatorFactory> limited = ScanOperatorFactory.withMaxMaterializedBytes(
        List.of(scan, sort),
        QueryContext.of(QueryContextParameters.MAX_BYTES_MATERIALIZED_IN_WINDOW, 10_000L)
    );
    Assertions.assertSame(sort, limited.get(1));
    Assertions.assertEquals(scan, limited.get(0));
    final ObjectMapper mapper = new DefaultObjectMapper();
    Assertions.assertEquals(mapper.writeValueAsString(scan), mapper.writeValueAsString(limited.get(0)));

    Assertions.assertEquals(
        10_000L,
        ((ScanOperatorFactory) limited.get(0)).getMaxMaterializedBytes()
    );
  }

  @Test
  public void testLimitAppliesWhenDecoratorDelegatesMaterialization()
  {
    final RowsAndColumns rows = MapOfColumnsRowsAndColumns.builder().add("value", new long[1_000]).build();
    // A specialized decorator may defer to the default materializer only after it sees the projection.
    final RowsAndColumns input = new TestRowsAndColumns().withAsImpl(
        RowsAndColumnsDecorator.class,
        () -> new TestRowsAndColumnsDecorator()
        {
          @Override
          public RowsAndColumns restrictColumns(final List<String> columns)
          {
            final DefaultRowsAndColumnsDecorator delegate = new DefaultRowsAndColumnsDecorator(rows);
            delegate.setOffsetLimit(OffsetLimit.limit(900));
            return delegate.restrictColumns(columns);
          }
        }
    );
    final ScanOperator scan = new ScanOperator(
        InlineScanOperator.make(input),
        List.of("value"),
        null,
        null,
        null,
        null,
        OffsetLimit.limit(900),
        1_024L
    );
    final RowsAndColumns result = new OperatorSequence(() -> scan).toList().getFirst();
    final ResourceLimitExceededException exception =
        Assertions.assertThrows(ResourceLimitExceededException.class, result::numRows);
    Assertions.assertTrue(exception.getMessage().contains("1,024"), exception.getMessage());
  }

  @Test
  public void testWrappedOperatorCarriesThroughValues() throws JsonProcessingException
  {
    ObjectMapper mapper = new DefaultObjectMapper();
    mapper.setInjectableValues(new InjectableValues.Std().addValue(ExprMacroTable.class, TestExprMacroTable.INSTANCE));

    Interval[] intervals = new Interval[]{Intervals.utc(0, 6), Intervals.utc(6, 13), Intervals.utc(4, 8)};
    DimFilter[] filters = new DimFilter[]{
        new InDimFilter("dim", ImmutableSet.of("a", "b", "c", "e", "g")),
        DimFilters.and(
            new InDimFilter("dim", ImmutableSet.of("a", "b", "g")),
            DimFilters.dimEquals("val", "789")
        ),
        DimFilters.or(
            DimFilters.dimEquals("dim", "b"),
            DimFilters.dimEquals("val", "789")
        ),
        DimFilters.dimEquals("dim", "f")
    };
    int[] limits = new int[]{100, 1000};
    List<ColumnWithDirection>[] orderings = new List[]{
        Arrays.asList(ColumnWithDirection.descending("__time"), ColumnWithDirection.ascending("dim")),
        Collections.singletonList(ColumnWithDirection.ascending("val")),
        Collections.emptyList()
    };
    List<String>[] projections = new List[]{
        Arrays.asList("dim", "val"),
        Collections.singletonList("dim"),
        Collections.emptyList()
    };
    VirtualColumns[] virtualCols = new VirtualColumns[]{
        VirtualColumns.create(
            new ExpressionVirtualColumn("test", "2", null, TestExprMacroTable.INSTANCE)
        )
    };

    for (int i = 0; i <= intervals.length; ++i) {
      Interval interval = (i == 0 ? null : intervals[i - 1]);
      for (int j = 0; j <= filters.length; ++j) {
        DimFilter filter = (j == 0 ? null : filters[j - 1]);
        for (int k = 0; k <= limits.length; ++k) {
          int limit = (k == 0 ? -1 : limits[k - 1]);
          for (int l = 0; l <= orderings.length; ++l) {
            List<ColumnWithDirection> ordering = (l == 0) ? null : orderings[l - 1];
            for (int m = 0; m <= projections.length; ++m) {
              List<String> projection = (m == 0) ? null : projections[m - 1];
              for (int n = 0; n <= virtualCols.length; ++n) {
                VirtualColumns virtual = (n == 0) ? VirtualColumns.EMPTY : virtualCols[n - 1];


                String msg = StringUtils.format(
                    "interval[%s], filter[%s], limit[%s], ordering[%s], projection[%s], virtual[%s]",
                    interval,
                    filter,
                    OffsetLimit.limit(limit),
                    ordering,
                    projection,
                    virtual
                );

                ScanOperatorFactory factory = new ScanOperatorFactory(
                    interval,
                    filter,
                    OffsetLimit.limit(limit),
                    projection,
                    virtual,
                    ordering
                );

                final String asString = mapper.writeValueAsString(factory);
                final ScanOperatorFactory deserialized = mapper.readValue(asString, ScanOperatorFactory.class);

                Assertions.assertEquals(factory, deserialized, msg);
                Assertions.assertEquals(factory.hashCode(), deserialized.hashCode(), msg);

                final ScanOperator wrapped = (ScanOperator) factory.wrap(new Operator()
                {
                  @Nullable
                  @Override
                  public Closeable goOrContinue(
                      Closeable continuationObject,
                      Receiver receiver
                  )
                  {
                    receiver.push(new TestRowsAndColumns().withAsImpl(
                        RowsAndColumnsDecorator.class,
                        TestRowsAndColumnsDecorator::new
                    ));
                    receiver.completed();
                    return null;
                  }
                });

                Operator.go(
                    wrapped,
                    new Operator.Receiver()
                    {
                      @Override
                      public Operator.Signal push(RowsAndColumns inRac)
                      {
                        TestRowsAndColumnsDecorator.DecoratedRowsAndColumns rac =
                            (TestRowsAndColumnsDecorator.DecoratedRowsAndColumns) inRac;

                        Assertions.assertEquals(factory.getTimeRange(), rac.getTimeRange(), msg);
                        Assertions.assertEquals(factory.getOffsetLimit(), rac.getOffsetLimit(), msg);
                        Assertions.assertEquals(factory.getVirtualColumns(), rac.getVirtualColumns(), msg);
                        validateList(msg, factory.getOrdering(), rac.getOrdering());
                        validateList(msg, factory.getProjectedColumns(), rac.getProjectedColumns());

                        Assertions.assertEquals(
                            factory.getFilter() == null ? null : factory.getFilter().toFilter(),
                            rac.getFilter(),
                            msg
                        );

                        return Operator.Signal.GO;
                      }

                      @Override
                      public void completed()
                      {

                      }
                    }
                );
              }
            }
          }
        }
      }
    }
  }

  private static <T> void validateList(
      String msg,
      List<T> expectedList,
      List<T> actualList
  )
  {
    if (expectedList != null && expectedList.isEmpty()) {
      Assertions.assertNull(actualList, msg);
    } else {
      Assertions.assertEquals(expectedList, actualList, msg);
    }
  }

  private static class Builder
  {
    private Interval timeRange;
    private DimFilter filter;
    private OffsetLimit offsetLimit;
    private List<String> projectedColumns;
    private VirtualColumns virtualColumns;
    private List<ColumnWithDirection> ordering;

    public Builder setTimeRange(Interval timeRange)
    {
      this.timeRange = timeRange;
      return this;
    }

    public Builder setFilter(DimFilter filter)
    {
      this.filter = filter;
      return this;
    }

    public Builder setOffsetLimit(OffsetLimit offsetLimit)
    {
      this.offsetLimit = offsetLimit;
      return this;
    }

    public Builder setProjectedColumns(List<String> projectedColumns)
    {
      this.projectedColumns = projectedColumns;
      return this;
    }

    public Builder setVirtualColumns(VirtualColumns virtualColumns)
    {
      this.virtualColumns = virtualColumns;
      return this;
    }

    public Builder setOrdering(List<ColumnWithDirection> ordering)
    {
      this.ordering = ordering;
      return this;
    }

    private Builder copy()
    {
      Builder retVal = new Builder();
      retVal.timeRange = timeRange;
      retVal.filter = filter;
      retVal.offsetLimit = offsetLimit;
      retVal.projectedColumns = projectedColumns;
      retVal.virtualColumns = virtualColumns;
      retVal.ordering = ordering;
      return retVal;
    }

    private ScanOperatorFactory build()
    {
      return new ScanOperatorFactory(
          timeRange,
          filter,
          offsetLimit,
          projectedColumns,
          virtualColumns,
          ordering
      );
    }
  }
}
