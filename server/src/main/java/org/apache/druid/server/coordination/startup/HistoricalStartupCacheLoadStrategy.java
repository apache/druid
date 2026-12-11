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

package org.apache.druid.server.coordination.startup;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.google.common.annotations.VisibleForTesting;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.timeline.DataSegment;
import org.joda.time.DateTime;
import org.joda.time.Interval;
import org.joda.time.Period;

import javax.annotation.Nullable;

/**
 * Decides, per segment, whether a Historical loads the segment's column metadata lazily while bootstrapping its local
 * segment cache on startup.
 * Lazy loading lowers startup time at the expense of query latency, by deferring the work to the first query that
 * touches the segment.
 * Configured with {@code druid.segmentCache.startupLoadStrategy.type}.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(value = {
    @JsonSubTypes.Type(name = "eager", value = HistoricalStartupCacheLoadStrategy.Eager.class),
    @JsonSubTypes.Type(name = "lazy", value = HistoricalStartupCacheLoadStrategy.Lazy.class),
    @JsonSubTypes.Type(name = "recent", value = HistoricalStartupCacheLoadStrategy.Recent.class)
})
public interface HistoricalStartupCacheLoadStrategy
{
  /**
   * Indicates whether the provided segment should be loaded lazily during Historical startup.
   *
   * @param segment the segment being evaluated
   * @return {@code true} if the segment should be loaded lazily, {@code false} if it should be loaded eagerly
   */
  boolean shouldLoadLazily(DataSegment segment);

  /**
   * Eagerly loads column metadata for all segments at Historical startup.
   * <p>
   * Optimizes for predictable first-query latency at the cost of longer startup time and higher I/O during bootstrap.
   * This is the default when neither {@code startupLoadStrategy} nor {@code lazyLoadOnStart} is set.
   * Stateless, so every use shares {@link #INSTANCE}.
   */
  class Eager implements HistoricalStartupCacheLoadStrategy
  {
    public static final Eager INSTANCE = new Eager();

    private Eager()
    {
    }

    /**
     * Used by Jackson so that a configured {@code type=eager} also resolves to {@link #INSTANCE}.
     */
    @JsonCreator
    public static Eager instance()
    {
      return INSTANCE;
    }

    @Override
    public boolean shouldLoadLazily(final DataSegment segment)
    {
      return false;
    }

    @Override
    public String toString()
    {
      return "eager";
    }
  }

  /**
   * Defers column metadata loading for all segments until first access.
   * <p>
   * Minimizes Historical startup time and I/O during bootstrap at the expense of increased latency on the first
   * query that touches a segment.
   * This is the default when {@code startupLoadStrategy} is not set and {@code lazyLoadOnStart} is true.
   * Stateless, so every use shares {@link #INSTANCE}.
   */
  class Lazy implements HistoricalStartupCacheLoadStrategy
  {
    public static final Lazy INSTANCE = new Lazy();

    private Lazy()
    {
    }

    /**
     * Used by Jackson so that a configured {@code type=lazy} also resolves to {@link #INSTANCE}.
     */
    @JsonCreator
    public static Lazy instance()
    {
      return INSTANCE;
    }

    @Override
    public boolean shouldLoadLazily(final DataSegment segment)
    {
      return true;
    }

    @Override
    public String toString()
    {
      return "lazy";
    }
  }

  /**
   * Eagerly loads column metadata for segments whose intervals end after {@code now - period}; all others load
   * lazily.
   * <p>
   * Balances bootstrap time and first-query performance by eagerly loading only "hot" segments.
   * The eager window is {@code [now - period, +inf)}, with {@code now} taken when the strategy is created at
   * Historical startup.
   * The window is open-ended so that segments starting at or after {@code now}, such as future-dated data or
   * segments created on nodes whose clocks run slightly ahead, are also loaded eagerly.
   */
  class Recent implements HistoricalStartupCacheLoadStrategy
  {
    private final Period period;
    private final Interval eagerLoadingInterval;

    /**
     * @throws DruidException if {@code period} is null, i.e. {@code druid.segmentCache.startupLoadStrategy.period}
     *                        is not configured, or if it is not positive
     */
    @JsonCreator
    public Recent(@JsonProperty("period") @Nullable final Period period)
    {
      this(period, DateTimes.nowUtc());
    }

    @VisibleForTesting
    Recent(@Nullable final Period period, final DateTime now)
    {
      if (period == null) {
        throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                            .ofCategory(DruidException.Category.INVALID_INPUT)
                            .build(
                                "druid.segmentCache.startupLoadStrategy.period must be configured for Historical "
                                + "startup strategy[recent]."
                            );
      }
      final DateTime eagerFrom = now.minus(period);
      // A zero or negative period, such as P-7D, would start the window at or after now.
      // Ordinary segments would then all load lazily, silently reversing what the operator asked for.
      if (!eagerFrom.isBefore(now)) {
        throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                            .ofCategory(DruidException.Category.INVALID_INPUT)
                            .build(
                                "druid.segmentCache.startupLoadStrategy.period[%s] must be positive for Historical "
                                + "startup strategy[recent].",
                                period
                            );
      }
      this.period = period;
      this.eagerLoadingInterval = new Interval(eagerFrom, DateTimes.MAX);
    }

    @JsonProperty
    public Period getPeriod()
    {
      return period;
    }

    @VisibleForTesting
    Interval getEagerLoadingInterval()
    {
      return eagerLoadingInterval;
    }

    @Override
    public boolean shouldLoadLazily(final DataSegment segment)
    {
      return !segment.getInterval().overlaps(eagerLoadingInterval);
    }

    @Override
    public String toString()
    {
      return "recent{period=" + period + ", eagerFrom=" + eagerLoadingInterval.getStart() + "}";
    }
  }
}
