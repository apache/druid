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

package org.apache.druid.segment.realtime.appenderator;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.druid.common.config.Configs;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.context.QueryContextParameters;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Controls waiting for in-memory indexes that queries still hold after a persist swapped them out. While enabled, a
 * streaming task stops reading while more persists are open than the {@link SwappedIndexReleaseGate} allows.
 */
public class SwappedIndexReleaseConfig
{
  private static final Period MAX_POLL_PERIOD = Period.seconds(1);

  public static final SwappedIndexReleaseConfig DEFAULT = new SwappedIndexReleaseConfig(null, null, null, null);

  public enum TimeoutAction
  {
    /**
     * Emit an alert and resume reading; the held indexes stay on heap outside the limit until released.
     */
    ALERT,
    /**
     * Fail the task.
     */
    FAIL
  }

  private final boolean enabled;
  private final Period timeout;
  private final long timeoutNanos;
  private final TimeoutAction onTimeout;
  private final Period pollPeriod;
  private final long pollNanos;

  @JsonCreator
  public SwappedIndexReleaseConfig(
      @JsonProperty("enabled") @Nullable Boolean enabled,
      @JsonProperty("timeout") @Nullable Period timeout,
      @JsonProperty("onTimeout") @Nullable TimeoutAction onTimeout,
      @JsonProperty("pollPeriod") @Nullable Period pollPeriod
  )
  {
    this.enabled = Configs.valueOrDefault(enabled, true);
    this.timeout = Configs.valueOrDefault(
        timeout,
        new Period(QueryContextParameters.DEFAULT_TIMEOUT.getLiteralDefault().longValue())
    );
    this.timeoutNanos = toNanos(this.timeout);
    if (this.timeoutNanos <= 0) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.INVALID_INPUT)
                          .build(
                              "druid.indexer.task.swappedIndexRelease.timeout[%s] must be positive",
                              this.timeout
                          );
    }
    this.onTimeout = Configs.valueOrDefault(onTimeout, TimeoutAction.ALERT);
    this.pollPeriod = Configs.valueOrDefault(pollPeriod, Period.millis(100));
    this.pollNanos = toNanos(this.pollPeriod);
    if (this.pollNanos <= 0 || this.pollNanos > toNanos(MAX_POLL_PERIOD)) {
      throw DruidException.forPersona(DruidException.Persona.OPERATOR)
                          .ofCategory(DruidException.Category.INVALID_INPUT)
                          .build(
                              "druid.indexer.task.swappedIndexRelease.pollPeriod[%s] must be positive and must not exceed [%s]",
                              this.pollPeriod,
                              MAX_POLL_PERIOD
                          );
    }
  }

  private static long toNanos(final Period period)
  {
    return TimeUnit.MILLISECONDS.toNanos(period.toStandardDuration().getMillis());
  }

  @JsonProperty
  public boolean isEnabled()
  {
    return enabled;
  }

  @JsonProperty
  public Period getTimeout()
  {
    return timeout;
  }

  public long getTimeoutNanos()
  {
    return timeoutNanos;
  }

  @JsonProperty
  public TimeoutAction getOnTimeout()
  {
    return onTimeout;
  }

  @JsonProperty
  public Period getPollPeriod()
  {
    return pollPeriod;
  }

  public long getPollNanos()
  {
    return pollNanos;
  }

  @Override
  public boolean equals(Object o)
  {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final SwappedIndexReleaseConfig that = (SwappedIndexReleaseConfig) o;
    return enabled == that.enabled
           && Objects.equals(timeout, that.timeout)
           && onTimeout == that.onTimeout
           && Objects.equals(pollPeriod, that.pollPeriod);
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(enabled, timeout, onTimeout, pollPeriod);
  }

  @Override
  public String toString()
  {
    return "SwappedIndexReleaseConfig{" +
           "enabled=" + enabled +
           ", timeout=" + timeout +
           ", onTimeout=" + onTimeout +
           ", pollPeriod=" + pollPeriod +
           '}';
  }
}
