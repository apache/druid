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

package org.apache.druid.java.util.common;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.time.DateTimeException;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Non-negative, fixed-length duration with millisecond precision.
 * Bare numeric values represent milliseconds.
 */
@JsonDeserialize(using = HumanReadableDurationDeserializer.class)
@JsonSerialize(using = HumanReadableDurationSerializer.class)
public final class HumanReadableDuration
{
  private static final Pattern DURATION_PATTERN =
      Pattern.compile("([+]?[0-9]+)(ms|s|m|h|d)?");

  private static final Pattern ISO_WEEK_DURATION =
      Pattern.compile("P([0-9]+)W(?:([0-9]+)D)?(T.*)?", Pattern.CASE_INSENSITIVE);

  private static final Duration MAX_DURATION = Duration.ofMillis(Long.MAX_VALUE);

  public static final HumanReadableDuration ZERO = new HumanReadableDuration(Duration.ZERO);

  private final Duration duration;

  private HumanReadableDuration(Duration duration)
  {
    if (duration.isNegative()) {
      throw new IAE("Duration cannot be negative: %s", duration);
    }

    if (duration.getNano() % 1_000_000 != 0) {
      throw new IAE("Duration must have millisecond precision: %s", duration);
    }

    if (duration.compareTo(MAX_DURATION) > 0) {
      throw new IAE("Duration exceeds the supported millisecond range: %s", duration);
    }

    this.duration = duration;
  }

  public static HumanReadableDuration ofMillis(long millis)
  {
    return new HumanReadableDuration(Duration.ofMillis(millis));
  }

  public static HumanReadableDuration ofSecond(long seconds)
  {
    return new HumanReadableDuration(Duration.ofSeconds(seconds));
  }

  public static HumanReadableDuration ofMinute(long minutes)
  {
    return new HumanReadableDuration(Duration.ofMinutes(minutes));
  }

  public static HumanReadableDuration parse(String value)
  {
    if (value == null || value.trim().isEmpty()) {
      throw new IAE("Duration must not be null or blank");
    }

    final String text = value.trim();

    try {
      if (text.startsWith("P") || text.startsWith("p")) {
        final Matcher weeks = ISO_WEEK_DURATION.matcher(text);

        if (!weeks.matches()) {
          return new HumanReadableDuration(Duration.parse(text));
        }

        // Preserve legacy ISO weeks as fixed seven-day durations.
        final long days = Math.addExact(
            Math.multiplyExact(Long.parseLong(weeks.group(1)), 7L),
            weeks.group(2) == null
                ? 0L
                : Long.parseLong(weeks.group(2))
        );

        return new HumanReadableDuration(
            Duration.parse(
                "P" + days + "D"
                + (weeks.group(3) == null ? "" : weeks.group(3))
            )
        );
      }

      final Matcher matcher = DURATION_PATTERN.matcher(text);

      if (!matcher.matches()) {
        throw new IAE("Invalid duration format: %s", text);
      }

      final long amount = Long.parseLong(matcher.group(1));
      final String unit = matcher.group(2);

      if (unit == null) {
        return ofMillis(amount);
      }

      final Duration parsed = switch (unit) {
        case "ms" -> Duration.ofMillis(amount);
        case "s" -> Duration.ofSeconds(amount);
        case "m" -> Duration.ofMinutes(amount);
        case "h" -> Duration.ofHours(amount);
        case "d" -> Duration.ofDays(amount);
        default -> throw new IAE("Unsupported duration unit: %s", unit);
      };

      return new HumanReadableDuration(parsed);
    }
    catch (DateTimeException | ArithmeticException | NumberFormatException e) {
      throw new IAE(e, "Invalid or out-of-range duration: %s", text);
    }
  }

  public Duration getDuration()
  {
    return duration;
  }

  @Override
  public String toString()
  {
    return Long.toString(duration.toMillis());
  }

  @Override
  public boolean equals(Object other)
  {
    return this == other || other instanceof HumanReadableDuration
           && duration.equals(((HumanReadableDuration) other).duration);
  }

  @Override
  public int hashCode()
  {
    return duration.hashCode();
  }
}
