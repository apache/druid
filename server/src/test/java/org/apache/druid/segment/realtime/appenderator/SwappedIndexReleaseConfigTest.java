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

import com.google.common.collect.ImmutableList;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.error.DruidException;
import org.joda.time.Period;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

public class SwappedIndexReleaseConfigTest
{
  @Test
  public void testTimeoutNanos()
  {
    final SwappedIndexReleaseConfig config = new SwappedIndexReleaseConfig(null, Period.seconds(5), null, null);
    Assertions.assertEquals(TimeUnit.SECONDS.toNanos(5), config.getTimeoutNanos());
  }

  @Test
  public void testDefaultTimeoutNanos()
  {
    Assertions.assertEquals(TimeUnit.MINUTES.toNanos(5), SwappedIndexReleaseConfig.DEFAULT.getTimeoutNanos());
  }

  @Test
  public void testPollNanos()
  {
    final SwappedIndexReleaseConfig config = new SwappedIndexReleaseConfig(null, null, null, Period.millis(500));
    Assertions.assertEquals(TimeUnit.MILLISECONDS.toNanos(500), config.getPollNanos());
  }

  @Test
  public void testDefaultPollNanos()
  {
    Assertions.assertEquals(TimeUnit.MILLISECONDS.toNanos(100), SwappedIndexReleaseConfig.DEFAULT.getPollNanos());
    Assertions.assertEquals(
        SwappedIndexReleaseConfig.DEFAULT.getPollPeriod().toStandardDuration(),
        Period.parse("PT0.1S").toStandardDuration()
    );
  }

  @Test
  public void testNonPositivePollPeriodIsRejected()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> new SwappedIndexReleaseConfig(null, null, null, Period.ZERO)
    );
    Assertions.assertTrue(e.getMessage().contains("must be positive"), e.getMessage());
  }

  @Test
  public void testPollPeriodAboveOneSecondIsRejected()
  {
    final DruidException e = Assertions.assertThrows(
        DruidException.class,
        () -> new SwappedIndexReleaseConfig(null, null, null, Period.millis(1001))
    );
    Assertions.assertTrue(e.getMessage().contains("must not exceed"), e.getMessage());
  }

  @Test
  public void testPollPeriodOfOneSecondIsAccepted()
  {
    final SwappedIndexReleaseConfig config = new SwappedIndexReleaseConfig(null, null, null, Period.seconds(1));
    Assertions.assertEquals(TimeUnit.SECONDS.toNanos(1), config.getPollNanos());
  }

  @Test
  public void testNonPositiveTimeoutIsRejected()
  {
    for (final Period timeout : ImmutableList.of(Period.ZERO, Period.seconds(-1))) {
      final DruidException e = Assertions.assertThrows(
          DruidException.class,
          () -> new SwappedIndexReleaseConfig(null, timeout, null, null)
      );
      Assertions.assertTrue(e.getMessage().contains("must be positive"), e.getMessage());
    }
  }

  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(SwappedIndexReleaseConfig.class)
                  .withIgnoredFields("timeoutNanos", "pollNanos")
                  .usingGetClass()
                  .verify();
  }
}
