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

package org.apache.druid.common.utils;

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.JodaUtils;
import org.apache.druid.java.util.common.guava.Comparators;
import org.joda.time.Duration;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 *
 */
@SuppressWarnings("CheckReturnValue")
public class JodaUtilsTest
{
  @Test
  public void testUmbrellaIntervalsSimple()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-01-01/2011-01-03"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-05/2011-03-06"),
        Intervals.of("2011-02-01/2011-02-02")
    );

    Assertions.assertEquals(
        Intervals.of("2011-01-01/2011-03-06"),
        JodaUtils.umbrellaInterval(intervals)
    );
  }

  @Test
  public void testUmbrellaIntervalsNull()
  {
    Assertions.assertThrows(IllegalArgumentException.class, () -> JodaUtils.umbrellaInterval(Collections.emptyList()));
  }

  @Test
  public void testCondenseIntervalsSimple()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-01-02/2011-01-03"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-02-01/2011-02-02"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06")
    );

    List<Interval> expected = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-03"),
        Intervals.of("2011-02-01/2011-02-08"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06")
    );

    List<Interval> actual = JodaUtils.condenseIntervals(intervals);

    Assertions.assertEquals(
        expected,
        actual
    );

  }


  @Test
  public void testCondenseIntervalsSimpleSortedIterator()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-01-02/2011-01-03"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-02-01/2011-02-02"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06")
    );
    intervals.sort(Comparators.intervalsByStartThenEnd());

    List<Interval> actual = ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()));
    Assertions.assertEquals(
        Arrays.asList(
            Intervals.of("2011-01-01/2011-01-03"),
            Intervals.of("2011-02-01/2011-02-08"),
            Intervals.of("2011-03-01/2011-03-02"),
            Intervals.of("2011-03-03/2011-03-04"),
            Intervals.of("2011-03-05/2011-03-06")
        ),
        actual
    );

  }

  @Test
  public void testCondenseIntervalsSimpleSortedIteratorOverlapping()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-02-01/2011-03-10"),
        Intervals.of("2011-01-02/2011-02-03"),
        Intervals.of("2011-01-07/2015-01-19"),
        Intervals.of("2011-01-15/2011-01-19"),
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-02-01/2011-03-10")
    );

    intervals.sort(Comparators.intervalsByStartThenEnd());

    Assertions.assertEquals(
        Collections.singletonList(
            Intervals.of("2011-01-01/2015-01-19")
        ),
        ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseIntervalsSimplSortedIteratorOverlappingWithNullsShouldThrow()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-02/2011-02-03"),
        Intervals.of("2011-02-01/2011-03-10"),
        null,
        Intervals.of("2011-03-07/2011-04-19"),
        Intervals.of("2011-04-01/2015-01-19"),
        null
    );
    Assertions.assertThrows(
        IAE.class,
        () -> ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseIntervalsSimplSortedIteratorOverlappingWithNullFirstAndLastshouldThrow()
  {
    List<Interval> intervals = Arrays.asList(
        null,
        Intervals.of("2011-01-02/2011-02-03"),
        Intervals.of("2011-02-01/2011-03-10"),
        Intervals.of("2011-03-07/2011-04-19"),
        Intervals.of("2011-04-01/2015-01-19"),
        null
    );
    Assertions.assertThrows(
        IAE.class,
        () -> ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseRejectsEarlierStartInOverlappingIntervals()
  {
    final List<Interval> intervals = List.of(Intervals.utc(5, 10), Intervals.utc(2, 7));
    Assertions.assertThrows(IAE.class, () -> JodaUtils.condensedIntervalsIterator(intervals.iterator()).next());
  }

  @Test
  public void testCondenseChecksOriginalOrderWithinMergedInterval()
  {
    final List<Interval> intervals = List.of(Intervals.utc(1, 10), Intervals.utc(4, 7), Intervals.utc(4, 6));
    Assertions.assertThrows(IAE.class, () -> JodaUtils.condensedIntervalsIterator(intervals.iterator()).next());
  }

  @Test
  public void testCondenseAllowsOrderedNestedIntervals()
  {
    final List<Interval> intervals = List.of(Intervals.utc(1, 10), Intervals.utc(4, 6), Intervals.utc(4, 7));
    Assertions.assertEquals(
        List.of(Intervals.utc(1, 10)),
        ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseIntervalsSimpleUnsortedIterator()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-01-02/2011-01-03"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-02-01/2011-02-02"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06")
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseIntervalsSimpleUnsortedIteratorSmallestAtEnd()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-02-01/2011-02-04"),
        Intervals.of("2011-03-01/2011-03-04"),
        Intervals.of("2010-01-01/2010-03-04")
    );
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseIntervalsIteratorWithDups()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-02-04/2011-02-05"),
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-01-02/2011-01-03"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-02-01/2011-02-02"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06")
    );
    intervals.sort(Comparators.intervalsByStartThenEnd());

    Assertions.assertEquals(
        Arrays.asList(
            Intervals.of("2011-01-01/2011-01-03"),
            Intervals.of("2011-02-01/2011-02-08"),
            Intervals.of("2011-03-01/2011-03-02"),
            Intervals.of("2011-03-03/2011-03-04"),
            Intervals.of("2011-03-05/2011-03-06")
        ),
        ImmutableList.copyOf(JodaUtils.condensedIntervalsIterator(intervals.iterator()))
    );
  }

  @Test
  public void testCondenseIntervalsMixedUp()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-01-02/2011-01-03"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-02-01/2011-02-02"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06"),
        Intervals.of("2011-04-01/2011-04-05"),
        Intervals.of("2011-04-02/2011-04-03"),
        Intervals.of("2011-05-01/2011-05-05"),
        Intervals.of("2011-05-02/2011-05-07")
    );

    for (int i = 0; i < 20; ++i) {
      Collections.shuffle(intervals);
      Assertions.assertEquals(
          Arrays.asList(
              Intervals.of("2011-01-01/2011-01-03"),
              Intervals.of("2011-02-01/2011-02-08"),
              Intervals.of("2011-03-01/2011-03-02"),
              Intervals.of("2011-03-03/2011-03-04"),
              Intervals.of("2011-03-05/2011-03-06"),
              Intervals.of("2011-04-01/2011-04-05"),
              Intervals.of("2011-05-01/2011-05-07")
          ),
          JodaUtils.condenseIntervals(intervals)
      );
    }
  }

  @Test
  public void testCondenseIntervalsUsingTreeSetWithIncorrectComparator()
  {
    final Set<Interval> intervals = new TreeSet<>(Comparators.intervalsByEndThenStart());

    intervals.addAll(
        Arrays.asList(
            Intervals.of("2011-01-01/2011-01-02"),
            Intervals.of("2011-01-02/2011-01-03"),
            Intervals.of("2011-02-01/2011-02-05"),
            Intervals.of("2011-02-01/2011-02-02"),
            Intervals.of("2011-02-03/2011-02-08"),
            Intervals.of("2011-03-01/2011-03-02"),
            Intervals.of("2011-03-03/2011-03-04"),
            Intervals.of("2011-03-05/2011-03-06"),
            Intervals.of("2011-04-01/2011-04-05"),
            Intervals.of("2011-04-02/2011-04-03"),
            Intervals.of("2011-05-01/2011-05-05"),
            Intervals.of("2011-05-02/2011-05-07")
        )
    );

    Assertions.assertEquals(
        Arrays.asList(
            Intervals.of("2011-01-01/2011-01-03"),
            Intervals.of("2011-02-01/2011-02-08"),
            Intervals.of("2011-03-01/2011-03-02"),
            Intervals.of("2011-03-03/2011-03-04"),
            Intervals.of("2011-03-05/2011-03-06"),
            Intervals.of("2011-04-01/2011-04-05"),
            Intervals.of("2011-05-01/2011-05-07")
        ),
        JodaUtils.condenseIntervals(intervals)
    );
  }

  @Test
  public void testCondenseIntervalsMixedUpIncludingZeroLength()
  {
    List<Interval> intervals = Arrays.asList(
        Intervals.of("2011-01-01/2011-01-02"),
        Intervals.of("2011-01-02/2011-01-03"),
        Intervals.of("2011-02-01/2011-02-01"),
        Intervals.of("2011-02-01/2011-02-05"),
        Intervals.of("2011-02-01/2011-02-02"),
        Intervals.of("2011-02-03/2011-02-08"),
        Intervals.of("2011-03-01/2011-03-02"),
        Intervals.of("2011-03-03/2011-03-04"),
        Intervals.of("2011-03-05/2011-03-06"),
        Intervals.of("2011-04-01/2011-04-05"),
        Intervals.of("2011-04-02/2011-04-03"),
        Intervals.of("2011-05-01/2011-05-05"),
        Intervals.of("2011-05-03/2011-05-03"),
        Intervals.of("2011-05-02/2011-05-07"),
        Intervals.of("2011-05-08/2011-05-08")
    );

    for (int i = 0; i < 20; ++i) {
      Collections.shuffle(intervals);
      Assertions.assertEquals(
          Arrays.asList(
              Intervals.of("2011-01-01/2011-01-03"),
              Intervals.of("2011-02-01/2011-02-08"),
              Intervals.of("2011-03-01/2011-03-02"),
              Intervals.of("2011-03-03/2011-03-04"),
              Intervals.of("2011-03-05/2011-03-06"),
              Intervals.of("2011-04-01/2011-04-05"),
              Intervals.of("2011-05-01/2011-05-07")
          ),
          JodaUtils.condenseIntervals(intervals)
      );
    }
  }

  @Test
  public void testMinMaxInterval()
  {
    Assertions.assertEquals(Long.MAX_VALUE, Intervals.ETERNITY.toDuration().getMillis());
  }

  @Test
  public void testMinMaxDuration()
  {
    final Duration duration = Intervals.ETERNITY.toDuration();
    Assertions.assertEquals(Long.MAX_VALUE, duration.getMillis());
    Assertions.assertEquals("PT9223372036854775.807S", duration.toString());
  }

  // new Period(Long.MAX_VALUE) throws ArithmeticException
  @Test
  public void testMinMaxPeriod()
  {
    Assertions.assertThrows(ArithmeticException.class, () -> Intervals.ETERNITY.toDuration().toPeriod());
  }
}
