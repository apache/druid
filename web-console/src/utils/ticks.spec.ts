/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { Timezone } from 'chronoshift';

import { tickFormatWithTimezone, timezoneAwareTicks } from './ticks';

describe('ticks', () => {
  describe('tickFormatWithTimezone', () => {
    it('formats ticks at year, month, day, hour, minute, second, and ms boundaries in UTC', () => {
      expect(tickFormatWithTimezone(new Date('2024-01-01T00:00:00.000Z'), Timezone.UTC)).toEqual(
        '2024',
      );
      expect(tickFormatWithTimezone(new Date('2024-03-01T00:00:00.000Z'), Timezone.UTC)).toEqual(
        'March',
      );
      expect(tickFormatWithTimezone(new Date('2024-03-05T00:00:00.000Z'), Timezone.UTC)).toEqual(
        'Tue 05',
      );
      expect(tickFormatWithTimezone(new Date('2024-03-05T14:00:00.000Z'), Timezone.UTC)).toEqual(
        '02 PM',
      );
      expect(tickFormatWithTimezone(new Date('2024-03-05T14:30:00.000Z'), Timezone.UTC)).toEqual(
        '02:30',
      );
      expect(tickFormatWithTimezone(new Date('2024-03-05T14:30:45.000Z'), Timezone.UTC)).toEqual(
        ':45',
      );
      expect(tickFormatWithTimezone(new Date('2024-03-05T14:30:45.250Z'), Timezone.UTC)).toEqual(
        '.250',
      );
    });
  });

  describe('timezoneAwareTicks', () => {
    it('returns empty array when end is before start', () => {
      expect(
        timezoneAwareTicks(
          new Date('2024-01-02T00:00:00.000Z'),
          new Date('2024-01-01T00:00:00.000Z'),
          5,
          Timezone.UTC,
        ),
      ).toEqual([]);
    });

    it('generates ticks within the requested range', () => {
      const ticks = timezoneAwareTicks(
        new Date('2024-01-01T00:00:00.000Z'),
        new Date('2024-01-01T06:00:00.000Z'),
        6,
        Timezone.UTC,
      );
      expect(ticks.length).toBeGreaterThanOrEqual(4);
      expect(ticks[0]).toEqual(new Date('2024-01-01T00:00:00.000Z'));
      expect(ticks[ticks.length - 1]).toEqual(new Date('2024-01-01T06:00:00.000Z'));
    });
  });
});
