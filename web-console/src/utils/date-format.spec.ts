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

import { Duration, Timezone } from 'chronoshift';

import { formatIsoDateRange, formatStartDuration } from './date-format';

describe('date-format', () => {
  describe('formatStartDuration', () => {
    const start = new Date('2024-05-06T07:08:09.000Z');

    it('formats year, month, day, hour, minute, and second durations', () => {
      expect(formatStartDuration(start, new Duration('P1Y'))).toEqual('2024/1Y');
      expect(formatStartDuration(start, new Duration('P1M'))).toEqual('2024-05/1M');
      expect(formatStartDuration(start, new Duration('P1D'))).toEqual('2024-05-06/1D');
      expect(formatStartDuration(start, new Duration('PT1H'))).toEqual('2024-05-06 07/1H');
      expect(formatStartDuration(start, new Duration('PT1M'))).toEqual('2024-05-06 07:08/1M');
      expect(formatStartDuration(start, new Duration('PT1S'))).toEqual('2024-05-06 07:08:09/1S');
    });
  });

  describe('formatIsoDateRange', () => {
    it('omits date repetition when start and end fall on the same day', () => {
      const start = new Date('2024-05-06T08:00:00.000Z');
      const end = new Date('2024-05-06T12:00:00.000Z');
      expect(formatIsoDateRange(start, end, Timezone.UTC)).toEqual('2024-05-06, 08:00 → 12:00');
    });

    it('shows full start and end timestamps across different days', () => {
      const start = new Date('2024-05-06T08:15:00.000Z');
      const end = new Date('2024-05-07T12:30:00.000Z');
      expect(formatIsoDateRange(start, end, Timezone.UTC)).toEqual(
        '2024-05-06 08:15:00 → 2024-05-07 12:30:00',
      );
    });

    it('keeps the seconds of a range that starts and ends in the first minute of an hour', () => {
      const start = new Date('2024-05-06T08:00:15.000Z');
      const end = new Date('2024-05-06T08:00:45.000Z');
      expect(formatIsoDateRange(start, end, Timezone.UTC)).toEqual(
        '2024-05-06, 08:00:15 → 08:00:45',
      );
    });

    it('checks for whole hours in the given timezone', () => {
      const timezone = new Timezone('Asia/Kolkata');
      expect(
        formatIsoDateRange(
          new Date('2024-05-06T08:30:00.000Z'),
          new Date('2024-05-06T12:30:00.000Z'),
          timezone,
        ),
      ).toEqual('2024-05-06, 14:00 → 18:00');
      expect(
        formatIsoDateRange(
          new Date('2024-05-06T08:00:00.000Z'),
          new Date('2024-05-06T12:00:00.000Z'),
          timezone,
        ),
      ).toEqual('2024-05-06, 13:30:00 → 17:30:00');
    });
  });
});
