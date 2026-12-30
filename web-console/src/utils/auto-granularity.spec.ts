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

import { Duration } from 'chronoshift';
import { SqlExpression } from 'druid-query-toolkit';

import {
  getAutoGranularity,
  getTimeSpanInExpression,
  pickSmallestGranularityThatFits,
} from './auto-granularity';

describe('auto-granularity', () => {
  describe('getTimeSpanInExpression', () => {
    it('extracts span from time interval filter', () => {
      const expr = SqlExpression.parse(
        `TIMESTAMP '2024-01-01 00:00:00' <= "__time" AND "__time" < TIMESTAMP '2024-01-02 00:00:00'`,
      );
      expect(getTimeSpanInExpression(expr, '__time')).toEqual(86400000);
    });

    it('extracts span from relative time filter', () => {
      const expr = SqlExpression.parse(
        `TIME_SHIFT(CURRENT_TIMESTAMP, 'PT1H', -1) <= "__time" AND "__time" < CURRENT_TIMESTAMP`,
      );
      expect(getTimeSpanInExpression(expr, '__time')).toEqual(3600000);
    });

    it('returns undefined when time column does not match', () => {
      const expr = SqlExpression.parse(
        `TIMESTAMP '2024-01-01 00:00:00' <= "other_time" AND "other_time" < TIMESTAMP '2024-01-02 00:00:00'`,
      );
      expect(getTimeSpanInExpression(expr, '__time')).toBeUndefined();
    });
  });

  describe('pickSmallestGranularityThatFits', () => {
    const options = ['PT1M', 'PT5M', 'PT1H', 'P1D'].map(s => new Duration(s));

    it('picks the smallest granularity whose bucket count is below maxEntities', () => {
      expect(pickSmallestGranularityThatFits(options, 3600000, 100).toString()).toEqual('PT1M');
      expect(pickSmallestGranularityThatFits(options, 3600000, 20).toString()).toEqual('PT5M');
      expect(pickSmallestGranularityThatFits(options, 3600000, 10).toString()).toEqual('PT1H');
    });

    it('falls back to the largest granularity when none fit', () => {
      expect(pickSmallestGranularityThatFits(options, 86400000 * 10, 5).toString()).toEqual('P1D');
    });
  });

  describe('getAutoGranularity', () => {
    it('returns P1D when no time span is found', () => {
      const expr = SqlExpression.parse(`"channel" = 'en'`);
      expect(getAutoGranularity(expr, '__time', 100)).toEqual('P1D');
    });

    it('picks an appropriate granularity for a matching time filter', () => {
      const expr = SqlExpression.parse(
        `TIMESTAMP '2024-01-01 00:00:00' <= "__time" AND "__time" < TIMESTAMP '2024-01-01 02:00:00'`,
      );
      expect(getAutoGranularity(expr, '__time', 50)).toEqual('PT5M');
    });
  });
});
