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

import { Column, QueryResult } from 'druid-query-toolkit';

import {
  applySorting,
  changePage,
  getNumericColumnBraces,
  sortedToOrderByClause,
} from './table-helpers';

describe('table-helpers', () => {
  describe('changePage', () => {
    it('updates page without mutating original pagination object', () => {
      const pagination = { page: 0, pageSize: 25 };
      expect(changePage(pagination, 3)).toEqual({ page: 3, pageSize: 25 });
      expect(pagination.page).toEqual(0);
    });
  });

  describe('getNumericColumnBraces', () => {
    const queryResult = new QueryResult({
      header: [
        new Column({ name: 'city', sqlType: 'VARCHAR', nativeType: 'STRING' }),
        new Column({ name: 'count', sqlType: 'BIGINT', nativeType: 'LONG' }),
        new Column({ name: 'score', sqlType: 'DOUBLE', nativeType: 'DOUBLE' }),
      ],
      rows: [
        ['Austin', 10, 1.5],
        ['Boston', 200, null],
        ['Chicago', 3000, 42.25],
      ],
    });

    it('collects formatted numeric values for numeric columns', () => {
      expect(getNumericColumnBraces(queryResult, undefined, undefined)).toEqual({
        1: ['10', '200', '3,000'],
        2: ['1.5', '42.25'],
      });
    });

    it('respects pagination and custom columnHints formatter', () => {
      const hints = new Map([['count', { formatter: (x: number) => `${x}x` }]]);
      expect(getNumericColumnBraces(queryResult, hints, { page: 1, pageSize: 2 })).toEqual({
        1: ['3000x'],
        2: ['42.25'],
      });
    });
  });

  describe('sortedToOrderByClause', () => {
    it('returns undefined when sorted array is empty', () => {
      expect(sortedToOrderByClause([])).toBeUndefined();
    });

    it('formats multiple sort columns into SQL ORDER BY clause', () => {
      expect(
        sortedToOrderByClause([
          { id: 'count', desc: true },
          { id: 'city', desc: false },
        ]),
      ).toEqual('ORDER BY "count" DESC, "city" ASC');
    });
  });

  describe('applySorting', () => {
    const rows = [
      { city: 'Chicago', count: 30 },
      { city: 'Austin', count: 10 },
      { city: 'Boston', count: 20 },
    ];

    it('returns input as-is when sorted is empty', () => {
      expect(applySorting(rows, [])).toBe(rows);
    });

    it('sorts ascending and descending by the first sort rule', () => {
      expect(applySorting(rows, [{ id: 'count', desc: false }]).map(r => r.city)).toEqual([
        'Austin',
        'Boston',
        'Chicago',
      ]);
      expect(applySorting(rows, [{ id: 'count', desc: true }]).map(r => r.city)).toEqual([
        'Chicago',
        'Boston',
        'Austin',
      ]);
    });
  });
});
