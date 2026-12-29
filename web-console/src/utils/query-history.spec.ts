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

import type { QueryRecord } from './query-history';
import { QueryRecordUtil } from './query-history';

describe('QueryRecordUtil', () => {
  it('prepends new query records and caps history at 10 entries', () => {
    let history: readonly QueryRecord[] = [];
    for (let i = 0; i < 12; i++) {
      history = QueryRecordUtil.addQueryToHistory(history, `SELECT ${i}`, { idx: i });
    }

    expect(history).toHaveLength(10);
    expect(history[0].queryString).toEqual('SELECT 11');
    expect(history[0].queryContext).toEqual({ idx: 11 });
    expect(history[9].queryString).toEqual('SELECT 2');
  });

  it('does not duplicate when queryString and queryContext match the latest entry', () => {
    const initial = QueryRecordUtil.addQueryToHistory([], 'SELECT 1', { useCache: true });
    const same = QueryRecordUtil.addQueryToHistory(initial, 'SELECT 1', { useCache: true });
    expect(same).toBe(initial);

    const differentContext = QueryRecordUtil.addQueryToHistory(initial, 'SELECT 1', {
      useCache: false,
    });
    expect(differentContext).toHaveLength(2);
  });

  it('formats history version as YYYY-MM-DD HH:mm:ss', () => {
    expect(QueryRecordUtil.getHistoryVersion()).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/);
  });
});
