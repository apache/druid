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

import type { DartQueryEntry } from './dart-query-entry';
import { compareForDisplay } from './dart-query-entry';

function makeEntry(
  sqlQueryId: string,
  state: DartQueryEntry['state'],
  startTime: string,
  durationMs?: number,
): DartQueryEntry {
  return {
    engine: 'msq-dart',
    sqlQueryId,
    dartQueryId: `dart-${sqlQueryId}`,
    sql: 'SELECT 1',
    authenticator: 'allowAll',
    identity: 'allowAll',
    startTime,
    state,
    durationMs,
  };
}

describe('dart-query-entry', () => {
  it('orders RUNNING before ACCEPTED before finished queries, newest first', () => {
    const entries: DartQueryEntry[] = [
      makeEntry('finished-older', 'SUCCESS', '2026-01-01T10:00:00.000Z', 1000),
      makeEntry('accepted-older', 'ACCEPTED', '2026-01-01T09:00:00.000Z'),
      makeEntry('running-older', 'RUNNING', '2026-01-01T08:00:00.000Z'),
      makeEntry('finished-newer', 'FAILED', '2026-01-01T10:00:00.000Z', 5000),
      makeEntry('running-newer', 'RUNNING', '2026-01-01T11:00:00.000Z'),
    ];

    const sortedIds = [...entries].sort(compareForDisplay).map(e => e.sqlQueryId);
    expect(sortedIds).toEqual([
      'running-newer',
      'running-older',
      'accepted-older',
      'finished-newer',
      'finished-older',
    ]);
  });
});
