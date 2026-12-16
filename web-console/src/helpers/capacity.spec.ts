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

import { Api } from '../singletons';

import { getClusterCapacity, maybeGetClusterCapacity } from './capacity';

describe('capacity', () => {
  beforeEach(() => {
    Api.initialize();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('computes available, used, and total task slots from worker capacity', async () => {
    const getSpy = jest.spyOn(Api.instance, 'get').mockResolvedValue({
      data: { usedClusterCapacity: 3, currentClusterCapacity: 10 },
    });

    await expect(getClusterCapacity()).resolves.toEqual({
      availableTaskSlots: 7,
      usedTaskSlots: 3,
      totalTaskSlots: 10,
    });
    expect(getSpy).toHaveBeenCalledWith('/druid/indexer/v1/totalWorkerCapacity', {
      timeout: 5000,
    });
  });

  it('returns undefined in maybeGetClusterCapacity when the request fails', async () => {
    jest.spyOn(Api.instance, 'get').mockRejectedValue(new Error('network error'));
    await expect(maybeGetClusterCapacity()).resolves.toBeUndefined();
  });
});
