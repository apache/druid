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

import { act, renderHook } from '@testing-library/react';

import { localStorageGetJson, LocalStorageKeys } from '../utils';

import { useLocalStorageState } from './use-local-storage-state';

describe('useLocalStorageState', () => {
  beforeEach(() => {
    localStorage.clear();
  });

  afterEach(() => {
    localStorage.clear();
  });

  it('uses initialValue when storage is empty and persists updates', () => {
    const { result } = renderHook(() =>
      useLocalStorageState(LocalStorageKeys.LIVE_QUERY_MODE, 'auto'),
    );

    expect(result.current[0]).toEqual('auto');

    act(() => {
      result.current[1]('on');
    });

    expect(result.current[0]).toEqual('on');
    expect(localStorageGetJson(LocalStorageKeys.LIVE_QUERY_MODE)).toEqual('on');

    act(() => {
      result.current[1](prev => `${prev}-updated`);
    });

    expect(result.current[0]).toEqual('on-updated');
    expect(localStorageGetJson(LocalStorageKeys.LIVE_QUERY_MODE)).toEqual('on-updated');
  });
});
