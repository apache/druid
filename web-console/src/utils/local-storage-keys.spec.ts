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

import {
  localStorageGet,
  localStorageGetJson,
  LocalStorageKeys,
  localStorageRemove,
  localStorageSet,
  localStorageSetJson,
  setLocalStorageNamespace,
} from './local-storage-keys';

describe('local-storage-keys', () => {
  beforeEach(() => {
    localStorage.clear();
    setLocalStorageNamespace('');
  });

  afterEach(() => {
    localStorage.clear();
    setLocalStorageNamespace('');
  });

  it('sets, gets, and removes plain string values', () => {
    localStorageSet(LocalStorageKeys.LIVE_QUERY_MODE, 'auto');
    expect(localStorageGet(LocalStorageKeys.LIVE_QUERY_MODE)).toEqual('auto');

    localStorageRemove(LocalStorageKeys.LIVE_QUERY_MODE);
    expect(localStorageGet(LocalStorageKeys.LIVE_QUERY_MODE)).toBeUndefined();
  });

  it('uses configured namespace and falls back to unnamespaced key on read', () => {
    localStorage.setItem(LocalStorageKeys.QUERY_KEY, 'legacy-query');
    setLocalStorageNamespace('cluster-a');

    expect(localStorageGet(LocalStorageKeys.QUERY_KEY)).toEqual('legacy-query');

    localStorageSet(LocalStorageKeys.QUERY_KEY, 'scoped-query');
    expect(localStorage.getItem('cluster-a:druid-console-query')).toEqual('scoped-query');
    expect(localStorageGet(LocalStorageKeys.QUERY_KEY)).toEqual('scoped-query');

    localStorageRemove(LocalStorageKeys.QUERY_KEY);
    expect(localStorage.getItem('cluster-a:druid-console-query')).toBeNull();
  });

  it('serializes and deserializes JSON values and handles invalid JSON safely', () => {
    localStorageSetJson(LocalStorageKeys.QUERY_CONTEXT, { maxNumTasks: 4 });
    expect(localStorageGetJson(LocalStorageKeys.QUERY_CONTEXT)).toEqual({ maxNumTasks: 4 });

    localStorageSet(LocalStorageKeys.QUERY_CONTEXT, '{not-valid-json');
    expect(localStorageGetJson(LocalStorageKeys.QUERY_CONTEXT)).toBeUndefined();
  });
});
