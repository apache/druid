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

import { LocalStorageBackedVisibility } from './local-storage-backed-visibility';
import { LocalStorageKeys, localStorageSetJson } from './local-storage-keys';

describe('LocalStorageBackedVisibility', () => {
  beforeEach(() => {
    localStorage.clear();
  });

  afterEach(() => {
    localStorage.clear();
  });

  it('respects defaultHidden and toggles visibility while persisting to localStorage', () => {
    const initial = new LocalStorageBackedVisibility(LocalStorageKeys.TASK_TABLE_COLUMN_SELECTION, [
      'Error',
      'Location',
    ]);

    expect(initial.shown('Task ID')).toBe(true);
    expect(initial.shown('Error')).toBe(false);
    expect(initial.shown('Error', 'Task ID')).toBe(true);
    expect(initial.getHiddenColumns()).toEqual(['Error', 'Location']);

    const toggled = initial.toggle('Error').toggle('Task ID');
    expect(toggled.shown('Error')).toBe(true);
    expect(toggled.shown('Task ID')).toBe(false);
    expect(toggled.getHiddenColumns()).toEqual(['Task ID', 'Location']);

    const reloaded = new LocalStorageBackedVisibility(
      LocalStorageKeys.TASK_TABLE_COLUMN_SELECTION,
      ['Error', 'Location'],
    );
    expect(reloaded.shown('Error')).toBe(true);
    expect(reloaded.shown('Task ID')).toBe(false);
  });

  it('supports legacy array format in localStorage', () => {
    localStorageSetJson(LocalStorageKeys.SEGMENT_TABLE_COLUMN_SELECTION, ['Shard type', 'Size']);
    const visibility = new LocalStorageBackedVisibility(
      LocalStorageKeys.SEGMENT_TABLE_COLUMN_SELECTION,
    );
    expect(visibility.shown('Shard type')).toBe(false);
    expect(visibility.shown('Size')).toBe(false);
    expect(visibility.shown('Datasource')).toBe(true);
  });
});
