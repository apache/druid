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

import { renderHook } from '@testing-library/react';

import { useLastDefined } from './use-last-defined';

describe('useLastDefined', () => {
  it('retains the last defined value when subsequent renders pass undefined', () => {
    const { result, rerender } = renderHook(
      ({ value }: { value: string | undefined }) => useLastDefined(value),
      { initialProps: { value: undefined as string | undefined } },
    );

    expect(result.current).toBeUndefined();

    rerender({ value: 'first' });
    expect(result.current).toEqual('first');

    rerender({ value: undefined });
    expect(result.current).toEqual('first');

    rerender({ value: 'second' });
    expect(result.current).toEqual('second');
  });
});
