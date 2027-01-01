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

import { fireEvent, render } from '@testing-library/react';

import type { TimeIntervalFilterControlProps } from './time-interval-filter-control';
import { TimeIntervalFilterControl } from './time-interval-filter-control';

function setup() {
  const filterPattern: TimeIntervalFilterControlProps['filterPattern'] = {
    type: 'timeInterval',
    column: '__time',
    negated: false,
    startBound: '[',
    endBound: ')',
    start: new Date('2024-01-01'),
    end: new Date('2026-01-01'),
  };
  const props: TimeIntervalFilterControlProps = {
    filterPattern,
    querySource: {} as TimeIntervalFilterControlProps['querySource'],
    setFilterPatternOrIssue: jest.fn(),
    onIssue: jest.fn(),
  };
  const { getAllByRole, rerender } = render(<TimeIntervalFilterControl {...props} />);
  const inputs = getAllByRole('textbox');

  function change(index: number, value: string) {
    fireEvent.change(inputs[index], { target: { value } });
  }

  return { props, change, rerender };
}

describe('TimeIntervalFilterControl', () => {
  it.each([0, 1])('keeps an error in input %i until that date is fixed', index => {
    const { props, change } = setup();
    const next = ['2025-01-15', '2025-02-15'];
    change(index, '2025-01-32');
    change(1 - index, next[1 - index]);

    expect(props.setFilterPatternOrIssue).toHaveBeenLastCalledWith(
      undefined,
      expect.stringContaining(index === 0 ? 'Bad start date' : 'Bad end date'),
    );

    change(index, next[index]);
    expect(props.setFilterPatternOrIssue).toHaveBeenLastCalledWith(
      { ...props.filterPattern, start: new Date(next[0]), end: new Date(next[1]) },
      undefined,
    );
  });

  it('keeps pending dates when moving the interval and changing the column', () => {
    const { props, change, rerender } = setup();
    change(0, '2028-01-01');
    const filterPattern = { ...props.filterPattern, column: 'created', negated: true };
    rerender(<TimeIntervalFilterControl {...props} filterPattern={filterPattern} />);

    change(1, '2029-01-01');
    expect(props.setFilterPatternOrIssue).toHaveBeenLastCalledWith(
      { ...filterPattern, start: new Date('2028-01-01'), end: new Date('2029-01-01') },
      undefined,
    );
  });
});
