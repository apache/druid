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

import { render } from '@testing-library/react';

import { EXECUTION_INGEST_COMPLETE } from '../../../druid-models/mocks';

import { ExecutionProgressBarPane, TwoToneProgressBar } from './execution-progress-bar-pane';

describe('ExecutionProgressBarPane', () => {
  it('matches snapshot', () => {
    const { container } = render(
      <ExecutionProgressBarPane execution={EXECUTION_INGEST_COMPLETE} onCancel={() => {}} />,
    );

    expect(container.firstChild).toMatchSnapshot();
  });
});

describe('TwoToneProgressBar', () => {
  it('shows active work after done work', () => {
    const { container } = render(<TwoToneProgressBar progress={{ done: 0.25, active: 0.5 }} />);

    const bar = container.firstChild as HTMLElement;
    expect(bar.getAttribute('aria-valuenow')).toEqual('75');
    expect((bar.querySelector('.active') as HTMLElement).style.width).toEqual('75%');
    expect((bar.querySelector('.done') as HTMLElement).style.width).toEqual('25%');
  });
});
