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

import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';

import { Capabilities } from '../../helpers';

import { RetentionDialog } from './retention-dialog';

let resolveTiers: ((tiers: { tier: string }[]) => void) | undefined;
jest.mock('../../utils', () => ({
  ...jest.requireActual('../../utils'),
  queryDruidSql: () =>
    new Promise(resolve => {
      resolveTiers = resolve;
    }),
  getApiArray: () => Promise.resolve([]),
}));

describe('RetentionDialog', () => {
  it('matches snapshot', () => {
    const retentionDialog = (
      <RetentionDialog
        datasource="test-datasource"
        rules={[
          {
            period: 'P1000Y',
            includeFuture: true,
            tieredReplicants: { _default_tier: 2 },
            type: 'loadByPeriod',
          },
        ]}
        defaultRules={[{ tieredReplicants: { _default_tier: 2 }, type: 'loadForever' }]}
        capabilities={Capabilities.FULL}
        onEditDefaults={() => {}}
        onCancel={() => {}}
        onSave={() => {}}
      />
    );
    render(retentionDialog);
    expect(document.body.lastChild).toMatchSnapshot();
  });

  it('adds a new rule on the first tier, once the tiers are known', async () => {
    resolveTiers = undefined;
    const onSave = jest.fn();
    render(
      <RetentionDialog
        datasource="test-datasource"
        rules={[]}
        defaultRules={[]}
        capabilities={Capabilities.FULL}
        onEditDefaults={() => {}}
        onCancel={() => {}}
        onSave={onSave}
      />,
    );

    const newRuleButton = screen.getByRole('button', { name: 'New rule' });
    expect(newRuleButton).toHaveProperty('disabled', true);

    await waitFor(() => expect(resolveTiers).toBeDefined());
    act(() => resolveTiers!([{ tier: 'hot' }, { tier: 'cold' }]));
    await waitFor(() => expect(newRuleButton).toHaveProperty('disabled', false));

    fireEvent.click(newRuleButton);
    fireEvent.click(screen.getByRole('button', { name: 'Next' }));
    fireEvent.change(screen.getByPlaceholderText('Enter description here'), {
      target: { value: 'Add a rule' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(onSave).toHaveBeenCalledWith(
      'test-datasource',
      [{ type: 'loadForever', tieredReplicants: { hot: 2 } }],
      'Add a rule',
    );
  });

  it('does not add a new rule when there are no tiers', async () => {
    resolveTiers = undefined;
    render(
      <RetentionDialog
        datasource="test-datasource"
        rules={[]}
        defaultRules={[]}
        capabilities={Capabilities.FULL}
        onEditDefaults={() => {}}
        onCancel={() => {}}
        onSave={() => {}}
      />,
    );

    await waitFor(() => expect(resolveTiers).toBeDefined());
    await act(async () => {
      resolveTiers!([]);
      await new Promise(resolve => setTimeout(resolve, 0));
    });
    expect(screen.getByRole('button', { name: 'New rule' })).toHaveProperty('disabled', true);
  });
});
