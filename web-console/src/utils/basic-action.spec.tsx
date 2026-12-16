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

import { IconNames } from '@blueprintjs/icons';
import { fireEvent, render } from '@testing-library/react';

import { basicActionsToMenu } from './basic-action';

describe('basic-action', () => {
  it('returns undefined when basicActions is empty', () => {
    expect(basicActionsToMenu([])).toBeUndefined();
  });

  it('renders menu items with optional title and triggers onAction', () => {
    const onRun = jest.fn();
    const onDelete = jest.fn();
    const menu = basicActionsToMenu(
      [
        { icon: IconNames.PLAY, title: 'Run', onAction: onRun },
        { icon: IconNames.TRASH, title: 'Delete', onAction: onDelete, disabledReason: 'Locked' },
      ],
      'Actions',
    );

    if (!menu) throw new Error('Expected menu element');
    const { getByText } = render(menu);
    expect(getByText('Actions')).toBeTruthy();

    fireEvent.click(getByText('Run'));
    expect(onRun).toHaveBeenCalledTimes(1);

    const deleteItem = getByText('Delete').closest('a, button');
    expect(deleteItem?.getAttribute('data-super-title')).toEqual('Locked');
  });
});
