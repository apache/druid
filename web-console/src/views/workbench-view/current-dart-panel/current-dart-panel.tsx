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

import { Button, Icon, Intent, Menu, MenuDivider, MenuItem, PopoverNext } from '@blueprintjs/core';
import { type IconName, IconNames } from '@blueprintjs/icons';
import classNames from 'classnames';
import React, { useState } from 'react';
import { useStore } from 'zustand';

import { Loader } from '../../../components';
import { compareForDisplay, type DartQueryEntry } from '../../../druid-models';
import { useClock, useInterval, useQueryManager } from '../../../hooks';
import { Api, AppToaster } from '../../../singletons';
import { copyToClipboard, formatDuration, prettyFormatIsoDate } from '../../../utils';
import { CancelQueryDialog } from '../cancel-query-dialog/cancel-query-dialog';
import { getMsqDartVersion, WORK_STATE_STORE } from '../work-state-store';

import './current-dart-panel.scss';

function stateToIconAndColor(status: DartQueryEntry['state']): [IconName, string] {
  switch (status) {
    case 'RUNNING':
      return [IconNames.REFRESH, '#2167d5'];
    case 'ACCEPTED':
      return [IconNames.CIRCLE, '#d5631a'];
    case 'SUCCESS':
      return [IconNames.TICK_CIRCLE, '#57d500'];
    case 'FAILED':
      return [IconNames.DELETE, '#9f0d0a'];
    case 'CANCELED':
      return [IconNames.DISABLE, '#8d8d8d'];
    default:
      return [IconNames.CIRCLE, '#8d8d8d'];
  }
}

export interface CurrentViberPanelProps {
  onExecutionDetails(id: string): void;
  onClose(): void;
}

export const CurrentDartPanel = React.memo(function CurrentViberPanel(
  props: CurrentViberPanelProps,
) {
  const { onExecutionDetails, onClose } = props;

  const [confirmCancelId, setConfirmCancelId] = useState<string | undefined>();

  const [dartQueryEntriesState, queryManager] = useQueryManager<number, DartQueryEntry[]>({
    query: useStore(WORK_STATE_STORE, getMsqDartVersion),
    processQuery: async (_, signal) => {
      const queries = (
        await Api.instance.get('/druid/v2/sql/queries?engine=msq-dart&includeComplete', { signal })
      ).data.queries as DartQueryEntry[];
      queries.sort(compareForDisplay);
      return queries;
    },
  });

  useInterval(() => {
    queryManager.rerunLastQuery(true);
  }, 3000);

  const now = useClock();

  const dartQueryEntries = dartQueryEntriesState.getSomeData();
  return (
    <div className="current-dart-panel">
      <div className="title">
        Current Dart queries
        <Button
          className="close-button"
          icon={IconNames.CROSS}
          variant="minimal"
          onClick={onClose}
        />
      </div>
      {dartQueryEntries ? (
        <div className="work-entries">
          {dartQueryEntries.map(w => {
            const menu = (
              <Menu>
                <MenuItem
                  icon={IconNames.EYE_OPEN}
                  text="Show details"
                  onClick={() => {
                    onExecutionDetails(w.sqlQueryId);
                  }}
                />
                <MenuItem
                  icon={IconNames.DUPLICATE}
                  text="Copy SQL ID"
                  onClick={() => {
                    copyToClipboard(w.sqlQueryId);
                    AppToaster.show({
                      message: `${w.sqlQueryId} copied to clipboard`,
                      intent: Intent.SUCCESS,
                    });
                  }}
                />
                <MenuItem
                  icon={IconNames.DUPLICATE}
                  text="Copy Dart ID"
                  onClick={() => {
                    copyToClipboard(w.dartQueryId);
                    AppToaster.show({
                      message: `${w.dartQueryId} copied to clipboard`,
                      intent: Intent.SUCCESS,
                    });
                  }}
                />
                <MenuItem
                  icon={IconNames.DUPLICATE}
                  text="Copy Identity"
                  onClick={() => {
                    copyToClipboard(w.identity);
                    AppToaster.show({
                      message: `${w.identity} copied to clipboard`,
                      intent: Intent.SUCCESS,
                    });
                  }}
                />
                {(w.state === 'ACCEPTED' || w.state === 'RUNNING') && (
                  <>
                    <MenuDivider />
                    <MenuItem
                      icon={IconNames.CROSS}
                      text="Cancel query"
                      intent={Intent.DANGER}
                      onClick={() => setConfirmCancelId(w.sqlQueryId)}
                    />
                  </>
                )}
              </Menu>
            );

            const duration = now.valueOf() - new Date(w.startTime).valueOf();

            const [icon, color] = stateToIconAndColor(w.state);
            const anonymous = w.identity === 'allowAll' && w.authenticator === 'allowAll';
            return (
              <PopoverNext
                className="work-entry"
                key={w.sqlQueryId}
                placement="left"
                content={menu}
                lazy
                shouldReturnFocusOnClose={false}
              >
                <div onDoubleClick={() => onExecutionDetails(w.sqlQueryId)}>
                  <div
                    className="line1"
                    data-tooltip={`Engine: ${w.engine}\nSQL ID: ${w.sqlQueryId}`}
                  >
                    <Icon
                      className={`status-icon ${w.state.toLowerCase()}`}
                      icon={icon}
                      style={{ color }}
                      data-tooltip={`State: ${w.state}`}
                    />
                    <div className="timing">
                      {prettyFormatIsoDate(w.startTime) +
                        ((w.state === 'RUNNING' || w.state === 'ACCEPTED') && duration > 0
                          ? ` (${formatDuration(duration)})`
                          : '')}
                    </div>
                  </div>
                  <div className="line2">
                    <Icon className="identity-icon" icon={IconNames.MUGSHOT} />
                    <div
                      className={classNames('identity-identity', { anonymous })}
                      data-tooltip={`Identity: ${w.identity}\nAuthenticator: ${w.authenticator}`}
                    >
                      {anonymous ? 'anonymous' : `${w.identity} (${w.authenticator})`}
                    </div>
                  </div>
                </div>
              </PopoverNext>
            );
          })}
        </div>
      ) : dartQueryEntriesState.isLoading() ? (
        <Loader />
      ) : undefined}
      {confirmCancelId && (
        <CancelQueryDialog
          // eslint-disable-next-line @typescript-eslint/no-misused-promises
          onCancel={async () => {
            if (!confirmCancelId) return;
            try {
              await Api.instance.delete(`/druid/v2/sql/${Api.encodePath(confirmCancelId)}`);
            } catch (e: any) {
              if (e.response?.status === 404) {
                // Query may have already completed or been canceled, which is fine.
              } else {
                AppToaster.show({
                  message: 'Could not cancel query',
                  intent: Intent.DANGER,
                });
                return;
              }
            }
            AppToaster.show({
              message: 'Query canceled or no longer running',
              intent: Intent.SUCCESS,
            });
            queryManager.rerunLastQuery();
          }}
          onDismiss={() => setConfirmCancelId(undefined)}
        />
      )}
    </div>
  );
});
