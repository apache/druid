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

import React from 'react';

import { Loader } from '../../../components';
import { Execution } from '../../../druid-models';
import { getTaskExecution } from '../../../helpers';
import { useInterval, useQueryManager } from '../../../hooks';
import { Api } from '../../../singletons';
import { QueryState } from '../../../utils';
import type { ExecutionDetailsTab } from '../execution-details-pane/execution-details-pane';
import { ExecutionDetailsPane } from '../execution-details-pane/execution-details-pane';

async function getDartExecution(sqlQueryId: string, signal: AbortSignal): Promise<Execution> {
  const { data } = await Api.instance.get(
    `/druid/v2/sql/queries/${Api.encodePath(sqlQueryId)}/reports?engine=msq-dart`,
    { signal },
  );

  if (!data.report) throw new Error('Query not started yet');

  return Execution.fromDartReport(data.report)
    .changeSqlQuery(data.query.sql)
    .changeSqlQueryId(data.query.sqlQueryId);
}

export interface ExecutionDetailsPaneLoaderProps {
  type: 'task' | 'dart';
  id: string;
  initTab?: ExecutionDetailsTab;
  initExecution?: Execution;
  goToTask(taskId: string): void;
}

export const ExecutionDetailsPaneLoader = React.memo(function ExecutionDetailsPaneLoader(
  props: ExecutionDetailsPaneLoaderProps,
) {
  const { type, id, initTab, initExecution, goToTask } = props;

  const [executionState, queryManager] = useQueryManager<string, Execution>({
    initQuery: initExecution ? undefined : id,
    initState: initExecution ? new QueryState({ data: initExecution }) : undefined,
    processQuery: (id, signal) => {
      if (type === 'task') {
        return getTaskExecution(id, undefined, signal);
      } else {
        return getDartExecution(id, signal);
      }
    },
  });

  useInterval(() => {
    const execution = executionState.data;
    if (!execution) return;
    if (execution.isWaitingForQuery()) {
      queryManager.rerunLastQuery();
    }
  }, 1000);

  const execution = executionState.getSomeData();
  if (execution) {
    return <ExecutionDetailsPane execution={execution} initTab={initTab} goToTask={goToTask} />;
  } else if (executionState.isLoading()) {
    return <Loader className="execution-stages-pane" />;
  } else if (executionState.isError()) {
    return <div>{executionState.getErrorMessage()}</div>;
  } else {
    return null;
  }
});
