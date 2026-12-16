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

import { Api } from '../singletons';

import * as download from './download';
import { downloadQueryDetailArchive } from './download-query-detail-archive';

describe('downloadQueryDetailArchive', () => {
  beforeEach(() => {
    Api.initialize();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('collects available endpoints and downloads a JSON archive', async () => {
    const getSpy = jest.spyOn(Api.instance, 'get').mockImplementation((url: string) => {
      if (url.endsWith('/status')) {
        return Promise.resolve({ data: { version: '39.0.0' } });
      }
      if (url.endsWith('/reports')) {
        return Promise.resolve({ data: { multiStageQuery: { taskId: 'q/1' } } });
      }
      return Promise.reject(new Error('not available'));
    });
    const downloadSpy = jest.spyOn(download, 'downloadFile').mockImplementation(() => {});

    await downloadQueryDetailArchive('q/1');

    expect(getSpy).toHaveBeenCalledWith('/druid/indexer/v1/task/q/1/status');
    expect(getSpy).toHaveBeenCalledWith('/druid/indexer/v1/task/q/1/reports');
    expect(getSpy).toHaveBeenCalledWith('/druid/indexer/v1/task/q/1');
    expect(getSpy).toHaveBeenCalledWith('/druid/v2/sql/statements/q/1');
    expect(getSpy).toHaveBeenCalledWith('/status');

    expect(downloadSpy).toHaveBeenCalledTimes(1);
    const [content, format, filename] = downloadSpy.mock.calls[0];
    expect(format).toEqual('json');
    expect(filename).toEqual('query_detail_q/1.archive.json');
    const parsed = JSON.parse(content);
    expect(parsed.id).toEqual('q/1');
    expect(parsed.detailArchiveVersion).toEqual(2);
    expect(parsed.reports).toEqual({ multiStageQuery: { taskId: 'q/1' } });
    expect(parsed.serverStatus).toEqual({ version: '39.0.0' });
    expect(parsed.payload).toBeUndefined();
  });
});
