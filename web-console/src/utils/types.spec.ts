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
import { Column } from 'druid-query-toolkit';

import {
  columnToIcon,
  columnToSummary,
  columnToWidth,
  dataTypeToIcon,
  dataTypeToWidth,
} from './types';

describe('types', () => {
  describe('columnToSummary', () => {
    it('formats column name with optional SQL and native types', () => {
      expect(
        columnToSummary(new Column({ name: 'city', sqlType: 'VARCHAR', nativeType: 'STRING' })),
      ).toEqual('city\nSQL type: VARCHAR\nNative type: STRING');
      expect(columnToSummary(new Column({ name: 'x' }))).toEqual('x');
    });
  });

  describe('dataTypeToIcon and columnToIcon', () => {
    it('maps known SQL and Druid native types to icons', () => {
      expect(dataTypeToIcon('TIMESTAMP')).toEqual(IconNames.TIME);
      expect(dataTypeToIcon('BOOLEAN')).toEqual(IconNames.SEGMENTED_CONTROL);
      expect(dataTypeToIcon('VARCHAR')).toEqual(IconNames.FONT);
      expect(dataTypeToIcon('BIGINT')).toEqual(IconNames.NUMERICAL);
      expect(dataTypeToIcon('DOUBLE')).toEqual(IconNames.FLOATING_POINT);
      expect(dataTypeToIcon('ARRAY<STRING>')).toEqual(IconNames.ARRAY_STRING);
      expect(dataTypeToIcon('COMPLEX<JSON>')).toEqual(IconNames.DIAGRAM_TREE);
      expect(dataTypeToIcon('ARRAY<UNKNOWN>')).toEqual(IconNames.ARRAY);
      expect(dataTypeToIcon('COMPLEX<CUSTOM>')).toEqual(IconNames.ASTERISK);
      expect(dataTypeToIcon('OTHER')).toEqual(IconNames.HELP);
    });

    it('prefers TIMESTAMP and BOOLEAN sqlType in columnToIcon', () => {
      expect(
        columnToIcon(new Column({ name: '__time', sqlType: 'TIMESTAMP', nativeType: 'LONG' })),
      ).toEqual(IconNames.TIME);
      expect(
        columnToIcon(new Column({ name: 'flag', sqlType: 'BOOLEAN', nativeType: 'LONG' })),
      ).toEqual(IconNames.SEGMENTED_CONTROL);
      expect(columnToIcon(new Column({ name: 'untyped' }))).toBeUndefined();
    });
  });

  describe('dataTypeToWidth and columnToWidth', () => {
    it('returns expected column widths by type', () => {
      expect(dataTypeToWidth('TIMESTAMP')).toEqual(180);
      expect(dataTypeToWidth('BOOLEAN')).toEqual(100);
      expect(dataTypeToWidth('VARCHAR')).toEqual(150);
      expect(dataTypeToWidth('DOUBLE')).toEqual(120);
      expect(dataTypeToWidth('ARRAY<STRING>')).toEqual(200);
      expect(dataTypeToWidth('ARRAY<LONG>')).toEqual(180);
      expect(dataTypeToWidth('COMPLEX<JSON>')).toEqual(300);
      expect(dataTypeToWidth('COMPLEX<CUSTOM>')).toEqual(150);
      expect(columnToWidth(new Column({ name: 'untyped' }))).toEqual(180);
    });
  });
});
