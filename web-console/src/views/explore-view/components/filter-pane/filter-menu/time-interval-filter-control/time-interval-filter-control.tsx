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

import { FormGroup } from '@blueprintjs/core';
import type { TimeIntervalFilterPattern } from 'druid-query-toolkit';
import React, { useState } from 'react';

import type { QuerySource } from '../../../../models';
import { IsoDateInput } from '../../../iso-date-input/iso-date-input';

import './time-interval-filter-control.scss';

type DateField = 'start' | 'end';

export interface TimeIntervalFilterControlProps {
  querySource: QuerySource;
  filterPattern: TimeIntervalFilterPattern;
  setFilterPatternOrIssue(
    filterPattern: TimeIntervalFilterPattern | undefined,
    issue: string | undefined,
  ): void;
  onIssue(issue: string): void;
}

export const TimeIntervalFilterControl = React.memo(function TimeIntervalFilterControl(
  props: TimeIntervalFilterControlProps,
) {
  const { filterPattern, setFilterPatternOrIssue, onIssue } = props;
  const [pendingDates, setPendingDates] = useState<Pick<TimeIntervalFilterPattern, DateField>>();
  const [errors, setErrors] = useState<{ start?: string; end?: string }>({});
  const { start, end } = pendingDates || filterPattern;

  function reportError(field: DateField, issue: string) {
    const message = `Bad ${field} date: ${issue}`;
    setErrors({ ...errors, [field]: message });
    onIssue(message);
  }

  function changeDate(field: DateField, date: Date) {
    const dates = { start, end, [field]: date };
    const otherError = field === 'start' ? errors.end : errors.start;
    if (errors[field]) setErrors({ ...errors, [field]: undefined });

    if (otherError || dates.end <= dates.start) {
      setPendingDates(dates);
      const issue =
        otherError ||
        (field === 'start'
          ? 'Start date must be before end date'
          : 'End date must be after start date');
      setFilterPatternOrIssue(undefined, issue);
    } else {
      setPendingDates(undefined);
      setFilterPatternOrIssue({ ...filterPattern, ...dates }, undefined);
    }
  }

  return (
    <div className="time-interval-filter-control">
      <FormGroup label="Start">
        <IsoDateInput
          date={start}
          onChange={start => changeDate('start', start)}
          onIssue={issue => reportError('start', issue)}
        />
      </FormGroup>
      <FormGroup label="End">
        <IsoDateInput
          date={end}
          onChange={end => changeDate('end', end)}
          onIssue={issue => reportError('end', issue)}
        />
      </FormGroup>
    </div>
  );
});
