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

import { max, sum } from 'd3-array';

import { AutoForm } from '../../components';
import type { NumberLike } from '../../utils';
import {
  countBy,
  deleteKeys,
  filterMap,
  groupByAsMap,
  isNumberLike,
  oneOf,
  zeroDivide,
} from '../../utils';
import type { InputFormat } from '../input-format/input-format';
import type { InputSource } from '../input-source/input-source';

import type { GraphInfo } from './graph-info';
import { computeNextInfo } from './graph-info';

const SHUFFLE_WEIGHT = 0.5;
const READING_INPUT_WITH_SHUFFLE_WEIGHT = 1 - SHUFFLE_WEIGHT;

export type InOut = 'in' | 'out';

function simpleSum(xs: NumberLike[]): number {
  return sum(xs, x => Number(x));
}

function aggregateThings<T>(
  things: T[],
  aggregators: {
    [Property in keyof T]: T[Property] | ((vs: T[Property][], ts: T[]) => T[Property]);
  },
): T {
  return Object.fromEntries(
    Object.entries(aggregators).map(([k, f]) => [
      k,
      typeof f === 'function'
        ? f(
            filterMap(things, t => (t as any)[k]),
            things,
          )
        : f,
    ]),
  ) as any;
}

function filterToExistingKeys<T>(keys: (keyof T)[], ts: T[]): (keyof T)[] {
  return keys.filter(k => ts.some(t => Object.hasOwn(t as any, k)));
}

function objectFromKeys<T>(keys: string[], value: T): Record<string, T> {
  return Object.fromEntries(keys.map(k => [k, value]));
}

export type StageInput =
  | {
      type: 'stage';
      stage: number;
    }
  | {
      type: 'table';
      dataSource: string;
      intervals?: string[];
    }
  | {
      type: 'external';
      inputSource: InputSource;
      inputFormat: InputFormat;
      signature: any[];
    };

export interface StageDefinition {
  stageNumber: number;
  definition: {
    id: string;
    input: StageInput[];
    broadcast?: number[];
    processor: {
      type: string;
      [k: string]: any;
    };
    signature: any;
    shuffleSpec?: {
      type: string;
      clusterBy?: ClusterBy;
      targetSize?: number;
      partitions?: number;
      aggregate?: boolean;
      limitHint?: number;
    };
    maxWorkerCount: number;
    shuffleCheckHasMultipleValues?: boolean;
    maxInputBytesPerWorker?: number;
  };
  phase?: 'NEW' | 'READING_INPUT' | 'POST_READING' | 'RESULTS_READY' | 'FINISHED' | 'FAILED';
  workerCount?: number;
  partitionCount?: number;
  startTime?: string;
  duration?: number;
  sort?: boolean;
  shuffle?: string;
  output?: string;
}

export interface ClusterBy {
  columns: {
    columnName: string;
    order?: 'ASCENDING' | 'DESCENDING';
  }[];
  bucketByCount?: number;
}

function formatClusterByColumns(columns: ClusterBy['columns']): string {
  return columns
    .map(part => part.columnName + (part.order === 'DESCENDING' ? ' DESC' : ''))
    .join(', ');
}

export function formatClusterBy(clusterBy: ClusterBy): string {
  const { columns, bucketByCount } = clusterBy;

  if (clusterBy.bucketByCount) {
    return [
      `Partition by: ${formatClusterByColumns(columns.slice(0, bucketByCount))}`,
      `Cluster by: ${formatClusterByColumns(columns.slice(bucketByCount))}`,
    ].join('\n');
  } else {
    return `Cluster by: ${formatClusterByColumns(columns)}`;
  }
}

export interface StageWorkerCounter {
  [k: `input${number}`]: ChannelCounter | undefined;
  output?: ChannelCounter;
  shuffle?: ChannelCounter;
  sortProgress?: SortProgressCounter;
  segmentGenerationProgress?: SegmentGenerationProgressCounter;
  warnings?: WarningCounter;
  cpu?: CpusCounter;
  storage?: StorageCounter;
}

export type ChannelCounterName = `input${number}` | 'output' | 'shuffle';

export type CounterName = keyof StageWorkerCounter;

function tallyWarningCount(warningCounter: WarningCounter): number {
  return sum(Object.values(warningCounter), v => (isNumberLike(v) ? Number(v) : 0));
}

function sumByKey(objs: Record<string, number>[]): Record<string, number> {
  const res: Record<string, number> = {};
  for (const obj of objs) {
    for (const k in obj) {
      if (Object.hasOwn(obj, k)) {
        res[k] = (res[k] || 0) + obj[k];
      }
    }
  }
  return res;
}

export interface ChannelCounter {
  type: 'channel';
  rows?: NumberLike[];
  bytes?: NumberLike[];
  frames?: NumberLike[];
  files?: NumberLike[];
  activeFiles?: NumberLike[];
  totalFiles?: NumberLike[];
  loadBytes?: NumberLike[];
  loadTime?: NumberLike[];
  loadWait?: NumberLike[];
  loadFiles?: NumberLike[];
  queries?: NumberLike[];
  totalQueries?: NumberLike[];
}

export type ChannelFields =
  | 'rows'
  | 'bytes'
  | 'frames'
  | 'files'
  | 'activeFiles'
  | 'totalFiles'
  | 'loadBytes'
  | 'loadTime'
  | 'loadWait'
  | 'loadFiles'
  | 'queries'
  | 'totalQueries';

export interface SortProgressCounter {
  type: 'sortProgress';
  totalMergingLevels: number;
  levelToTotalBatches: Record<number, number>;
  levelToMergedBatches: Record<number, number>;
  totalMergersForUltimateLevel: number;
  progressDigest?: number;
  triviallyComplete?: boolean;
}

export interface AggregatedSortProgress {
  totalMergingLevels: Record<string, number>;
  levelToBatches: Record<string, Record<string, number>>;
}

export function aggregateSortProgressCounters(
  sortProgressCounters: SortProgressCounter[],
): AggregatedSortProgress {
  return {
    totalMergingLevels: countBy(
      sortProgressCounters.filter(c => c.totalMergingLevels >= 0),
      c => c.totalMergingLevels,
    ),
    levelToBatches: groupByAsMap(
      sortProgressCounters.flatMap(c =>
        Object.entries(c.levelToMergedBatches).map(([level, merged]) => [
          level,
          Math.max(merged, c.levelToTotalBatches[level as any] || 0),
        ]),
      ),
      ([level]) => level,
      entities => countBy(entities, x => x[1]),
    ),
  };
}

export interface SegmentGenerationProgressCounter {
  type: 'segmentGenerationProgress';
  rowsProcessed: NumberLike;
  rowsPersisted: NumberLike;
  rowsMerged: NumberLike;
  rowsPushed: NumberLike;
}

export type SegmentGenerationProgressFields =
  'rowsProcessed' | 'rowsPersisted' | 'rowsMerged' | 'rowsPushed';

export interface WarningCounter {
  type: 'warnings';
  CannotParseExternalData?: number;
  // More types of warnings might be added later
}

export type CpusCounterFields =
  | 'main'
  | 'collectKeyStatistics'
  | 'mergeInput'
  | 'hashPartitionOutput'
  | 'mixOutput'
  | 'sortOutput';

export const CPUS_COUNTER_FIELDS: CpusCounterFields[] = [
  'main',
  'collectKeyStatistics',
  'mergeInput',
  'hashPartitionOutput',
  'mixOutput',
  'sortOutput',
];

export function cpusCounterFieldTitle(k: CpusCounterFields) {
  switch (k) {
    case 'collectKeyStatistics':
      return 'Collect key stats';

    default:
      // main
      // mergeInput
      // hashPartitionOutput
      // mixOutput
      // sortOutput
      return AutoForm.makeLabelName(k);
  }
}

export interface CpusCounter {
  type: 'cpus';
  main?: CpuCounter;
  collectKeyStatistics?: CpuCounter;
  mergeInput?: CpuCounter;
  hashPartitionOutput?: CpuCounter;
  mixOutput?: CpuCounter;
  sortOutput?: CpuCounter;
}

export interface CpuCounter {
  type: 'cpu';
  cpu: NumberLike;
  wall: NumberLike;
}

export interface StorageCounter {
  type: 'storage';
  localBytesMax?: NumberLike;
  localBytesReserved: NumberLike;
  localFilesWritten: NumberLike;
  localBytesWritten: NumberLike;
  durableFileCount: NumberLike;
  durableBytesWritten: NumberLike;
}

// normalizeStorageCounter() has coerced these, so they are safe to do arithmetic on
export interface NormalizedStorageCounter {
  type: 'storage';
  localBytesMax?: number;
  localBytesReserved: number;
  localFilesWritten: number;
  localBytesWritten: number;
  durableFileCount: number;
  durableBytesWritten: number;
}

function normalizeStorageCounter(
  s: StorageCounter | undefined,
): NormalizedStorageCounter | undefined {
  if (!s) return;
  return {
    type: 'storage',
    localBytesMax: s.localBytesMax != null ? Number(s.localBytesMax) : undefined,
    localBytesReserved: Number(s.localBytesReserved),
    localFilesWritten: Number(s.localFilesWritten),
    localBytesWritten: Number(s.localBytesWritten),
    durableFileCount: Number(s.durableFileCount),
    durableBytesWritten: Number(s.durableBytesWritten),
  };
}

function sumCpuCounters(cs: CpuCounter[]): CpuCounter {
  return aggregateThings(cs, {
    type: 'cpu',
    cpu: simpleSum,
    wall: simpleSum,
  });
}

export interface SimpleWideCounter {
  index: number;
  [k: `input${number}`]: Record<ChannelFields, number> | undefined;
  output?: Record<ChannelFields, number>;
  shuffle?: Record<ChannelFields, number>;
  segmentGenerationProgress?: SegmentGenerationProgressCounter;
  cpu?: CpusCounter;
  storage?: NormalizedStorageCounter;
}

function zeroChannelFields(): Record<ChannelFields, number> {
  return {
    rows: 0,
    bytes: 0,
    frames: 0,
    files: 0,
    activeFiles: 0,
    totalFiles: 0,
    loadBytes: 0,
    loadTime: 0,
    loadWait: 0,
    loadFiles: 0,
    queries: 0,
    totalQueries: 0,
  };
}

export type Counters = Record<string, Record<string, StageWorkerCounter>>;

/**
 * Progress split into work that is done and work that is under way, each as a fraction of the whole.
 */
export interface ProgressParts {
  done: number;
  active: number;
}

export class Stages {
  static readonly QUERY_START_FACTOR = 0.05;
  static readonly QUERY_END_FACTOR = 0.05;

  static stageType(stage: StageDefinition): string {
    return stage.definition.processor.type;
  }

  static stageWeight(stage: StageDefinition): number {
    return Stages.stageType(stage) === 'limit' ? 0.1 : 1;
  }

  public readonly stages: StageDefinition[];
  private readonly counters?: Counters;

  constructor(stages: StageDefinition[], counters?: Counters) {
    this.stages = stages;
    this.counters = counters;
  }

  stageCount(): number {
    return this.stages.length;
  }

  getStage(stageNumber: number): StageDefinition {
    return this.stages[stageNumber];
  }

  getLastStage(): StageDefinition | undefined {
    return this.stages[this.stages.length - 1];
  }

  getAllCounters(): StageWorkerCounter[] {
    const { counters } = this;
    if (!counters) return [];
    return Object.values(counters).flatMap(wc => Object.values(wc));
  }

  getStageCounterTitle(stage: StageDefinition, counterName: CounterName): string {
    switch (counterName) {
      case 'output':
        return 'Processor output';

      case 'shuffle':
        return 'Shuffle output';

      case 'segmentGenerationProgress':
        return 'Segment generation';

      default:
        if (counterName.startsWith('input')) {
          const inputIndex = Number(counterName.replace('input', ''));
          return `Input${inputIndex} (${stage.definition.input[inputIndex].type})`;
        }
        return '';
    }
  }

  getCountersForStage(stage: StageDefinition): StageWorkerCounter[] {
    const { counters } = this;
    const c = counters?.[stage.stageNumber];
    return c ? Object.values(c) : [];
  }

  stageHasOutput(stage: StageDefinition): boolean {
    return Stages.stageType(stage) !== 'segmentGenerator';
  }

  stageHasShuffle(stage: StageDefinition): boolean {
    if (!this.stageHasOutput(stage)) return false;
    return Boolean(stage.sort) || this.hasCounterForStage(stage, 'shuffle');
  }

  stageFinalCounterName(stage: StageDefinition): ChannelCounterName {
    return this.stageHasShuffle(stage) ? 'shuffle' : 'output';
  }

  overallProgress(): number {
    const { stages } = this;
    let progress = 0;
    let total = Stages.QUERY_END_FACTOR;
    if (stages.length) {
      progress +=
        Stages.QUERY_START_FACTOR + sum(stages, s => this.stageProgress(s) * Stages.stageWeight(s));
      total += Stages.QUERY_START_FACTOR + sum(stages, Stages.stageWeight);
    }
    return zeroDivide(progress, total);
  }

  /**
   * Progress of a stage, where input files that are being read count as progress.
   */
  stageProgress(stage: StageDefinition): number {
    const { done, active } = this.stageProgressParts(stage);
    return done + active;
  }

  /**
   * Progress of a stage, split into work that is done and work that is under way (input files being read).
   */
  stageProgressParts(stage: StageDefinition): ProgressParts {
    switch (stage.phase) {
      case 'READING_INPUT': {
        const weight = this.stageHasShuffle(stage) ? READING_INPUT_WITH_SHUFFLE_WEIGHT : 1;
        const { done, active } = this.readingInputPhaseProgressParts(stage);
        return { done: weight * done, active: weight * active };
      }

      case 'POST_READING':
        return {
          done:
            READING_INPUT_WITH_SHUFFLE_WEIGHT +
            SHUFFLE_WEIGHT * this.postReadingPhaseProgress(stage),
          active: 0,
        };

      case 'RESULTS_READY':
      case 'FINISHED':
        return { done: 1, active: 0 };

      default:
        return { done: 0, active: 0 };
    }
  }

  readingInputPhaseProgressParts(stage: StageDefinition): ProgressParts {
    const { stages } = this;
    const { input, broadcast } = stage.definition;

    const inputFileCount = this.getTotalInputForStage(stage, 'totalFiles');
    if (inputFileCount) {
      // If we know how many files there are base the progress on how many files were read, and are being read
      return {
        done:
          sum(input, (_, i) => this.getTotalCounterForStage(stage, `input${i}`, 'files')) /
          inputFileCount,
        active:
          sum(input, (_, i) => this.getTotalCounterForStage(stage, `input${i}`, 'activeFiles')) /
          inputFileCount,
      };
    } else {
      // Otherwise, base it on the stage input divided by the output of all non-broadcast input stages,
      // use the segment generation counter in the special case of a segmentGenerator stage
      const done = zeroDivide(
        Stages.stageType(stage) === 'segmentGenerator'
          ? this.getTotalSegmentGenerationProgressForStage(stage, 'rowsPushed')
          : sum(input, (inputSource, i) =>
              inputSource.type === 'stage' && !broadcast?.includes(i)
                ? this.getTotalCounterForStage(stage, `input${i}`, 'rows')
                : 0,
            ),
        sum(input, (inputSource, i) =>
          inputSource.type === 'stage' && !broadcast?.includes(i)
            ? this.getTotalOutputForStage(stages[inputSource.stage], 'rows')
            : 0,
        ),
      );
      return { done, active: 0 };
    }
  }

  postReadingPhaseProgress(stage: StageDefinition): number {
    return this.getSortProgressForStage(stage);
  }

  currentStageIndex(): number {
    return this.stages.findIndex(({ phase }) => oneOf(phase, 'READING_INPUT', 'POST_READING'));
  }

  hasCounter(counterName: CounterName): boolean {
    const { counters } = this;
    if (!counters) return false;
    return Object.values(counters).some(counter =>
      Object.values(counter).some(c => Boolean(c[counterName])),
    );
  }

  hasCounterForStage(stage: StageDefinition, counterName: CounterName): boolean {
    return this.getCountersForStage(stage).some(c => Boolean(c[counterName]));
  }

  hasSortProgressForStage(stage: StageDefinition): boolean {
    const { counters } = this;
    if (!counters) return false;
    const { phase } = stage;
    if (phase === 'READING_INPUT') return false;

    return this.getCountersForStage(stage).some(c => {
      const sortProgress = c.sortProgress;
      return Boolean(sortProgress?.progressDigest && !sortProgress.triviallyComplete);
    });
  }

  getWarningCount(): number {
    const { counters } = this;
    if (!counters) return 0;
    return sum(this.getAllCounters(), c => {
      const warningCounter = c.warnings;
      if (!warningCounter) return 0;
      return tallyWarningCount(warningCounter);
    });
  }

  getWarningCountForStage(stage: StageDefinition): number {
    const { counters } = this;
    if (!counters) return 0;
    return sum(this.getCountersForStage(stage), c => {
      const warningCounter = c.warnings;
      if (!warningCounter) return 0;
      return tallyWarningCount(warningCounter);
    });
  }

  getWarningBreakdownForStage(stage: StageDefinition): Record<string, number> {
    const { counters } = this;
    if (!counters) return {};
    return sumByKey(
      filterMap(this.getCountersForStage(stage), c => {
        const warningCounter = c.warnings as Record<string, number> | undefined;
        if (!warningCounter) return;
        return deleteKeys(warningCounter, ['type']);
      }),
    );
  }

  getCpuTotalsForStage(stage: StageDefinition): CpusCounter {
    const cpusCounters = filterMap(this.getCountersForStage(stage), c => c.cpu);
    return aggregateThings(cpusCounters, {
      type: 'cpus',
      ...objectFromKeys(filterToExistingKeys(CPUS_COUNTER_FIELDS, cpusCounters), sumCpuCounters),
    });
  }

  getTotalCounterForStage(
    stage: StageDefinition,
    counterName: CounterName,
    field: ChannelFields,
  ): number {
    const { counters } = this;
    if (!counters) return 0;
    return sum(this.getCountersForStage(stage), c => {
      const counter = c[counterName];
      if (counter?.type !== 'channel') return 0;
      return simpleSum(counter[field] || []);
    });
  }

  getInputCountersForStage(stage: StageDefinition, field: ChannelFields): number[] {
    return stage.definition.input.map((_, i) =>
      this.getTotalCounterForStage(stage, `input${i}`, field),
    );
  }

  getTotalInputForStage(stage: StageDefinition, field: ChannelFields): number {
    return sum(this.getInputCountersForStage(stage, field));
  }

  getTotalOutputForStage(stage: StageDefinition, field: 'frames' | 'rows' | 'bytes'): number {
    return this.getTotalCounterForStage(stage, this.stageFinalCounterName(stage), field);
  }

  getSortProgressForStage(stage: StageDefinition): number {
    const { counters } = this;
    if (!counters) return 0;
    return zeroDivide(
      sum(this.getCountersForStage(stage), c => {
        const rowsToSort = c.output ? simpleSum(c.output.rows || []) : 0;
        const progressDigest = c.sortProgress?.progressDigest || 0;
        return Math.floor(rowsToSort * progressDigest);
      }),
      this.getTotalCounterForStage(stage, 'output', 'rows'),
    );
  }

  getTotalSegmentGenerationProgressForStage(
    stage: StageDefinition,
    field: SegmentGenerationProgressFields,
  ): number {
    const { counters } = this;
    if (!counters) return 0;
    return sum(this.getCountersForStage(stage), c =>
      Number(c.segmentGenerationProgress?.[field] || 0),
    );
  }

  getChannelCounterNamesForStage(stage: StageDefinition): ChannelCounterName[] {
    const { definition } = stage;

    const channelCounters = definition.input.map((_, i) => `input${i}` as ChannelCounterName);
    if (this.stageHasOutput(stage)) channelCounters.push('output');
    if (this.stageHasShuffle(stage)) channelCounters.push('shuffle');
    return channelCounters;
  }

  getByWorkerCountersForStage(stage: StageDefinition): SimpleWideCounter[] {
    const { counters } = this;
    const { stageNumber } = stage;

    const channelCounters = this.getChannelCounterNamesForStage(stage);

    const forStageCounters = counters?.[stageNumber] || {};
    return Object.entries(forStageCounters).map(([key, stageCounters]) => {
      const newWideCounter: SimpleWideCounter = {
        index: Number(key),
      };
      for (const channel of channelCounters) {
        const c = stageCounters[channel];
        newWideCounter[channel] = c
          ? {
              rows: simpleSum(c.rows || []),
              bytes: simpleSum(c.bytes || []),
              frames: simpleSum(c.frames || []),
              files: simpleSum(c.files || []),
              activeFiles: simpleSum(c.activeFiles || []),
              totalFiles: simpleSum(c.totalFiles || []),
              loadBytes: simpleSum(c.loadBytes || []),
              loadTime: simpleSum(c.loadTime || []),
              loadWait: simpleSum(c.loadWait || []),
              loadFiles: simpleSum(c.loadFiles || []),
              queries: simpleSum(c.queries || []),
              totalQueries: simpleSum(c.totalQueries || []),
            }
          : zeroChannelFields();
      }
      newWideCounter.segmentGenerationProgress = stageCounters.segmentGenerationProgress;
      newWideCounter.cpu = stageCounters.cpu;
      newWideCounter.storage = normalizeStorageCounter(stageCounters.storage);
      return newWideCounter;
    });
  }

  getInactiveWorkerCount(stage: StageDefinition): number | undefined {
    const { counters } = this;
    const { stageNumber } = stage;
    const forStageCounters = counters?.[stageNumber];
    if (!forStageCounters) return;

    const channelCounters = this.getChannelCounterNamesForStage(stage);

    // Calculate and return the number of workers that have zero interesting counters
    return sum(
      Object.values(forStageCounters).map(stageCounters => {
        // Check if the worker has any wall time recorded
        const { cpu } = stageCounters;
        if (cpu) {
          const totalWall = sum(CPUS_COUNTER_FIELDS, field => Number(cpu[field]?.wall || 0));
          if (totalWall > 0) return 0;
        }

        // Check if the worker has any channel activity
        return Number(
          channelCounters.every(channel => {
            const c = stageCounters[channel];
            if (!c) return true;
            return (
              simpleSum(c.rows || []) === 0 &&
              simpleSum(c.files || []) === 0 &&
              simpleSum(c.activeFiles || []) === 0 &&
              simpleSum(c.bytes || []) === 0 &&
              simpleSum(c.frames || []) === 0
            );
          }),
        );
      }),
    );
  }

  getPartitionChannelCounterNamesForStage(
    stage: StageDefinition,
    inOut: InOut,
  ): ChannelCounterName[] {
    if (inOut === 'in') {
      const { input, broadcast } = stage.definition;
      return filterMap(input, (input, i) =>
        input.type === 'stage' && !broadcast?.includes(i)
          ? (`input${i}` as ChannelCounterName)
          : undefined,
      );
    } else {
      return [this.stageFinalCounterName(stage)];
    }
  }

  getByPartitionCountersForStage(stage: StageDefinition, inOut: InOut): SimpleWideCounter[] {
    const counterNames = this.getPartitionChannelCounterNamesForStage(stage, inOut);
    if (!counterNames.length) return [];

    if (!this.hasCounterForStage(stage, counterNames[0])) return [];
    const stageCounters = this.getCountersForStage(stage);

    let partitionNumber = max(stageCounters, stageCounter =>
      max(counterNames, counterName => {
        const channelCounter = stageCounter[counterName];
        if (channelCounter?.type !== 'channel') return 0;
        return channelCounter.rows?.length || 0;
      }),
    );

    if (inOut === 'out') {
      partitionNumber = Math.max(partitionNumber || 0, stage.partitionCount || 0);
    }

    if (!partitionNumber) return [];

    const simpleCounters: SimpleWideCounter[] = [];

    // Initialize all portions and their counters to 0s
    for (let i = 0; i < partitionNumber; i++) {
      const newSimpleCounter: SimpleWideCounter = { index: i };
      for (const counterName of counterNames) newSimpleCounter[counterName] = zeroChannelFields();
      simpleCounters.push(newSimpleCounter);
    }

    for (const stageCounter of stageCounters) {
      for (const counterName of counterNames) {
        const channelCounter = stageCounter[counterName];
        if (channelCounter?.type !== 'channel') continue;
        const n = channelCounter.rows?.length || 0;
        if (!n) continue;

        for (let i = 0; i < n; i++) {
          const c = simpleCounters[i][counterName]!; // This must be defined as we initialized all the counters above
          c.rows += Number(channelCounter.rows?.[i] || 0);
          c.bytes += Number(channelCounter.bytes?.[i] || 0);
          c.frames += Number(channelCounter.frames?.[i] || 0);
          c.files += Number(channelCounter.files?.[i] || 0);
          c.activeFiles += Number(channelCounter.activeFiles?.[i] || 0);
          c.totalFiles += Number(channelCounter.totalFiles?.[i] || 0);
          c.loadBytes += Number(channelCounter.loadBytes?.[i] || 0);
          c.loadTime += Number(channelCounter.loadTime?.[i] || 0);
          c.loadWait += Number(channelCounter.loadWait?.[i] || 0);
          c.loadFiles += Number(channelCounter.loadFiles?.[i] || 0);
        }
      }
    }

    return simpleCounters;
  }

  getAggregatedSortProgressForStage(stage: StageDefinition): AggregatedSortProgress | undefined {
    const sortProgressCounters = filterMap(this.getCountersForStage(stage), c => c.sortProgress);
    if (!sortProgressCounters.length) return;
    return aggregateSortProgressCounters(sortProgressCounters);
  }

  getRateFromStage(stage: StageDefinition, field: ChannelFields): number | undefined {
    if (!stage.duration) return;
    if (field === 'bytes' && stage.definition.input.some(input => input.type !== 'stage')) {
      // If we have inputs that do not report bytes, don't show a rate
      return;
    }
    return Math.round(
      Math.max(
        this.getTotalInputForStage(stage, field),
        this.getTotalCounterForStage(stage, 'output', field),
      ) /
        (stage.duration / 1000),
    );
  }

  getPotentiallyStuckStageIndex(): number {
    const { stages } = this;
    const potentiallyStuckIndex = stages.findIndex(stage => typeof stage.phase === 'undefined');

    if (potentiallyStuckIndex > 0) {
      const prevStage = stages[potentiallyStuckIndex - 1];
      if (oneOf(prevStage.phase, 'NEW', 'READING_INPUT')) {
        // Previous stage is still working so this stage is not stuck, it is just waiting
        return -1;
      }
    }

    return potentiallyStuckIndex;
  }

  getGraphInfos(): GraphInfo[] {
    const { stages } = this;

    let prevInfo: GraphInfo = [];
    const ret: GraphInfo[] = [];

    for (const stage of stages) {
      ret.push(
        (prevInfo = computeNextInfo(stage, prevInfo, stage.stageNumber === stages.length - 1)),
      );
    }

    return ret;
  }
}
