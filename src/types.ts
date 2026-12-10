import type { Scheduler } from '.';
import { MaybePromise } from './helpers';
import { Collection, Filter, type MongoClient } from 'mongodb';

export type Schedule =
  | { milliseconds: number }
  | { seconds: number }
  | { minutes: number }
  | { hours: number }
  | { days: number }
  | { cron: string };

export interface HistoryItem {
  t: number;
  attempt: number;
  event: 'start' | 'complete' | 'error' | 'log';
  level?: string;
  message?: string;
}

export type JobDbEntry<Data, Result, Progress> = {
  _id: string;
  jobId: string;

  isScheduled: boolean;
  nextRun: Date;
  lock: Date | null;
  finishedOn: Date | null;
  attempt: number;

  data: Data;
  progress?: Progress;
  history: HistoryItem[];
} & ({ state: 'planned' } | { state: 'completed'; result: Result } | { state: 'error'; error: string });

export type LogLevel = 'error' | 'warn' | 'info' | 'debug';

export interface SchedulerOptions {
  client?: MongoClient | string;
  collection?: Collection<JobDbEntry<any, any, any>> | { db: string; collection: string };
  retryCount: number;
  retryDelay: number;
  lockDuration: number;
  lockCheckInterval: number;
  log: (level: LogLevel, ...args: Parameters<(typeof console)['log']>) => void;
  forwardJobLogs: boolean;
  createIndexes: boolean;
  /** Periodically delete finished executions. Off unless set. */
  cleanup?: CleanupOptions;
}

export interface CleanupOptions {
  /**
   * Delete executions that finished more than this many milliseconds ago.
   * Executions that failed before finishedOn was set on failure have none and are never deleted. Backfill them once with
   * `updateMany({ state: 'error', finishedOn: null }, [{ $set: { finishedOn: '$nextRun' } }])`.
   */
  maxAge: number;
  /** Milliseconds between sweeps. Defaults to one hour. */
  interval?: number;
  /** Which final states to delete. Defaults to both. */
  states?: ('completed' | 'error')[];
}

export interface LocalJobImplementation<Data, Result> {
  (data: Data, helpers: LocalJobHelpers): MaybePromise<Result>;
}

export interface LocalJobHelpers {
  attempt: number;
  error: unknown;
}

export interface LoggerInstance {
  (...message: unknown[]): void;
}

export interface Logger extends Record<LogLevel, LoggerInstance> {}

export interface DistributedJobImplementation<Data, Result, Progress> {
  (data: Data, helpers: DistributedJobHelpers<Data, Progress>): MaybePromise<Result>;
}

export interface DistributedJobHelpers<Data, Progress> {
  job: JobDbEntry<Data, never, Progress>;
  setProgress(progress: Progress): void;
  logger: Logger;
  flush: () => Promise<void>;
}

export interface LocalJobOptions<Data, Result> {
  run: LocalJobImplementation<Data, Result>;
  scheduler?: Scheduler;
  schedule?: Schedule & (undefined extends Data ? { data?: Data } : { data: Data });
  maxParallel?: number;
  retryCount?: number;
  retryDelay?: number;
  log?: (level: 'error' | 'warn' | 'info' | 'debug', ...args: Parameters<(typeof console)['log']>) => void;
}

export interface LocalJobOptionsNormalized<Data, Result> extends MakeRequired<LocalJobOptions<Data, Result>, 'retryDelay' | 'retryCount'> {}

export interface DistributedJobOptions<Data, Result, Progress> extends Omit<LocalJobOptions<Data, Result>, 'run'> {
  jobId: string;
  run?: DistributedJobImplementation<Data, Result, Progress>;
  lockDuration?: number;
  lockCheckInterval?: number;
  forwardJobLogs?: boolean;
  getExecutionId?: NoInfer<(data: Data) => string | undefined>;
}

export interface DistributedJobOptionsNormalized<Data, Result, Progress> extends MakeRequired<
  DistributedJobOptions<Data, Result, Progress>,
  'lockDuration' | 'lockCheckInterval' | 'forwardJobLogs' | 'retryDelay' | 'retryCount'
> {}

export interface JobExecuteOptions<Data, Result, Progress> {
  at?: Date | number | string;
  delay?: number;
  executionId?: string;
  replacePlanned?: boolean | ReplacePlannedOptions<Data, Result, Progress>;
}

export interface ReplacePlannedOptions<Data, Result, Progress> {
  match?: Filter<JobDbEntry<Data, Result, Progress>>;
}

export type ExecuteArgs<Data, Result, Progress> = undefined extends Data
  ? [data?: Data, options?: JobExecuteOptions<Data, Result, Progress>]
  : [data: Data, options?: JobExecuteOptions<Data, Result, Progress>];

export interface JobListener<Data, Result, Progress> {
  (job: JobDbEntry<Data, Result, Progress>): void;
}

type MakeRequired<T, K extends keyof T> = T & { [P in K]-?: T[P] };
