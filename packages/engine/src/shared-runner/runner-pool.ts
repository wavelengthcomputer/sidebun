import { JobData, JobResult, logger } from "@sidequest/core";
import EventEmitter from "events";
import { pathToFileURL } from "url";
import { DEFAULT_RUNNER_PATH } from "../constants";
import { NonNullableEngineConfig } from "../engine";

type Task = {
  job: JobData;
  signal?: EventEmitter;
  resolve: (r: JobResult) => void;
  reject: (err: unknown) => void;
};

type WorkerWrapper = {
  worker: any;
  busy: boolean;
  idleTimer?: ReturnType<typeof setTimeout> | null;
};

type CreateWorker = () => any;

/**
 * A pool of Web Workers for running jobs in parallel using Bun's Workers API.
 */
export class RunnerPool {
  private readonly createWorker: CreateWorker;
  private readonly idleWorkers: WorkerWrapper[] = [];
  private readonly allWorkers: Set<WorkerWrapper> = new Set();
  private readonly queue: Task[] = [];

  /**
   * Creates a new RunnerPool.
   * @param nonNullConfig The non-nullable engine configuration.
   * @param createWorker Optional factory used for testing/mocking.
   */
  constructor(private nonNullConfig: NonNullableEngineConfig, createWorker?: CreateWorker) {
    this.createWorker =
      createWorker ??
      (() => {
        const url = pathToFileURL(DEFAULT_RUNNER_PATH);
        const GlobalWorker: any = (globalThis as any).Worker;
        return new GlobalWorker(url.href, { type: "module" });
      });

    // Pre-warm the pool with minThreads workers
    for (let i = 0; i < this.nonNullConfig.minThreads; i++) {
      this.idleWorkers.push(this.spawnWorker());
    }

    logger("RunnerPool").debug(
      `Created worker pool with min ${this.nonNullConfig.minThreads} threads and max ${this.nonNullConfig.maxThreads} threads`,
    );
  }

  /**
   * Runs a job in the worker pool.
   * @param job The job data to run.
   * @param signal Optional event emitter for cancellation.
   * @returns A promise resolving to the job result.
   */
  run(job: JobData, signal?: EventEmitter): Promise<JobResult> {
    logger("RunnerPool").debug(`Running job ${job.id} in pool`);
    return new Promise<JobResult>((resolve, reject) => {
      const task: Task = { job, signal, resolve, reject };
      const worker = this.acquireWorker();
      if (worker) this.executeOnWorker(worker, task);
      else this.queue.push(task);
    });
  }

  /**
   * Destroys the worker pool and releases resources.
   */
  destroy(): void {
    logger("RunnerPool").debug("Destroying worker pool");
    // Reject queued tasks
    while (this.queue.length) {
      const t = this.queue.shift()!;
      t.reject(new Error("RunnerPool is destroyed"));
    }
    // Terminate all workers
    for (const ww of this.allWorkers) {
      try {
        // @ts-ignore - terminate exists on Worker
        ww.worker.terminate?.();
      } catch {}
      if (ww.idleTimer) clearTimeout(ww.idleTimer);
    }
    this.allWorkers.clear();
    this.idleWorkers.length = 0;
    logger("RunnerPool").debug("Worker pool destroyed");
  }

  private spawnWorker(): WorkerWrapper {
    const worker = this.createWorker();
    const wrapper: WorkerWrapper = { worker, busy: false, idleTimer: null };
    this.allWorkers.add(wrapper);
    return wrapper;
  }

  private acquireWorker(): WorkerWrapper | undefined {
    // Reuse idle if available
    const ww = this.idleWorkers.shift();
    if (ww) {
      if (ww.idleTimer) {
        clearTimeout(ww.idleTimer);
        ww.idleTimer = null;
      }
      return ww;
    }
    // Spawn if we can grow
    if (this.allWorkers.size < this.nonNullConfig.maxThreads) {
      return this.spawnWorker();
    }
    return undefined;
  }

  private scheduleIdleCleanup(ww: WorkerWrapper) {
    if (this.allWorkers.size <= this.nonNullConfig.minThreads) return;
    if (ww.idleTimer) return; // already scheduled
    ww.idleTimer = setTimeout(() => {
      // If still idle and above minThreads, terminate
      if (this.idleWorkers.includes(ww) && this.allWorkers.size > this.nonNullConfig.minThreads) {
        this.idleWorkers.splice(this.idleWorkers.indexOf(ww), 1);
        try {
          // @ts-ignore - terminate exists on Worker
          ww.worker.terminate?.();
        } catch {}
        this.allWorkers.delete(ww);
      }
      ww.idleTimer = null;
    }, this.nonNullConfig.idleWorkerTimeout);
  }

  private executeOnWorker(ww: WorkerWrapper, task: Task) {
    ww.busy = true;

    const cleanup = () => {
      // Remove listeners
      try {
        ww.worker.onmessage = null;
        ww.worker.onerror = null;
      } catch {}
      ww.busy = false;
    };

    const onMessage = (event: any) => {
      cleanup();
      if (task.signal) task.signal.removeListener?.("abort", abortHandler);
      // When a task finishes, try to run the next queued task on this worker
      const next = this.queue.shift();
      if (next) {
        this.executeOnWorker(ww, next);
      } else {
        this.idleWorkers.push(ww);
        this.scheduleIdleCleanup(ww);
      }
      task.resolve(event.data as JobResult);
    };

    const onError = (err: unknown) => {
      cleanup();
      if (task.signal) task.signal.removeListener?.("abort", abortHandler);
      // Worker failed; remove it from the pool
      this.allWorkers.delete(ww);
      try {
        // @ts-ignore
        ww.worker.terminate?.();
      } catch {}

      // Start a fresh worker if there are pending tasks
      const replacement = this.acquireWorker() ?? this.spawnWorker();
      const next = this.queue.shift();
      if (next) this.executeOnWorker(replacement, next);
      else this.idleWorkers.push(replacement);

      task.reject(err);
    };

    // Wire listeners
    ww.worker.onmessage = onMessage;
    ww.worker.onerror = onError;

    // Cancellation support
    const abortHandler = () => {
      // Terminate the worker immediately and reject
      try {
        // @ts-ignore
        ww.worker.terminate?.();
      } catch {}
      this.allWorkers.delete(ww);
      cleanup();
      // Spawn a replacement to keep capacity if needed
      const replacement = this.acquireWorker() ?? this.spawnWorker();
      const next = this.queue.shift();
      if (next) {
        // Immediately dispatch next queued task on the replacement worker
        this.executeOnWorker(replacement, next);
      } else {
        // No queued tasks; keep replacement idle
        this.idleWorkers.push(replacement);
      }
      task.reject(new Error("The task has been aborted"));
    };
    if (task.signal) {
      task.signal.once("abort", abortHandler);
    }

    // Dispatch the job to the worker
    try {
      ww.worker.postMessage({ jobData: task.job, config: this.nonNullConfig });
    } catch (err) {
      onError(err);
    }
  }
}
