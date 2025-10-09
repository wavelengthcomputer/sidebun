import { sidequestTest, SidequestTestFixture } from "@/tests/fixture";
import { JobData } from "@sidequest/core";
import EventEmitter from "events";
import { beforeEach, describe, expect } from "vitest";
import { DummyJob } from "../test-jobs/dummy-job";
import { RunnerPool } from "./runner-pool";

class MockWorker {
  onmessage: ((e: any) => void) | null = null;
  onerror: ((e: unknown) => void) | null = null;
  terminated = false;
  constructor(private result: unknown) {}
  postMessage(_data: unknown) {
    // Simulate async completion
    setTimeout(() => {
      this.onmessage?.({ data: this.result } as any);
    }, 0);
  }
  terminate() {
    this.terminated = true;
  }
}

describe("RunnerPool", () => {
  let pool: RunnerPool;
  let createdWorkers: MockWorker[];
  let jobData: JobData;

  beforeEach<SidequestTestFixture>(async ({ backend, config }) => {
    const job = new DummyJob();
    await job.ready();

    jobData = await backend.createNewJob({
      class: job.className,
      script: job.script,
      args: [],
      attempt: 0,
      queue: "default",
      constructor_args: [],
      state: "waiting",
    });

    createdWorkers = [];
    const factory = () => {
      const w = new MockWorker({ type: "completed", result: "ok" });
      createdWorkers.push(w);
      return w as any;
    };
    pool = new RunnerPool(config, factory);
  });

  sidequestTest("should call pool.run with job data", async ({ config }) => {
    const emiter = new EventEmitter();
    const result = await pool.run(jobData, emiter);

    expect(result).toEqual({ type: "completed", result: "ok" });
    // Asserts the contract result
  });

  sidequestTest("should call pool.destroy", () => {
    pool.destroy();
    expect(createdWorkers.length).toBeGreaterThan(0);
    expect(createdWorkers.every((w) => w.terminated)).toBe(true);
  });
});
