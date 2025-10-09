import path from "path";

export const DEFAULT_WORKER_PATH = path.resolve(import.meta.dirname, "workers", "main.js");
// Entry file executed inside a Worker thread. It bridges messages to the default export in `runner.ts`.
export const DEFAULT_RUNNER_PATH = path.resolve(
  import.meta.dirname,
  "shared-runner",
  "runner-worker.js",
);
